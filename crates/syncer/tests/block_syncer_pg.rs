use anyhow::Result;
use async_trait::async_trait;
use bigdecimal::BigDecimal;
use ckb_explorer_core::Config;
use ckb_explorer_syncer::{
    block_syncer::{
        delta::Direction,
        stats::refresh_light_statistic_infos,
        BlockSyncer,
    },
    cell_classifier::CellClassifier,
    ckb_rpc::CkbSyncRpc,
    codecs::calc_dao_interest,
    pool_syncer::import_pending_entries,
};
use ckb_jsonrpc_types::{
    BlockEconomicState, BlockIssuance, BlockView, Byte32, CellDep, CellInput, CellOutput, DepType,
    EpochView, Header, HeaderView, JsonBytes, MinerReward, OutPoint, PoolTransactionEntry, Script,
    ScriptHashType, Transaction, TransactionView, UncleBlockView,
};
use ckb_types::{packed, prelude::*, H256};
use sqlx::{postgres::PgPoolOptions, PgPool};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

// ---------------------------------------------------------------------------
// Mock CKB RPC for deterministic multi-domain & VCR integration tests
// ---------------------------------------------------------------------------

#[derive(Default)]
struct MockCkbRpc {
    blocks: Mutex<HashMap<u64, BlockView>>,
    cycles: Mutex<HashMap<String, Vec<u64>>>,
    economic_states: Mutex<HashMap<String, BlockEconomicState>>,
    median_times: Mutex<HashMap<String, u64>>,
    epochs: Mutex<HashMap<u64, EpochView>>,
}

impl MockCkbRpc {
    fn set_epoch(&self, num: u64, start: u64, len: u64) {
        self.epochs.lock().unwrap().insert(
            num,
            EpochView {
                number: num.into(),
                start_number: start.into(),
                length: len.into(),
                compact_target: 0x2001_0000u32.into(),
            },
        );
    }

    fn set_economic_state(&self, block_hash: &str, primary: u64, secondary: u64, committed: u64, proposal: u64) {
        self.economic_states.lock().unwrap().insert(
            block_hash.to_string(),
            BlockEconomicState {
                issuance: BlockIssuance {
                    primary: primary.into(),
                    secondary: secondary.into(),
                },
                miner_reward: MinerReward {
                    primary: primary.into(),
                    secondary: secondary.into(),
                    committed: committed.into(),
                    proposal: proposal.into(),
                },
                txs_fee: (committed + proposal).into(),
                finalized_at: H256::default(),
            },
        );
    }

    fn set_cycles(&self, block_hash: &str, c: Vec<u64>) {
        self.cycles
            .lock()
            .unwrap()
            .insert(block_hash.to_string(), c);
    }

    fn set_median_time(&self, block_hash: &str, ts: u64) {
        self.median_times
            .lock()
            .unwrap()
            .insert(block_hash.to_string(), ts);
    }
}

#[async_trait]
impl CkbSyncRpc for MockCkbRpc {
    async fn get_tip_block_number(&self) -> Result<u64> {
        let m = self.blocks.lock().unwrap();
        Ok(m.keys().copied().max().unwrap_or(0))
    }

    async fn get_block_by_number(&self, number: u64) -> Result<Option<BlockView>> {
        Ok(self.blocks.lock().unwrap().get(&number).cloned())
    }

    async fn get_block_cycles(&self, block_hash: &str) -> Result<Option<Vec<u64>>> {
        if let Some(c) = self.cycles.lock().unwrap().get(block_hash).cloned() {
            return Ok(Some(c));
        }
        // Fallback for synthetic blocks that didn't explicitly register cycles:
        // return 0 cycles per non-cellbase tx so strict RPC null checks pass.
        let blocks = self.blocks.lock().unwrap();
        for b in blocks.values() {
            let h = format!("0x{}", hex::encode(b.header.hash.as_bytes()));
            if h == block_hash {
                let n = b.transactions.len().saturating_sub(1);
                return Ok(Some(vec![0; n]));
            }
        }
        Ok(None)
    }

    async fn get_block_economic_state(
        &self,
        block_hash: &str,
    ) -> Result<Option<BlockEconomicState>> {
        if let Some(es) = self
            .economic_states
            .lock()
            .unwrap()
            .get(block_hash)
            .cloned()
        {
            return Ok(Some(es));
        }
        // Fallback for synthetic blocks that didn't explicitly register economic state.
        let blocks = self.blocks.lock().unwrap();
        for b in blocks.values() {
            let h = format!("0x{}", hex::encode(b.header.hash.as_bytes()));
            if h == block_hash {
                return Ok(Some(BlockEconomicState {
                    issuance: BlockIssuance {
                        primary: 0u64.into(),
                        secondary: 0u64.into(),
                    },
                    miner_reward: MinerReward {
                        primary: 0u64.into(),
                        secondary: 0u64.into(),
                        committed: 0u64.into(),
                        proposal: 0u64.into(),
                    },
                    txs_fee: 0u64.into(),
                    finalized_at: H256::default(),
                }));
            }
        }
        Ok(None)
    }

    async fn get_block_median_time(&self, block_hash: &str) -> Result<Option<u64>> {
        if let Some(ts) = self.median_times.lock().unwrap().get(block_hash).copied() {
            return Ok(Some(ts));
        }
        let blocks = self.blocks.lock().unwrap();
        for b in blocks.values() {
            let h = format!("0x{}", hex::encode(b.header.hash.as_bytes()));
            if h == block_hash {
                return Ok(Some(u64::from(b.header.inner.timestamp)));
            }
        }
        Ok(None)
    }

    async fn get_epoch_by_number(&self, epoch_number: u64) -> Result<Option<EpochView>> {
        if let Some(ev) = self.epochs.lock().unwrap().get(&epoch_number).cloned() {
            return Ok(Some(ev));
        }
        if epoch_number == 0 {
            return Ok(Some(EpochView {
                number: 0u64.into(),
                start_number: 0u64.into(),
                length: 1000u64.into(),
                compact_target: 0x2001_0000u32.into(),
            }));
        }
        Ok(None)
    }
}

// ---------------------------------------------------------------------------
// Synthetic CKB block / tx / witness builders
// ---------------------------------------------------------------------------

fn h256_from_hex(s: &str) -> H256 {
    let bytes = hex::decode(s.trim_start_matches("0x")).expect("valid hex");
    H256::from_slice(&bytes).expect("32 bytes")
}

fn byte32_from_dao(c_i: u64, ar_i: u64, s_i: u64, u_i: u64) -> Byte32 {
    let mut raw = [0u8; 32];
    raw[0..8].copy_from_slice(&c_i.to_le_bytes());
    raw[8..16].copy_from_slice(&ar_i.to_le_bytes());
    raw[16..24].copy_from_slice(&s_i.to_le_bytes());
    raw[24..32].copy_from_slice(&u_i.to_le_bytes());
    Byte32::from(packed::Byte32::from_slice(&raw).unwrap())
}

fn encode_epoch(number: u64, index: u64, length: u64) -> u64 {
    (length << 40) | (index << 24) | number
}

fn make_lock(code_hash: &str, args: &[u8]) -> Script {
    Script {
        code_hash: h256_from_hex(code_hash),
        hash_type: ScriptHashType::Type,
        args: JsonBytes::from_vec(args.to_vec()),
    }
}

fn make_cellbase_witness(lock: &Script, message: &[u8]) -> JsonBytes {
    let packed_lock: packed::Script = lock.clone().into();
    let cw = packed::CellbaseWitness::new_builder()
        .lock(packed_lock)
        .message(message.to_vec().pack())
        .build();
    JsonBytes::from_vec(cw.as_slice().to_vec())
}

fn build_tx(
    inputs: Vec<CellInput>,
    outputs: Vec<CellOutput>,
    outputs_data: Vec<JsonBytes>,
    cell_deps: Vec<CellDep>,
    witnesses: Vec<JsonBytes>,
) -> TransactionView {
    let inner = Transaction {
        version: 0u32.into(),
        cell_deps,
        header_deps: vec![],
        inputs,
        outputs,
        outputs_data,
        witnesses,
    };
    let packed_tx: packed::Transaction = inner.clone().into();
    let hash: H256 = packed_tx.calc_tx_hash().unpack();
    TransactionView { inner, hash }
}

fn make_cellbase_tx(
    block_number: u64,
    miner_lock: &Script,
    miner_msg: &[u8],
    outputs: Vec<CellOutput>,
    outputs_data: Vec<JsonBytes>,
) -> TransactionView {
    let inp = CellInput {
        since: block_number.into(),
        previous_output: OutPoint {
            tx_hash: H256::default(),
            index: u32::MAX.into(),
        },
    };
    build_tx(
        vec![inp],
        outputs,
        outputs_data,
        vec![],
        vec![make_cellbase_witness(miner_lock, miner_msg)],
    )
}

#[allow(clippy::too_many_arguments)]
fn build_block(
    number: u64,
    parent_hash: H256,
    timestamp: u64,
    epoch: u64,
    dao: Byte32,
    txs: Vec<TransactionView>,
    uncles: Vec<UncleBlockView>,
    nonce: u128,
) -> BlockView {
    let inner = Header {
        version: 0u32.into(),
        compact_target: 0x2001_0000u32.into(),
        timestamp: timestamp.into(),
        number: number.into(),
        epoch: epoch.into(),
        parent_hash,
        transactions_root: H256::from_slice(&[number as u8; 32]).unwrap(),
        proposals_hash: H256::default(),
        extra_hash: H256::default(),
        dao,
        nonce: nonce.into(),
    };
    let packed_hdr: packed::Header = inner.clone().into();
    let hash: H256 = packed_hdr.calc_header_hash().unpack();
    BlockView {
        header: HeaderView { inner, hash },
        uncles,
        transactions: txs,
        proposals: vec![],
        extension: None,
    }
}

/// Encode Molecule `ClusterData(name, description)`.
fn encode_spore_cluster_data(name: &str, desc: &str) -> Vec<u8> {
    let name_b = name.as_bytes();
    let desc_b = desc.as_bytes();
    let name_off: u32 = 12;
    let desc_off: u32 = name_off + 4 + name_b.len() as u32;
    let total: u32 = desc_off + 4 + desc_b.len() as u32;
    let mut out = Vec::with_capacity(total as usize);
    out.extend_from_slice(&total.to_le_bytes());
    out.extend_from_slice(&name_off.to_le_bytes());
    out.extend_from_slice(&desc_off.to_le_bytes());
    out.extend_from_slice(&(name_b.len() as u32).to_le_bytes());
    out.extend_from_slice(name_b);
    out.extend_from_slice(&(desc_b.len() as u32).to_le_bytes());
    out.extend_from_slice(desc_b);
    out
}

/// Encode Molecule `SporeData(content_type, content, cluster_id)`.
fn encode_spore_cell_data(content_type: &str, content: &[u8], cluster_id: Option<&[u8]>) -> Vec<u8> {
    let ct_b = content_type.as_bytes();
    let ct_off: u32 = 16;
    let content_off: u32 = ct_off + 4 + ct_b.len() as u32;
    let cluster_off: u32 = content_off + 4 + content.len() as u32;
    let cluster_len: u32 = cluster_id.map(|c| 4 + c.len() as u32).unwrap_or(0);
    let total: u32 = cluster_off + cluster_len;
    let mut out = Vec::with_capacity(total as usize);
    out.extend_from_slice(&total.to_le_bytes());
    out.extend_from_slice(&ct_off.to_le_bytes());
    out.extend_from_slice(&content_off.to_le_bytes());
    out.extend_from_slice(&cluster_off.to_le_bytes());
    out.extend_from_slice(&(ct_b.len() as u32).to_le_bytes());
    out.extend_from_slice(ct_b);
    out.extend_from_slice(&(content.len() as u32).to_le_bytes());
    out.extend_from_slice(content);
    if let Some(cid) = cluster_id {
        out.extend_from_slice(&(cid.len() as u32).to_le_bytes());
        out.extend_from_slice(cid);
    }
    out
}

/// Capture deterministic state snapshot across every core state table (excluding append-only
/// `forked_blocks`/`forked_events` and `created_at`/`updated_at` timestamps).
async fn snapshot_db_state(pool: &PgPool) -> Result<serde_json::Value> {
    let queries: &[(&str, &str)] = &[
        (
            "blocks",
            "SELECT number, encode(block_hash, 'hex') AS h, reward::text, primary_reward::text, \
                    secondary_reward::text, reward_status, received_tx_fee::text, \
                    received_tx_fee_status, total_transaction_fee::text, ckb_transactions_count, \
                    live_cell_changes, block_size, cycles, ckb_node_version \
             FROM blocks ORDER BY number ASC",
        ),
        (
            "uncle_blocks",
            "SELECT number, encode(block_hash, 'hex') AS h FROM uncle_blocks ORDER BY number, h",
        ),
        (
            "ckb_transactions",
            "SELECT encode(tx_hash, 'hex') AS h, tx_status, block_number, tx_index, is_cellbase, \
                    transaction_fee, capacity_involved::text, bytes, cycles, live_cell_changes, \
                    confirmation_time, tags \
             FROM ckb_transactions ORDER BY block_number NULLS LAST, tx_index NULLS LAST, h",
        ),
        (
            "cell_outputs",
            "SELECT encode(tx_hash, 'hex') AS h, cell_index, status, capacity::text, cell_type, \
                    type_hash, udt_amount::text, (consumed_by_id IS NOT NULL) AS consumed \
             FROM cell_outputs ORDER BY h, cell_index, status",
        ),
        (
            "cell_data_count",
            "SELECT COUNT(*)::bigint AS cnt FROM cell_data",
        ),
        (
            "cell_inputs_count",
            "SELECT COUNT(*)::bigint AS cnt FROM cell_inputs",
        ),
        (
            "account_books",
            "SELECT address_id, income::text, block_number, tx_index \
             FROM account_books ORDER BY block_number, tx_index, address_id",
        ),
        (
            "addresses",
            "SELECT encode(lock_hash, 'escape') AS lh, balance::text, balance_occupied::text, \
                    live_cells_count::text, ckb_transactions_count::text, dao_deposit::text, \
                    interest::text, mined_blocks_count, is_depositor \
             FROM addresses \
             WHERE balance != 0 OR balance_occupied != 0 OR live_cells_count != 0 \
                OR ckb_transactions_count != 0 OR dao_deposit != 0 OR interest != 0 \
                OR mined_blocks_count != 0 OR is_depositor = true \
             ORDER BY lh",
        ),
        (
            "dao_events",
            "SELECT event_type, value::text, status, (consumed_transaction_id IS NOT NULL) AS consumed \
             FROM dao_events ORDER BY block_timestamp, event_type, cell_index",
        ),
        (
            "dao_contracts",
            "SELECT id, total_deposit::text, claimed_compensation::text, depositors_count \
             FROM dao_contracts ORDER BY id",
        ),
        (
            "udts",
            "SELECT type_hash, udt_type, full_name, symbol, decimal, published, \
                    total_amount::text, addresses_count, ckb_transactions_count \
             FROM udts ORDER BY type_hash",
        ),
        (
            "udt_accounts",
            "SELECT address_id, type_hash, udt_type, amount::text, nft_token_id \
             FROM udt_accounts ORDER BY type_hash, address_id",
        ),
        (
            "token_collections",
            "SELECT standard, sn, name, items_count, holders_count, tags \
             FROM token_collections ORDER BY sn",
        ),
        (
            "token_items",
            "SELECT collection_id, token_id::text, owner_id, status \
             FROM token_items ORDER BY collection_id, token_id",
        ),
        (
            "token_transfers",
            "SELECT item_id, from_id, to_id, action \
             FROM token_transfers ORDER BY id",
        ),
        (
            "contracts",
            "SELECT encode(co.tx_hash, 'hex') AS deployed_tx_hash, co.cell_index AS deployed_cell_index, \
                    c.is_lock_script, c.is_type_script, \
                    c.referring_cells_count::text, c.total_referring_cells_capacity::text, \
                    c.ckb_transactions_count::text \
             FROM contracts c \
             JOIN cell_outputs co ON co.id = c.deployed_cell_output_id AND co.status IN (0, 1) \
             ORDER BY deployed_tx_hash, deployed_cell_index",
        ),
        (
            "mining_infos",
            "SELECT address_id, block_number::text, status FROM mining_infos ORDER BY block_number",
        ),
        (
            "table_record_counts",
            "SELECT table_name, count FROM table_record_counts ORDER BY table_name",
        ),
        (
            "epoch_statistics",
            "SELECT epoch_number, difficulty, uncle_rate, hash_rate, epoch_time, epoch_length, \
                    largest_block_number, largest_block_size, largest_tx_bytes \
             FROM epoch_statistics ORDER BY epoch_number",
        ),
    ];

    let mut map = serde_json::Map::new();
    for (name, sql) in queries {
        let rows: serde_json::Value = sqlx::query_scalar(&format!(
            "SELECT COALESCE(json_agg(t), '[]'::json) FROM ({sql}) t"
        ))
        .fetch_one(pool)
        .await?;
        map.insert((*name).to_string(), rows);
    }
    Ok(serde_json::Value::Object(map))
}

/// Hard Gate 1: Full-domain Apply/Revert Identity Property Test.
/// Exercises: Genesis, pending-tx promotion, intra-block spend, NervosDAO deposit/phase-1/phase-2 interest,
/// sUDT + xUDT + unique_cell + xudt_tags, Spore cluster + mint/transfer/burn + collection tags,
/// inline contract discovery + counters, epoch completion + revert, and automatic reorg detection!
#[tokio::test]
async fn block_syncer_apply_revert_identity_all_domains() {
    let Ok(db_url) = std::env::var("SYNCER_BLOCK_TEST_DATABASE_URL") else {
        eprintln!("skipping PG blocksyncer test (set SYNCER_BLOCK_TEST_DATABASE_URL to enable)");
        return;
    };

    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&db_url)
        .await
        .expect("connect to SYNCER_BLOCK_TEST_DATABASE_URL");

    let cfg = Config {
        net_mode: "mainnet".into(),
        ..Default::default()
    };
    let rpc = Arc::new(MockCkbRpc::default());
    // Epoch 0 has length 3 (blocks 0, 1, 2) so Block 2 completes Epoch 0!
    rpc.set_epoch(0, 0, 3);
    rpc.set_epoch(1, 3, 3);

    let syncer = BlockSyncer::new(pool.clone(), Arc::clone(&rpc), cfg.clone());

    // --- Block 0 (Genesis): deploy lock script code cell (index 0) + initial balance for A (index 1) ---
    let secp_code_type = Script {
        code_hash: h256_from_hex("0x00000000000000000000000000000000000000000000000000545950455f4944"),
        hash_type: ScriptHashType::Type,
        args: JsonBytes::from_vec(vec![0xaa; 32]),
    };
    // Make lock_a's code_hash equal to secp_code_type's script_hash so contract discovery matches it!
    let secp_type_packed: packed::Script = secp_code_type.clone().into();
    let custom_lock_code_hash = format!("0x{}", hex::encode(secp_type_packed.calc_script_hash().raw_data()));
    let lock_a = make_lock(&custom_lock_code_hash, &[0x11u8; 20]);
    let lock_b = make_lock(&custom_lock_code_hash, &[0x22u8; 20]);

    let genesis_cb = make_cellbase_tx(
        0,
        &lock_a,
        b"ckb/0.119.0-genesis",
        vec![
            CellOutput {
                capacity: 500_000_000_000u64.into(),
                lock: lock_a.clone(),
                type_: Some(secp_code_type.clone()),
            },
            CellOutput {
                capacity: 10_000_000_000_000u64.into(), // 100,000 CKB for A
                lock: lock_a.clone(),
                type_: None,
            },
        ],
        vec![
            JsonBytes::from_vec(b"mock-lock-elf-binary".to_vec()),
            JsonBytes::default(),
        ],
    );
    let genesis_tx_hash = genesis_cb.hash.clone();
    let dao_b0 = byte32_from_dao(1_000, 10_000_000_000_000_000, 0, 0);
    let block0 = build_block(
        0,
        H256::default(),
        1_700_000_000_000,
        0,
        dao_b0,
        vec![genesis_cb],
        vec![],
        1,
    );
    let b0_hash_hex = format!("0x{}", hex::encode(block0.header.hash.as_bytes()));
    rpc.set_median_time(&b0_hash_hex, 1_700_000_000_000);
    let out0 = syncer.sync_block_step(block0.clone()).await.expect("apply block 0");
    assert_eq!(out0.direction, Direction::Forward);
    assert_eq!(out0.block_number, 0);

    // --- Block 1: Pending-tx promotion + intra-block spend + DAO deposit + sUDT + xUDT(unique) + Spore cluster & cell ---
    let lock_dep = CellDep {
        out_point: OutPoint {
            tx_hash: genesis_tx_hash.clone(),
            index: 0u32.into(),
        },
        dep_type: DepType::Code,
    };

    let dao_type = Script {
        code_hash: h256_from_hex(&cfg.dao_type_hash),
        hash_type: ScriptHashType::Type,
        args: JsonBytes::default(),
    };
    let sudt_type = Script {
        code_hash: h256_from_hex(&cfg.sudt_cell_type_hash),
        hash_type: ScriptHashType::Type,
        args: JsonBytes::from_vec(vec![0x33u8; 32]),
    };
    let lock_a_packed: packed::Script = lock_a.clone().into();
    let xudt_type = Script {
        code_hash: h256_from_hex(&cfg.xudt_data_hash),
        hash_type: ScriptHashType::Data1,
        args: JsonBytes::from_vec(lock_a_packed.calc_script_hash().raw_data().to_vec()),
    };
    let unique_type = Script {
        code_hash: h256_from_hex(&cfg.unique_cell_code_hash),
        hash_type: ScriptHashType::Data1,
        args: JsonBytes::from_vec(vec![0x55u8; 20]),
    };
    let cluster_id_bytes = [0x77u8; 32];
    let spore_cluster_type = Script {
        code_hash: h256_from_hex(&cfg.spore_cluster_code_hashes[0]),
        hash_type: ScriptHashType::Data1,
        args: JsonBytes::from_vec(cluster_id_bytes.to_vec()),
    };
    let spore_cell_type = Script {
        code_hash: h256_from_hex(&cfg.spore_cell_code_hashes[0]),
        hash_type: ScriptHashType::Data1,
        args: JsonBytes::from_vec(vec![0x88u8; 32]),
    };

    // Tx 1: spends genesis[1] (100,000 CKB) ->
    //   out[0]: 1,000 CKB DAO deposit (A)
    //   out[1]: 200 CKB sUDT (1000 units, A)
    //   out[2]: 200 CKB xUDT (500 units, A)
    //   out[3]: 200 CKB unique_cell (decimal=8, name="TestX", symbol="TSTX")
    //   out[4]: 300 CKB Spore Cluster ("MyCluster")
    //   out[5]: 300 CKB Spore Cell (minted to A in MyCluster)
    //   out[6]: 500 CKB plain cell to B (will be spent intra-block by Tx 2!)
    //   out[7]: 97,299 CKB change to A (1 CKB fee!)
    let mut unique_data = vec![8u8, 5u8];
    unique_data.extend_from_slice(b"TestX");
    unique_data.push(4u8);
    unique_data.extend_from_slice(b"TSTX");

    let tx1 = build_tx(
        vec![CellInput {
            since: 0u64.into(),
            previous_output: OutPoint {
                tx_hash: genesis_tx_hash.clone(),
                index: 1u32.into(),
            },
        }],
        vec![
            CellOutput { capacity: 100_000_000_000u64.into(), lock: lock_a.clone(), type_: Some(dao_type.clone()) },
            CellOutput { capacity: 20_000_000_000u64.into(), lock: lock_a.clone(), type_: Some(sudt_type.clone()) },
            CellOutput { capacity: 20_000_000_000u64.into(), lock: lock_a.clone(), type_: Some(xudt_type.clone()) },
            CellOutput { capacity: 20_000_000_000u64.into(), lock: lock_a.clone(), type_: Some(unique_type.clone()) },
            CellOutput { capacity: 30_000_000_000u64.into(), lock: lock_a.clone(), type_: Some(spore_cluster_type.clone()) },
            CellOutput { capacity: 30_000_000_000u64.into(), lock: lock_a.clone(), type_: Some(spore_cell_type.clone()) },
            CellOutput { capacity: 50_000_000_000u64.into(), lock: lock_b.clone(), type_: None },
            CellOutput { capacity: 9_729_900_000_000u64.into(), lock: lock_a.clone(), type_: None },
        ],
        vec![
            JsonBytes::from_vec(vec![0u8; 8]), // DAO deposit
            JsonBytes::from_vec(1_000u128.to_le_bytes().to_vec()),
            JsonBytes::from_vec(500u128.to_le_bytes().to_vec()),
            JsonBytes::from_vec(unique_data),
            JsonBytes::from_vec(encode_spore_cluster_data("MyCluster", "Cluster Desc")),
            JsonBytes::from_vec(encode_spore_cell_data("text/plain", b"hello", Some(&cluster_id_bytes))),
            JsonBytes::default(),
            JsonBytes::default(),
        ],
        vec![lock_dep.clone()],
        vec![JsonBytes::from_vec(vec![0x01, 0x02])],
    );

    // Import Tx 1 into mempool FIRST to verify pending -> committed promotion!
    {
        let mut conn = pool.acquire().await.unwrap();
        let entry = PoolTransactionEntry {
            transaction: tx1.clone(),
            cycles: 12_345u64.into(),
            size: 512u64.into(),
            fee: 100_000_000u64.into(),
            timestamp: 1_700_000_005_000u64.into(),
        };
        let classifier = CellClassifier::new(cfg.clone());
        let imported = import_pending_entries(&mut conn, &[entry], &classifier)
            .await
            .expect("import pending tx1");
        assert_eq!(imported, 1);
    }

    // Tx 2: intra-block spend of tx1[6] (500 CKB at B -> 499 CKB at B, 1 CKB fee)
    let tx2 = build_tx(
        vec![CellInput {
            since: 0u64.into(),
            previous_output: OutPoint {
                tx_hash: tx1.hash.clone(),
                index: 6u32.into(),
            },
        }],
        vec![CellOutput {
            capacity: 49_900_000_000u64.into(),
            lock: lock_b.clone(),
            type_: None,
        }],
        vec![JsonBytes::default()],
        vec![lock_dep.clone()],
        vec![],
    );

    let b1_cb = make_cellbase_tx(1, &lock_a, b"ckb/0.119.0", vec![], vec![]);
    let dao_b1 = byte32_from_dao(2_000, 10_000_000_000_000_000, 0, 0);
    let block1 = build_block(
        1,
        block0.header.hash.clone(),
        1_700_000_010_000, // 5s after pending entry => confirmation_time == 5
        encode_epoch(0, 1, 3),
        dao_b1,
        vec![b1_cb, tx1.clone(), tx2.clone()],
        vec![],
        2,
    );
    let b1_hash_hex = format!("0x{}", hex::encode(block1.header.hash.as_bytes()));
    rpc.set_cycles(&b1_hash_hex, vec![12_345, 6_789]);
    rpc.set_median_time(&b1_hash_hex, 1_700_000_008_000);

    let out1 = syncer.sync_block_step(block1.clone()).await.expect("apply block 1");
    assert_eq!(out1.direction, Direction::Forward);
    assert_eq!(out1.tx_count, 3);

    // Regression check (Pass-2 P0 #1): empty uncle_block_hashes & proposals MUST be SQL NULL (not \x0000)!
    let (ubh_is_null, prop_is_null): (bool, bool) = sqlx::query_as(
        "SELECT uncle_block_hashes IS NULL, proposals IS NULL FROM blocks WHERE number = 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(ubh_is_null, "0-uncle block must store uncle_block_hashes = NULL");
    assert!(prop_is_null, "0-proposal block must store proposals = NULL");

    // Verify pending tx was cleanly promoted with confirmation_time == 5 and zero leftover pending rows!
    let pending_left: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM ckb_transactions WHERE tx_status = 0")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(pending_left, 0);
    let tx1_conf: Option<i64> = sqlx::query_scalar(
        "SELECT confirmation_time FROM ckb_transactions WHERE tx_status = 2 AND tx_hash = $1",
    )
    .bind(tx1.hash.as_bytes())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(tx1_conf, Some(5));

    // Verify Block 1 domain state (DAO, UDT, xudt_tags, Spore, Contract discovery)
    let dao_dep: BigDecimal =
        sqlx::query_scalar("SELECT total_deposit FROM dao_contracts WHERE id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(dao_dep, BigDecimal::from(100_000_000_000i64));
    let xudt_tag_cnt: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM xudt_tags")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(xudt_tag_cnt, 1, "xUDT with unique_cell metadata must be inline-tagged");
    let contract_cnt: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM contracts WHERE is_lock_script = true")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(contract_cnt, 1, "custom lock script cell_dep must be inline-discovered");
    // Regression check (P0 #5 + PR #63): newly discovered lock contract with pre-existing cells
    // must initialize exact positive live referring cells via `addresses` matching `cell_outputs_live` 1:1!
    let (ref_cnt, ref_cap, raw_th, raw_dh): (BigDecimal, BigDecimal, Option<Vec<u8>>, Option<Vec<u8>>) = sqlx::query_as(
        "SELECT referring_cells_count, total_referring_cells_capacity, type_hash, data_hash \
         FROM contracts WHERE is_lock_script = true LIMIT 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let ch_bins: Vec<Vec<u8>> = [raw_th, raw_dh]
        .into_iter()
        .flatten()
        .filter_map(|raw| {
            let s = String::from_utf8(raw).ok()?;
            hex::decode(s.trim_start_matches("0x")).ok()
        })
        .collect();
    let (gt_cnt, gt_cap): (i64, BigDecimal) = sqlx::query_as(
        "SELECT COUNT(*)::bigint, COALESCE(SUM(co.capacity), 0)::numeric(40,0) \
         FROM cell_outputs co JOIN lock_scripts ls ON ls.id = co.lock_script_id \
         WHERE co.status = 0 AND ls.code_hash = ANY($1)",
    )
    .bind(&ch_bins)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        ref_cnt > 0u8 && ref_cap > 0u8,
        "newly discovered lock contract must initialize exact positive live referring cells (got cnt={ref_cnt}, cap={ref_cap})"
    );
    assert_eq!(
        ref_cnt,
        BigDecimal::from(gt_cnt),
        "lock contract referring_cells_count via addresses must match cell_outputs_live 1:1"
    );
    assert_eq!(
        ref_cap, gt_cap,
        "lock contract total_referring_cells_capacity via addresses must match cell_outputs_live 1:1"
    );

    // Regression check (P0 #2): height guard under CkbSyncer lock must reject out-of-sequence heights!
    let bad_height_block = build_block(
        5,
        block1.header.hash.clone(),
        1_700_000_050_000,
        encode_epoch(0, 5, 10),
        byte32_from_dao(2_000, 10_000_000_000_000_000, 0, 0),
        vec![make_cellbase_tx(5, &lock_a, b"ckb/0.119.0", vec![], vec![])],
        vec![],
        55,
    );
    assert!(
        syncer.sync_block_step(bad_height_block).await.is_err(),
        "sync_block_step must reject height != tip + 1 under CkbSyncer lock"
    );

    // Regression check (P0 #4): load_ssri_udt_code_hashes must decode bytea `ssri_contracts.code_hash`!
    let ssri_test_ch = "0x1111111111111111111111111111111111111111111111111111111111111111";
    let cid_for_ssri: i64 = sqlx::query_scalar("SELECT id FROM contracts LIMIT 1")
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO ssri_contracts (contract_id, methods, is_udt, code_hash, hash_type, created_at, updated_at) \
         VALUES ($1, ARRAY['2f87f08056af234d'], true, $2, 'type', NOW(), NOW())",
    )
    .bind(cid_for_ssri)
    .bind(ssri_test_ch.as_bytes())
    .execute(&pool)
    .await
    .unwrap();
    let loaded_ssri = ckb_explorer_syncer::pool_syncer::load_ssri_udt_code_hashes(&pool).await;
    assert!(
        loaded_ssri.contains(&(ssri_test_ch.to_string(), "type".to_string())),
        "load_ssri_udt_code_hashes must decode bytea ssri_contracts.code_hash"
    );
    sqlx::query("DELETE FROM ssri_contracts WHERE contract_id = $1")
        .bind(cid_for_ssri)
        .execute(&pool)
        .await
        .unwrap();

    // === SNAPSHOT AT BLOCK 1 ===
    let snap_after_b1 = snapshot_db_state(&pool).await.expect("snapshot at block 1");

    // --- Block 2: DAO Phase-1 withdraw + sUDT split A->B + Spore transfer A->B + intra-block deploy/use/spend chain ---
    let mut deposit_block_num_bytes = [0u8; 8];
    deposit_block_num_bytes.copy_from_slice(&1u64.to_le_bytes());

    let tx_b2_1 = build_tx(
        vec![
            CellInput {
                since: 0u64.into(),
                previous_output: OutPoint { tx_hash: tx1.hash.clone(), index: 0u32.into() }, // DAO deposit
            },
            CellInput {
                since: 0u64.into(),
                previous_output: OutPoint { tx_hash: tx1.hash.clone(), index: 1u32.into() }, // sUDT 1000
            },
            CellInput {
                since: 0u64.into(),
                previous_output: OutPoint { tx_hash: tx1.hash.clone(), index: 5u32.into() }, // Spore at A
            },
            CellInput {
                since: 0u64.into(),
                previous_output: OutPoint { tx_hash: tx1.hash.clone(), index: 7u32.into() }, // A change
            },
        ],
        vec![
            // out[0]: DAO withdrawing cell (phase 1)
            CellOutput { capacity: 100_000_000_000u64.into(), lock: lock_a.clone(), type_: Some(dao_type.clone()) },
            // out[1]: sUDT 600 at A
            CellOutput { capacity: 20_000_000_000u64.into(), lock: lock_a.clone(), type_: Some(sudt_type.clone()) },
            // out[2]: sUDT 400 at B
            CellOutput { capacity: 20_000_000_000u64.into(), lock: lock_b.clone(), type_: Some(sudt_type.clone()) },
            // out[3]: Spore transferred to B
            CellOutput { capacity: 30_000_000_000u64.into(), lock: lock_b.clone(), type_: Some(spore_cell_type.clone()) },
            // out[4]: change to A (20 CKB used for B's sUDT cell + 1 CKB fee)
            CellOutput { capacity: 9_709_800_000_000u64.into(), lock: lock_a.clone(), type_: None },
        ],
        vec![
            JsonBytes::from_vec(deposit_block_num_bytes.to_vec()),
            JsonBytes::from_vec(600u128.to_le_bytes().to_vec()),
            JsonBytes::from_vec(400u128.to_le_bytes().to_vec()),
            JsonBytes::from_vec(encode_spore_cell_data("text/plain", b"hello", Some(&cluster_id_bytes))),
            JsonBytes::default(),
        ],
        vec![lock_dep.clone()],
        vec![],
    );

    // Intra-block chain test (Pass-2 P0 #2 + intra-block output consumption):
    // tx_b2_2 consumes tx_b2_1's out[4] AND deploys a brand-new contract cell (out[0]) + temporary cell (out[1]),
    // tx_b2_3 consumes tx_b2_2's out[1] in the SAME block AND uses tx_b2_2's out[0] as a `cell_dep`!
    // Reverting Block 2 MUST delete the newly deployed `contracts` & `cell_deps_out_points` rows cleanly
    // AND MUST NOT resurrect tx_b2_2's intra-block created+spent cell!
    let custom_intra_code_bytes = b"intra_block_deployed_type_code_v1";
    let custom_intra_data_hash = blake2b_simd::Params::new()
        .hash_length(32)
        .personal(b"ckb-default-hash")
        .hash(custom_intra_code_bytes);
    let intra_type_script = Script {
        code_hash: H256::from_slice(custom_intra_data_hash.as_bytes()).unwrap(),
        hash_type: ScriptHashType::Data1,
        args: JsonBytes::from_vec(vec![0x42]),
    };
    let tx_b2_2 = build_tx(
        vec![CellInput {
            since: 0u64.into(),
            previous_output: OutPoint { tx_hash: tx_b2_1.hash.clone(), index: 4u32.into() },
        }],
        vec![
            // out[0]: newly deployed contract code cell
            CellOutput { capacity: 10_000_000_000u64.into(), lock: lock_a.clone(), type_: None },
            // out[1]: intra-block output to be immediately consumed by tx_b2_3
            CellOutput { capacity: 20_000_000_000u64.into(), lock: lock_a.clone(), type_: None },
            // out[2]: remainder to A
            CellOutput { capacity: 9_679_800_000_000u64.into(), lock: lock_a.clone(), type_: None },
        ],
        vec![
            JsonBytes::from_vec(custom_intra_code_bytes.to_vec()),
            JsonBytes::default(),
            JsonBytes::default(),
        ],
        vec![lock_dep.clone()],
        vec![],
    );
    let intra_contract_dep = CellDep {
        out_point: OutPoint { tx_hash: tx_b2_2.hash.clone(), index: 0u32.into() },
        dep_type: DepType::Code,
    };
    let tx_b2_3 = build_tx(
        vec![CellInput {
            since: 0u64.into(),
            previous_output: OutPoint { tx_hash: tx_b2_2.hash.clone(), index: 1u32.into() },
        }],
        vec![CellOutput {
            capacity: 20_000_000_000u64.into(),
            lock: lock_b.clone(),
            type_: Some(intra_type_script),
        }],
        vec![JsonBytes::default()],
        vec![lock_dep.clone(), intra_contract_dep],
        vec![],
    );

    let b2_cb = make_cellbase_tx(2, &lock_b, b"ckb/0.119.0", vec![], vec![]);
    // ar_i increases by 5% between Block 1 and Block 2!
    let dao_b2 = byte32_from_dao(3_000, 10_500_000_000_000_000, 0, 0);
    let block2 = build_block(
        2,
        block1.header.hash.clone(),
        1_700_000_020_000,
        encode_epoch(0, 2, 3), // index 2 of length 3 => completes Epoch 0!
        dao_b2,
        vec![b2_cb, tx_b2_1.clone(), tx_b2_2.clone(), tx_b2_3.clone()],
        vec![],
        3,
    );
    let b2_hash_hex = format!("0x{}", hex::encode(block2.header.hash.as_bytes()));
    rpc.set_cycles(&b2_hash_hex, vec![99_000, 11_000, 22_000]);
    rpc.set_median_time(&b2_hash_hex, 1_700_000_015_000);

    let out2 = syncer.sync_block_step(block2.clone()).await.expect("apply block 2");
    assert_eq!(out2.direction, Direction::Forward);

    // Verify intra-block deployed contract was discovered with exact referring_cells_count == 1!
    let intra_contract_cnt: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM contracts WHERE is_type_script = true AND referring_cells_count = 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(intra_contract_cnt, 1, "same-block deployed + referenced type contract must be discovered");

    // Regression check (P1 #4): Epoch 0 must NOT be inserted into epoch_statistics (matching Ruby).
    let epoch0_cnt: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM epoch_statistics WHERE epoch_number = 0")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(epoch0_cnt, 0, "Epoch 0 must NOT be inserted into epoch_statistics");

    // === SNAPSHOT AT BLOCK 2 ===
    let snap_after_b2 = snapshot_db_state(&pool).await.expect("snapshot at block 2");

    // --- Block 3: DAO Phase-2 interest claim + Spore burn ---
    // Compute exact expected DAO interest on tx_b2_1[0]
    // occupied_capacity of DAO cell: 8 + 8 (data) + (32+1+20) (lock) + (32+1+0) (type) = 102 bytes = 10_200_000_000
    let expected_interest = calc_dao_interest(
        100_000_000_000,
        10_200_000_000,
        10_000_000_000_000_000,
        10_500_000_000_000_000,
    );
    assert_eq!(expected_interest, 4_490_000_000);

    let tx_b3_1 = build_tx(
        vec![
            CellInput {
                since: 0u64.into(),
                previous_output: OutPoint { tx_hash: tx_b2_1.hash.clone(), index: 0u32.into() }, // DAO withdrawing
            },
            CellInput {
                since: 0u64.into(),
                previous_output: OutPoint { tx_hash: tx_b2_1.hash.clone(), index: 3u32.into() }, // Spore at B (burned!)
            },
        ],
        vec![
            // Claim principal + interest + burned spore 300 CKB - 1 CKB fee
            CellOutput {
                capacity: (100_000_000_000u64 + expected_interest as u64 + 30_000_000_000 - 100_000_000).into(),
                lock: lock_a.clone(),
                type_: None,
            },
        ],
        vec![JsonBytes::default()],
        vec![lock_dep.clone()],
        vec![],
    );

    let b3_cb = make_cellbase_tx(3, &lock_a, b"ckb/0.119.0", vec![], vec![]);
    let dao_b3 = byte32_from_dao(4_000, 10_600_000_000_000_000, 0, 0);
    let block3 = build_block(
        3,
        block2.header.hash.clone(),
        1_700_000_030_000,
        encode_epoch(1, 0, 3),
        dao_b3.clone(),
        vec![b3_cb, tx_b3_1.clone()],
        vec![],
        4,
    );
    let b3_hash_hex = format!("0x{}", hex::encode(block3.header.hash.as_bytes()));
    rpc.set_cycles(&b3_hash_hex, vec![55_555]);
    rpc.set_median_time(&b3_hash_hex, 1_700_000_025_000);

    let out3 = syncer.sync_block_step(block3.clone()).await.expect("apply block 3");
    assert_eq!(out3.direction, Direction::Forward);

    // Verify Block 3 effects: DAO claimed_compensation, fee == 1 CKB, Spore burnt!
    let claimed: BigDecimal =
        sqlx::query_scalar("SELECT claimed_compensation FROM dao_contracts WHERE id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(claimed, BigDecimal::from(expected_interest));
    let b3_tx_fee: i64 = sqlx::query_scalar(
        "SELECT transaction_fee FROM ckb_transactions WHERE tx_hash = $1 AND tx_status = 2",
    )
    .bind(tx_b3_1.hash.as_bytes())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(b3_tx_fee, 100_000_000, "Phase-2 DAO tx fee must account for DAO interest");
    let spore_status: i32 = sqlx::query_scalar("SELECT status FROM token_items LIMIT 1")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(spore_status, 0, "burned Spore item must have status = 0 (burnt)");

    // --- Trigger automatic reorg detection by passing a competing Block 4 whose parent_hash != block3.hash ---
    let competing_b4 = build_block(
        4,
        H256::from_slice(&[0xfe; 32]).unwrap(), // mismatched parent_hash!
        1_700_000_040_000,
        encode_epoch(1, 1, 3),
        dao_b3,
        vec![make_cellbase_tx(4, &lock_b, b"ckb/0.119.0", vec![], vec![])],
        vec![],
        99,
    );
    let reorg_out = syncer
        .sync_block_step(competing_b4)
        .await
        .expect("auto reorg revert block 3");
    assert_eq!(reorg_out.direction, Direction::Backward);
    assert_eq!(reorg_out.block_number, 3);

    // === HARD IDENTITY ASSERTION 1: DB after apply(3) -> revert(3) == DB at Block 2 ===
    let snap_after_revert_b3 = snapshot_db_state(&pool).await.expect("snapshot after revert 3");
    assert_eq!(
        snap_after_revert_b3, snap_after_b2,
        "revert(apply(DB, Block 3)) must equal DB at Block 2 across EVERY table!"
    );

    // Now revert Block 2 as well!
    let rev2 = syncer
        .revert_current_tip()
        .await
        .expect("revert block 2")
        .expect("tip existed");
    assert_eq!(rev2.direction, Direction::Backward);
    assert_eq!(rev2.block_number, 2);

    // === HARD IDENTITY ASSERTION 2: DB after apply(2) -> revert(2) == DB at Block 1 ===
    let snap_after_revert_b2 = snapshot_db_state(&pool).await.expect("snapshot after revert 2");
    assert_eq!(
        snap_after_revert_b2, snap_after_b1,
        "revert(apply(DB, Block 2)) must equal DB at Block 1 across EVERY table!"
    );

    // Verify forked_blocks & forked_events audit trail recorded both reorged blocks!
    let forked_cnt: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM forked_blocks")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(forked_cnt, 2);
    let forked_ev_cnt: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM forked_events WHERE status = 0")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(forked_ev_cnt, 2);

    // Re-apply Block 2 & Block 3 to verify clean replay after reorg!
    syncer.sync_block_step(block2).await.expect("re-apply block 2");
    let snap_reapply_b2 = snapshot_db_state(&pool).await.expect("snapshot re-apply 2");
    assert_eq!(snap_reapply_b2, snap_after_b2, "re-applying Block 2 must reproduce identical state");
    syncer.sync_block_step(block3).await.expect("re-apply block 3");

    // Verify light statistic_infos refresh works cleanly
    let mut conn = pool.acquire().await.unwrap();
    refresh_light_statistic_infos(&mut conn, &cfg)
        .await
        .expect("refresh_light_statistic_infos");
    let stat_cnt: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM statistic_infos")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(stat_cnt, 1);
}

/// Extract the JSON-RPC `result` of `get_block_by_number` from a Ruby VCR cassette YAML file.
fn load_vcr_block_json(path: &std::path::Path) -> Option<BlockView> {
    let text = std::fs::read_to_string(path).ok()?;
    for line in text.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("string: '") {
            let json_str = rest.strip_suffix('\'').unwrap_or(rest).replace("''", "'");
            if let Ok(val) = serde_json::from_str::<serde_json::Value>(&json_str) {
                if let Some(res) = val.get("result") {
                    if let Ok(block) = serde_json::from_value::<BlockView>(res.clone()) {
                        return Some(block);
                    }
                }
            }
        }
    }
    None
}

/// Hard Gate 2: Real CKB VCR blocks 0..30 replay (genesis + uncles + target_block reward issuance
/// starting at block 12 + reward rollback + ground-truth SQL balance/count invariant check).
#[tokio::test]
async fn block_syncer_vcr_real_blocks_0_to_30_parity_and_reward_revert() {
    let Ok(db_url) = std::env::var("SYNCER_VCR_TEST_DATABASE_URL") else {
        eprintln!("skipping VCR blocksyncer test (set SYNCER_VCR_TEST_DATABASE_URL to enable)");
        return;
    };

    let vcr_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../ckb-explorer/vcr_fixtures/vcr_cassettes");
    if !vcr_dir.exists() {
        eprintln!("skipping VCR test: {:?} not found", vcr_dir);
        return;
    }

    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&db_url)
        .await
        .expect("connect to SYNCER_VCR_TEST_DATABASE_URL");

    let cfg = Config {
        net_mode: "testnet".into(),
        ..Default::default()
    };
    let rpc = Arc::new(MockCkbRpc::default());
    rpc.set_epoch(0, 0, 1000);
    let syncer = BlockSyncer::new(pool.clone(), Arc::clone(&rpc), cfg.clone());

    let genesis = load_vcr_block_json(&vcr_dir.join("genesis_block.yml"))
        .expect("parse genesis_block.yml");
    let g_hash = format!("0x{}", hex::encode(genesis.header.hash.as_bytes()));
    rpc.set_median_time(&g_hash, 1_573_852_190_812);
    syncer.sync_block_step(genesis).await.expect("sync genesis block 0");

    // Note: in Ruby VCR fixtures, block 1's parent_hash differs from genesis_block.yml's hash,
    // so we patch block 1's parent_hash only if needed (or call apply_block directly like Ruby test_helper.rb).
    // Better: load blocks 1..15 and link block 1's parent_hash to genesis so sync_block_step works end-to-end!
    let mut prev_hash: H256 = {
        let h: Vec<u8> = sqlx::query_scalar("SELECT block_hash FROM blocks WHERE number = 0")
            .fetch_one(&pool)
            .await
            .unwrap();
        H256::from_slice(&h).unwrap()
    };

    let mut snap_at_11 = serde_json::Value::Null;

    for num in 1u64..=30 {
        let mut blk = load_vcr_block_json(&vcr_dir.join(format!("blocks/{num}.yml")))
            .unwrap_or_else(|| panic!("parse blocks/{num}.yml"));
        // Link parent_hash for block 1 (fixture quirk noted in legacy test_helper.rb)
        if num == 1 {
            blk.header.inner.parent_hash = prev_hash.clone();
        }
        let b_hash = format!("0x{}", hex::encode(blk.header.hash.as_bytes()));
        rpc.set_median_time(&b_hash, 1_573_852_190_812 + num * 1000);
        // Set economic state for every block so blocks 12..15 issue rewards for blocks 1..4
        rpc.set_economic_state(&b_hash, 100_000_000_000, 10, 20, 30);

        let out = syncer
            .sync_block_step(blk.clone())
            .await
            .unwrap_or_else(|e| panic!("sync VCR block {num} failed: {e:#}"));
        assert_eq!(out.direction, Direction::Forward);
        assert_eq!(out.block_number, num as i64);

        prev_hash = blk.header.hash;

        if num == 11 {
            snap_at_11 = snapshot_db_state(&pool).await.unwrap();
        }
    }

    // 1. Verify 31 blocks synced, uncles captured for blocks 9,10,12,13,14,20,23
    let block_cnt: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM blocks")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(block_cnt, 31);
    let uncle_cnt: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM uncle_blocks")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(uncle_cnt > 0, "VCR blocks 9..23 contain real uncle blocks");

    // 2. Verify target_block reward issuance: blocks 1..19 issued, blocks 20..30 pending!
    let issued_1_to_19: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM blocks \
         WHERE number BETWEEN 1 AND 19 AND reward_status = 1 AND received_tx_fee_status = 1 \
           AND reward = 100000000010 AND received_tx_fee = 50",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(issued_1_to_19, 19);
    let pending_20_to_30: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM blocks WHERE number BETWEEN 20 AND 30 AND reward_status = 0",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(pending_20_to_30, 11);

    // 3. Verify EVERY address's cached balance, balance_occupied, live_cells_count, ckb_transactions_count
    //    matches ground-truth SQL sums from cell_outputs (status=0) and account_books!
    let mismatched_addrs: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM addresses a \
         WHERE a.balance != COALESCE((SELECT SUM(capacity) FROM cell_outputs WHERE status = 0 AND address_id = a.id), 0) \
            OR a.balance_occupied != COALESCE((SELECT SUM(capacity) FROM cell_outputs WHERE status = 0 AND address_id = a.id AND (type_hash IS NOT NULL OR data_hash IS NOT NULL)), 0) \
            OR a.live_cells_count != (SELECT COUNT(*) FROM cell_outputs WHERE status = 0 AND address_id = a.id) \
            OR a.ckb_transactions_count != (SELECT COUNT(*) FROM account_books WHERE address_id = a.id)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(mismatched_addrs, 0, "all address cached columns must match live SQL ground truth");

    // 4. Verify table_record_counts matches exact block & non-cellbase tx counts
    let trc_blocks: i64 =
        sqlx::query_scalar("SELECT count FROM table_record_counts WHERE table_name = 'blocks'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(trc_blocks, 31);

    // 5. Revert blocks 30..12 back to 11 => must match snap_at_11 100% identically
    //    (including target_block rewards on blocks 1..19 reverting cleanly to pending/0)!
    for expected_rev in (12..=30).rev() {
        let rev = syncer
            .revert_current_tip()
            .await
            .unwrap()
            .expect("tip exists");
        assert_eq!(rev.block_number, expected_rev);
    }
    let snap_reverted_to_11 = snapshot_db_state(&pool).await.unwrap();
    assert_eq!(
        snap_reverted_to_11, snap_at_11,
        "reverting VCR blocks 15..12 back to 11 must restore exact Block 11 state including target_block rewards!"
    );
}

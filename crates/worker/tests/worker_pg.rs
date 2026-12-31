use anyhow::Result;
use async_trait::async_trait;
use bigdecimal::BigDecimal;
use ckb_explorer_core::Config;
use ckb_explorer_worker::{
    bitcoin::{run_bitcoin_detect_step, run_bitcoin_vout_spent_checker, BitcoinClient},
    cota::{run_cota_step, CotaRpcClient, CotaStepOutcome},
    daily_snapshots::{
        generate_daily_statistic_for_day, run_daily_statistics_and_fork_repair,
        run_rgbpp_assets_statistics, run_udt_hourly_statistics,
    },
    dao_metrics::{refresh_average_deposit_time, refresh_unclaimed_compensation},
    fiber::{run_fiber_graph_detect, run_update_fiber_channels, FiberRpcClient},
    periodic_stats::{
        refresh_average_block_time_views, refresh_bitcoin_statistics, refresh_statistic_info_4h,
        refresh_statistic_info_hourly, refresh_udt_holder_allocations,
    },
    sliding_windows::{refresh_contracts_stats, refresh_token_collections_h24, refresh_udts_h24},
    ssri::{run_ssri_probe_step, SsriProbeClient, SsriUdtInfo},
    watermarks::{
        beijing_beginning_of_day, ensure_watermarks_table, get_watermark, set_watermark,
        try_with_task_lock,
    },
};
use serde_json::{json, Value};
use sqlx::{postgres::PgPoolOptions, Row};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};

// ---------------------------------------------------------------------------
// Mock External Clients (Bitcoin/Unisat, CoTA, Fiber, SSRI)
// ---------------------------------------------------------------------------

struct MockBitcoinClient {
    txid: String,
    spent_txid: String,
}

#[async_trait]
impl BitcoinClient for MockBitcoinClient {
    async fn batch_get_raw_transactions(&self, txids: &[String]) -> Result<HashMap<String, Value>> {
        let mut map = HashMap::new();
        for t in txids {
            if t == &self.txid {
                map.insert(
                    t.clone(),
                    json!({
                        "txid": self.txid,
                        "hash": self.txid,
                        "time": 1_700_000_000i64,
                        "blockhash": "0000000000000000000123456789abcdef0123456789abcdef0123456789abcd",
                        "vout": [
                            {
                                "n": 0,
                                "scriptPubKey": {
                                    "hex": "6a20deadbeef",
                                    "asm": "OP_RETURN deadbeef"
                                }
                            },
                            {
                                "n": 1,
                                "scriptPubKey": {
                                    "hex": "5120abcd",
                                    "asm": "1 abcd",
                                    "address": "bc1pexamplebtcaddress000000000000000000000000000000000000000000"
                                }
                            }
                        ]
                    }),
                );
            } else if t == &self.spent_txid {
                map.insert(
                    t.clone(),
                    json!({
                        "txid": self.spent_txid,
                        "hash": self.spent_txid,
                        "time": 1_700_000_500i64,
                        "blockhash": "0000000000000000000999999999999999999999999999999999999999999999",
                        "vout": []
                    }),
                );
            }
        }
        Ok(map)
    }

    async fn get_tx_outs_spent_status(&self, txid: &str) -> Result<Option<Vec<Value>>> {
        if txid == self.txid {
            Ok(Some(vec![json!({
                "vout": 1,
                "txidSpent": self.spent_txid
            })]))
        } else {
            Ok(None)
        }
    }
}

struct MockCotaClient {
    lagging: AtomicBool,
    info_mismatch: AtomicBool,
    tx_hash: String,
    to_addr: String,
}

#[async_trait]
impl CotaRpcClient for MockCotaClient {
    async fn call(&self, method: &str, _params: Value) -> Result<Value> {
        match method {
            // Regression check (P0 #12): Real CoTA Aggregator returns JSON integers for block numbers!
            "get_aggregator_info" => {
                if self.info_mismatch.load(Ordering::SeqCst) {
                    Ok(json!({
                        "indexer_block_number": 10,
                        "node_block_number": 10,
                        "syncer_block_number": 9
                    }))
                } else {
                    Ok(json!({
                        "indexer_block_number": 10,
                        "node_block_number": 10,
                        "syncer_block_number": 10
                    }))
                }
            }
            "get_transactions_by_block_number" => {
                if self.lagging.load(Ordering::SeqCst) {
                    Ok(json!({ "block_number": 0, "transactions": [] }))
                } else {
                    Ok(json!({
                        "block_number": 10,
                        "transactions": [{
                            "cota_id": "0x1122334455667788990011223344556677889900",
                            "token_index": "0x00000001",
                            "tx_hash": self.tx_hash,
                            "type": "mint",
                            "from": "",
                            "to": self.to_addr
                        }]
                    }))
                }
            }
            "get_define_info" => Ok(json!({
                "name": "CoTA Test Collection",
                "symbol": "COTAT",
                "description": "CoTA desc",
                "image": "https://example.com/cota.png"
            })),
            "get_issuer_info_by_cota_id" => Ok(json!({ "lock_hash": null })),
            "get_history_transactions" => Ok(json!({ "transactions": [] })),
            _ => Ok(Value::Null),
        }
    }
}

struct MockFiberClient {
    omit_second_node: AtomicBool,
    channel_outpoint: String,
}

#[async_trait]
impl FiberRpcClient for MockFiberClient {
    async fn call(&self, method: &str, _params: Value) -> Result<Value> {
        match method {
            "graph_nodes" => {
                let mut nodes = vec![json!({
                    "node_name": "node-alpha",
                    "node_id": "0x02aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "addresses": ["/ip4/1.2.3.4/tcp/8228/p2p/QmPeerAlpha"],
                    "timestamp": "0x18e00000000",
                    "chain_hash": "0x92b197aa1fba0f63633922c61c92375c9c074a93e85963554f5499fe1450d0e5",
                    "auto_accept_min_ckb_funding_amount": "0x2540be400",
                    "udt_cfg_infos": []
                })];
                if !self.omit_second_node.load(Ordering::SeqCst) {
                    // Use Fiber v0.11+ `pubkey` & `alias` field names to verify backward + v0.11 compatibility.
                    nodes.push(json!({
                        "alias": "node-beta",
                        "pubkey": "0x03bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                        "addresses": ["/ip4/5.6.7.8/tcp/8228/p2p/QmPeerBeta"],
                        "timestamp": "0x18e00000000",
                        "chain_hash": "0x92b197aa1fba0f63633922c61c92375c9c074a93e85963554f5499fe1450d0e5",
                        "auto_accept_min_ckb_funding_amount": "0x2540be400",
                        "udt_cfg_infos": []
                    }));
                }
                Ok(json!({ "nodes": nodes, "last_cursor": "0x" }))
            }
            "graph_channels" => Ok(json!({
                "channels": [{
                    "channel_outpoint": self.channel_outpoint,
                    "node1": "0x02aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "node2": "0x03bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                    "created_timestamp": "0x18e00000000",
                    "capacity": "0x174876e800",
                    "chain_hash": "0x92b197aa1fba0f63633922c61c92375c9c074a93e85963554f5499fe1450d0e5",
                    "update_info_of_node1": {
                        "timestamp": "0x18e00000100",
                        "enabled": true,
                        "outbound_liquidity": "0xba43b7400",
                        "tlc_expiry_delta": "0x5265c00",
                        "tlc_minimum_value": "0x0",
                        "fee_rate": "0x3e8"
                    },
                    "update_info_of_node2": {
                        "timestamp": "0x18e00000200",
                        "enabled": true,
                        "outbound_liquidity": "0xba43b7400",
                        "tlc_expiry_delta": "0x5265c00",
                        "tlc_minimum_value": "0x0",
                        "fee_rate": "0x7d0"
                    }
                }],
                "last_cursor": "0x"
            })),
            _ => Ok(Value::Null),
        }
    }
}

struct MockSsriClient;

#[async_trait]
impl SsriProbeClient for MockSsriClient {
    async fn fetch_methods(&self, _tx_hash: &str, _cell_index: i32) -> Result<Vec<String>> {
        Ok(vec![
            "2f87f08056af234d".to_string(),
            "c78a67cec2fcc54f".to_string(),
        ])
    }

    async fn fetch_udt_fields(
        &self,
        _tx_hash: &str,
        _cell_index: i32,
        _code_hash: &str,
        _hash_type: &str,
        _args: &str,
        _declared_methods: &[String],
    ) -> Result<SsriUdtInfo> {
        Ok(SsriUdtInfo {
            name: "SSRI Token".to_string(),
            symbol: "SSRI".to_string(),
            decimal: 8,
            icon: "https://example.com/ssri.png".to_string(),
        })
    }
}

fn encode_dao_hex(c_i: u64, ar_i: u64, s_i: u64, u_i: u64) -> String {
    let mut raw = [0u8; 32];
    raw[0..8].copy_from_slice(&c_i.to_le_bytes());
    raw[8..16].copy_from_slice(&ar_i.to_le_bytes());
    raw[16..24].copy_from_slice(&s_i.to_le_bytes());
    raw[24..32].copy_from_slice(&u_i.to_le_bytes());
    format!("0x{}", hex::encode(raw))
}

/// End-to-end PostgreSQL integration test exercising ALL 8 worker groups against the real Rails schema.
#[tokio::test]
async fn worker_all_8_groups_end_to_end_pg() {
    let Ok(db_url) = std::env::var("WORKER_TEST_DATABASE_URL") else {
        eprintln!("skipping PG worker test (set WORKER_TEST_DATABASE_URL to enable)");
        return;
    };

    let pool = PgPoolOptions::new()
        .max_connections(6)
        .connect(&db_url)
        .await
        .expect("connect to WORKER_TEST_DATABASE_URL");

    ensure_watermarks_table(&pool)
        .await
        .expect("ensure sync_watermarks");

    // 0. Verify non-blocking per-task PG advisory lock prevents concurrent overlap
    //    AND safely releases the lock on task panic/abort (Pass-2 P0 #3).
    let pool_clone = pool.clone();
    let outer = try_with_task_lock(&pool, "overlap_test", || async move {
        let inner = try_with_task_lock(&pool_clone, "overlap_test", || async move { Ok(42) })
            .await
            .expect("inner try_with_task_lock");
        assert_eq!(inner, None, "overlapping worker task must be skipped");
        Ok(1)
    })
    .await
    .expect("outer lock");
    assert_eq!(outer, Some(1));

    let pool_panic = pool.clone();
    let panic_handle = tokio::spawn(async move {
        let _ = try_with_task_lock(&pool_panic, "panic_lock_test", || async move {
            panic!("simulated worker panic while holding advisory lock");
            #[allow(unreachable_code)]
            Ok(())
        })
        .await;
    });
    let _ = panic_handle.await;
    let reacquired = try_with_task_lock(&pool, "panic_lock_test", || async move { Ok(99) })
        .await
        .expect("reacquire after panic");
    assert_eq!(
        reacquired,
        Some(99),
        "advisory lock must be released immediately after panic via Drop guard detach"
    );

    let cfg = Config {
        net_mode: "mainnet".into(),
        ..Default::default()
    };

    // Seed baseline blocks (yesterday Beijing day: block 0 and block 1) + addresses + scripts + cells
    let now_secs = chrono::Utc::now().timestamp();
    let yesterday_start = beijing_beginning_of_day(now_secs) - 86_400;
    let b0_ts_ms = (yesterday_start + 100) * 1000;
    let b1_ts_ms = (yesterday_start + 3600) * 1000;
    let dao_b0 = encode_dao_hex(1_000_000_000_000_000_000, 10_000_000_000_000_000, 100_000, 500_000);
    let dao_b1 = encode_dao_hex(1_000_000_000_000_000_000, 10_500_000_000_000_000, 200_000, 600_000);

    let b0_id: i64 = sqlx::query_scalar(
        "INSERT INTO blocks \
            (block_hash, number, parent_hash, timestamp, transactions_root, proposals_hash, \
             uncles_count, extra_hash, version, proposals_count, cell_consumed, reward, \
             total_transaction_fee, ckb_transactions_count, total_cell_capacity, dao, epoch, \
             start_number, length, difficulty, block_time, block_size, created_at, updated_at) \
         VALUES ($1, 0, $2, $3, $2, $2, 0, $2, 0, 0, 0, 0, 0, 1, 0, $4, 0, 0, 1000, 256, 0, 500, NOW(), NOW()) \
         RETURNING id",
    )
    .bind([0x01u8; 32].as_slice())
    .bind([0x00u8; 32].as_slice())
    .bind(b0_ts_ms)
    .bind(&dao_b0)
    .fetch_one(&pool)
    .await
    .unwrap();

    let b1_id: i64 = sqlx::query_scalar(
        "INSERT INTO blocks \
            (block_hash, number, parent_hash, timestamp, transactions_root, proposals_hash, \
             uncles_count, extra_hash, version, proposals_count, cell_consumed, reward, \
             total_transaction_fee, ckb_transactions_count, total_cell_capacity, dao, epoch, \
             start_number, length, difficulty, block_time, block_size, created_at, updated_at) \
         VALUES ($1, 1, $2, $3, $2, $2, 0, $2, 0, 0, 0, 0, 100000, 2, 0, $4, 0, 0, 1000, 256, 8000, 600, NOW(), NOW()) \
         RETURNING id",
    )
    .bind([0x02u8; 32].as_slice())
    .bind([0x01u8; 32].as_slice())
    .bind(b1_ts_ms)
    .bind(&dao_b1)
    .fetch_one(&pool)
    .await
    .unwrap();

    // Seed an RGB++ lock script + address
    let rgbpp_code_bytes = hex::decode(cfg.rgbpp_code_hash[0].trim_start_matches("0x")).unwrap();
    let btc_txid = "201f1e1d1c1b1a191817161514131211100f0e0d0c0b0a090807060504030201";
    let spent_txid = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    // out_index = 1 (LE u32) + reversed btc_txid bytes
    let mut rgbpp_args_raw = vec![0x01, 0x00, 0x00, 0x00];
    let mut txid_rev = hex::decode(btc_txid).unwrap();
    txid_rev.reverse();
    rgbpp_args_raw.extend_from_slice(&txid_rev);
    let rgbpp_args_hex = format!("0x{}", hex::encode(&rgbpp_args_raw));
    let lock_hash_hex = "0x1111111111111111111111111111111111111111111111111111111111111111";

    let rgbpp_ls_id: i64 = sqlx::query_scalar(
        "INSERT INTO lock_scripts (args, code_hash, hash_type, script_hash, created_at, updated_at) \
         VALUES ($1, $2, 'type', $3, NOW(), NOW()) RETURNING id",
    )
    .bind(&rgbpp_args_hex)
    .bind(&rgbpp_code_bytes)
    .bind(lock_hash_hex)
    .fetch_one(&pool)
    .await
    .unwrap();

    let addr_a_str = ckb_explorer_core::external::ckb2021_address(
        &[0x9bu8; 32],
        1,
        &[0x11u8; 20],
        true,
    );
    let addr_a_id: i64 = sqlx::query_scalar(
        "INSERT INTO addresses \
            (address_hash, lock_hash, lock_script_id, balance, dao_deposit, is_depositor, \
             block_timestamp, created_at, updated_at) \
         VALUES ($1, $2, $3, 500000000000, 100000000000, true, $4, NOW(), NOW()) RETURNING id",
    )
    .bind(addr_a_str.as_bytes())
    .bind(lock_hash_hex.as_bytes())
    .bind(rgbpp_ls_id)
    .bind(b1_ts_ms)
    .fetch_one(&pool)
    .await
    .unwrap();

    // Seed a committed tx in block 1 (recent timestamp for 24h windows too!)
    let recent_ts_ms = chrono::Utc::now().timestamp_millis() - 60_000;
    let tx1_hash = [0xaau8; 32];
    let tx1_hash_hex = format!("0x{}", hex::encode(tx1_hash));
    let tx1_id: i64 = sqlx::query_scalar(
        "INSERT INTO ckb_transactions \
            (tx_hash, block_id, block_number, block_timestamp, tx_status, version, is_cellbase, \
             transaction_fee, bytes, confirmation_time, tx_index, tags, created_at, updated_at) \
         VALUES ($1, $2, 1, $3, 2, 0, false, 100000, 500, 8, 1, '{}', NOW(), NOW()) RETURNING id",
    )
    .bind(tx1_hash.as_slice())
    .bind(b1_id)
    .bind(b1_ts_ms)
    .fetch_one(&pool)
    .await
    .unwrap();

    // Also seed a second recent tx in block 1 for 24h sliding window & fee rate stats
    let tx2_hash = [0xbbu8; 32];
    let tx2_id: i64 = sqlx::query_scalar(
        "INSERT INTO ckb_transactions \
            (tx_hash, block_id, block_number, block_timestamp, tx_status, version, is_cellbase, \
             transaction_fee, bytes, confirmation_time, tx_index, tags, created_at, updated_at) \
         VALUES ($1, $2, 1, $3, 2, 0, false, 200000, 400, 6, 2, '{}', NOW(), NOW()) RETURNING id",
    )
    .bind(tx2_hash.as_slice())
    .bind(b1_id)
    .bind(recent_ts_ms)
    .fetch_one(&pool)
    .await
    .unwrap();

    // Seed an SSRI-eligible type script + deployed contract + live cell
    let ssri_code_hex = "0x5555555555555555555555555555555555555555555555555555555555555555";
    let ssri_code_raw = [0x55u8; 32];
    let ssri_script_hash = "0x6666666666666666666666666666666666666666666666666666666666666666";
    let ssri_ts_id: i64 = sqlx::query_scalar(
        "INSERT INTO type_scripts (args, code_hash, hash_type, script_hash, created_at, updated_at) \
         VALUES ('0x01', $1, 'type', $2, NOW(), NOW()) RETURNING id",
    )
    .bind(ssri_code_raw.as_slice())
    .bind(ssri_script_hash)
    .fetch_one(&pool)
    .await
    .unwrap();

    // Cell 0 of tx1: RGB++ lock + SSRI type script (live, 1000 token amount in cell_data)
    let rgbpp_cell_id: i64 = sqlx::query_scalar(
        "INSERT INTO cell_outputs \
            (capacity, ckb_transaction_id, status, address_id, block_id, tx_hash, cell_index, \
             cell_type, block_timestamp, occupied_capacity, dao, lock_script_id, type_script_id, \
             type_hash, created_at, updated_at) \
         VALUES (20000000000, $1, 0, $2, $3, $4, 0, 0, $5, 10000000000, $6, $7, $8, $9, NOW(), NOW()) \
         RETURNING id",
    )
    .bind(tx1_id)
    .bind(BigDecimal::from(addr_a_id))
    .bind(BigDecimal::from(b1_id))
    .bind(tx1_hash.as_slice())
    .bind(BigDecimal::from(b1_ts_ms))
    .bind(&dao_b1)
    .bind(rgbpp_ls_id)
    .bind(ssri_ts_id)
    .bind(ssri_script_hash)
    .fetch_one(&pool)
    .await
    .unwrap();

    sqlx::query("INSERT INTO cell_data (cell_output_id, data) VALUES ($1, $2)")
        .bind(rgbpp_cell_id)
        .bind(1000u128.to_le_bytes().as_slice())
        .execute(&pool)
        .await
        .unwrap();

    // Seed a plain secp256k1 lock script for non-RGB++ cells (CoTA/Fiber/DAO)
    let normal_ls_id: i64 = sqlx::query_scalar(
        "INSERT INTO lock_scripts (args, code_hash, hash_type, script_hash, created_at, updated_at) \
         VALUES ('0x1111111111111111111111111111111111111111', $1, 'type', \
                 '0x2222222222222222222222222222222222222222222222222222222222222222', NOW(), NOW()) \
         RETURNING id",
    )
    .bind([0x9bu8; 32].as_slice())
    .fetch_one(&pool)
    .await
    .unwrap();

    // Cell 1 of tx1: CoTA cell (`cell_type = 10`) + funding cell for Fiber channel
    let cota_fiber_cell_id: i64 = sqlx::query_scalar(
        "INSERT INTO cell_outputs \
            (capacity, ckb_transaction_id, status, address_id, block_id, tx_hash, cell_index, \
             cell_type, block_timestamp, occupied_capacity, dao, lock_script_id, created_at, updated_at) \
         VALUES (100000000000, $1, 0, $2, $3, $4, 1, 10, $5, 10000000000, $6, $7, NOW(), NOW()) \
         RETURNING id",
    )
    .bind(tx1_id)
    .bind(BigDecimal::from(addr_a_id))
    .bind(BigDecimal::from(b1_id))
    .bind(tx1_hash.as_slice())
    .bind(BigDecimal::from(b1_ts_ms))
    .bind(&dao_b1)
    .bind(normal_ls_id)
    .fetch_one(&pool)
    .await
    .unwrap();

    // Seed canonical NervosDAO type script for live DAO cell lookup via `cell_outputs_live_type_script_id_idx`
    let dao_ts_code = hex::decode(cfg.dao_type_hash.trim_start_matches("0x")).unwrap();
    let dao_ts_id: i64 = sqlx::query_scalar(
        "INSERT INTO type_scripts (args, code_hash, hash_type, script_hash, created_at, updated_at) \
         VALUES ('0x', $1, 'type', $2, NOW(), NOW()) RETURNING id",
    )
    .bind(dao_ts_code.as_slice())
    .bind(&cfg.dao_type_hash)
    .fetch_one(&pool)
    .await
    .unwrap();

    // Cell 2 of tx1: Live NervosDAO deposit (`cell_type = 1`, deposited at block 0 DAO)
    let dao_dep_cell_id: i64 = sqlx::query_scalar(
        "INSERT INTO cell_outputs \
            (capacity, ckb_transaction_id, status, address_id, block_id, tx_hash, cell_index, \
             cell_type, block_timestamp, occupied_capacity, dao, lock_script_id, type_script_id, \
             type_hash, created_at, updated_at) \
         VALUES (100000000000, $1, 0, $2, $3, $4, 2, 1, $5, 10200000000, $6, $7, $8, $9, NOW(), NOW()) \
         RETURNING id",
    )
    .bind(tx1_id)
    .bind(BigDecimal::from(addr_a_id))
    .bind(BigDecimal::from(b0_id))
    .bind(tx1_hash.as_slice())
    .bind(BigDecimal::from(b0_ts_ms))
    .bind(&dao_b0)
    .bind(normal_ls_id)
    .bind(dao_ts_id)
    .bind(&cfg.dao_type_hash)
    .fetch_one(&pool)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO dao_contracts (id, total_deposit, claimed_compensation, depositors_count, created_at, updated_at) \
         VALUES (1, 100000000000, 0, 1, NOW(), NOW())",
    )
    .execute(&pool)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO dao_events \
            (block_id, ckb_transaction_id, address_id, contract_id, event_type, value, status, \
             block_timestamp, cell_index, cell_output_id, created_at, updated_at) \
         VALUES ($1, $2, $3, 1, 0, 100000000000, 1, $4, 2, $5, NOW(), NOW())",
    )
    .bind(b0_id)
    .bind(tx1_id)
    .bind(addr_a_id)
    .bind(BigDecimal::from(b0_ts_ms))
    .bind(dao_dep_cell_id)
    .execute(&pool)
    .await
    .unwrap();

    // Seed verified lock contract (for SSRI probe + ContractStatistic + holder allocations)
    let contract_id: i64 = sqlx::query_scalar(
        "INSERT INTO contracts \
            (deployed_cell_output_id, type_hash, is_lock_script, is_type_script, verified, name, \
             created_at, updated_at) \
         VALUES ($1, $2, false, true, true, 'MockSSRI', NOW(), NOW()) RETURNING id",
    )
    .bind(rgbpp_cell_id)
    .bind(ssri_code_hex.as_bytes())
    .fetch_one(&pool)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO cell_deps_out_points (tx_hash, cell_index, deployed_cell_output_id, contract_cell_id, created_at, updated_at) \
         VALUES ($1, 0, $2, $2, NOW(), NOW())",
    )
    .bind(tx1_hash_hex.as_bytes())
    .bind(rgbpp_cell_id)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO cell_dependencies (ckb_transaction_id, dep_type, contract_cell_id, block_number, tx_index) \
         VALUES ($1, 0, $2, 1, 2)",
    )
    .bind(tx2_id)
    .bind(rgbpp_cell_id)
    .execute(&pool)
    .await
    .unwrap();

    // === 1. Group A-1: Bitcoin / RGB++ detect + vout spent checker ===
    set_watermark(&pool, "bitcoin_transaction_detect", 0).await.unwrap();
    let btc_client = MockBitcoinClient {
        txid: btc_txid.to_string(),
        spent_txid: spent_txid.to_string(),
    };
    let btc_blocks = run_bitcoin_detect_step(&pool, &cfg, &btc_client, 10)
        .await
        .expect("bitcoin detect");
    assert_eq!(btc_blocks, 1);

    let btransfer_cnt: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM bitcoin_transfers")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(btransfer_cnt, 1);
    let bannot_cnt: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM bitcoin_annotations WHERE leap_direction = 2 AND transfer_step = 0",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(bannot_cnt, 1, "new RGB++ output without RGB++ input must be leapoutBTC + isomorphic");

    let spent_updated = run_bitcoin_vout_spent_checker(&pool, &cfg, &btc_client)
        .await
        .expect("bitcoin vout spent checker");
    assert_eq!(spent_updated, 1);
    let (vout_id, vout_status): (i64, i32) = sqlx::query_as(
        "SELECT id, status FROM bitcoin_vouts WHERE op_return = false LIMIT 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(vout_status, 2, "live CKB cell with spent BTC vout must transition to binding (2)");

    // Verify BITCOIN_VOUT_SPENT_MIN_ID skips historical vouts (e.g. retired Bitcoin Testnet3)
    // and wraps cursor back to `min_id` instead of `0`.
    let mut cfg_with_min_id = cfg.clone();
    cfg_with_min_id.bitcoin_vout_spent_min_id = vout_id;
    set_watermark(&pool, "bitcoin_vout_spent_cursor", 0)
        .await
        .unwrap();
    let skipped = run_bitcoin_vout_spent_checker(&pool, &cfg_with_min_id, &btc_client)
        .await
        .expect("vout spent checker with min_id");
    assert_eq!(skipped, 0, "vouts with id <= bitcoin_vout_spent_min_id must be skipped");
    assert_eq!(
        get_watermark(&pool, "bitcoin_vout_spent_cursor").await.unwrap(),
        Some(vout_id),
        "cursor must advance/wrap to bitcoin_vout_spent_min_id rather than 0"
    );
    // Restore cursor to 0 for subsequent default-config assertions in this test.
    set_watermark(&pool, "bitcoin_vout_spent_cursor", 0)
        .await
        .unwrap();

    // === 2. Group A-2: CoTA Aggregator block cursor (integer info mismatch + lagging backoff + "type":"mint") ===
    set_watermark(&pool, "cota_fetch", 0).await.unwrap();
    let cota_client = MockCotaClient {
        lagging: AtomicBool::new(true),
        info_mismatch: AtomicBool::new(true),
        tx_hash: tx1_hash_hex.clone(),
        to_addr: addr_a_str.clone(),
    };
    assert_eq!(
        run_cota_step(&pool, &cfg, &cota_client, 10).await.unwrap(),
        CotaStepOutcome::AggregatorLagging,
        "integer get_aggregator_info mismatch must return AggregatorLagging"
    );
    cota_client.info_mismatch.store(false, Ordering::SeqCst);
    assert_eq!(
        run_cota_step(&pool, &cfg, &cota_client, 10).await.unwrap(),
        CotaStepOutcome::AggregatorLagging
    );
    cota_client.lagging.store(false, Ordering::SeqCst);
    assert_eq!(
        run_cota_step(&pool, &cfg, &cota_client, 10).await.unwrap(),
        CotaStepOutcome::Processed(1)
    );
    let cota_items: i32 = sqlx::query_scalar(
        "SELECT items_count FROM token_collections WHERE standard = 'cota' LIMIT 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(cota_items, 1);
    let cota_action: i32 = sqlx::query_scalar(
        "SELECT action FROM token_transfers WHERE transaction_id = $1 LIMIT 1",
    )
    .bind(tx1_id as i32)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(cota_action, 1, "CoTA `type: \"mint\"` must map to action = 1 (mint)");

    // === 3. Group A-3: Fiber Graph Detect (with paranoia soft-delete) + UpdateFiberChannel ===
    // Seed a participating wallet address in `account_books` for tx1 to verify `fiber_account_books`
    // includes ALL `open_transaction.account_books` addresses (Pass-2 P0 #5).
    let wallet_addr_id: i64 = sqlx::query_scalar(
        "INSERT INTO addresses (address_hash, lock_hash, visible, created_at, updated_at) \
         VALUES ($1, $2, true, NOW(), NOW()) RETURNING id",
    )
    .bind(b"ckb1fiber_wallet_addr")
    .bind(b"0x8888888888888888888888888888888888888888888888888888888888888888")
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO account_books (address_id, ckb_transaction_id, income, block_number, tx_index) \
         VALUES ($1, $3, 100, 1, 1), ($2, $3, -100, 1, 1) \
         ON CONFLICT DO NOTHING",
    )
    .bind(addr_a_id)
    .bind(wallet_addr_id)
    .bind(tx1_id)
    .execute(&pool)
    .await
    .unwrap();

    // Outpoint = tx1_hash + cell_index 1 (LE u32: 01000000)
    let channel_outpoint = format!("{tx1_hash_hex}01000000");
    let fiber_client = MockFiberClient {
        omit_second_node: AtomicBool::new(false),
        channel_outpoint: channel_outpoint.clone(),
    };
    let (n_nodes, n_ch) = run_fiber_graph_detect(&pool, &fiber_client)
        .await
        .expect("fiber graph detect pass 1");
    assert_eq!((n_nodes, n_ch), (2, 1));

    // Regression check: empty RPC snapshot / unparseable fields must NOT wipe existing nodes or channels!
    struct EmptyFiberClient;
    #[async_trait]
    impl FiberRpcClient for EmptyFiberClient {
        async fn call(&self, method: &str, _params: Value) -> Result<Value> {
            match method {
                "graph_nodes" => Ok(json!({ "nodes": [], "last_cursor": "0x" })),
                "graph_channels" => Ok(json!({ "channels": [], "last_cursor": "0x" })),
                _ => Ok(Value::Null),
            }
        }
    }
    let (e_nodes, e_ch) = run_fiber_graph_detect(&pool, &EmptyFiberClient)
        .await
        .expect("empty fiber snapshot must not error");
    assert_eq!((e_nodes, e_ch), (0, 0));
    let active_nodes_after_empty: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM fiber_graph_nodes WHERE deleted_at IS NULL",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        active_nodes_after_empty, 2,
        "empty graph_nodes response must NOT soft-delete existing nodes"
    );
    // Regression check (Pass-2 P0 #5): open channel must populate fiber_account_books for ALL open tx account_books!
    let open_fab_cnt: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM fiber_account_books WHERE ckb_transaction_id = $1",
    )
    .bind(tx1_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        open_fab_cnt, 2,
        "fiber_graph_detect must insert fiber_account_books for all open_transaction.account_books addresses"
    );

    // Pass 2: omit second node -> soft-deleted (`deleted_at IS NOT NULL`)
    fiber_client.omit_second_node.store(true, Ordering::SeqCst);
    let (n_nodes2, _) = run_fiber_graph_detect(&pool, &fiber_client)
        .await
        .expect("fiber graph detect pass 2");
    assert_eq!(n_nodes2, 1);
    let soft_deleted: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM fiber_graph_nodes WHERE deleted_at IS NOT NULL",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(soft_deleted, 1);

    // Mark funding cell consumed -> UpdateFiberChannel sets closed_transaction_id & fiber_account_books
    sqlx::query("UPDATE cell_outputs SET status = 1, consumed_by_id = $2 WHERE id = $1 AND status = 0")
        .bind(cota_fiber_cell_id)
        .bind(BigDecimal::from(tx2_id))
        .execute(&pool)
        .await
        .unwrap();
    let closed = run_update_fiber_channels(&pool)
        .await
        .expect("update fiber channels");
    assert_eq!(closed, 1);

    // === 4. Group A-4: SSRI Contract Probe & Retroactive Backfill ===
    let probed = run_ssri_probe_step(&pool, &MockSsriClient, 10)
        .await
        .expect("ssri probe");
    assert_eq!(probed, 1);
    let ssri_udt_cnt: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM udts WHERE udt_type = 8")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(ssri_udt_cnt, 1);
    let reclass_ct: i32 = sqlx::query_scalar("SELECT cell_type FROM cell_outputs WHERE id = $1")
        .bind(rgbpp_cell_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(reclass_ct, 20, "live cell must be retroactively reclassified to ssri (20)");

    // === 5. Group B-5: 24h sliding windows + Contract stats ===
    // Also seed a verified lock contract (matching `normal_ls_id` code_hash `[0x9bu8; 32]`) to verify
    // single-pass `addresses` Hash Join `addresses_count` computation alongside `is_type` contracts,
    // including legacy addresses whose `lock_script_id` is NULL.
    let lock_code_hex = format!("0x{}", hex::encode([0x9bu8; 32]));
    let legacy_null_ls_hash = "0x9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b01";
    let empty_ls_hash = "0x9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b9b02";
    sqlx::query(
        "INSERT INTO lock_scripts (args, code_hash, hash_type, script_hash, created_at, updated_at) \
         VALUES ('0x9b01', $1, 'type', $2, NOW(), NOW()), \
                ('0x9b02', $1, 'type', $3, NOW(), NOW())",
    )
    .bind([0x9bu8; 32].as_slice())
    .bind(legacy_null_ls_hash)
    .bind(empty_ls_hash)
    .execute(&pool)
    .await
    .unwrap();
    // Seed:
    //  - 1 active address with `lock_script_id = normal_ls_id` and `balance > 0`
    //  - 1 legacy active address with `lock_script_id IS NULL` and `balance > 0` (must STILL be counted!)
    //  - 1 empty address (`balance = 0`, `live_cells_count = 0`, must NOT be counted)
    sqlx::query(
        "INSERT INTO addresses (address_hash, lock_hash, lock_script_id, balance, visible, created_at, updated_at) \
         VALUES ($1, $2, $3, 100000000000, true, NOW(), NOW()), \
                ($4, $5, NULL, 6100000000, true, NOW(), NOW()), \
                ($6, $7, $3, 0, true, NOW(), NOW())",
    )
    .bind(b"ckt1q_mock_secp_active".as_slice())
    .bind(b"0x2222222222222222222222222222222222222222222222222222222222222222".as_slice())
    .bind(normal_ls_id)
    .bind(b"ckt1q_mock_secp_legacy_null".as_slice())
    .bind(legacy_null_ls_hash.as_bytes())
    .bind(b"ckt1q_mock_secp_empty".as_slice())
    .bind(empty_ls_hash.as_bytes())
    .execute(&pool)
    .await
    .unwrap();
    let lock_contract_id: i64 = sqlx::query_scalar(
        "INSERT INTO contracts \
            (deployed_cell_output_id, type_hash, is_lock_script, is_type_script, verified, name, \
             created_at, updated_at) \
         VALUES ($1, $2, true, false, true, 'MockSecpLock', NOW(), NOW()) RETURNING id",
    )
    .bind(dao_dep_cell_id)
    .bind(lock_code_hex.as_bytes())
    .fetch_one(&pool)
    .await
    .unwrap();

    let _ = refresh_udts_h24(&pool).await.expect("refresh_udts_h24");
    let _ = refresh_token_collections_h24(&pool)
        .await
        .expect("refresh_token_collections_h24");
    let c_upd = refresh_contracts_stats(&pool)
        .await
        .expect("refresh_contracts_stats");
    assert_eq!(c_upd, 2);
    let c_h24: i32 = sqlx::query_scalar("SELECT h24_ckb_transactions_count FROM contracts WHERE id = $1")
        .bind(contract_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(c_h24, 1);
    let lock_addr_cnt: i32 = sqlx::query_scalar("SELECT addresses_count FROM contracts WHERE id = $1")
        .bind(lock_contract_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        lock_addr_cnt, 2,
        "single-pass lock contract addresses_count must count both active addresses (including legacy NULL lock_script_id) and exclude empty addresses"
    );
    sqlx::query("DELETE FROM addresses WHERE address_hash IN ($1, $2, $3)")
        .bind(b"ckt1q_mock_secp_active".as_slice())
        .bind(b"ckt1q_mock_secp_legacy_null".as_slice())
        .bind(b"ckt1q_mock_secp_empty".as_slice())
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM lock_scripts WHERE script_hash IN ($1, $2)")
        .bind(legacy_null_ls_hash)
        .bind(empty_ls_hash)
        .execute(&pool)
        .await
        .unwrap();

    // === 6. Group B-6: DAO Unclaimed Compensation + Average Deposit Time ===
    // Regression check (P0 #14 + Pass-5 P1 #12): seed a former depositor address with recent Phase-2
    // withdrawal event & stale non-zero unclaimed_compensation, and verify refresh_unclaimed_compensation
    // resets it to 0 WITHOUT full-scanning `addresses`!
    let stale_addr_id: i64 = sqlx::query_scalar(
        "INSERT INTO addresses (address_hash, lock_hash, is_depositor, unclaimed_compensation, visible, created_at, updated_at) \
         VALUES ($1, $2, false, 99999, true, NOW(), NOW()) RETURNING id",
    )
    .bind(b"ckb1stale_non_depositor_addr")
    .bind(b"0x9999999999999999999999999999999999999999999999999999999999999999")
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO dao_events \
            (block_id, ckb_transaction_id, address_id, value, event_type, status, \
             block_timestamp, cell_index, created_at, updated_at) \
         VALUES ($1, $2, $3, 1000, 3, 1, $4, 0, NOW(), NOW())",
    )
    .bind(b1_id)
    .bind(tx2_id)
    .bind(stale_addr_id)
    .bind(BigDecimal::from(recent_ts_ms))
    .execute(&pool)
    .await
    .unwrap();
    let (unclaimed, addrs_upd) = refresh_unclaimed_compensation(&pool, &cfg)
        .await
        .expect("refresh_unclaimed_compensation");
    assert_eq!(unclaimed, 4_490_000_000); // 5% of (1000 - 102) CKB
    assert_eq!(addrs_upd, 2, "must update both active depositor and stale non-depositor");
    let stale_reset: BigDecimal =
        sqlx::query_scalar("SELECT unclaimed_compensation FROM addresses WHERE id = $1")
            .bind(stale_addr_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(stale_reset, BigDecimal::from(0u8), "stale unclaimed_compensation must reset to 0");
    let avg_upd = refresh_average_deposit_time(&pool, &cfg)
        .await
        .expect("refresh_average_deposit_time");
    assert_eq!(avg_upd, 1);

    // === 7. Group B-7: DailyStatistic (+ forked_events repair), UdtHourlyStatistic, RgbppAssetsStatistic ===
    // Regression check (P0 #15): seed Bug Bounty address in CKB2021 full format (matching lock_hash!)
    // and verify locked_capacity picks up its balance!
    let bug_bounty_lock_hash =
        ckb_explorer_core::external::address_to_lock_hash("ckb1qyqy6mtud5sgctjwgg6gydd0ea05mr339lnslczzrc");
    sqlx::query(
        "INSERT INTO addresses (address_hash, lock_hash, balance, visible, created_at, updated_at) \
         VALUES ($1, $2, 123456789, true, NOW(), NOW())",
    )
    .bind(b"ckb1qzda0cr08m85hc8jlnfp3zer7xulejywt49kt2rr0vthywaa50xwsq_bug_bounty_full")
    .bind(bug_bounty_lock_hash.as_bytes())
    .execute(&pool)
    .await
    .unwrap();

    let gen = generate_daily_statistic_for_day(&pool, &cfg, yesterday_start)
        .await
        .expect("generate_daily_statistic_for_day");
    assert!(gen);

    // Regression checks (P0 #15 & #16): locked_capacity > 0 and JSONB distribution buckets are JSON numbers!
    let ds_row = sqlx::query(
        "SELECT locked_capacity, address_balance_distribution, block_time_distribution, \
                epoch_time_distribution, epoch_length_distribution \
         FROM daily_statistics WHERE created_at_unixtimestamp = $1",
    )
    .bind(yesterday_start as i32)
    .fetch_one(&pool)
    .await
    .unwrap();
    let locked_cap: BigDecimal = ds_row.try_get("locked_capacity").unwrap();
    assert_eq!(
        locked_cap,
        BigDecimal::from(123_456_789i64),
        "Bug Bounty balance must be resolved via canonical lock_hash"
    );
    let abd: Value = ds_row.try_get("address_balance_distribution").unwrap();
    assert!(
        abd[0][0].is_i64(),
        "address_balance_distribution bucket must be a JSON integer, got {:?}",
        abd[0][0]
    );
    let btd: Value = ds_row.try_get("block_time_distribution").unwrap();
    assert!(
        btd[0][0].is_f64(),
        "block_time_distribution bucket must be a JSON number, got {:?}",
        btd[0][0]
    );
    let etd: Value = ds_row.try_get("epoch_time_distribution").unwrap();
    assert!(
        etd[0][0].is_i64(),
        "epoch_time_distribution bucket must be a JSON integer, got {:?}",
        etd[0][0]
    );
    let eld: Value = ds_row.try_get("epoch_length_distribution").unwrap();
    assert!(
        eld[0][0].is_i64(),
        "epoch_length_distribution bucket must be a JSON integer, got {:?}",
        eld[0][0]
    );

    // Seed a pending cross-day forked_event: BEFORE a block from today exists, the sync-completeness
    // guard MUST defer daily_statistics repair and leave status = 0 so truncated chain state is never persisted!
    sqlx::query(
        "INSERT INTO forked_events (block_number, epoch_number, block_timestamp, status, created_at, updated_at) \
         VALUES (0, 0, $1, 0, NOW(), NOW())",
    )
    .bind(BigDecimal::from(b0_ts_ms))
    .execute(&pool)
    .await
    .unwrap();
    let _ = run_daily_statistics_and_fork_repair(&pool, &cfg)
        .await
        .expect("daily stats + fork repair (deferred while incomplete)");
    let pending_forks_before: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM forked_events WHERE status = 0")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        pending_forks_before, 1,
        "pending forked_events must stay status=0 until BlockSyncer catches up past latest_day_ts"
    );

    // Regression check (Pass-2 P0 #7): BEFORE a block from today exists, catch-up MUST refuse to persist partial-day snapshots!
    assert_eq!(
        run_udt_hourly_statistics(&pool).await.unwrap(),
        0,
        "must not persist udt_hourly_statistics until a block past day_end_ms is synced"
    );
    assert_eq!(
        run_rgbpp_assets_statistics(&pool).await.unwrap(),
        0,
        "must not persist rgbpp_assets_statistics until a block past day_end_ms is synced"
    );

    // Seed a block on today (Beijing TZ) so yesterday is provably complete!
    let today_block_ts_ms = (yesterday_start + 86_400 + 60) * 1000;
    let b2_id: i64 = sqlx::query_scalar(
        "INSERT INTO blocks \
            (block_hash, number, parent_hash, timestamp, epoch, start_number, length, dao, \
             ckb_transactions_count, created_at, updated_at) \
         VALUES ($1, 2, $2, $3, 0, 0, 10, $4, 1, NOW(), NOW()) RETURNING id",
    )
    .bind(&[0x22u8; 32][..])
    .bind(&[0x02u8; 32][..])
    .bind(today_block_ts_ms)
    .bind(&dao_b1)
    .fetch_one(&pool)
    .await
    .unwrap();

    // Now that yesterday is complete, forked_events repair MUST run and mark status = 1!
    let _ = run_daily_statistics_and_fork_repair(&pool, &cfg)
        .await
        .expect("daily stats + fork repair (after today block synced)");
    let pending_forks_after: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM forked_events WHERE status = 0")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        pending_forks_after, 0,
        "pending forked_events must be marked processed (1) once chain catches up"
    );

    let _ = run_udt_hourly_statistics(&pool)
        .await
        .expect("udt_hourly_statistics");
    let rgbpp_rows = run_rgbpp_assets_statistics(&pool)
        .await
        .expect("rgbpp_assets_statistics");
    assert_eq!(rgbpp_rows, 6);

    // === 8. Group B-8: UDT Holder Allocations, Bitcoin Statistics, MatViews, StatisticInfo ===
    let _ = refresh_udt_holder_allocations(&pool, &cfg)
        .await
        .expect("refresh_udt_holder_allocations");
    refresh_bitcoin_statistics(&pool)
        .await
        .expect("refresh_bitcoin_statistics");
    let bstat_cnt: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM bitcoin_statistics")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(bstat_cnt, 1);

    refresh_average_block_time_views(&pool)
        .await
        .expect("refresh_average_block_time_views");
    refresh_statistic_info_hourly(&pool, &cfg)
        .await
        .expect("refresh_statistic_info_hourly");
    refresh_statistic_info_4h(&pool)
        .await
        .expect("refresh_statistic_info_4h");

    let srow = sqlx::query(
        "SELECT address_balance_ranking, transaction_fee_rates, last_n_days_transaction_fee_rates \
         FROM statistic_infos LIMIT 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let ranking: Value = srow.try_get("address_balance_ranking").unwrap();
    assert_eq!(ranking.as_array().unwrap().len(), 2); // addr_a + bug_bounty
    let fees: Value = srow.try_get("transaction_fee_rates").unwrap();
    assert_eq!(fees.as_array().unwrap().len(), 2);

    // === 9. Regression check (P0 #13): newly created type_script for an ALREADY-probed SSRI contract is backfilled ===
    let ssri_code_raw = hex::decode(ssri_code_hex.trim_start_matches("0x")).unwrap();
    let new_ssri_ts_id: i64 = sqlx::query_scalar(
        "INSERT INTO type_scripts (args, code_hash, hash_type, script_hash, created_at, updated_at) \
         VALUES ('0xbeef', $1, 'type', '0x7777777777777777777777777777777777777777777777777777777777777777', NOW(), NOW()) \
         RETURNING id",
    )
    .bind(&ssri_code_raw)
    .fetch_one(&pool)
    .await
    .unwrap();
    let new_ssri_cell_id: i64 = sqlx::query_scalar(
        "INSERT INTO cell_outputs \
            (capacity, ckb_transaction_id, status, address_id, block_id, tx_hash, cell_index, \
             cell_type, block_timestamp, data_size, occupied_capacity, type_hash, type_script_id, \
             created_at, updated_at) \
         VALUES (10000000000, $1, 0, $2, $3, $4, 9, 0, $5, 16, 10000000000, \
                 '0x7777777777777777777777777777777777777777777777777777777777777777', $6, NOW(), NOW()) \
         RETURNING id",
    )
    .bind(tx2_id)
    .bind(BigDecimal::from(addr_a_id))
    .bind(BigDecimal::from(b1_id))
    .bind([0xbbu8; 32].as_slice())
    .bind(BigDecimal::from(b1_ts_ms))
    .bind(new_ssri_ts_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO cell_data (cell_output_id, data) VALUES ($1, $2)")
        .bind(new_ssri_cell_id)
        .bind(&500u128.to_le_bytes()[..])
        .execute(&pool)
        .await
        .unwrap();
    let _ = run_ssri_probe_step(&pool, &MockSsriClient, 10)
        .await
        .expect("ssri post-probe backfill");
    let ssri_udt_cnt2: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM udts WHERE udt_type = 8")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        ssri_udt_cnt2, 2,
        "new type_script using an already-probed SSRI contract must be backfilled into udts"
    );

    // === 10. Regression check (Pass-2 P0 #4): cross-block RGB++ spend creates bitcoin_vins,
    //     spending btc_account_books, bitcoin_annotations, and NEVER self-references creating BTC tx in consumed_by_id! ===
    let tx3_id: i64 = sqlx::query_scalar(
        "INSERT INTO ckb_transactions \
            (tx_hash, block_id, block_number, block_timestamp, tx_status, is_cellbase, tx_index, \
             created_at, updated_at) \
         VALUES ($1, $2, 2, $3, 2, false, 1, NOW(), NOW()) RETURNING id",
    )
    .bind(&[0x33u8; 32][..])
    .bind(b2_id)
    .bind(today_block_ts_ms)
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE cell_outputs SET status = 1, consumed_by_id = $2, consumed_block_timestamp = $3 \
         WHERE id = $1 AND status = 0",
    )
    .bind(rgbpp_cell_id)
    .bind(BigDecimal::from(tx3_id))
    .bind(BigDecimal::from(today_block_ts_ms))
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO cell_inputs \
            (ckb_transaction_id, block_id, previous_cell_output_id, from_cell_base, previous_index, \
             since, index, cell_type, created_at, updated_at) \
         VALUES ($1, $2, $3, false, 0, 0, 0, 0, NOW(), NOW())",
    )
    .bind(tx3_id)
    .bind(b2_id)
    .bind(rgbpp_cell_id)
    .execute(&pool)
    .await
    .unwrap();

    let btc_blocks2 = run_bitcoin_detect_step(&pool, &cfg, &btc_client, 10)
        .await
        .expect("bitcoin detect cross-block spend");
    assert_eq!(btc_blocks2, 1);

    let bvin_cnt: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM bitcoin_vins WHERE ckb_transaction_id = $1",
    )
    .bind(tx3_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(bvin_cnt, 1, "cross-block RGB++ spend must create bitcoin_vins");
    let spend_bab_cnt: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM btc_account_books WHERE ckb_transaction_id = $1",
    )
    .bind(tx3_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(spend_bab_cnt, 1, "cross-block RGB++ spend must create spending btc_account_books");
    // Without a distinct spending BTC tx in bitcoin_transfers, vout must NOT self-reference creating BTC tx!
    let (vout_status_mid, vout_consumed_mid): (i32, Option<i64>) = sqlx::query_as(
        "SELECT status, consumed_by_id FROM bitcoin_vouts WHERE cell_output_id = $1 AND op_return = false LIMIT 1",
    )
    .bind(rgbpp_cell_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(vout_status_mid, 2, "must remain binding (2) until distinct spending BTC tx is resolved");
    assert_eq!(vout_consumed_mid, None, "must NEVER corrupt consumed_by_id with creating BTC tx id");

    // Reset vout spent cursor and run spent checker -> resolves true spent_txid & transitions binding (2) -> normal (3)!
    set_watermark(&pool, "bitcoin_vout_spent_cursor", 0).await.unwrap();
    let spent_resolved = run_bitcoin_vout_spent_checker(&pool, &cfg, &btc_client)
        .await
        .expect("resolve spent vout after CKB cell dead");
    assert_eq!(spent_resolved, 1);
    let (vout_status_after, vout_creating_id, vout_consumed_after): (i32, i64, Option<i64>) = sqlx::query_as(
        "SELECT status, bitcoin_transaction_id, consumed_by_id FROM bitcoin_vouts WHERE cell_output_id = $1 AND op_return = false LIMIT 1",
    )
    .bind(rgbpp_cell_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(vout_status_after, 3, "vout_spent_checker must transition dead binding (2) -> normal (3)");
    assert!(
        vout_consumed_after.is_some() && vout_consumed_after != Some(vout_creating_id),
        "consumed_by_id must point to the distinct spending BTC transaction"
    );

    let spend_annot_cnt: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM bitcoin_annotations WHERE ckb_transaction_id = $1",
    )
    .bind(tx3_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(spend_annot_cnt, 1, "cross-block RGB++ spend must write bitcoin_annotations");

    // === 11. Regression check: optimized `run_udt_hourly_statistics` (type_script_id single-pass +
    //     unchanged-UDT carry-forward) and multi-day `run_rgbpp_assets_statistics` (`total - tail` exactness) ===
    let day1_start = yesterday_start - 86_400;
    let day1_ts_ms = (day1_start + 120) * 1000;
    let day1_block_id: i64 = sqlx::query_scalar(
        "INSERT INTO blocks \
            (block_hash, number, parent_hash, timestamp, epoch, start_number, length, dao, \
             ckb_transactions_count, created_at, updated_at) \
         VALUES ($1, 100, $2, $3, 0, 0, 10, $4, 1, NOW(), NOW()) RETURNING id",
    )
    .bind(&[0x41u8; 32][..])
    .bind(&[0x00u8; 32][..])
    .bind(day1_ts_ms)
    .bind(&dao_b0)
    .fetch_one(&pool)
    .await
    .unwrap();
    let day1_tx_id: i64 = sqlx::query_scalar(
        "INSERT INTO ckb_transactions \
            (tx_hash, block_id, block_number, block_timestamp, tx_status, is_cellbase, tx_index, \
             created_at, updated_at) \
         VALUES ($1, $2, 100, $3, 2, false, 1, NOW(), NOW()) RETURNING id",
    )
    .bind(&[0x42u8; 32][..])
    .bind(day1_block_id)
    .bind(day1_ts_ms)
    .fetch_one(&pool)
    .await
    .unwrap();
    let yday_tx_id: i64 = sqlx::query_scalar(
        "INSERT INTO ckb_transactions \
            (tx_hash, block_id, block_number, block_timestamp, tx_status, is_cellbase, tx_index, \
             created_at, updated_at) \
         VALUES ($1, $2, 1, $3, 2, false, 5, NOW(), NOW()) RETURNING id",
    )
    .bind(&[0x43u8; 32][..])
    .bind(b1_id)
    .bind(b1_ts_ms)
    .fetch_one(&pool)
    .await
    .unwrap();

    // Two published xUDTs with matching type_scripts
    let quiet_type_hash = "0x8888888888888888888888888888888888888888888888888888888888888888";
    let active_type_hash = "0x9999999999999999999999999999999999999999999999999999999999999999";
    let quiet_ts_id: i64 = sqlx::query_scalar(
        "INSERT INTO type_scripts (args, code_hash, hash_type, script_hash, created_at, updated_at) \
         VALUES ('0xaa', $1, 'type', $2, NOW(), NOW()) RETURNING id",
    )
    .bind([0x88u8; 32].as_slice())
    .bind(quiet_type_hash)
    .fetch_one(&pool)
    .await
    .unwrap();
    let active_ts_id: i64 = sqlx::query_scalar(
        "INSERT INTO type_scripts (args, code_hash, hash_type, script_hash, created_at, updated_at) \
         VALUES ('0xbb', $1, 'type', $2, NOW(), NOW()) RETURNING id",
    )
    .bind([0x99u8; 32].as_slice())
    .bind(active_type_hash)
    .fetch_one(&pool)
    .await
    .unwrap();

    let quiet_udt_id: i64 = sqlx::query_scalar(
        "INSERT INTO udts (code_hash, hash_type, args, type_hash, udt_type, published, block_timestamp, created_at, updated_at) \
         VALUES ($1, 'type', '0xaa', $2, 5, true, $3, NOW(), NOW()) RETURNING id",
    )
    .bind([0x88u8; 32].as_slice())
    .bind(quiet_type_hash)
    .bind(day1_ts_ms)
    .fetch_one(&pool)
    .await
    .unwrap();
    let active_udt_id: i64 = sqlx::query_scalar(
        "INSERT INTO udts (code_hash, hash_type, args, type_hash, udt_type, published, block_timestamp, created_at, updated_at) \
         VALUES ($1, 'type', '0xbb', $2, 5, true, $3, NOW(), NOW()) RETURNING id",
    )
    .bind([0x99u8; 32].as_slice())
    .bind(active_type_hash)
    .bind(day1_ts_ms)
    .fetch_one(&pool)
    .await
    .unwrap();

    // Seed UDT cells: quiet has 1500 (1000 dead + 500 live); active has 2000 (day1) + 3000 (yesterday) = 5000
    for (tx_id, blk_id, blk_ts, idx, status, ts_id, thash, udt_amt) in [
        (day1_tx_id, day1_block_id, day1_ts_ms, 0, 1, quiet_ts_id, quiet_type_hash, 1000i64),
        (day1_tx_id, day1_block_id, day1_ts_ms, 1, 0, quiet_ts_id, quiet_type_hash, 500i64),
        (day1_tx_id, day1_block_id, day1_ts_ms, 2, 0, active_ts_id, active_type_hash, 2000i64),
        (yday_tx_id, b1_id, b1_ts_ms, 0, 0, active_ts_id, active_type_hash, 3000i64),
    ] {
        sqlx::query(
            "INSERT INTO cell_outputs \
                (capacity, ckb_transaction_id, status, address_id, block_id, tx_hash, cell_index, \
                 cell_type, block_timestamp, occupied_capacity, lock_script_id, type_script_id, \
                 type_hash, udt_amount, created_at, updated_at) \
             VALUES (10000000000, $1, $2, $3, $4, $5, $6, 15, $7, 10000000000, $8, $9, $10, $11, NOW(), NOW())",
        )
        .bind(tx_id)
        .bind(status)
        .bind(BigDecimal::from(addr_a_id))
        .bind(BigDecimal::from(blk_id))
        .bind([0x44u8; 32].as_slice())
        .bind(idx)
        .bind(BigDecimal::from(blk_ts))
        .bind(normal_ls_id)
        .bind(ts_id)
        .bind(thash)
        .bind(BigDecimal::from(udt_amt))
        .execute(&pool)
        .await
        .unwrap();
    }

    // udt_transactions: quiet has 1 tx on day1; active has 1 on day1, 1 on yesterday, 1 on today (tx3_id)
    for (uid, tid) in [
        (quiet_udt_id, day1_tx_id),
        (active_udt_id, day1_tx_id),
        (active_udt_id, yday_tx_id),
        (active_udt_id, tx3_id),
    ] {
        sqlx::query("INSERT INTO udt_transactions (udt_id, ckb_transaction_id) VALUES ($1, $2) ON CONFLICT DO NOTHING")
            .bind(uid)
            .bind(tid)
            .execute(&pool)
            .await
            .unwrap();
    }
    sqlx::query(
        "INSERT INTO udt_holder_allocations (udt_id, contract_id, ckb_holder_count, btc_holder_count, created_at, updated_at) \
         VALUES ($1, $2, 2, 1, NOW(), NOW())",
    )
    .bind(quiet_udt_id)
    .bind(contract_id)
    .execute(&pool)
    .await
    .unwrap();

    // Pre-seed day1 snapshot for quiet_udt with sentinel carry-forward amount (1500) and force a
    // carry-forward check (quiet_udt had no tx after day1_start - 86_400? Wait: day1_tx_id is at day1_ts_ms >= day1_start*1000,
    // so place quiet's tx earlier at day1_start - 10s so active_set excludes quiet_udt and proves carry-forward works!).
    sqlx::query("UPDATE ckb_transactions SET block_timestamp = $2 WHERE id = $1")
        .bind(day1_tx_id)
        .bind((day1_start - 10) * 1000)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM udt_hourly_statistics").execute(&pool).await.unwrap();
    sqlx::query(
        "INSERT INTO udt_hourly_statistics \
            (udt_id, ckb_transactions_count, amount, holders_count, created_at_unixtimestamp, created_at, updated_at) \
         VALUES ($1, 1, 1500, 3, $2, NOW(), NOW())",
    )
    .bind(quiet_udt_id)
    .bind(day1_start as i32)
    .execute(&pool)
    .await
    .unwrap();
    set_watermark(&pool, "udt_hourly_statistics", day1_start).await.unwrap();

    let udt_hourly_written = run_udt_hourly_statistics(&pool)
        .await
        .expect("run_udt_hourly_statistics with carry-forward");
    assert_eq!(udt_hourly_written, 2, "must write rows for both published xUDTs for yesterday");

    let (q_tx, q_amt, q_holders): (i32, BigDecimal, i32) = sqlx::query_as(
        "SELECT ckb_transactions_count, amount, holders_count FROM udt_hourly_statistics \
         WHERE udt_id = $1 AND created_at_unixtimestamp = $2",
    )
    .bind(quiet_udt_id)
    .bind(yesterday_start as i32)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((q_tx, q_amt, q_holders), (1, BigDecimal::from(1500i64), 3));

    let (a_tx, a_amt): (i32, BigDecimal) = sqlx::query_as(
        "SELECT ckb_transactions_count, amount FROM udt_hourly_statistics \
         WHERE udt_id = $1 AND created_at_unixtimestamp = $2",
    )
    .bind(active_udt_id)
    .bind(yesterday_start as i32)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(a_tx, 3);
    assert_eq!(a_amt, BigDecimal::from(5000i64), "active UDT amount must sum live + dead cells via type_script_id");

    // Multi-day `run_rgbpp_assets_statistics` backfill check across [day1_start, yesterday_start]:
    // `day1_tx_id` is before day1 end (count=1 on day1), `yday_tx_id` is on yesterday (count=2 on yesterday),
    // `tx3_id` is on today (excluded from both day1 and yesterday by `total - tail`!).
    sqlx::query("DELETE FROM rgbpp_assets_statistics").execute(&pool).await.unwrap();
    set_watermark(&pool, "rgbpp_assets_statistics", day1_start - 86_400)
        .await
        .unwrap();
    let rgbpp_backfill_rows = run_rgbpp_assets_statistics(&pool)
        .await
        .expect("run_rgbpp_assets_statistics multi-day backfill");
    assert_eq!(rgbpp_backfill_rows, 12, "2 missing days x 6 metrics = 12 rows");

    let ckb_tx_day1: BigDecimal = sqlx::query_scalar(
        "SELECT value FROM rgbpp_assets_statistics \
         WHERE indicator = 3 AND network = 1 AND created_at_unixtimestamp = $1",
    )
    .bind(day1_start as i32)
    .fetch_one(&pool)
    .await
    .unwrap();
    let ckb_tx_yday: BigDecimal = sqlx::query_scalar(
        "SELECT value FROM rgbpp_assets_statistics \
         WHERE indicator = 3 AND network = 1 AND created_at_unixtimestamp = $1",
    )
    .bind(yesterday_start as i32)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(ckb_tx_day1, BigDecimal::from(1i64), "day1 must count only day1_tx_id (excluding yesterday & today)");
    assert_eq!(ckb_tx_yday, BigDecimal::from(2i64), "yesterday must count day1_tx_id + yday_tx_id (excluding today tx3_id)");

    // === 12. Regression check: `refresh_statistic_info_hourly` bounds `transaction_fee_rates` scan ===
    // Advance tip block by 30 days with NO new confirmation_time > 0 txs (simulating poolsyncer disabled):
    // 1) Existing cached `transaction_fee_rates` must be preserved without scanning across the 30-day gap.
    // 2) Even if cache is cleared, 7-day lookback must NOT scan back 30 days into historical rows.
    let future_ts_ms = today_block_ts_ms + 30 * 86_400 * 1000;
    sqlx::query(
        "INSERT INTO blocks \
            (block_hash, number, parent_hash, timestamp, epoch, start_number, length, dao, \
             ckb_transactions_count, created_at, updated_at) \
         VALUES ($1, 200, $2, $3, 0, 0, 10, $4, 0, NOW(), NOW())",
    )
    .bind(&[0x55u8; 32][..])
    .bind(&[0x22u8; 32][..])
    .bind(future_ts_ms)
    .bind(&dao_b1)
    .execute(&pool)
    .await
    .unwrap();

    refresh_statistic_info_hourly(&pool, &cfg)
        .await
        .expect("refresh_statistic_info_hourly preserves cached fee rates when poolsyncer idle");
    let preserved_fees: Value =
        sqlx::query_scalar("SELECT transaction_fee_rates FROM statistic_infos LIMIT 1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        preserved_fees.as_array().unwrap().len(),
        2,
        "cached transaction_fee_rates must be preserved when no recent confirmation_time > 0 exists"
    );

    sqlx::query("UPDATE statistic_infos SET transaction_fee_rates = '[]'::jsonb")
        .execute(&pool)
        .await
        .unwrap();
    refresh_statistic_info_hourly(&pool, &cfg)
        .await
        .expect("refresh_statistic_info_hourly bounded lookback when empty");
    let bounded_fees: Value =
        sqlx::query_scalar("SELECT transaction_fee_rates FROM statistic_infos LIMIT 1")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        bounded_fees.as_array().unwrap().len(),
        0,
        "7-day bounded scan must not reach 30-day-old transactions"
    );
}

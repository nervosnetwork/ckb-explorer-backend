use crate::block_syncer::contracts::apply_contracts;
use crate::block_syncer::dao::{apply_dao, compute_withdrawing_cell_interest, ensure_dao_contract};
use crate::block_syncer::delta::{
    apply_address_deltas, apply_table_record_counts, AddressDelta, BlockSyncOutcome,
    ConsumedCellInfo, CreatedCellInfo, Direction, CELL_STATUS_DEAD, CELL_STATUS_LIVE,
    CELL_STATUS_PENDING, CELL_STATUS_REJECTED, MINING_STATUS_MINED, RECEIVED_TX_FEE_CALCULATED,
    RECEIVED_TX_FEE_PENDING, REWARD_STATUS_ISSUED, REWARD_STATUS_PENDING, TX_STATUS_COMMITTED,
    TX_STATUS_PENDING, TX_STATUS_PROPOSED, TX_STATUS_REJECTED,
};
use crate::block_syncer::stats::maybe_upsert_epoch_statistic;
use crate::block_syncer::tokens::apply_tokens;
use crate::block_syncer::udt::{
    ensure_udts_for_block, preprocess_omiga_infos, process_nrc_factory_outputs,
    sync_udt_accounts_and_totals,
};
use crate::cell_classifier::{cal_cell_min_capacity, parse_udt_amount, CellClassifier, CellType};
use crate::ckb_rpc::CkbSyncRpc;
use crate::codecs::{
    base_reward, block_serialized_size_without_uncle_proposals, compact_to_difficulty,
    decode_hex_bytea, encode_ckb_array_hash, encode_ckb_proposals, parse_cellbase_witness,
    parse_ckb_node_version, parse_epoch_u64,
};
use crate::tx_parser::{hash_type_byte, parse_script, ParsedScript, SYSTEM_TX_HASH};
use anyhow::{anyhow, Context, Result};
use bigdecimal::BigDecimal;
use ckb_explorer_core::external::ckb2021_address;
use ckb_explorer_core::Config;
use ckb_jsonrpc_types::{BlockEconomicState, BlockView, DepType, EpochView};
use ckb_types::{packed, prelude::*};
use sqlx::{PgConnection, Postgres, Row, Transaction};
use std::collections::{HashMap, HashSet};
use std::str::FromStr;

/// Pre-fetched RPC data for a block so DB transaction hold time stays minimal.
pub struct PrefetchedBlockData {
    pub block: BlockView,
    pub epoch_view: Option<EpochView>,
    pub median_timestamp: i64,
    pub cycles: Option<Vec<u64>>,
    pub target_economic_state: Option<(i64, BlockEconomicState)>,
}

/// Fetch a block and its required auxiliary RPC metadata (median time, cycles, epoch, target economic state).
/// Propagates all RPC transport/protocol errors so transient hiccups trigger a clean retry instead of
/// committing corrupted zero/NULL fields.
pub async fn prefetch_block_data<R: CkbSyncRpc>(
    rpc: &R,
    conn: &mut PgConnection,
    cfg: &Config,
    block: BlockView,
) -> Result<PrefetchedBlockData> {
    let block_num = u64::from(block.header.inner.number);
    let block_hash_hex = format!("0x{}", hex::encode(block.header.hash.as_bytes()));
    let epoch_raw = u64::from(block.header.inner.epoch);
    let (epoch_num, _epoch_idx, epoch_len) = parse_epoch_u64(epoch_raw);

    // Target block for reward issuance is `number - (proposal_window + 1)` (i.e., `number - 11`).
    let target_block_num = (block_num as i64) - (cfg.proposal_window as i64) - 1;
    let target_hash_hex: Option<String> = if target_block_num >= 1 {
        let target_hash_bytes: Option<Vec<u8>> =
            sqlx::query_scalar("SELECT block_hash FROM blocks WHERE number = $1 LIMIT 1")
                .bind(target_block_num)
                .fetch_optional(&mut *conn)
                .await?;
        target_hash_bytes.map(|b| format!("0x{}", hex::encode(&b)))
    } else {
        None
    };

    let need_epoch_strict = epoch_raw == 0 || epoch_len == 0;
    let need_epoch = need_epoch_strict || block_num >= 12;
    let need_cycles = block_num > 0 && block.transactions.len() > 1;

    let epoch_fut = async {
        if need_epoch {
            rpc.get_epoch_by_number(epoch_num)
                .await
                .with_context(|| format!("get_epoch_by_number({epoch_num}) failed"))
        } else {
            Ok(None)
        }
    };
    let median_fut = async {
        rpc.get_block_median_time(&block_hash_hex)
            .await
            .with_context(|| format!("get_block_median_time({block_hash_hex}) failed"))
    };
    let cycles_fut = async {
        if need_cycles {
            rpc.get_block_cycles(&block_hash_hex)
                .await
                .with_context(|| format!("get_block_cycles({block_hash_hex}) failed"))
        } else {
            Ok(None)
        }
    };
    let econ_fut = async {
        if let Some(th_hex) = target_hash_hex.as_deref() {
            let es = rpc
                .get_block_economic_state(th_hex)
                .await
                .with_context(|| format!("get_block_economic_state({th_hex}) failed"))?;
            Ok(es.map(|e| (target_block_num, e)))
        } else {
            Ok(None)
        }
    };

    let (epoch_view, median_ts_opt, cycles, target_economic_state) =
        tokio::try_join!(epoch_fut, median_fut, cycles_fut, econ_fut)?;

    if need_epoch_strict && epoch_view.is_none() {
        anyhow::bail!(
            "get_epoch_by_number({epoch_num}) returned null for block {block_num} ({block_hash_hex})"
        );
    }
    let median_timestamp = median_ts_opt.ok_or_else(|| {
        anyhow::anyhow!(
            "get_block_median_time({block_hash_hex}) returned null for block {block_num}"
        )
    })? as i64;
    if need_cycles {
        let expected = block.transactions.len() - 1;
        // Note: `get_block_cycles` returns `Err` when `get_block` returns `null` (missing/forked
        // block -> retry) and `Ok(None)` when CKB returns `{"block": ..., "cycles": null}` for
        // historical blocks below `assume_valid_target` (matching legacy Ruby leaving `cycles = NULL`).
        if let Some(c) = cycles.as_ref() {
            if c.len() != expected {
                anyhow::bail!(
                    "get_block_cycles({block_hash_hex}) returned {} entries, expected {expected}",
                    c.len()
                );
            }
        }
    }
    if target_hash_hex.is_some() && target_economic_state.is_none() {
        anyhow::bail!(
            "get_block_economic_state returned null for target block {target_block_num}"
        );
    }

    Ok(PrefetchedBlockData {
        block,
        epoch_view,
        median_timestamp,
        cycles,
        target_economic_state,
    })
}

/// Apply a single block atomically inside one PostgreSQL transaction on an already-locked connection.
pub async fn apply_block(
    conn: &mut PgConnection,
    cfg: &Config,
    classifier: &CellClassifier,
    prefetched: &PrefetchedBlockData,
) -> Result<BlockSyncOutcome> {
    let block = &prefetched.block;
    let header = &block.header;
    let block_num = u64::from(header.inner.number) as i64;
    let block_hash_bytes = header.hash.as_bytes().to_vec();
    let block_hash_hex = format!("0x{}", hex::encode(&block_hash_bytes));
    let parent_hash_bytes = header.inner.parent_hash.as_bytes().to_vec();
    let timestamp = u64::from(header.inner.timestamp) as i64;
    let dao_packed: packed::Byte32 = header.inner.dao.clone().into();
    let dao_hex = format!("0x{}", hex::encode(dao_packed.as_slice()));
    let version = u32::from(header.inner.version) as i32;
    let compact_target = u32::from(header.inner.compact_target);
    let difficulty = compact_to_difficulty(compact_target);
    let nonce_bd = BigDecimal::from(u128::from(header.inner.nonce));
    let tx_root_bytes = header.inner.transactions_root.as_bytes().to_vec();
    let prop_hash_bytes = header.inner.proposals_hash.as_bytes().to_vec();
    let extra_hash_bytes = header.inner.extra_hash.as_bytes().to_vec();

    let epoch_raw = u64::from(header.inner.epoch);
    let (epoch_num, epoch_start, epoch_len) = if let Some(ev) = &prefetched.epoch_view {
        (
            u64::from(ev.number),
            u64::from(ev.start_number),
            u64::from(ev.length),
        )
    } else {
        let (n, idx, len) = parse_epoch_u64(epoch_raw);
        (n, (block_num as u64).saturating_sub(idx), len)
    };

    let uncle_hash_slices: Vec<&[u8]> = block
        .uncles
        .iter()
        .map(|u| u.header.hash.as_bytes())
        .collect();
    let uncle_block_hashes_encoded = encode_ckb_array_hash(&uncle_hash_slices);

    let proposal_packed: Vec<packed::ProposalShortId> =
        block.proposals.iter().cloned().map(Into::into).collect();
    let proposal_slices: Vec<&[u8]> = proposal_packed.iter().map(|p| p.as_slice()).collect();
    let proposals_encoded = encode_ckb_proposals(&proposal_slices);

    let block_size = block_serialized_size_without_uncle_proposals(block);

    // Cellbase witness parsing: miner_hash, miner_lock_hash, miner_message, ckb_node_version
    let cellbase_witness_bytes: Option<&[u8]> = block
        .transactions
        .first()
        .and_then(|tx| tx.inner.witnesses.first())
        .map(|w| w.as_bytes());
    let cellbase_witness =
        cellbase_witness_bytes.and_then(|b| parse_cellbase_witness(b, classifier.is_mainnet()));
    let ckb_node_version = cellbase_witness_bytes.and_then(parse_ckb_node_version);

    let mut cell_consumed: i64 = 0;
    let mut total_cell_capacity: i128 = 0;
    for (tx_idx, tx) in block.transactions.iter().enumerate() {
        if tx.inner.outputs.len() != tx.inner.outputs_data.len() {
            return Err(anyhow!(
                "block {block_num} tx {tx_idx}: outputs.len() ({}) != outputs_data.len() ({})",
                tx.inner.outputs.len(),
                tx.inner.outputs_data.len()
            ));
        }
        for (out, data) in tx.inner.outputs.iter().zip(tx.inner.outputs_data.iter()) {
            cell_consumed = cell_consumed.saturating_add(cal_cell_min_capacity(
                out.lock.args.as_bytes().len(),
                out.type_.as_ref().map(|t| t.args.as_bytes().len()),
                data.as_bytes().len(),
            ));
            total_cell_capacity += u64::from(out.capacity) as i128;
        }
    }

    let init_base_reward = base_reward(block_num as u64, epoch_num, epoch_start, epoch_len);
    let init_reward_status = if block_num == 0 {
        REWARD_STATUS_ISSUED
    } else {
        REWARD_STATUS_PENDING
    };

    let mut db_tx = sqlx::Connection::begin(&mut *conn)
        .await
        .context("failed to begin PG transaction for apply_block")?;

    // Compute block_time: 0 for block 0 and block 1 (matching Ruby NewNodeDataProcessor#block_time).
    let block_time: i64 = if block_num <= 1 {
        0
    } else {
        let prev_ts: Option<i64> =
            sqlx::query_scalar("SELECT timestamp FROM blocks WHERE number = $1 LIMIT 1")
                .bind(block_num - 1)
                .fetch_optional(&mut *db_tx)
                .await?;
        prev_ts.map(|pt| timestamp - pt).unwrap_or(0)
    };

    // 1. Insert `blocks` row (`extension` is a jsonb column storing `"0x..."` hex string or NULL).
    let extension_json: Option<serde_json::Value> = block
        .extension
        .as_ref()
        .map(|e| serde_json::Value::String(format!("0x{}", hex::encode(e.as_bytes()))));
    let block_id: i64 = sqlx::query_scalar(
        "INSERT INTO blocks \
            (block_hash, number, parent_hash, timestamp, transactions_root, proposals_hash, \
             uncles_count, extra_hash, uncle_block_hashes, version, proposals, proposals_count, \
             cell_consumed, miner_hash, miner_lock_hash, miner_message, reward, primary_reward, \
             secondary_reward, total_transaction_fee, ckb_transactions_count, total_cell_capacity, \
             dao, epoch, start_number, length, compact_target, difficulty, nonce, block_time, \
             block_size, median_timestamp, reward_status, received_tx_fee, received_tx_fee_status, \
             target_block_reward_status, live_cell_changes, ckb_node_version, extension, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, \
                 0, 0, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, 0, $32, \
                 $33, 0, $34, $35, NOW(), NOW()) \
         RETURNING id",
    )
    .bind(&block_hash_bytes)
    .bind(block_num)
    .bind(&parent_hash_bytes)
    .bind(timestamp)
    .bind(&tx_root_bytes)
    .bind(&prop_hash_bytes)
    .bind(block.uncles.len() as i32)
    .bind(&extra_hash_bytes)
    .bind(&uncle_block_hashes_encoded)
    .bind(version)
    .bind(&proposals_encoded)
    .bind(block.proposals.len() as i32)
    .bind(cell_consumed)
    .bind(
        cellbase_witness
            .as_ref()
            .map(|w| w.miner_address.as_bytes()),
    )
    .bind(
        cellbase_witness
            .as_ref()
            .map(|w| w.miner_lock_hash.as_bytes()),
    )
    .bind(cellbase_witness.as_ref().map(|w| w.miner_message.as_str()))
    .bind(BigDecimal::from(init_base_reward))
    .bind(BigDecimal::from(init_base_reward))
    .bind(block.transactions.len() as i64)
    .bind(BigDecimal::from(total_cell_capacity))
    .bind(&dao_hex)
    .bind(epoch_num as i64)
    .bind(BigDecimal::from(epoch_start))
    .bind(BigDecimal::from(epoch_len))
    .bind(BigDecimal::from(compact_target))
    .bind(&difficulty)
    .bind(&nonce_bd)
    .bind(block_time)
    .bind(block_size)
    .bind(prefetched.median_timestamp)
    .bind(init_reward_status)
    .bind(RECEIVED_TX_FEE_PENDING)
    .bind(REWARD_STATUS_PENDING)
    .bind(ckb_node_version.as_deref())
    .bind(&extension_json)
    .fetch_one(&mut *db_tx)
    .await
    .with_context(|| format!("failed to insert block {block_num}"))?;

    if block_num == 0 {
        let _ = ensure_dao_contract(&mut db_tx).await?;
    }

    // 2. Insert `uncle_blocks`.
    for uncle in &block.uncles {
        let uh = &uncle.header;
        let u_compact = u32::from(uh.inner.compact_target);
        let u_diff = compact_to_difficulty(u_compact);
        let (u_epoch, _, _) = parse_epoch_u64(u64::from(uh.inner.epoch));
        let u_prop_packed: Vec<packed::ProposalShortId> =
            uncle.proposals.iter().cloned().map(Into::into).collect();
        let u_prop_slices: Vec<&[u8]> = u_prop_packed.iter().map(|p| p.as_slice()).collect();
        let u_props_enc = encode_ckb_proposals(&u_prop_slices);
        let u_dao_packed: packed::Byte32 = uh.inner.dao.clone().into();

        sqlx::query(
            "INSERT INTO uncle_blocks \
                (block_hash, number, parent_hash, timestamp, transactions_root, proposals_hash, \
                 extra_hash, version, proposals, proposals_count, block_id, epoch, dao, nonce, \
                 compact_target, difficulty, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, NOW(), NOW()) \
             ON CONFLICT (block_hash, block_id) DO NOTHING",
        )
        .bind(uh.hash.as_bytes())
        .bind(u64::from(uh.inner.number) as i64)
        .bind(uh.inner.parent_hash.as_bytes())
        .bind(u64::from(uh.inner.timestamp) as i64)
        .bind(uh.inner.transactions_root.as_bytes())
        .bind(uh.inner.proposals_hash.as_bytes())
        .bind(uh.inner.extra_hash.as_bytes())
        .bind(u32::from(uh.inner.version) as i32)
        .bind(&u_props_enc)
        .bind(uncle.proposals.len() as i32)
        .bind(block_id)
        .bind(u_epoch as i64)
        .bind(format!("0x{}", hex::encode(u_dao_packed.as_slice())))
        .bind(BigDecimal::from(u128::from(uh.inner.nonce)))
        .bind(BigDecimal::from(u_compact))
        .bind(&u_diff)
        .execute(&mut *db_tx)
        .await
        .context("failed to insert uncle_block")?;
    }

    let mut lock_script_ids: HashMap<String, i64> = HashMap::new();
    let mut type_script_ids: HashMap<String, i64> = HashMap::new();
    let mut address_ids: HashMap<String, i64> = HashMap::new();
    let mut address_deltas: HashMap<i64, AddressDelta> = HashMap::new();

    // 3. Ensure miner address & insert `mining_infos`.
    if let Some(cw) = &cellbase_witness {
        let miner_ls_id = upsert_lock_script(&mut db_tx, &cw.lock_script, &mut lock_script_ids).await?;
        let miner_addr_id = upsert_address(
            &mut db_tx,
            &cw.miner_address,
            &cw.miner_lock_hash,
            miner_ls_id,
            timestamp,
            &mut address_ids,
        )
        .await?;
        sqlx::query(
            "INSERT INTO mining_infos (address_id, block_id, block_number, status, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, NOW(), NOW())",
        )
        .bind(miner_addr_id)
        .bind(block_id)
        .bind(BigDecimal::from(block_num))
        .bind(MINING_STATUS_MINED)
        .execute(&mut *db_tx)
        .await
        .context("failed to insert mining_info")?;
        address_deltas
            .entry(miner_addr_id)
            .or_default()
            .mined_blocks_count += 1;
    }

    // 4. Preprocess any `omiga_inscription_info` outputs in this block & preload existing omiga hashes.
    let mut pre_parsed_outputs: Vec<Vec<(Option<ParsedScript>, &[u8])>> =
        Vec::with_capacity(block.transactions.len());
    let mut flat_outputs_for_omiga: Vec<(Option<&ParsedScript>, &[u8])> = Vec::new();
    let mut candidate_type_hashes: Vec<String> = Vec::new();

    for tx in &block.transactions {
        let mut tx_outs = Vec::with_capacity(tx.inner.outputs.len());
        for (out, data) in tx.inner.outputs.iter().zip(tx.inner.outputs_data.iter()) {
            let ts = out.type_.as_ref().map(parse_script);
            if let Some(t) = &ts {
                candidate_type_hashes.push(t.script_hash_hex.clone());
            }
            tx_outs.push((ts, data.as_bytes()));
        }
        pre_parsed_outputs.push(tx_outs);
    }
    for tx_outs in &pre_parsed_outputs {
        for (ts_opt, data) in tx_outs {
            flat_outputs_for_omiga.push((ts_opt.as_ref(), *data));
        }
    }
    let mut omiga_hashes = preprocess_omiga_infos(&mut db_tx, cfg, &flat_outputs_for_omiga).await?;
    candidate_type_hashes.sort();
    candidate_type_hashes.dedup();
    if !candidate_type_hashes.is_empty() {
        let existing_omiga: Vec<String> = sqlx::query_scalar(
            "SELECT udt_hash FROM omiga_inscription_infos WHERE udt_hash = ANY($1)",
        )
        .bind(&candidate_type_hashes)
        .fetch_all(&mut *db_tx)
        .await
        .unwrap_or_default();
        omiga_hashes.extend(existing_omiga);
    }

    // 5. Promote any matching `pending`/`proposed`/`rejected` transactions (capture pool timestamp,
    //    capture old pending/rejected cell IDs for child remapping, and delete unconfirmed rows).
    let tx_hashes_bytes: Vec<Vec<u8>> = block
        .transactions
        .iter()
        .map(|t| t.hash.as_bytes().to_vec())
        .collect();
    let (confirmation_times, promoted_old_cell_ids) =
        promote_pending_transactions(&mut db_tx, &tx_hashes_bytes, timestamp).await?;

    // 6. Insert committed `ckb_transactions`.
    let mut tx_ids: Vec<i64> = Vec::with_capacity(block.transactions.len());
    let mut normal_tx_count: i64 = 0;

    for (tx_index, tx) in block.transactions.iter().enumerate() {
        let is_cellbase = tx_index == 0;
        if !is_cellbase {
            normal_tx_count += 1;
        }
        let tx_hash_bytes = tx.hash.as_bytes().to_vec();
        let packed_tx: packed::Transaction = tx.inner.clone().into();
        let bytes = packed_tx.as_slice().len() as i64 + 4;
        let cycles: Option<i64> = if is_cellbase {
            None
        } else {
            prefetched
                .cycles
                .as_ref()
                .and_then(|c| c.get(tx_index - 1))
                .map(|&v| v as i64)
        };
        let live_cell_changes: i32 = if is_cellbase {
            1
        } else {
            tx.inner.outputs.len() as i32 - tx.inner.inputs.len() as i32
        };
        let conf_time = confirmation_times.get(&tx_hash_bytes).copied();

        let tx_id: i64 = sqlx::query_scalar(
            "INSERT INTO ckb_transactions \
                (tx_hash, block_id, block_number, block_timestamp, tx_status, version, \
                 is_cellbase, transaction_fee, live_cell_changes, bytes, cycles, \
                 confirmation_time, tx_index, tags, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, 0, $8, $9, $10, $11, $12, '{}', NOW(), NOW()) \
             RETURNING id",
        )
        .bind(&tx_hash_bytes)
        .bind(block_id)
        .bind(block_num)
        .bind(timestamp)
        .bind(TX_STATUS_COMMITTED)
        .bind(u32::from(tx.inner.version) as i32)
        .bind(is_cellbase)
        .bind(live_cell_changes)
        .bind(bytes)
        .bind(cycles)
        .bind(conf_time)
        .bind(tx_index as i32)
        .fetch_one(&mut *db_tx)
        .await
        .with_context(|| format!("failed to insert ckb_transaction idx={tx_index}"))?;

        tx_ids.push(tx_id);
    }

    // 7. Insert `cell_outputs` (status = 0 live), `cell_data`, `witnesses`, `header_dependencies`.
    let mut created_cells: Vec<CreatedCellInfo> = Vec::new();
    for (tx_index, tx) in block.transactions.iter().enumerate() {
        let tx_id = tx_ids[tx_index];
        let tx_hash_bytes = tx.hash.as_bytes().to_vec();
        let tx_hash_hex = format!("0x{}", hex::encode(&tx_hash_bytes));

        for (cell_index, (out, data)) in tx
            .inner
            .outputs
            .iter()
            .zip(tx.inner.outputs_data.iter())
            .enumerate()
        {
            let data_bytes = data.as_bytes();
            let data_hex = format!("0x{}", hex::encode(data_bytes));
            let lock_parsed = parse_script(&out.lock);
            let lock_code_arr: [u8; 32] = lock_parsed
                .code_hash_bytes
                .as_slice()
                .try_into()
                .context("invalid lock code_hash length")?;
            let address_hash = ckb2021_address(
                &lock_code_arr,
                hash_type_byte(&out.lock.hash_type),
                out.lock.args.as_bytes(),
                classifier.is_mainnet(),
            );
            let lock_script_id =
                upsert_lock_script(&mut db_tx, &lock_parsed, &mut lock_script_ids).await?;
            let address_id = upsert_address(
                &mut db_tx,
                &address_hash,
                &lock_parsed.script_hash_hex,
                lock_script_id,
                timestamp,
                &mut address_ids,
            )
            .await?;

            let type_parsed = pre_parsed_outputs[tx_index][cell_index].0.clone();
            let type_script_id = if let Some(ts) = &type_parsed {
                Some(upsert_type_script(&mut db_tx, ts, &mut type_script_ids).await?)
            } else {
                None
            };
            let type_hash = type_parsed.as_ref().map(|t| t.script_hash_hex.clone());

            let cell_type = classifier.classify(
                type_parsed.as_ref().map(|t| t.code_hash_hex.as_str()),
                type_parsed.as_ref().map(|t| t.hash_type.as_str()),
                type_hash.as_deref(),
                &data_hex,
                data_bytes,
                |th| omiga_hashes.contains(th),
            );
            let capacity = u64::from(out.capacity) as i64;
            let occupied_capacity = cal_cell_min_capacity(
                out.lock.args.as_bytes().len(),
                out.type_.as_ref().map(|t| t.args.as_bytes().len()),
                data_bytes.len(),
            );
            let udt_amount_str = parse_udt_amount(
                cell_type,
                data_bytes,
                type_parsed.as_ref().map(|t| t.args_hex.as_str()),
            );
            let udt_amount_bd = udt_amount_str
                .as_deref()
                .and_then(|s| BigDecimal::from_str(s).ok());

            let (data_hash_hex, stored_data) = if data_bytes.is_empty() {
                (None, None)
            } else {
                let h = blake2b_simd::Params::new()
                    .hash_length(32)
                    .personal(b"ckb-default-hash")
                    .hash(data_bytes);
                (
                    Some(format!("0x{}", hex::encode(h.as_bytes()))),
                    Some(data_bytes.to_vec()),
                )
            };

            created_cells.push(CreatedCellInfo {
                id: 0, // populated immediately below by bulk INSERT RETURNING
                ckb_transaction_id: tx_id,
                tx_index: tx_index as i32,
                tx_hash_bytes: tx_hash_bytes.clone(),
                tx_hash_hex: tx_hash_hex.clone(),
                cell_index: cell_index as i32,
                capacity,
                occupied_capacity,
                cell_type,
                address_id,
                address_hash,
                lock_script_id,
                lock_code_hash_hex: lock_parsed.code_hash_hex,
                lock_hash_type: lock_parsed.hash_type,
                type_script_id,
                type_hash,
                type_script: type_parsed,
                udt_amount: udt_amount_bd,
                data_hash_hex,
                data_bytes: stored_data,
                block_id,
                block_timestamp: timestamp,
                dao: dao_hex.clone(),
            });
        }
    }

    // 7a. Bulk-insert `cell_outputs`, `cell_data`, `witnesses`, and `header_dependencies` in
    //     500-row UNNEST batches so large fan-out / consolidation blocks execute in milliseconds
    //     instead of thousands of sequential DB round-trips.
    const APPLY_BATCH_SIZE: usize = 500;
    if !created_cells.is_empty() {
        let mut cell_id_by_key: HashMap<(Vec<u8>, i32), i64> =
            HashMap::with_capacity(created_cells.len());
        for chunk in created_cells.chunks(APPLY_BATCH_SIZE) {
            let caps: Vec<BigDecimal> = chunk.iter().map(|c| BigDecimal::from(c.capacity)).collect();
            let c_tx_ids: Vec<i64> = chunk.iter().map(|c| c.ckb_transaction_id).collect();
            let c_addr_ids: Vec<BigDecimal> = chunk.iter().map(|c| BigDecimal::from(c.address_id)).collect();
            let c_tx_hashes: Vec<Vec<u8>> = chunk.iter().map(|c| c.tx_hash_bytes.clone()).collect();
            let c_indices: Vec<i32> = chunk.iter().map(|c| c.cell_index).collect();
            let c_types: Vec<i32> = chunk.iter().map(|c| c.cell_type.as_i32()).collect();
            let c_data_sizes: Vec<i32> = chunk
                .iter()
                .map(|c| c.data_bytes.as_ref().map(|d| d.len() as i32).unwrap_or(0))
                .collect();
            let c_occ_caps: Vec<BigDecimal> =
                chunk.iter().map(|c| BigDecimal::from(c.occupied_capacity)).collect();
            let c_type_hashes: Vec<Option<String>> =
                chunk.iter().map(|c| c.type_hash.clone()).collect();
            let c_udt_amts: Vec<Option<BigDecimal>> =
                chunk.iter().map(|c| c.udt_amount.clone()).collect();
            let c_ls_ids: Vec<i64> = chunk.iter().map(|c| c.lock_script_id).collect();
            let c_ts_ids: Vec<Option<i64>> = chunk.iter().map(|c| c.type_script_id).collect();
            let c_data_hashes: Vec<Option<Vec<u8>>> = chunk
                .iter()
                .map(|c| c.data_hash_hex.as_ref().map(|s| s.as_bytes().to_vec()))
                .collect();

            let inserted_rows = sqlx::query(
                "INSERT INTO cell_outputs \
                    (capacity, ckb_transaction_id, status, address_id, block_id, tx_hash, \
                     cell_index, cell_type, block_timestamp, data_size, occupied_capacity, \
                     dao, type_hash, udt_amount, lock_script_id, type_script_id, data_hash, \
                     created_at, updated_at) \
                 SELECT v.cap, v.tx_id, $1, v.addr_id, $2, v.tx_hash, \
                        v.cell_idx, v.cell_type, $3, v.data_size, v.occ_cap, \
                        $4, v.type_hash, v.udt_amt, v.ls_id, v.ts_id, v.data_hash, \
                        NOW(), NOW() \
                 FROM UNNEST( \
                     $5::numeric[], $6::bigint[], $7::numeric[], $8::bytea[], $9::integer[], \
                     $10::integer[], $11::integer[], $12::numeric[], $13::text[], $14::numeric[], \
                     $15::bigint[], $16::bigint[], $17::bytea[] \
                 ) AS v(cap, tx_id, addr_id, tx_hash, cell_idx, cell_type, data_size, occ_cap, \
                        type_hash, udt_amt, ls_id, ts_id, data_hash) \
                 RETURNING id, tx_hash, cell_index",
            )
            .bind(CELL_STATUS_LIVE)
            .bind(BigDecimal::from(block_id))
            .bind(BigDecimal::from(timestamp))
            .bind(&dao_hex)
            .bind(&caps)
            .bind(&c_tx_ids)
            .bind(&c_addr_ids)
            .bind(&c_tx_hashes)
            .bind(&c_indices)
            .bind(&c_types)
            .bind(&c_data_sizes)
            .bind(&c_occ_caps)
            .bind(&c_type_hashes)
            .bind(&c_udt_amts)
            .bind(&c_ls_ids)
            .bind(&c_ts_ids)
            .bind(&c_data_hashes)
            .fetch_all(&mut *db_tx)
            .await
            .context("failed to bulk insert cell_outputs")?;

            for r in inserted_rows {
                let id: i64 = r.try_get("id")?;
                let th: Vec<u8> = r.try_get("tx_hash")?;
                let ci: i32 = r.try_get("cell_index")?;
                cell_id_by_key.insert((th, ci), id);
            }
        }
        for c in &mut created_cells {
            let id = cell_id_by_key
                .get(&(c.tx_hash_bytes.clone(), c.cell_index))
                .copied()
                .ok_or_else(|| {
                    anyhow!(
                        "missing RETURNING id for cell_output {}:{}",
                        c.tx_hash_hex,
                        c.cell_index
                    )
                })?;
            c.id = id;
        }

        let data_pairs: Vec<(i64, Vec<u8>)> = created_cells
            .iter()
            .filter_map(|c| c.data_bytes.as_ref().map(|d| (c.id, d.clone())))
            .collect();
        for chunk in data_pairs.chunks(APPLY_BATCH_SIZE) {
            let ids: Vec<i64> = chunk.iter().map(|(id, _)| *id).collect();
            let blobs: Vec<Vec<u8>> = chunk.iter().map(|(_, d)| d.clone()).collect();
            sqlx::query(
                "INSERT INTO cell_data (cell_output_id, data) \
                 SELECT v.cid, v.data FROM UNNEST($1::bigint[], $2::bytea[]) AS v(cid, data)",
            )
            .bind(&ids)
            .bind(&blobs)
            .execute(&mut *db_tx)
            .await
            .context("failed to bulk insert cell_data")?;
        }
    }

    let mut wit_tx_ids: Vec<i64> = Vec::new();
    let mut wit_blobs: Vec<Vec<u8>> = Vec::new();
    let mut wit_indices: Vec<i32> = Vec::new();
    let mut hd_tx_ids: Vec<i64> = Vec::new();
    let mut hd_hashes: Vec<Vec<u8>> = Vec::new();
    let mut hd_indices: Vec<i32> = Vec::new();
    for (tx_index, tx) in block.transactions.iter().enumerate() {
        let tx_id = tx_ids[tx_index];
        for (w_idx, w) in tx.inner.witnesses.iter().enumerate() {
            wit_tx_ids.push(tx_id);
            wit_blobs.push(w.as_bytes().to_vec());
            wit_indices.push(w_idx as i32);
        }
        for (hd_idx, hd) in tx.inner.header_deps.iter().enumerate() {
            hd_tx_ids.push(tx_id);
            hd_hashes.push(hd.as_bytes().to_vec());
            hd_indices.push(hd_idx as i32);
        }
    }
    for start in (0..wit_tx_ids.len()).step_by(APPLY_BATCH_SIZE) {
        let end = (start + APPLY_BATCH_SIZE).min(wit_tx_ids.len());
        sqlx::query(
            "INSERT INTO witnesses (ckb_transaction_id, data, index) \
             SELECT v.tx_id, v.data, v.idx \
             FROM UNNEST($1::bigint[], $2::bytea[], $3::integer[]) AS v(tx_id, data, idx)",
        )
        .bind(&wit_tx_ids[start..end])
        .bind(&wit_blobs[start..end])
        .bind(&wit_indices[start..end])
        .execute(&mut *db_tx)
        .await
        .context("failed to bulk insert witnesses")?;
    }
    for start in (0..hd_tx_ids.len()).step_by(APPLY_BATCH_SIZE) {
        let end = (start + APPLY_BATCH_SIZE).min(hd_tx_ids.len());
        sqlx::query(
            "INSERT INTO header_dependencies (ckb_transaction_id, header_hash, index) \
             SELECT v.tx_id, v.h, v.idx \
             FROM UNNEST($1::bigint[], $2::bytea[], $3::integer[]) AS v(tx_id, h, idx)",
        )
        .bind(&hd_tx_ids[start..end])
        .bind(&hd_hashes[start..end])
        .bind(&hd_indices[start..end])
        .execute(&mut *db_tx)
        .await
        .context("failed to bulk insert header_dependencies")?;
    }

    // 7b. If any promoted pending/rejected parent transactions had still-pending child transactions
    //     referencing their deleted unconfirmed `cell_outputs.id` (CPFP / chained mempool txs),
    //     remap `cell_inputs.previous_cell_output_id` and `cell_dependencies.contract_cell_id` to
    //     the newly inserted committed `cell_outputs.id`.
    if !promoted_old_cell_ids.is_empty() {
        for cell in &created_cells {
            if let Some(old_ids) =
                promoted_old_cell_ids.get(&(cell.tx_hash_bytes.clone(), cell.cell_index))
            {
                sqlx::query(
                    "UPDATE cell_inputs \
                     SET previous_cell_output_id = $1, updated_at = NOW() \
                     WHERE previous_cell_output_id = ANY($2)",
                )
                .bind(cell.id)
                .bind(old_ids)
                .execute(&mut *db_tx)
                .await?;
                // Remap each `old_id` individually so if a still-pending child tx held duplicate
                // `(ckb_transaction_id, dep_type)` rows across multiple unconfirmed parent IDs
                // (e.g. both pending & rejected), the pre-delete removes collisions before updating
                // instead of hitting `23505` on `index_cell_dependencies_on_tx_id_and_cell_id_and_dep_type`.
                for &old_id in old_ids {
                    sqlx::query(
                        "DELETE FROM cell_dependencies cd \
                         WHERE cd.contract_cell_id = $2 \
                           AND EXISTS ( \
                               SELECT 1 FROM cell_dependencies cd2 \
                               WHERE cd2.ckb_transaction_id = cd.ckb_transaction_id \
                                 AND cd2.contract_cell_id = $1 \
                                 AND cd2.dep_type = cd.dep_type \
                           )",
                    )
                    .bind(cell.id)
                    .bind(old_id)
                    .execute(&mut *db_tx)
                    .await?;
                    sqlx::query(
                        "UPDATE cell_dependencies \
                         SET contract_cell_id = $1 \
                         WHERE contract_cell_id = $2",
                    )
                    .bind(cell.id)
                    .bind(old_id)
                    .execute(&mut *db_tx)
                    .await?;
                }
            }
        }
    }

    // 8. Process `cell_inputs` & transition consumed `cell_outputs` live -> dead (handles intra-block spends!).
    //    All of this block's `created_cells` are already in `cell_outputs_live` (Step 7a), and every
    //    non-cellbase input `(tx_hash, cell_index)` in a valid block is unique, so we process inputs in
    //    500-row UNNEST batches (SELECT + UPDATE live->dead + INSERT cell_inputs), turning 8,700-input
    //    consolidation blocks from ~26,000 sequential round-trips (~4 min) into ~54 round-trips (~1s).
    struct PendingNormalInput {
        tx_index: usize,
        tx_id: i64,
        inp_idx: i32,
        prev_tx_hash_bytes: Vec<u8>,
        prev_tx_hash_hex: String,
        prev_index: i32,
        since_bd: BigDecimal,
    }

    let mut normal_inputs: Vec<PendingNormalInput> = Vec::new();
    for (tx_index, tx) in block.transactions.iter().enumerate() {
        let tx_id = tx_ids[tx_index];
        for (inp_idx, inp) in tx.inner.inputs.iter().enumerate() {
            let prev_tx_hash_bytes = inp.previous_output.tx_hash.as_bytes().to_vec();
            let prev_tx_hash_hex = format!("0x{}", hex::encode(&prev_tx_hash_bytes));
            let prev_index = u32::from(inp.previous_output.index) as i32;
            let since_bd = BigDecimal::from(u64::from(inp.since));

            if prev_tx_hash_hex == SYSTEM_TX_HASH {
                sqlx::query(
                    "INSERT INTO cell_inputs \
                        (ckb_transaction_id, block_id, from_cell_base, previous_index, \
                         since, index, cell_type, created_at, updated_at) \
                     VALUES ($1, $2, true, 0, $3, $4, 0, NOW(), NOW())",
                )
                .bind(tx_id)
                .bind(block_id)
                .bind(&since_bd)
                .bind(inp_idx as i32)
                .execute(&mut *db_tx)
                .await
                .context("failed to insert cellbase cell_input")?;
                continue;
            }

            normal_inputs.push(PendingNormalInput {
                tx_index,
                tx_id,
                inp_idx: inp_idx as i32,
                prev_tx_hash_bytes,
                prev_tx_hash_hex,
                prev_index,
                since_bd,
            });
        }
    }

    struct ResolvedPrevCell {
        prev_cell_id: i64,
        prev_block_id: i64,
        prev_tx_id: i64,
        prev_cell_index: i32,
        capacity: i64,
        occupied_capacity: i64,
        cell_type_i32: i32,
        address_id: i64,
        lock_script_id: i64,
        type_script_id: Option<i64>,
        type_hash: Option<String>,
        data_hash_hex: Option<String>,
        prev_dao: String,
        lock_code_hash_hex: String,
        lock_hash_type: String,
        type_code_hash_hex: Option<String>,
        type_hash_type: Option<String>,
        type_args_hex: Option<String>,
        data_bytes: Option<Vec<u8>>,
    }

    let mut consumed_cells: Vec<ConsumedCellInfo> = Vec::with_capacity(normal_inputs.len());
    let timestamp_bd = BigDecimal::from(timestamp);

    for chunk in normal_inputs.chunks(APPLY_BATCH_SIZE) {
        let req_hashes: Vec<Vec<u8>> = chunk
            .iter()
            .map(|i| i.prev_tx_hash_bytes.clone())
            .collect();
        let req_indices: Vec<i32> = chunk.iter().map(|i| i.prev_index).collect();

        let prev_rows = sqlx::query(
            "SELECT co.tx_hash, co.cell_index, \
                    co.id, co.block_id::bigint AS prev_block_id, co.ckb_transaction_id AS prev_tx_id, \
                    co.capacity::bigint AS capacity, \
                    COALESCE(co.occupied_capacity, 0)::bigint AS occupied_capacity, \
                    COALESCE(co.cell_type, 0) AS cell_type, co.address_id::bigint AS address_id, \
                    co.lock_script_id, co.type_script_id, co.type_hash, co.data_hash, \
                    COALESCE(co.dao, b.dao, '') AS dao, \
                    ls.code_hash AS lock_code_hash, COALESCE(ls.hash_type, 'type') AS lock_hash_type, \
                    ts.code_hash AS type_code_hash, ts.hash_type AS type_hash_type, ts.args AS type_args, \
                    substring(cd.data FROM 1 FOR 8) AS cell_data \
             FROM UNNEST($1::bytea[], $2::integer[]) AS req(tx_hash, cell_index) \
             JOIN cell_outputs co \
               ON co.tx_hash = req.tx_hash AND co.cell_index = req.cell_index AND co.status = $3 \
             LEFT JOIN blocks b ON b.id = co.block_id::bigint \
             LEFT JOIN lock_scripts ls ON ls.id = co.lock_script_id \
             LEFT JOIN type_scripts ts ON ts.id = co.type_script_id \
             LEFT JOIN cell_data cd ON cd.cell_output_id = co.id AND co.cell_type = 2",
        )
        .bind(&req_hashes)
        .bind(&req_indices)
        .bind(CELL_STATUS_LIVE)
        .fetch_all(&mut *db_tx)
        .await
        .context("failed to bulk load consumed cell_outputs")?;

        let mut resolved_map: HashMap<(Vec<u8>, i32), ResolvedPrevCell> =
            HashMap::with_capacity(prev_rows.len());
        for prev_row in prev_rows {
            let key_hash: Vec<u8> = prev_row.try_get("tx_hash")?;
            let key_idx: i32 = prev_row.try_get("cell_index")?;
            let data_hash_hex = prev_row
                .try_get::<Option<Vec<u8>>, _>("data_hash")?
                .map(|b| decode_hex_bytea(&b));
            let lock_code_hash_hex = prev_row
                .try_get::<Option<Vec<u8>>, _>("lock_code_hash")?
                .map(|b| format!("0x{}", hex::encode(&b)))
                .unwrap_or_default();
            let type_code_hash_hex = prev_row
                .try_get::<Option<Vec<u8>>, _>("type_code_hash")?
                .map(|b| format!("0x{}", hex::encode(&b)));
            resolved_map.insert(
                (key_hash, key_idx),
                ResolvedPrevCell {
                    prev_cell_id: prev_row.try_get("id")?,
                    prev_block_id: prev_row.try_get("prev_block_id")?,
                    prev_tx_id: prev_row.try_get("prev_tx_id")?,
                    prev_cell_index: key_idx,
                    capacity: prev_row.try_get("capacity")?,
                    occupied_capacity: prev_row.try_get("occupied_capacity")?,
                    cell_type_i32: prev_row.try_get("cell_type")?,
                    address_id: prev_row.try_get("address_id")?,
                    lock_script_id: prev_row
                        .try_get::<Option<i64>, _>("lock_script_id")?
                        .unwrap_or(0),
                    type_script_id: prev_row.try_get("type_script_id")?,
                    type_hash: prev_row.try_get("type_hash")?,
                    data_hash_hex,
                    prev_dao: prev_row.try_get("dao")?,
                    lock_code_hash_hex,
                    lock_hash_type: prev_row.try_get("lock_hash_type")?,
                    type_code_hash_hex,
                    type_hash_type: prev_row.try_get("type_hash_type")?,
                    type_args_hex: prev_row.try_get("type_args")?,
                    data_bytes: prev_row.try_get("cell_data")?,
                },
            );
        }

        let mut upd_pairs: Vec<(i64, BigDecimal)> = Vec::with_capacity(chunk.len());
        let mut ins_tx_ids: Vec<i64> = Vec::with_capacity(chunk.len());
        let mut ins_prev_ids: Vec<i64> = Vec::with_capacity(chunk.len());
        let mut ins_prev_hashes: Vec<Vec<u8>> = Vec::with_capacity(chunk.len());
        let mut ins_prev_indices: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut ins_sinces: Vec<BigDecimal> = Vec::with_capacity(chunk.len());
        let mut ins_indices: Vec<i32> = Vec::with_capacity(chunk.len());
        let mut ins_cell_types: Vec<i32> = Vec::with_capacity(chunk.len());

        for inp in chunk {
            let prev = resolved_map
                .remove(&(inp.prev_tx_hash_bytes.clone(), inp.prev_index))
                .ok_or_else(|| {
                    anyhow!(
                        "missing live previous cell_output {}:{} for block {block_num} tx {}",
                        inp.prev_tx_hash_hex,
                        inp.prev_index,
                        inp.tx_index
                    )
                })?;

            upd_pairs.push((prev.prev_cell_id, BigDecimal::from(inp.tx_id)));
            ins_tx_ids.push(inp.tx_id);
            ins_prev_ids.push(prev.prev_cell_id);
            ins_prev_hashes.push(inp.prev_tx_hash_hex.as_bytes().to_vec());
            ins_prev_indices.push(inp.prev_index);
            ins_sinces.push(inp.since_bd.clone());
            ins_indices.push(inp.inp_idx);
            ins_cell_types.push(prev.cell_type_i32);

            consumed_cells.push(ConsumedCellInfo {
                prev_cell_id: prev.prev_cell_id,
                prev_block_id: prev.prev_block_id,
                prev_tx_id: prev.prev_tx_id,
                prev_cell_index: prev.prev_cell_index,
                spending_tx_id: inp.tx_id,
                spending_tx_index: inp.tx_index as i32,
                input_index: inp.inp_idx,
                capacity: prev.capacity,
                occupied_capacity: prev.occupied_capacity,
                cell_type: CellType::from_i32(prev.cell_type_i32),
                address_id: prev.address_id,
                lock_script_id: prev.lock_script_id,
                lock_code_hash_hex: prev.lock_code_hash_hex,
                lock_hash_type: prev.lock_hash_type,
                type_script_id: prev.type_script_id,
                type_hash: prev.type_hash,
                type_code_hash_hex: prev.type_code_hash_hex,
                type_hash_type: prev.type_hash_type,
                type_args_hex: prev.type_args_hex,
                data_hash_hex: prev.data_hash_hex,
                dao: prev.prev_dao,
                data_bytes: prev.data_bytes,
            });
        }

        // Transition live -> dead in ascending `id` order (PG routes across partitions automatically).
        upd_pairs.sort_unstable_by_key(|(id, _)| *id);
        let upd_ids: Vec<i64> = upd_pairs.iter().map(|(id, _)| *id).collect();
        let upd_consumed_by: Vec<BigDecimal> = upd_pairs.into_iter().map(|(_, cb)| cb).collect();

        sqlx::query(
            "UPDATE cell_outputs co \
             SET status = $1, consumed_by_id = v.consumed_by_id, \
                 consumed_block_timestamp = $2, updated_at = NOW() \
             FROM UNNEST($3::bigint[], $4::numeric[]) AS v(id, consumed_by_id) \
             WHERE co.id = v.id AND co.status = $5",
        )
        .bind(CELL_STATUS_DEAD)
        .bind(&timestamp_bd)
        .bind(&upd_ids)
        .bind(&upd_consumed_by)
        .bind(CELL_STATUS_LIVE)
        .execute(&mut *db_tx)
        .await
        .context("failed to bulk mark cell_outputs dead")?;

        sqlx::query(
            "INSERT INTO cell_inputs \
                (ckb_transaction_id, block_id, previous_cell_output_id, from_cell_base, \
                 previous_tx_hash, previous_index, since, index, cell_type, created_at, updated_at) \
             SELECT v.tx_id, $1, v.prev_id, false, v.prev_hash, v.prev_idx, \
                    v.since, v.idx, v.cell_type, NOW(), NOW() \
             FROM UNNEST( \
                 $2::bigint[], $3::bigint[], $4::bytea[], $5::integer[], \
                 $6::numeric[], $7::integer[], $8::integer[] \
             ) AS v(tx_id, prev_id, prev_hash, prev_idx, since, idx, cell_type)",
        )
        .bind(block_id)
        .bind(&ins_tx_ids)
        .bind(&ins_prev_ids)
        .bind(&ins_prev_hashes)
        .bind(&ins_prev_indices)
        .bind(&ins_sinces)
        .bind(&ins_indices)
        .bind(&ins_cell_types)
        .execute(&mut *db_tx)
        .await
        .context("failed to bulk insert cell_inputs")?;
    }

    // 9. Resolve and insert `cell_dependencies` (with per-block memoization).
    let mut dep_cell_cache: HashMap<(Vec<u8>, i32), i64> = HashMap::new();
    for (tx_index, tx) in block.transactions.iter().enumerate() {
        let tx_id = tx_ids[tx_index];
        for cd in &tx.inner.cell_deps {
            let dep_hash_bytes = cd.out_point.tx_hash.as_bytes().to_vec();
            let dep_idx = u32::from(cd.out_point.index) as i32;
            let dep_type = match cd.dep_type {
                DepType::Code => 0i32,
                DepType::DepGroup => 1i32,
            };
            let cache_key = (dep_hash_bytes.clone(), dep_idx);
            let ccid = if let Some(&cached) = dep_cell_cache.get(&cache_key) {
                cached
            } else {
                let contract_cell_id: Option<i64> = sqlx::query_scalar(
                    "SELECT id FROM cell_outputs \
                     WHERE tx_hash = $1 AND cell_index = $2 AND status IN (0, 1) \
                     ORDER BY status ASC LIMIT 1",
                )
                .bind(&dep_hash_bytes)
                .bind(dep_idx)
                .fetch_optional(&mut *db_tx)
                .await?;
                let Some(found) = contract_cell_id else {
                    return Err(anyhow!(
                        "missing cell_dep 0x{}:{dep_idx} in block {block_num} tx {tx_index}",
                        hex::encode(&dep_hash_bytes)
                    ));
                };
                dep_cell_cache.insert(cache_key, found);
                found
            };
            sqlx::query(
                "INSERT INTO cell_dependencies \
                    (ckb_transaction_id, dep_type, contract_cell_id, block_number, tx_index, \
                     contract_analyzed, is_used) \
                 VALUES ($1, $2, $3, $4, $5, false, true) \
                 ON CONFLICT (ckb_transaction_id, contract_cell_id, dep_type) DO NOTHING",
            )
            .bind(tx_id)
            .bind(dep_type)
            .bind(ccid)
            .bind(block_num)
            .bind(tx_index as i32)
            .execute(&mut *db_tx)
            .await
            .context("failed to insert cell_dependency")?;
        }
    }

    // 10. Upsert `nrc_factory_cells` and ensure `udts` rows (plus inline `xudt_tags`) exist.
    process_nrc_factory_outputs(&mut db_tx, cfg, &created_cells).await?;
    let udt_id_by_type_hash =
        ensure_udts_for_block(&mut db_tx, cfg, timestamp, &created_cells, &consumed_cells).await?;

    // 11. Compute per-tx fee, capacity_involved, tags, account_books, udt_transactions, address_udt_transactions.
    let mut tx_outputs_by_id: HashMap<i64, Vec<&CreatedCellInfo>> = HashMap::new();
    for c in &created_cells {
        tx_outputs_by_id
            .entry(c.ckb_transaction_id)
            .or_default()
            .push(c);
    }
    let mut tx_inputs_by_id: HashMap<i64, Vec<&ConsumedCellInfo>> = HashMap::new();
    for c in &consumed_cells {
        tx_inputs_by_id
            .entry(c.spending_tx_id)
            .or_default()
            .push(c);
    }

    let mut total_tx_fee: i128 = 0;
    let mut block_live_cell_changes: i32 = 0;
    let mut block_address_ids: HashSet<i64> = HashSet::new();

    for (tx_index, &tx_id) in tx_ids.iter().enumerate() {
        let is_cellbase = tx_index == 0;
        let outs = tx_outputs_by_id
            .get(&tx_id)
            .map(|v| v.as_slice())
            .unwrap_or(&[]);
        let ins = tx_inputs_by_id
            .get(&tx_id)
            .map(|v| v.as_slice())
            .unwrap_or(&[]);

        block_live_cell_changes += if is_cellbase {
            1
        } else {
            outs.len() as i32 - ins.len() as i32
        };

        let mut addr_income: HashMap<i64, i128> = HashMap::new();
        let mut tags: Vec<String> = Vec::new();
        let mut udt_ids_in_tx: HashSet<i64> = HashSet::new();
        let mut udt_addrs_in_tx: HashSet<i64> = HashSet::new();

        let mut out_cap_sum: i128 = 0;
        for out in outs {
            out_cap_sum += out.capacity as i128;
            *addr_income.entry(out.address_id).or_insert(0) += out.capacity as i128;
            block_address_ids.insert(out.address_id);

            let ad = address_deltas.entry(out.address_id).or_default();
            ad.balance += out.capacity as i128;
            ad.live_cells_count += 1;
            if out.type_hash.is_some() || out.data_hash_hex.is_some() {
                ad.balance_occupied += out.capacity as i128;
            }

            if let Some(tag) = out.cell_type.output_tx_tag() {
                if !tags.iter().any(|t| t == tag) {
                    tags.push(tag.to_string());
                }
                if tag != "dao" {
                    if let Some(th) = &out.type_hash {
                        if let Some(&uid) = udt_id_by_type_hash.get(th) {
                            udt_ids_in_tx.insert(uid);
                        }
                    }
                    udt_addrs_in_tx.insert(out.address_id);
                }
            }
        }

        let mut in_cap_sum: i128 = 0;
        let mut dao_interest_sum: i128 = 0;
        for inp in ins {
            in_cap_sum += inp.capacity as i128;
            *addr_income.entry(inp.address_id).or_insert(0) -= inp.capacity as i128;
            block_address_ids.insert(inp.address_id);

            let ad = address_deltas.entry(inp.address_id).or_default();
            ad.balance -= inp.capacity as i128;
            ad.live_cells_count -= 1;
            if inp.type_hash.is_some() || inp.data_hash_hex.is_some() {
                ad.balance_occupied -= inp.capacity as i128;
            }

            if inp.cell_type == CellType::NervosDaoWithdrawing {
                dao_interest_sum +=
                    compute_withdrawing_cell_interest(&mut db_tx, inp).await? as i128;
            }

            if let Some(tag) = inp.cell_type.input_tx_tag() {
                if !tags.iter().any(|t| t == tag) {
                    tags.push(tag.to_string());
                }
                if tag != "dao" {
                    if let Some(th) = &inp.type_hash {
                        if let Some(&uid) = udt_id_by_type_hash.get(th) {
                            udt_ids_in_tx.insert(uid);
                        }
                    }
                    udt_addrs_in_tx.insert(inp.address_id);
                }
            }
        }

        let (capacity_involved, tx_fee) = if is_cellbase {
            (None, 0i64)
        } else {
            let fee = (in_cap_sum + dao_interest_sum - out_cap_sum) as i64;
            (Some(BigDecimal::from(in_cap_sum)), fee)
        };
        total_tx_fee += tx_fee as i128;

        sqlx::query(
            "UPDATE ckb_transactions \
             SET capacity_involved = $2, transaction_fee = $3, tags = $4, updated_at = NOW() \
             WHERE id = $1 AND tx_status = $5",
        )
        .bind(tx_id)
        .bind(&capacity_involved)
        .bind(tx_fee)
        .bind(&tags)
        .bind(TX_STATUS_COMMITTED)
        .execute(&mut *db_tx)
        .await
        .context("failed to update ckb_transaction fee/tags")?;

        // Bulk-insert `account_books` in 500-row batches and increment `addresses.ckb_transactions_count`.
        let mut sorted_addrs: Vec<(i64, i128)> = addr_income.into_iter().collect();
        sorted_addrs.sort_unstable_by_key(|(aid, _)| *aid);
        for chunk in sorted_addrs.chunks(APPLY_BATCH_SIZE) {
            let ab_aids: Vec<i64> = chunk.iter().map(|(aid, _)| *aid).collect();
            let ab_incomes: Vec<BigDecimal> =
                chunk.iter().map(|(_, inc)| BigDecimal::from(*inc)).collect();
            sqlx::query(
                "INSERT INTO account_books (address_id, ckb_transaction_id, income, block_number, tx_index) \
                 SELECT v.aid, $1, v.inc, $2, $3 \
                 FROM UNNEST($4::bigint[], $5::numeric[]) AS v(aid, inc) \
                 ON CONFLICT (address_id, ckb_transaction_id) DO UPDATE SET income = EXCLUDED.income",
            )
            .bind(tx_id)
            .bind(block_num)
            .bind(tx_index as i32)
            .bind(&ab_aids)
            .bind(&ab_incomes)
            .execute(&mut *db_tx)
            .await
            .context("failed to bulk insert account_books")?;
        }
        for (aid, _) in sorted_addrs {
            address_deltas.entry(aid).or_default().ckb_transactions_count += 1;
        }

        for uid in udt_ids_in_tx {
            sqlx::query(
                "INSERT INTO udt_transactions (udt_id, ckb_transaction_id) VALUES ($1, $2) \
                 ON CONFLICT (udt_id, ckb_transaction_id) DO NOTHING",
            )
            .bind(uid)
            .bind(tx_id)
            .execute(&mut *db_tx)
            .await?;
        }
        for aid in udt_addrs_in_tx {
            sqlx::query(
                "INSERT INTO address_udt_transactions (address_id, ckb_transaction_id) VALUES ($1, $2) \
                 ON CONFLICT (address_id, ckb_transaction_id) DO NOTHING",
            )
            .bind(aid)
            .bind(tx_id)
            .execute(&mut *db_tx)
            .await?;
        }
    }

    // 12. Update `blocks` post-tx aggregates (`total_transaction_fee`, `live_cell_changes`, `address_ids`, `cycles`).
    let mut addr_id_strs: Vec<String> = block_address_ids.into_iter().map(|id| id.to_string()).collect();
    addr_id_strs.sort();
    sqlx::query(
        "UPDATE blocks SET \
            total_transaction_fee = $2, \
            live_cell_changes = $3, \
            address_ids = $4, \
            cycles = (SELECT SUM(cycles) FROM ckb_transactions WHERE block_id = $1), \
            updated_at = NOW() \
         WHERE id = $1",
    )
    .bind(block_id)
    .bind(BigDecimal::from(total_tx_fee))
    .bind(block_live_cell_changes)
    .bind(&addr_id_strs)
    .execute(&mut *db_tx)
    .await
    .context("failed to update block post-tx aggregates")?;

    // 13. Apply NervosDAO events (appends dao_deposit/interest to `address_deltas`).
    apply_dao(
        &mut db_tx,
        block_id,
        timestamp,
        &created_cells,
        &consumed_cells,
        &mut address_deltas,
    )
    .await?;

    // 14. Apply all address deltas atomically in `Direction::Forward`.
    apply_address_deltas(&mut db_tx, &address_deltas, Direction::Forward).await?;

    // 15. Sync `udt_accounts` & `udts` aggregate totals.
    sync_udt_accounts_and_totals(&mut db_tx, &created_cells, &consumed_cells, Direction::Forward)
        .await?;

    // 16. Apply NFT / Spore / mNFT / NRC-721 / DID collections, items, transfers & tags.
    apply_tokens(&mut db_tx, cfg, &created_cells, &consumed_cells).await?;

    // 17. Apply inline contract discovery & `+delta` counters.
    apply_contracts(&mut db_tx, &tx_ids, &created_cells, &consumed_cells).await?;

    // 18. Issue target block reward & received_tx_fee (`number - (proposal_window + 1)`).
    if let Some((target_num, econ)) = &prefetched.target_economic_state {
        let primary = u64::from(econ.miner_reward.primary) as i64;
        let secondary = u64::from(econ.miner_reward.secondary) as i64;
        let proposal = u64::from(econ.miner_reward.proposal) as i64;
        let committed = u64::from(econ.miner_reward.committed) as i64;
        let total_reward = primary + secondary;
        let received_fee = committed + proposal;

        sqlx::query(
            "UPDATE blocks SET \
                primary_reward = $2, \
                secondary_reward = $3, \
                reward = $4, \
                proposal_reward = $5, \
                commit_reward = $6, \
                reward_status = $7, \
                received_tx_fee = $8, \
                received_tx_fee_status = $9, \
                updated_at = NOW() \
             WHERE number = $1",
        )
        .bind(*target_num)
        .bind(BigDecimal::from(primary))
        .bind(BigDecimal::from(secondary))
        .bind(BigDecimal::from(total_reward))
        .bind(BigDecimal::from(proposal))
        .bind(BigDecimal::from(committed))
        .bind(REWARD_STATUS_ISSUED)
        .bind(BigDecimal::from(received_fee))
        .bind(RECEIVED_TX_FEE_CALCULATED)
        .execute(&mut *db_tx)
        .await
        .context("failed to update target_block rewards")?;

        sqlx::query(
            "UPDATE blocks SET target_block_reward_status = $2, updated_at = NOW() WHERE id = $1",
        )
        .bind(block_id)
        .bind(REWARD_STATUS_ISSUED)
        .execute(&mut *db_tx)
        .await?;
    }

    // 19. Update `table_record_counts`.
    apply_table_record_counts(&mut db_tx, normal_tx_count, Direction::Forward).await?;

    // 20. Upsert `epoch_statistics` immediately upon epoch completion (epoch > 0, matching Ruby).
    if epoch_num > 0 && epoch_len > 0 && (block_num as u64) == epoch_start + epoch_len - 1 {
        let _ = maybe_upsert_epoch_statistic(&mut db_tx, epoch_num as i64, epoch_len as i64).await?;
    }

    db_tx
        .commit()
        .await
        .with_context(|| format!("failed to commit block {block_num}"))?;

    Ok(BlockSyncOutcome {
        direction: Direction::Forward,
        block_number: block_num,
        block_hash: block_hash_hex,
        tx_count: tx_ids.len(),
        created_cells: created_cells.len(),
        consumed_cells: consumed_cells.len(),
    })
}

async fn promote_pending_transactions(
    db_tx: &mut Transaction<'_, Postgres>,
    tx_hashes_bytes: &[Vec<u8>],
    block_timestamp_ms: i64,
) -> Result<(HashMap<Vec<u8>, i64>, HashMap<(Vec<u8>, i32), Vec<i64>>)> {
    let mut conf_times = HashMap::new();
    let mut old_cell_ids_by_outpoint: HashMap<(Vec<u8>, i32), Vec<i64>> = HashMap::new();
    if tx_hashes_bytes.is_empty() {
        return Ok((conf_times, old_cell_ids_by_outpoint));
    }

    let pending_rows = sqlx::query(
        "SELECT id, tx_hash, tx_status, confirmation_time \
         FROM ckb_transactions \
         WHERE tx_status IN ($1, $2, $3) AND tx_hash = ANY($4) \
         ORDER BY tx_status ASC",
    )
    .bind(TX_STATUS_PENDING)
    .bind(TX_STATUS_PROPOSED)
    .bind(TX_STATUS_REJECTED)
    .bind(tx_hashes_bytes)
    .fetch_all(&mut **db_tx)
    .await?;

    if pending_rows.is_empty() {
        return Ok((conf_times, old_cell_ids_by_outpoint));
    }

    let mut unconfirmed_tx_ids: Vec<i64> = Vec::with_capacity(pending_rows.len());
    for r in pending_rows {
        let id: i64 = r.try_get("id")?;
        let tx_hash: Vec<u8> = r.try_get("tx_hash")?;
        let pool_ts: Option<i64> = r.try_get("confirmation_time")?;
        unconfirmed_tx_ids.push(id);
        if let Some(pts) = pool_ts {
            conf_times
                .entry(tx_hash)
                .or_insert_with(|| (block_timestamp_ms - pts) / 1000);
        }
    }

    // Capture old pending/rejected cell_output IDs keyed by (tx_hash, cell_index) before deletion
    // so any still-pending child transactions referencing them can be remapped after Step 7.
    let cell_rows = sqlx::query(
        "SELECT id, tx_hash, cell_index \
         FROM cell_outputs \
         WHERE status IN ($1, $2) AND ckb_transaction_id = ANY($3)",
    )
    .bind(CELL_STATUS_PENDING)
    .bind(CELL_STATUS_REJECTED)
    .bind(&unconfirmed_tx_ids)
    .fetch_all(&mut **db_tx)
    .await?;

    let mut pending_cell_ids: Vec<i64> = Vec::with_capacity(cell_rows.len());
    for cr in cell_rows {
        let cid: i64 = cr.try_get("id")?;
        let th: Vec<u8> = cr.try_get("tx_hash")?;
        let idx: i32 = cr.try_get("cell_index")?;
        pending_cell_ids.push(cid);
        old_cell_ids_by_outpoint
            .entry((th, idx))
            .or_default()
            .push(cid);
    }

    if !pending_cell_ids.is_empty() {
        sqlx::query("DELETE FROM cell_data WHERE cell_output_id = ANY($1)")
            .bind(&pending_cell_ids)
            .execute(&mut **db_tx)
            .await?;
    }
    sqlx::query(
        "DELETE FROM cell_outputs WHERE status IN ($1, $2) AND ckb_transaction_id = ANY($3)",
    )
    .bind(CELL_STATUS_PENDING)
    .bind(CELL_STATUS_REJECTED)
    .bind(&unconfirmed_tx_ids)
    .execute(&mut **db_tx)
    .await?;
    sqlx::query("DELETE FROM cell_inputs WHERE ckb_transaction_id = ANY($1)")
        .bind(&unconfirmed_tx_ids)
        .execute(&mut **db_tx)
        .await?;
    sqlx::query("DELETE FROM witnesses WHERE ckb_transaction_id = ANY($1)")
        .bind(&unconfirmed_tx_ids)
        .execute(&mut **db_tx)
        .await?;
    sqlx::query("DELETE FROM header_dependencies WHERE ckb_transaction_id = ANY($1)")
        .bind(&unconfirmed_tx_ids)
        .execute(&mut **db_tx)
        .await?;
    sqlx::query("DELETE FROM cell_dependencies WHERE ckb_transaction_id = ANY($1)")
        .bind(&unconfirmed_tx_ids)
        .execute(&mut **db_tx)
        .await?;
    sqlx::query("DELETE FROM account_books WHERE ckb_transaction_id = ANY($1)")
        .bind(&unconfirmed_tx_ids)
        .execute(&mut **db_tx)
        .await?;
    sqlx::query("DELETE FROM reject_reasons WHERE ckb_transaction_id = ANY($1)")
        .bind(&unconfirmed_tx_ids)
        .execute(&mut **db_tx)
        .await?;
    sqlx::query("DELETE FROM ckb_transactions WHERE tx_status IN ($1, $2, $3) AND id = ANY($4)")
        .bind(TX_STATUS_PENDING)
        .bind(TX_STATUS_PROPOSED)
        .bind(TX_STATUS_REJECTED)
        .bind(&unconfirmed_tx_ids)
        .execute(&mut **db_tx)
        .await?;

    Ok((conf_times, old_cell_ids_by_outpoint))
}

async fn upsert_lock_script(
    db_tx: &mut Transaction<'_, Postgres>,
    ls: &ParsedScript,
    cache: &mut HashMap<String, i64>,
) -> Result<i64> {
    if let Some(&id) = cache.get(&ls.script_hash_hex) {
        return Ok(id);
    }
    if let Some(existing) = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM lock_scripts WHERE script_hash = $1 LIMIT 1",
    )
    .bind(&ls.script_hash_hex)
    .fetch_optional(&mut **db_tx)
    .await?
    {
        cache.insert(ls.script_hash_hex.clone(), existing);
        return Ok(existing);
    }
    let inserted: Option<i64> = sqlx::query_scalar(
        "INSERT INTO lock_scripts (args, code_hash, hash_type, script_hash, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, NOW(), NOW()) \
         ON CONFLICT (script_hash) DO NOTHING \
         RETURNING id",
    )
    .bind(&ls.args_hex)
    .bind(&ls.code_hash_bytes)
    .bind(&ls.hash_type)
    .bind(&ls.script_hash_hex)
    .fetch_optional(&mut **db_tx)
    .await
    .context("failed to insert lock_script")?;
    let id = match inserted {
        Some(id) => id,
        None => sqlx::query_scalar("SELECT id FROM lock_scripts WHERE script_hash = $1 LIMIT 1")
            .bind(&ls.script_hash_hex)
            .fetch_one(&mut **db_tx)
            .await
            .context("failed to load lock_script after conflict")?,
    };
    cache.insert(ls.script_hash_hex.clone(), id);
    Ok(id)
}

async fn upsert_type_script(
    db_tx: &mut Transaction<'_, Postgres>,
    ts: &ParsedScript,
    cache: &mut HashMap<String, i64>,
) -> Result<i64> {
    if let Some(&id) = cache.get(&ts.script_hash_hex) {
        return Ok(id);
    }
    if let Some(existing) = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM type_scripts WHERE script_hash = $1 LIMIT 1",
    )
    .bind(&ts.script_hash_hex)
    .fetch_optional(&mut **db_tx)
    .await?
    {
        cache.insert(ts.script_hash_hex.clone(), existing);
        return Ok(existing);
    }
    let inserted: Option<i64> = sqlx::query_scalar(
        "INSERT INTO type_scripts (args, code_hash, hash_type, script_hash, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, NOW(), NOW()) \
         ON CONFLICT (script_hash) DO NOTHING \
         RETURNING id",
    )
    .bind(&ts.args_hex)
    .bind(&ts.code_hash_bytes)
    .bind(&ts.hash_type)
    .bind(&ts.script_hash_hex)
    .fetch_optional(&mut **db_tx)
    .await
    .context("failed to insert type_script")?;
    let id = match inserted {
        Some(id) => id,
        None => sqlx::query_scalar("SELECT id FROM type_scripts WHERE script_hash = $1 LIMIT 1")
            .bind(&ts.script_hash_hex)
            .fetch_one(&mut **db_tx)
            .await
            .context("failed to load type_script after conflict")?,
    };
    cache.insert(ts.script_hash_hex.clone(), id);
    Ok(id)
}

async fn upsert_address(
    db_tx: &mut Transaction<'_, Postgres>,
    address_hash: &str,
    lock_hash_hex: &str,
    lock_script_id: i64,
    block_timestamp: i64,
    cache: &mut HashMap<String, i64>,
) -> Result<i64> {
    if let Some(&id) = cache.get(lock_hash_hex) {
        return Ok(id);
    }
    if let Some(row) = sqlx::query(
        "SELECT id, lock_script_id, block_timestamp FROM addresses WHERE lock_hash = $1 LIMIT 1",
    )
    .bind(lock_hash_hex.as_bytes())
    .fetch_optional(&mut **db_tx)
    .await?
    {
        let existing_id: i64 = row.try_get("id")?;
        let ls_id: Option<i64> = row.try_get("lock_script_id")?;
        let bts: Option<i64> = row.try_get("block_timestamp")?;
        if ls_id.is_some() && bts.is_some() {
            cache.insert(lock_hash_hex.to_string(), existing_id);
            return Ok(existing_id);
        }
    }
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO addresses (address_hash, lock_hash, lock_script_id, block_timestamp, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, NOW(), NOW()) \
         ON CONFLICT (lock_hash) DO UPDATE SET \
            address_hash = EXCLUDED.address_hash, \
            lock_script_id = COALESCE(addresses.lock_script_id, EXCLUDED.lock_script_id), \
            block_timestamp = COALESCE(addresses.block_timestamp, EXCLUDED.block_timestamp), \
            updated_at = NOW() \
         RETURNING id",
    )
    .bind(address_hash.as_bytes())
    .bind(lock_hash_hex.as_bytes())
    .bind(lock_script_id)
    .bind(block_timestamp)
    .fetch_one(&mut **db_tx)
    .await
    .context("failed to upsert address")?;
    cache.insert(lock_hash_hex.to_string(), id);
    Ok(id)
}

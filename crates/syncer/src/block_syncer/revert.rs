use crate::block_syncer::contracts::{reconcile_reverted_preexisting_contracts, revert_contracts};
use crate::block_syncer::dao::revert_dao;
use crate::block_syncer::delta::{
    apply_address_deltas, apply_table_record_counts, AddressDelta, BlockSyncOutcome,
    ConsumedCellInfo, CreatedCellInfo, Direction, LocalBlockTip, CELL_STATUS_DEAD,
    CELL_STATUS_LIVE, RECEIVED_TX_FEE_PENDING, REWARD_STATUS_PENDING,
};
use crate::block_syncer::stats::delete_epoch_statistic;
use crate::block_syncer::tokens::revert_tokens;
use crate::block_syncer::udt::{revert_udt_and_metadata_rows, sync_udt_accounts_and_totals};
use crate::cell_classifier::CellType;
use crate::codecs::{base_reward, decode_hex_bytea};
use crate::tx_parser::ParsedScript;
use anyhow::{Context, Result};
use bigdecimal::BigDecimal;
use ckb_explorer_core::Config;
use sqlx::{PgConnection, Row};
use std::collections::{HashMap, HashSet};

/// Losslessly revert `tip` (the current local tip block) inside a single PostgreSQL transaction.
/// Reconstructs exact forward deltas directly from PostgreSQL rows and projects them in
/// `Direction::Backward` so `revert(apply(DB, Block)) == DB`.
pub async fn revert_tip_block(
    conn: &mut PgConnection,
    cfg: &Config,
    tip: &LocalBlockTip,
) -> Result<BlockSyncOutcome> {
    let mut db_tx = sqlx::Connection::begin(&mut *conn)
        .await
        .context("failed to begin PG transaction for revert_tip_block")?;

    // 0. Acquire an exclusive row lock on the tip block BEFORE reading/deleting child tables or
    //    rewinding `sync_watermarks`. This strictly serializes `revert_tip_block` against
    //    `worker`'s `FOR KEY SHARE` commits (`bitcoin_detect` / `cota_fetch`) on `blocks(id = tip.id)`
    //    so in-flight external RPC workers can never slip between Step 10 and Step 16.
    sqlx::query("SELECT id FROM blocks WHERE id = $1 FOR UPDATE")
        .bind(tip.id)
        .fetch_optional(&mut *db_tx)
        .await
        .context("failed to lock tip block row FOR UPDATE")?;

    // 1. Load tip block's transactions (id, is_cellbase, tx_index).
    let tx_rows = sqlx::query(
        "SELECT id, is_cellbase, COALESCE(tx_index, 0) AS tx_index \
         FROM ckb_transactions \
         WHERE block_id = $1 \
         ORDER BY tx_index ASC",
    )
    .bind(tip.id)
    .fetch_all(&mut *db_tx)
    .await
    .context("failed to load tip block transactions")?;

    let mut tip_tx_ids: Vec<i64> = Vec::with_capacity(tx_rows.len());
    let mut normal_tx_count: i64 = 0;
    let mut tx_index_by_id: HashMap<i64, i32> = HashMap::with_capacity(tx_rows.len());
    for r in &tx_rows {
        let id: i64 = r.try_get("id")?;
        let is_cb: bool = r.try_get("is_cellbase")?;
        let tx_idx: i32 = r.try_get("tx_index")?;
        tip_tx_ids.push(id);
        tx_index_by_id.insert(id, tx_idx);
        if !is_cb {
            normal_tx_count += 1;
        }
    }

    // 2. Reconstruct all created cells (`cell_outputs WHERE block_id = tip.id`).
    //    Also join `cell_data` only for `OmigaInscriptionInfo` cells so reorg cleanup knows
    //    the exact `udt_hash` created by a reverted inscription info output.
    let created_rows = sqlx::query(
        "SELECT co.id, co.ckb_transaction_id, co.tx_hash, co.cell_index, \
                co.capacity::bigint AS capacity, \
                COALESCE(co.occupied_capacity, 0)::bigint AS occupied_capacity, \
                COALESCE(co.cell_type, 0) AS cell_type, co.address_id::bigint AS address_id, \
                co.lock_script_id, co.type_script_id, co.type_hash, co.data_hash, \
                COALESCE(co.dao, '') AS dao, co.udt_amount, \
                ls.code_hash AS lock_code_hash, COALESCE(ls.hash_type, 'type') AS lock_hash_type, \
                ts.code_hash AS type_code_hash, ts.hash_type AS type_hash_type, ts.args AS type_args, \
                cd.data AS omiga_data \
         FROM cell_outputs co \
         LEFT JOIN lock_scripts ls ON ls.id = co.lock_script_id \
         LEFT JOIN type_scripts ts ON ts.id = co.type_script_id \
         LEFT JOIN cell_data cd ON cd.cell_output_id = co.id AND co.cell_type = $2 \
         WHERE co.block_id = $1",
    )
    .bind(BigDecimal::from(tip.id))
    .bind(CellType::OmigaInscriptionInfo as i32)
    .fetch_all(&mut *db_tx)
    .await
    .context("failed to load tip created cells")?;

    let mut created_cells: Vec<CreatedCellInfo> = Vec::with_capacity(created_rows.len());
    let mut created_cell_ids: Vec<i64> = Vec::with_capacity(created_rows.len());
    let mut address_deltas: HashMap<i64, AddressDelta> = HashMap::new();

    for r in created_rows {
        let id: i64 = r.try_get("id")?;
        let tx_id: i64 = r.try_get("ckb_transaction_id")?;
        let tx_hash_bytes: Vec<u8> = r.try_get("tx_hash")?;
        let tx_hash_hex = format!("0x{}", hex::encode(&tx_hash_bytes));
        let cell_index: i32 = r.try_get("cell_index")?;
        let capacity: i64 = r.try_get("capacity")?;
        let occupied_capacity: i64 = r.try_get("occupied_capacity")?;
        let cell_type = CellType::from_i32(r.try_get("cell_type")?);
        let address_id: i64 = r.try_get("address_id")?;
        let lock_script_id: i64 = r.try_get::<Option<i64>, _>("lock_script_id")?.unwrap_or(0);
        let type_script_id: Option<i64> = r.try_get("type_script_id")?;
        let type_hash: Option<String> = r.try_get("type_hash")?;
        let data_hash_hex = r
            .try_get::<Option<Vec<u8>>, _>("data_hash")?
            .map(|b| decode_hex_bytea(&b));
        let lock_code_hash_hex = r
            .try_get::<Option<Vec<u8>>, _>("lock_code_hash")?
            .map(|b| format!("0x{}", hex::encode(&b)))
            .unwrap_or_default();
        let lock_hash_type: String = r.try_get("lock_hash_type")?;
        let type_script = match (
            r.try_get::<Option<Vec<u8>>, _>("type_code_hash")?,
            r.try_get::<Option<String>, _>("type_hash_type")?,
            r.try_get::<Option<String>, _>("type_args")?,
            type_hash.clone(),
        ) {
            (Some(ch), Some(ht), Some(args), Some(sh)) => Some(ParsedScript {
                code_hash_hex: format!("0x{}", hex::encode(&ch)),
                code_hash_bytes: ch,
                hash_type: ht,
                args_hex: args,
                script_hash_hex: sh,
            }),
            _ => None,
        };

        let ad = address_deltas.entry(address_id).or_default();
        ad.balance += capacity as i128;
        ad.live_cells_count += 1;
        if type_hash.is_some() || data_hash_hex.is_some() {
            ad.balance_occupied += capacity as i128;
        }

        created_cell_ids.push(id);
        created_cells.push(CreatedCellInfo {
            id,
            ckb_transaction_id: tx_id,
            tx_index: tx_index_by_id.get(&tx_id).copied().unwrap_or(0),
            tx_hash_bytes,
            tx_hash_hex,
            cell_index,
            capacity,
            occupied_capacity,
            cell_type,
            address_id,
            address_hash: String::new(),
            lock_script_id,
            lock_code_hash_hex,
            lock_hash_type,
            type_script_id,
            type_hash,
            type_script,
            udt_amount: r.try_get("udt_amount")?,
            data_hash_hex,
            data_bytes: r.try_get("omiga_data")?,
            block_id: tip.id,
            block_timestamp: tip.timestamp,
            dao: r.try_get("dao")?,
        });
    }

    // 3. Reconstruct all consumed cells (`cell_outputs WHERE consumed_by_id = ANY(tip_tx_ids)`).
    let consumed_cells = if tip_tx_ids.is_empty() {
        Vec::new()
    } else {
        let tip_tx_ids_bd: Vec<BigDecimal> = tip_tx_ids.iter().map(|&id| BigDecimal::from(id)).collect();
        let consumed_rows = sqlx::query(
            "SELECT co.id, co.block_id::bigint AS prev_block_id, co.ckb_transaction_id AS prev_tx_id, \
                    co.cell_index, co.consumed_by_id::bigint AS spending_tx_id, \
                    co.capacity::bigint AS capacity, \
                    COALESCE(co.occupied_capacity, 0)::bigint AS occupied_capacity, \
                    COALESCE(co.cell_type, 0) AS cell_type, co.address_id::bigint AS address_id, \
                    co.lock_script_id, co.type_script_id, co.type_hash, co.data_hash, \
                    COALESCE(co.dao, '') AS dao, \
                    ls.code_hash AS lock_code_hash, COALESCE(ls.hash_type, 'type') AS lock_hash_type, \
                    ts.code_hash AS type_code_hash, ts.hash_type AS type_hash_type, ts.args AS type_args \
             FROM cell_outputs co \
             LEFT JOIN lock_scripts ls ON ls.id = co.lock_script_id \
             LEFT JOIN type_scripts ts ON ts.id = co.type_script_id \
             WHERE co.status = $2 AND co.consumed_by_id = ANY($1)",
        )
        .bind(&tip_tx_ids_bd)
        .bind(CELL_STATUS_DEAD)
        .fetch_all(&mut *db_tx)
        .await
        .context("failed to load tip consumed cells")?;

        let mut list = Vec::with_capacity(consumed_rows.len());
        for r in consumed_rows {
            let prev_cell_id: i64 = r.try_get("id")?;
            let prev_block_id: i64 = r.try_get("prev_block_id")?;
            let prev_tx_id: i64 = r.try_get("prev_tx_id")?;
            let prev_cell_index: i32 = r.try_get("cell_index")?;
            let spending_tx_id: i64 = r.try_get("spending_tx_id")?;
            let capacity: i64 = r.try_get("capacity")?;
            let occupied_capacity: i64 = r.try_get("occupied_capacity")?;
            let cell_type = CellType::from_i32(r.try_get("cell_type")?);
            let address_id: i64 = r.try_get("address_id")?;
            let lock_script_id: i64 = r.try_get::<Option<i64>, _>("lock_script_id")?.unwrap_or(0);
            let type_script_id: Option<i64> = r.try_get("type_script_id")?;
            let type_hash: Option<String> = r.try_get("type_hash")?;
            let data_hash_hex = r
                .try_get::<Option<Vec<u8>>, _>("data_hash")?
                .map(|b| decode_hex_bytea(&b));
            let lock_code_hash_hex = r
                .try_get::<Option<Vec<u8>>, _>("lock_code_hash")?
                .map(|b| format!("0x{}", hex::encode(&b)))
                .unwrap_or_default();
            let lock_hash_type: String = r.try_get("lock_hash_type")?;
            let type_code_hash_hex = r
                .try_get::<Option<Vec<u8>>, _>("type_code_hash")?
                .map(|b| format!("0x{}", hex::encode(&b)));
            let type_hash_type: Option<String> = r.try_get("type_hash_type")?;
            let type_args_hex: Option<String> = r.try_get("type_args")?;

            let ad = address_deltas.entry(address_id).or_default();
            ad.balance -= capacity as i128;
            ad.live_cells_count -= 1;
            if type_hash.is_some() || data_hash_hex.is_some() {
                ad.balance_occupied -= capacity as i128;
            }

            list.push(ConsumedCellInfo {
                prev_cell_id,
                prev_block_id,
                prev_tx_id,
                prev_cell_index,
                spending_tx_id,
                spending_tx_index: tx_index_by_id.get(&spending_tx_id).copied().unwrap_or(0),
                input_index: 0,
                capacity,
                occupied_capacity,
                cell_type,
                address_id,
                lock_script_id,
                lock_code_hash_hex,
                lock_hash_type,
                type_script_id,
                type_hash,
                type_code_hash_hex,
                type_hash_type,
                type_args_hex,
                data_hash_hex,
                dao: r.try_get("dao")?,
                data_bytes: None,
            });
        }
        list
    };

    // 4. Reconstruct `account_books` counts per address.
    if !tip_tx_ids.is_empty() {
        let ab_rows = sqlx::query(
            "SELECT address_id, COUNT(*)::bigint AS cnt \
             FROM account_books \
             WHERE ckb_transaction_id = ANY($1) \
             GROUP BY address_id",
        )
        .bind(&tip_tx_ids)
        .fetch_all(&mut *db_tx)
        .await?;
        for r in ab_rows {
            let aid: i64 = r.try_get("address_id")?;
            let cnt: i64 = r.try_get("cnt")?;
            address_deltas.entry(aid).or_default().ckb_transactions_count += cnt;
        }
    }

    // 5. Reconstruct `mining_infos` and delete tip's mining_info rows.
    let miner_rows: Vec<i64> =
        sqlx::query_scalar("SELECT address_id FROM mining_infos WHERE block_id = $1 AND address_id IS NOT NULL")
            .bind(tip.id)
            .fetch_all(&mut *db_tx)
            .await?;
    for aid in miner_rows {
        address_deltas.entry(aid).or_default().mined_blocks_count += 1;
    }
    sqlx::query("DELETE FROM mining_infos WHERE block_id = $1")
        .bind(tip.id)
        .execute(&mut *db_tx)
        .await?;

    // 6. Revert NervosDAO events (populates forward-signed dao_deposit/interest into `address_deltas`).
    revert_dao(
        &mut db_tx,
        tip.id,
        &tip_tx_ids,
        &consumed_cells,
        &mut address_deltas,
    )
    .await?;

    // 7. Apply exact `-delta` to `addresses` using the identical symmetric SQL helper!
    apply_address_deltas(&mut db_tx, &address_deltas, Direction::Backward).await?;

    // 8. Revert `contracts` counters BEFORE deleting `cell_dependencies` and `cell_outputs`.
    //    Capture pre-existing contracts referenced by this block's cell_dependencies so we can
    //    clean up first-discovered rows or reverted role-flips once cell_dependencies are deleted.
    let preexisting_dep_contract_ids: Vec<i64> = if tip_tx_ids.is_empty() {
        Vec::new()
    } else {
        sqlx::query_scalar(
            "SELECT DISTINCT c.id \
             FROM cell_dependencies cd \
             JOIN cell_deps_out_points cdop ON cdop.contract_cell_id = cd.contract_cell_id \
             JOIN contracts c ON c.deployed_cell_output_id = cdop.deployed_cell_output_id \
             WHERE cd.ckb_transaction_id = ANY($1) \
               AND NOT (c.deployed_cell_output_id = ANY($2))",
        )
        .bind(&tip_tx_ids)
        .bind(&created_cell_ids)
        .fetch_all(&mut *db_tx)
        .await?
    };

    let reverted_dep_contract_cell_ids: Vec<i64> = if tip_tx_ids.is_empty() {
        Vec::new()
    } else {
        sqlx::query_scalar(
            "SELECT DISTINCT contract_cell_id \
             FROM cell_dependencies \
             WHERE ckb_transaction_id = ANY($1)",
        )
        .bind(&tip_tx_ids)
        .fetch_all(&mut *db_tx)
        .await?
    };

    revert_contracts(&mut db_tx, &tip_tx_ids, &created_cells, &consumed_cells).await?;
    if !created_cell_ids.is_empty() {
        // Split into two index-backed DELETEs on `index_cell_deps_out_points_on_contract_cell_id_deployed_cell_id`
        // (avoiding `OR deployed_cell_output_id = ANY($1)` which full-scanned `cell_deps_out_points` on reorgs).
        // Any row referencing a cell created in this reverted block could only have been inserted via this
        // block's `reverted_dep_contract_cell_ids`.
        sqlx::query("DELETE FROM cell_deps_out_points WHERE contract_cell_id = ANY($1)")
            .bind(&created_cell_ids)
            .execute(&mut *db_tx)
            .await?;
        if !reverted_dep_contract_cell_ids.is_empty() {
            sqlx::query(
                "DELETE FROM cell_deps_out_points \
                 WHERE contract_cell_id = ANY($1) AND deployed_cell_output_id = ANY($2)",
            )
            .bind(&reverted_dep_contract_cell_ids)
            .bind(&created_cell_ids)
            .execute(&mut *db_tx)
            .await?;
        }
        sqlx::query(
            "DELETE FROM ssri_contracts \
             WHERE contract_id IN ( \
                 SELECT id FROM contracts WHERE deployed_cell_output_id = ANY($1) \
             )",
        )
        .bind(&created_cell_ids)
        .execute(&mut *db_tx)
        .await?;
        sqlx::query("DELETE FROM contracts WHERE deployed_cell_output_id = ANY($1)")
            .bind(&created_cell_ids)
            .execute(&mut *db_tx)
            .await?;
    }

    // 9. Remove `epoch_statistics` if reverting a block from that epoch.
    delete_epoch_statistic(&mut db_tx, tip.epoch).await?;

    // 10. Delete `cell_data` for created cells (fixes Ruby orphan leak), child tables, created `cell_outputs`,
    //     and resurrect consumed `cell_outputs` (dead -> live).
    if !created_cell_ids.is_empty() {
        sqlx::query("DELETE FROM cell_data WHERE cell_output_id = ANY($1)")
            .bind(&created_cell_ids)
            .execute(&mut *db_tx)
            .await?;
    }
    if !tip_tx_ids.is_empty() {
        sqlx::query("DELETE FROM cell_inputs WHERE ckb_transaction_id = ANY($1)")
            .bind(&tip_tx_ids)
            .execute(&mut *db_tx)
            .await?;
        sqlx::query("DELETE FROM witnesses WHERE ckb_transaction_id = ANY($1)")
            .bind(&tip_tx_ids)
            .execute(&mut *db_tx)
            .await?;
        sqlx::query("DELETE FROM header_dependencies WHERE ckb_transaction_id = ANY($1)")
            .bind(&tip_tx_ids)
            .execute(&mut *db_tx)
            .await?;
        sqlx::query("DELETE FROM cell_dependencies WHERE ckb_transaction_id = ANY($1)")
            .bind(&tip_tx_ids)
            .execute(&mut *db_tx)
            .await?;
        sqlx::query("DELETE FROM account_books WHERE ckb_transaction_id = ANY($1)")
            .bind(&tip_tx_ids)
            .execute(&mut *db_tx)
            .await?;
        sqlx::query("DELETE FROM udt_transactions WHERE ckb_transaction_id = ANY($1)")
            .bind(&tip_tx_ids)
            .execute(&mut *db_tx)
            .await?;
        sqlx::query("DELETE FROM address_udt_transactions WHERE ckb_transaction_id = ANY($1)")
            .bind(&tip_tx_ids)
            .execute(&mut *db_tx)
            .await?;
        // Clean up any Bitcoin/RGB++ index rows derived from reverted transactions,
        // and restore prior-block bitcoin_vouts referenced by reverted bitcoin_vins.
        let spent_vout_ids: Vec<i64> = sqlx::query_scalar(
            "SELECT DISTINCT previous_bitcoin_vout_id FROM bitcoin_vins \
             WHERE ckb_transaction_id = ANY($1) AND previous_bitcoin_vout_id IS NOT NULL",
        )
        .bind(&tip_tx_ids)
        .fetch_all(&mut *db_tx)
        .await?;
        // Collect affected bitcoin_address_ids BEFORE deleting bitcoin_vouts so we can delete
        // `btc_account_books` via `index_btc_account_books_on_bitcoin_address_id` (and skip
        // completely on non-BTC blocks instead of full-scanning `btc_account_books`).
        let affected_btc_addr_ids: Vec<i64> = sqlx::query_scalar(
            "SELECT DISTINCT bitcoin_address_id FROM bitcoin_vouts \
             WHERE (ckb_transaction_id = ANY($1) OR id = ANY($2)) \
               AND bitcoin_address_id IS NOT NULL",
        )
        .bind(&tip_tx_ids)
        .bind(&spent_vout_ids)
        .fetch_all(&mut *db_tx)
        .await?;
        if !spent_vout_ids.is_empty() {
            sqlx::query(
                "UPDATE bitcoin_vouts SET status = 0, consumed_by_id = NULL, updated_at = NOW() \
                 WHERE id = ANY($1)",
            )
            .bind(&spent_vout_ids)
            .execute(&mut *db_tx)
            .await?;
        }
        sqlx::query("DELETE FROM bitcoin_vins WHERE ckb_transaction_id = ANY($1)")
            .bind(&tip_tx_ids)
            .execute(&mut *db_tx)
            .await?;
        sqlx::query("DELETE FROM bitcoin_vouts WHERE ckb_transaction_id = ANY($1)")
            .bind(&tip_tx_ids)
            .execute(&mut *db_tx)
            .await?;
        sqlx::query("DELETE FROM bitcoin_transfers WHERE ckb_transaction_id = ANY($1)")
            .bind(&tip_tx_ids)
            .execute(&mut *db_tx)
            .await?;
        sqlx::query("DELETE FROM bitcoin_annotations WHERE ckb_transaction_id = ANY($1)")
            .bind(&tip_tx_ids)
            .execute(&mut *db_tx)
            .await?;
        if !affected_btc_addr_ids.is_empty() {
            sqlx::query(
                "DELETE FROM btc_account_books \
                 WHERE bitcoin_address_id = ANY($1) AND ckb_transaction_id = ANY($2)",
            )
            .bind(&affected_btc_addr_ids)
            .bind(&tip_tx_ids)
            .execute(&mut *db_tx)
            .await?;
        }
    }
    sqlx::query("DELETE FROM uncle_blocks WHERE block_id = $1")
        .bind(tip.id)
        .execute(&mut *db_tx)
        .await?;
    sqlx::query("DELETE FROM block_statistics WHERE block_number = $1")
        .bind(tip.number)
        .execute(&mut *db_tx)
        .await?;

    // Rewind worker block watermarks if `sync_watermarks` table exists so replacement blocks
    // at height `tip.number` are never skipped by `bitcoin_detect` / `cota_fetch`.
    let has_watermarks: bool =
        sqlx::query_scalar("SELECT to_regclass('public.sync_watermarks') IS NOT NULL")
            .fetch_one(&mut *db_tx)
            .await
            .unwrap_or(false);
    if has_watermarks {
        let rewind_to = tip.number - 1;
        sqlx::query(
            "UPDATE sync_watermarks \
             SET last_block_number = $1, updated_at = NOW() \
             WHERE task_name IN ('bitcoin_transaction_detect', 'cota_fetch') \
               AND last_block_number >= $2",
        )
        .bind(rewind_to)
        .bind(tip.number)
        .execute(&mut *db_tx)
        .await?;
    }

    // Delete tip's created cell_outputs FIRST so intra-block created+spent cells are NEVER resurrected!
    sqlx::query("DELETE FROM cell_outputs WHERE block_id = $1")
        .bind(BigDecimal::from(tip.id))
        .execute(&mut *db_tx)
        .await?;

    // Resurrect cells from earlier blocks that were consumed by tip's transactions (PG routes dead -> live).
    if !tip_tx_ids.is_empty() {
        let tip_tx_ids_bd: Vec<BigDecimal> =
            tip_tx_ids.iter().map(|&id| BigDecimal::from(id)).collect();
        sqlx::query(
            "UPDATE cell_outputs \
             SET status = $1, consumed_by_id = NULL, consumed_block_timestamp = NULL, updated_at = NOW() \
             WHERE status = $3 AND consumed_by_id = ANY($2)",
        )
        .bind(CELL_STATUS_LIVE)
        .bind(&tip_tx_ids_bd)
        .bind(CELL_STATUS_DEAD)
        .execute(&mut *db_tx)
        .await?;
    }

    // 11. Reconcile pre-existing contracts (cleanup first-discovered rows / reverted role flips)
    //     and revert tokens AFTER cell resurrection so transferred/burned items restore from live cells!
    let mut reverted_script_code_hashes: HashSet<Vec<u8>> = HashSet::new();
    for c in &created_cells {
        if let Ok(b) = hex::decode(c.lock_code_hash_hex.trim_start_matches("0x")) {
            if b.len() == 32 {
                reverted_script_code_hashes.insert(b);
            }
        }
        if let Some(ts) = &c.type_script {
            reverted_script_code_hashes.insert(ts.code_hash_bytes.clone());
        }
    }
    for c in &consumed_cells {
        if let Ok(b) = hex::decode(c.lock_code_hash_hex.trim_start_matches("0x")) {
            if b.len() == 32 {
                reverted_script_code_hashes.insert(b);
            }
        }
        if let Some(tch) = &c.type_code_hash_hex {
            if let Ok(b) = hex::decode(tch.trim_start_matches("0x")) {
                if b.len() == 32 {
                    reverted_script_code_hashes.insert(b);
                }
            }
        }
    }
    reconcile_reverted_preexisting_contracts(
        &mut db_tx,
        &preexisting_dep_contract_ids,
        &reverted_dep_contract_cell_ids,
        &reverted_script_code_hashes,
    )
    .await?;
    revert_tokens(&mut db_tx, &tip_tx_ids).await?;

    // 12. Revert `udt_accounts`, `udts` aggregate totals, and newly-created/upgraded metadata rows.
    sync_udt_accounts_and_totals(
        &mut db_tx,
        &created_cells,
        &consumed_cells,
        Direction::Backward,
    )
    .await?;
    revert_udt_and_metadata_rows(&mut db_tx, cfg, &created_cells).await?;

    // 13. Delete committed `ckb_transactions` for tip block.
    sqlx::query("DELETE FROM ckb_transactions WHERE block_id = $1")
        .bind(tip.id)
        .execute(&mut *db_tx)
        .await?;

    // 14. Revert `target_block` (`number - (proposal_window + 1)`) back to pre-reward pending state.
    let target_num = tip.number - (cfg.proposal_window as i64) - 1;
    if target_num >= 1 {
        let target_row = sqlx::query(
            "SELECT epoch, COALESCE(start_number, 0)::bigint AS start_number, \
                    COALESCE(length, 0)::bigint AS length \
             FROM blocks WHERE number = $1 LIMIT 1",
        )
        .bind(target_num)
        .fetch_optional(&mut *db_tx)
        .await?;
        if let Some(tr) = target_row {
            let t_epoch: i64 = tr.try_get("epoch")?;
            let t_start: i64 = tr.try_get("start_number")?;
            let t_len: i64 = tr.try_get("length")?;
            let orig_base = base_reward(
                target_num as u64,
                t_epoch as u64,
                t_start as u64,
                t_len as u64,
            );
            sqlx::query(
                "UPDATE blocks SET \
                    reward = $2, \
                    primary_reward = $2, \
                    secondary_reward = 0, \
                    proposal_reward = NULL, \
                    commit_reward = NULL, \
                    reward_status = $3, \
                    received_tx_fee = 0, \
                    received_tx_fee_status = $4, \
                    updated_at = NOW() \
                 WHERE number = $1",
            )
            .bind(target_num)
            .bind(BigDecimal::from(orig_base))
            .bind(REWARD_STATUS_PENDING)
            .bind(RECEIVED_TX_FEE_PENDING)
            .execute(&mut *db_tx)
            .await?;
        }
    }

    // 15. Decrement `table_record_counts`.
    apply_table_record_counts(&mut db_tx, normal_tx_count, Direction::Backward).await?;

    // 16. Archive tip block into `forked_blocks`, record `forked_events`, and delete from `blocks`.
    sqlx::query(
        "INSERT INTO forked_blocks \
            (block_hash, number, parent_hash, timestamp, transactions_root, proposals_hash, \
             uncles_count, extra_hash, uncle_block_hashes, version, proposals, proposals_count, \
             cell_consumed, miner_hash, miner_lock_hash, miner_message, reward, primary_reward, \
             secondary_reward, total_transaction_fee, ckb_transactions_count, total_cell_capacity, \
             dao, epoch, start_number, length, compact_target, difficulty, nonce, block_time, \
             block_size, median_timestamp, reward_status, received_tx_fee, received_tx_fee_status, \
             target_block_reward_status, live_cell_changes, proposal_reward, commit_reward, \
             address_ids, cycles, ckb_node_version, extension, created_at, updated_at) \
         SELECT block_hash, number, parent_hash, timestamp, transactions_root, proposals_hash, \
                uncles_count, extra_hash, uncle_block_hashes, version, proposals, proposals_count, \
                cell_consumed, miner_hash, miner_lock_hash, miner_message, reward, primary_reward, \
                secondary_reward, total_transaction_fee, ckb_transactions_count, total_cell_capacity, \
                dao, epoch, start_number, length, compact_target, difficulty, nonce, block_time, \
                block_size::integer, median_timestamp, reward_status, received_tx_fee, \
                received_tx_fee_status, target_block_reward_status, live_cell_changes, \
                proposal_reward, commit_reward, address_ids, cycles, ckb_node_version, extension, \
                created_at, NOW() \
         FROM blocks WHERE id = $1",
    )
    .bind(tip.id)
    .execute(&mut *db_tx)
    .await
    .context("failed to archive tip block into forked_blocks")?;

    sqlx::query(
        "INSERT INTO forked_events (block_number, epoch_number, block_timestamp, status, created_at, updated_at) \
         VALUES ($1, $2, $3, 0, NOW(), NOW())",
    )
    .bind(BigDecimal::from(tip.number))
    .bind(BigDecimal::from(tip.epoch))
    .bind(BigDecimal::from(tip.timestamp))
    .execute(&mut *db_tx)
    .await
    .context("failed to insert forked_event")?;

    sqlx::query("DELETE FROM blocks WHERE id = $1")
        .bind(tip.id)
        .execute(&mut *db_tx)
        .await
        .context("failed to delete reverted block")?;

    db_tx
        .commit()
        .await
        .with_context(|| format!("failed to commit revert of block {}", tip.number))?;

    Ok(BlockSyncOutcome {
        direction: Direction::Backward,
        block_number: tip.number,
        block_hash: tip.block_hash_hex.clone(),
        tx_count: tip_tx_ids.len(),
        created_cells: created_cells.len(),
        consumed_cells: consumed_cells.len(),
    })
}

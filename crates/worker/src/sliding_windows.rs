use crate::watermarks::decode_hex_bytea;
use anyhow::{Context, Result};
use bigdecimal::BigDecimal;
use sqlx::{PgPool, Row};

/// Refresh `udts.h24_ckb_transactions_count` in one set-based SQL update (replaces `UpdateH24CkbTransactionsCountOnUdtsWorker`).
pub async fn refresh_udts_h24(pool: &PgPool) -> Result<u64> {
    let cutoff_ms = chrono::Utc::now().timestamp_millis() - 24 * 3600 * 1000;
    let res = sqlx::query(
        "WITH counts AS ( \
            SELECT ut.udt_id, COUNT(*)::bigint AS cnt \
            FROM udt_transactions ut \
            JOIN ckb_transactions ct ON ct.id = ut.ckb_transaction_id \
            WHERE ct.tx_status = 2 AND ct.block_timestamp >= $1 \
            GROUP BY ut.udt_id \
         ) \
         UPDATE udts u SET \
            h24_ckb_transactions_count = COALESCE(c.cnt, 0), \
            updated_at = NOW() \
         FROM (SELECT u2.id, counts.cnt FROM udts u2 LEFT JOIN counts ON counts.udt_id = u2.id) c \
         WHERE u.id = c.id \
           AND COALESCE(u.h24_ckb_transactions_count, 0) IS DISTINCT FROM COALESCE(c.cnt, 0)",
    )
    .bind(cutoff_ms)
    .execute(pool)
    .await
    .context("failed to refresh udts.h24_ckb_transactions_count")?;
    Ok(res.rows_affected())
}

/// Refresh `token_collections.h24_ckb_transactions_count` across the full 24h window
/// (replaces `UpdateH24CkbTransactionsCountOnCollectionsWorker` and fixes Ruby's bug that zeroed
/// collections idle between 1h and 24h).
pub async fn refresh_token_collections_h24(pool: &PgPool) -> Result<u64> {
    let cutoff_ms = chrono::Utc::now().timestamp_millis() - 24 * 3600 * 1000;
    let res = sqlx::query(
        "WITH counts AS ( \
            SELECT ti.collection_id, COUNT(DISTINCT tt.transaction_id)::bigint AS cnt \
            FROM token_transfers tt \
            JOIN token_items ti ON ti.id = tt.item_id \
            JOIN ckb_transactions ct ON ct.id = tt.transaction_id \
            WHERE ct.tx_status = 2 AND ct.block_timestamp >= $1 \
            GROUP BY ti.collection_id \
         ) \
         UPDATE token_collections tc SET \
            h24_ckb_transactions_count = COALESCE(c.cnt, 0), \
            updated_at = NOW() \
         FROM ( \
            SELECT tc2.id, counts.cnt FROM token_collections tc2 \
            LEFT JOIN counts ON counts.collection_id = tc2.id \
         ) c \
         WHERE tc.id = c.id \
           AND COALESCE(tc.h24_ckb_transactions_count, 0) IS DISTINCT FROM COALESCE(c.cnt, 0)",
    )
    .bind(cutoff_ms)
    .execute(pool)
    .await
    .context("failed to refresh token_collections.h24_ckb_transactions_count")?;
    Ok(res.rows_affected())
}

/// Refresh `contracts.{h24_ckb_transactions_count, addresses_count, referring_cells_count, total_referring_cells_capacity, ckb_transactions_count}`
/// for all live verified contracts (replaces `ContractStatisticWorker`).
pub async fn refresh_contracts_stats(pool: &PgPool) -> Result<usize> {
    let cutoff_ms = chrono::Utc::now().timestamp_millis() - 24 * 3600 * 1000;
    let contracts = sqlx::query(
        "SELECT c.id, c.deployed_cell_output_id, c.type_hash, c.data_hash, \
                COALESCE(c.is_lock_script, false) AS is_lock, \
                COALESCE(c.is_type_script, false) AS is_type \
         FROM contracts c \
         JOIN cell_outputs co ON co.id = c.deployed_cell_output_id \
         WHERE c.verified = true AND co.status = 0",
    )
    .fetch_all(pool)
    .await
    .context("failed to query live verified contracts")?;

    let mut updated = 0usize;
    for row in contracts {
        let cid: i64 = row.try_get("id")?;
        let deployed_id: i64 = row.try_get("deployed_cell_output_id")?;
        let type_hash: Option<Vec<u8>> = row.try_get("type_hash")?;
        let data_hash: Option<Vec<u8>> = row.try_get("data_hash")?;
        let is_lock: bool = row.try_get("is_lock")?;
        let is_type: bool = row.try_get("is_type")?;

        // All contract_cell_ids pointing to this contract (direct code deps + dep_groups)
        let contract_cell_ids: Vec<i64> = sqlx::query_scalar(
            "SELECT DISTINCT contract_cell_id FROM cell_deps_out_points \
             WHERE deployed_cell_output_id = $1 AND contract_cell_id IS NOT NULL",
        )
        .bind(deployed_id)
        .fetch_all(pool)
        .await?;

        let (tx_count, h24_tx_count): (i64, i64) = if contract_cell_ids.is_empty() {
            (0, 0)
        } else {
            let total: i64 = sqlx::query_scalar(
                "SELECT COUNT(DISTINCT ckb_transaction_id)::bigint \
                 FROM cell_dependencies WHERE contract_cell_id = ANY($1)",
            )
            .bind(&contract_cell_ids)
            .fetch_one(pool)
            .await?;

            let h24: i64 = sqlx::query_scalar(
                "SELECT COUNT(DISTINCT cd.ckb_transaction_id)::bigint \
                 FROM cell_dependencies cd \
                 JOIN ckb_transactions ct ON ct.id = cd.ckb_transaction_id \
                 WHERE cd.contract_cell_id = ANY($1) \
                   AND ct.tx_status = 2 AND ct.block_timestamp >= $2",
            )
            .bind(&contract_cell_ids)
            .bind(cutoff_ms)
            .fetch_one(pool)
            .await?;
            (total, h24)
        };

        // Referring live cells stats (matching Contract.referring_cells_query: if is_lock -> lock, elsif is_type -> type)
        let mut raw_hashes: Vec<Vec<u8>> = Vec::new();
        for h in [type_hash, data_hash].into_iter().flatten() {
            let hex_s = decode_hex_bytea(&h);
            if let Ok(bin) = hex::decode(hex_s.trim_start_matches("0x")) {
                if bin.len() == 32 && !raw_hashes.contains(&bin) {
                    raw_hashes.push(bin);
                }
            }
        }

        let (ref_cells, ref_cap, addr_cnt): (i64, BigDecimal, i64) = if raw_hashes.is_empty() {
            (0, BigDecimal::from(0u8), 0)
        } else if is_lock {
            let r = sqlx::query(
                "SELECT COUNT(*)::bigint AS cnt, \
                        COALESCE(SUM(co.capacity), 0)::numeric(30,0) AS cap, \
                        COUNT(DISTINCT co.address_id)::bigint AS addrs \
                 FROM cell_outputs co \
                 JOIN lock_scripts ls ON ls.id = co.lock_script_id \
                 WHERE co.status = 0 AND ls.code_hash = ANY($1)",
            )
            .bind(&raw_hashes)
            .fetch_one(pool)
            .await?;
            (r.try_get("cnt")?, r.try_get("cap")?, r.try_get("addrs")?)
        } else if is_type {
            let r = sqlx::query(
                "SELECT COUNT(*)::bigint AS cnt, \
                        COALESCE(SUM(co.capacity), 0)::numeric(30,0) AS cap, \
                        COUNT(DISTINCT co.address_id)::bigint AS addrs \
                 FROM cell_outputs co \
                 JOIN type_scripts ts ON ts.id = co.type_script_id \
                 WHERE co.status = 0 AND ts.code_hash = ANY($1)",
            )
            .bind(&raw_hashes)
            .fetch_one(pool)
            .await?;
            (r.try_get("cnt")?, r.try_get("cap")?, r.try_get("addrs")?)
        } else {
            (0, BigDecimal::from(0u8), 0)
        };

        sqlx::query(
            "UPDATE contracts SET \
                ckb_transactions_count = $2, \
                h24_ckb_transactions_count = $3, \
                referring_cells_count = $4, \
                total_referring_cells_capacity = $5, \
                addresses_count = $6, \
                updated_at = NOW() \
             WHERE id = $1",
        )
        .bind(cid)
        .bind(BigDecimal::from(tx_count))
        .bind(h24_tx_count as i32)
        .bind(BigDecimal::from(ref_cells))
        .bind(&ref_cap)
        .bind(addr_cnt as i32)
        .execute(pool)
        .await?;
        updated += 1;
    }

    Ok(updated)
}

use crate::watermarks::{decode_hex_bytea, retry_on_deadlock};
use anyhow::{Context, Result};
use ckb_explorer_core::Config;
use ckb_explorer_syncer::codecs::{compute_token_collection_tags, compute_xudt_tags};
use sqlx::{PgPool, Row};

/// Refresh `udts.h24_ckb_transactions_count` in deterministic `id ASC` batches with `40P01` retry
/// (replaces `UpdateH24CkbTransactionsCountOnUdtsWorker`).
pub async fn refresh_udts_h24(pool: &PgPool) -> Result<u64> {
    let cutoff_ms = chrono::Utc::now().timestamp_millis() - 24 * 3600 * 1000;
    let changed: Vec<(i64, i64)> = sqlx::query_as(
        "WITH counts AS ( \
            SELECT ut.udt_id, COUNT(*)::bigint AS cnt \
            FROM udt_transactions ut \
            JOIN ckb_transactions ct ON ct.id = ut.ckb_transaction_id \
            WHERE ct.tx_status = 2 AND ct.block_timestamp >= $1 \
            GROUP BY ut.udt_id \
         ) \
         SELECT u.id, COALESCE(counts.cnt, 0) AS new_cnt \
         FROM udts u \
         LEFT JOIN counts ON counts.udt_id = u.id \
         WHERE COALESCE(u.h24_ckb_transactions_count, 0) IS DISTINCT FROM COALESCE(counts.cnt, 0) \
         ORDER BY u.id ASC",
    )
    .bind(cutoff_ms)
    .fetch_all(pool)
    .await
    .context("failed to compute udts.h24_ckb_transactions_count")?;

    let mut total_updated = 0u64;
    for chunk in changed.chunks(500) {
        let ids: Vec<i64> = chunk.iter().map(|(id, _)| *id).collect();
        let vals: Vec<i64> = chunk.iter().map(|(_, v)| *v).collect();
        let n = retry_on_deadlock(|| {
            let ids = &ids;
            let vals = &vals;
            async move {
                let res = sqlx::query(
                    "UPDATE udts u SET h24_ckb_transactions_count = v.cnt, updated_at = NOW() \
                     FROM (SELECT id, cnt FROM UNNEST($1::bigint[], $2::bigint[]) AS t(id, cnt) ORDER BY id ASC) v \
                     WHERE u.id = v.id \
                       AND COALESCE(u.h24_ckb_transactions_count, 0) IS DISTINCT FROM v.cnt",
                )
                .bind(ids)
                .bind(vals)
                .execute(pool)
                .await?;
                Ok(res.rows_affected())
            }
        })
        .await
        .context("failed to refresh udts.h24_ckb_transactions_count")?;
        total_updated += n;
    }
    Ok(total_updated)
}

/// Refresh `token_collections.h24_ckb_transactions_count` across the full 24h window
/// in deterministic `id ASC` batches with `40P01` retry
/// (replaces `UpdateH24CkbTransactionsCountOnCollectionsWorker` and fixes Ruby's bug that zeroed
/// collections idle between 1h and 24h).
pub async fn refresh_token_collections_h24(pool: &PgPool) -> Result<u64> {
    let cutoff_ms = chrono::Utc::now().timestamp_millis() - 24 * 3600 * 1000;
    let changed: Vec<(i64, i64)> = sqlx::query_as(
        "WITH counts AS ( \
            SELECT ti.collection_id, COUNT(DISTINCT tt.transaction_id)::bigint AS cnt \
            FROM token_transfers tt \
            JOIN token_items ti ON ti.id = tt.item_id \
            JOIN ckb_transactions ct ON ct.id = tt.transaction_id \
            WHERE ct.tx_status = 2 AND ct.block_timestamp >= $1 \
            GROUP BY ti.collection_id \
         ) \
         SELECT tc.id, COALESCE(counts.cnt, 0) AS new_cnt \
         FROM token_collections tc \
         LEFT JOIN counts ON counts.collection_id = tc.id \
         WHERE COALESCE(tc.h24_ckb_transactions_count, 0) IS DISTINCT FROM COALESCE(counts.cnt, 0) \
         ORDER BY tc.id ASC",
    )
    .bind(cutoff_ms)
    .fetch_all(pool)
    .await
    .context("failed to compute token_collections.h24_ckb_transactions_count")?;

    let mut total_updated = 0u64;
    for chunk in changed.chunks(500) {
        let ids: Vec<i64> = chunk.iter().map(|(id, _)| *id).collect();
        let vals: Vec<i64> = chunk.iter().map(|(_, v)| *v).collect();
        let n = retry_on_deadlock(|| {
            let ids = &ids;
            let vals = &vals;
            async move {
                let res = sqlx::query(
                    "UPDATE token_collections tc SET h24_ckb_transactions_count = v.cnt, updated_at = NOW() \
                     FROM (SELECT id, cnt FROM UNNEST($1::bigint[], $2::bigint[]) AS t(id, cnt) ORDER BY id ASC) v \
                     WHERE tc.id = v.id \
                       AND COALESCE(tc.h24_ckb_transactions_count, 0) IS DISTINCT FROM v.cnt",
                )
                .bind(ids)
                .bind(vals)
                .execute(pool)
                .await?;
                Ok(res.rows_affected())
            }
        })
        .await
        .context("failed to refresh token_collections.h24_ckb_transactions_count")?;
        total_updated += n;
    }
    Ok(total_updated)
}

/// Lightweight hourly cutover sweep (matching legacy `XudtTagWorker` + `TokenCollectionTagWorker`,
/// `LIMIT 100` each) so any published xUDT or `token_collection` created in the <1h window before
/// Ruby retirement — or any legacy untagged CoTA collection — gets tagged promptly.
pub async fn refresh_missing_tags(pool: &PgPool, cfg: &Config) -> Result<(usize, usize)> {
    let untagged_udts = sqlx::query(
        "SELECT u.id, u.type_hash, u.udt_type, u.symbol, u.args, u.issuer_address \
         FROM udts u \
         LEFT JOIN xudt_tags xt ON xt.udt_id = u.id \
         WHERE u.udt_type IN (5, 6) AND u.published = true \
           AND u.issuer_address IS NOT NULL AND xt.id IS NULL \
         ORDER BY u.id ASC \
         LIMIT 100",
    )
    .fetch_all(pool)
    .await?;

    let mut tagged_udts = 0usize;
    for r in untagged_udts {
        let udt_id: i64 = r.try_get("id")?;
        let type_hash: String = r.try_get("type_hash")?;
        let udt_type: i32 = r.try_get("udt_type")?;
        let symbol: Option<String> = r.try_get("symbol")?;
        let args: String = r.try_get::<Option<String>, _>("args")?.unwrap_or_default();
        let issuer_bytes: Option<Vec<u8>> = r.try_get("issuer_address")?;
        let issuer_addr = issuer_bytes.and_then(|b| String::from_utf8(b).ok());
        let tags = compute_xudt_tags(
            symbol.as_deref(),
            &args,
            issuer_addr.as_deref(),
            udt_type == 5,
            cfg,
        );
        if let Ok(udt_id_i32) = i32::try_from(udt_id) {
            sqlx::query(
                "INSERT INTO xudt_tags (udt_id, udt_type_hash, tags, created_at, updated_at) \
                 VALUES ($1, $2, $3, NOW(), NOW()) \
                 ON CONFLICT (udt_id) DO UPDATE SET tags = EXCLUDED.tags, updated_at = NOW()",
            )
            .bind(udt_id_i32)
            .bind(&type_hash)
            .bind(&tags)
            .execute(pool)
            .await?;
            tagged_udts += 1;
        }
    }

    let untagged_colls = sqlx::query(
        "SELECT tc.id, tc.name, a.address_hash \
         FROM token_collections tc \
         LEFT JOIN addresses a ON a.id = tc.creator_id \
         WHERE COALESCE(cardinality(tc.tags), 0) = 0 \
           AND tc.name IS NOT NULL AND tc.name != '' \
         ORDER BY tc.id ASC \
         LIMIT 100",
    )
    .fetch_all(pool)
    .await?;

    let mut tagged_colls = 0usize;
    for r in untagged_colls {
        let cid: i64 = r.try_get("id")?;
        let name: String = r.try_get("name")?;
        let creator_addr = r
            .try_get::<Option<Vec<u8>>, _>("address_hash")?
            .and_then(|b| String::from_utf8(b).ok());
        let tags = compute_token_collection_tags(&name, creator_addr.as_deref(), cfg);
        if !tags.is_empty() {
            sqlx::query(
                "UPDATE token_collections SET tags = $2, updated_at = NOW() \
                 WHERE id = $1 AND COALESCE(cardinality(tags), 0) = 0",
            )
            .bind(cid)
            .bind(&tags)
            .execute(pool)
            .await?;
            tagged_colls += 1;
        }
    }

    Ok((tagged_udts, tagged_colls))
}

/// Refresh `contracts.{h24_ckb_transactions_count, addresses_count}` for all live verified contracts
/// (replaces the non-incremental portion of `ContractStatisticWorker`).
///
/// NOTE: `ckb_transactions_count`, `referring_cells_count`, and `total_referring_cells_capacity`
/// are owned exclusively by `blocksyncer` (incrementally updated atomically on every apply/revert)
/// so this periodic worker NEVER overwrites them with stale mid-query counts!
pub async fn refresh_contracts_stats(pool: &PgPool) -> Result<usize> {
    let cutoff_ms = chrono::Utc::now().timestamp_millis() - 24 * 3600 * 1000;
    // Pre-compute the 24h lower block_number bound via `index_blocks_on_timestamp` (<0.5ms)
    // instead of `SELECT MIN(block_number) FROM ckb_transactions` (which walked from block 0
    // for ~565s!). Subtract a 100-block safety cushion for minor miner clock skew; the downstream
    // query still filters strictly on `ct.block_timestamp >= cutoff_ms`.
    let min_block_24h: i64 = sqlx::query_scalar::<_, i64>(
        "SELECT number FROM blocks \
         WHERE timestamp <= $1 AND timestamp IS NOT NULL \
         ORDER BY timestamp DESC NULLS LAST LIMIT 1",
    )
    .bind(cutoff_ms)
    .fetch_optional(pool)
    .await?
    .map(|n| n.saturating_sub(100))
    .unwrap_or(0);

    let contracts = sqlx::query(
        "SELECT c.id, c.deployed_cell_output_id, c.type_hash, c.data_hash, \
                COALESCE(c.is_lock_script, false) AS is_lock, \
                COALESCE(c.is_type_script, false) AS is_type \
         FROM contracts c \
         JOIN cell_outputs co ON co.id = c.deployed_cell_output_id \
         WHERE c.verified = true AND co.status = 0 \
         ORDER BY c.id ASC",
    )
    .fetch_all(pool)
    .await
    .context("failed to query live verified contracts")?;

    struct ContractEntry {
        cid: i64,
        deployed_id: i64,
        is_lock: bool,
        is_type: bool,
        raw_hashes: Vec<Vec<u8>>,
    }

    let mut entries: Vec<ContractEntry> = Vec::with_capacity(contracts.len());
    let mut all_lock_hashes: Vec<Vec<u8>> = Vec::new();
    for row in contracts {
        let cid: i64 = row.try_get("id")?;
        let deployed_id: i64 = row.try_get("deployed_cell_output_id")?;
        let type_hash: Option<Vec<u8>> = row.try_get("type_hash")?;
        let data_hash: Option<Vec<u8>> = row.try_get("data_hash")?;
        let is_lock: bool = row.try_get("is_lock")?;
        let is_type: bool = row.try_get("is_type")?;

        let mut raw_hashes: Vec<Vec<u8>> = Vec::new();
        for h in [type_hash, data_hash].into_iter().flatten() {
            let hex_s = decode_hex_bytea(&h);
            if let Ok(bin) = hex::decode(hex_s.trim_start_matches("0x")) {
                if bin.len() == 32 && !raw_hashes.contains(&bin) {
                    if is_lock && !all_lock_hashes.contains(&bin) {
                        all_lock_hashes.push(bin.clone());
                    }
                    raw_hashes.push(bin);
                }
            }
        }
        entries.push(ContractEntry {
            cid,
            deployed_id,
            is_lock,
            is_type,
            raw_hashes,
        });
    }

    // Batch-compute `addresses_count` for ALL verified lock contracts in ONE parallelizable pass
    // via `addresses` (`index_addresses_on_balance` WHERE `balance > 0`) joined to `lock_scripts`.
    // Avoid `MATERIALIZED` CTEs (which act as a PostgreSQL parallelism barrier and regressed
    // Testnet from 47.92s to 75–91s), and run inside a short read-only transaction with
    // `SET LOCAL work_mem = '128MB'` so Parallel Hash Join stays in memory without EBS disk spill.
    let mut lock_addr_counts: std::collections::HashMap<Vec<u8>, i64> =
        std::collections::HashMap::new();
    if !all_lock_hashes.is_empty() {
        let mut tx = pool.begin().await?;
        sqlx::query("SET LOCAL work_mem = '128MB'")
            .execute(&mut *tx)
            .await?;
        let rows = sqlx::query(
            "SELECT ls.code_hash, COUNT(*)::bigint AS cnt \
             FROM addresses a \
             JOIN lock_scripts ls ON ls.id = a.lock_script_id \
             WHERE a.balance > 0 \
               AND a.lock_script_id IS NOT NULL \
               AND ls.code_hash = ANY($1) \
             GROUP BY ls.code_hash",
        )
        .bind(&all_lock_hashes)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        for r in rows {
            let ch: Vec<u8> = r.try_get("code_hash")?;
            let cnt: i64 = r.try_get("cnt")?;
            lock_addr_counts.insert(ch, cnt);
        }
    }

    // Pre-probe verified `is_type` contracts (not lock):
    // - Small contracts (<= 1,000 `type_scripts`): cache their `type_script_id`s for fast direct
    //   `cell_outputs_live_type_script_id_idx` lookups (<10ms each).
    // - Mega contracts (> 1,000 `type_scripts`, e.g. Spore/xUDT): batch ALL of them into ONE
    //   parallelizable query inside a short read-only transaction with `SET LOCAL work_mem = '128MB'`
    //   instead of running separate 4MB-spilling `cell_outputs_live` scans per contract
    //   (5.44s + 56.81s + 1.57s = 63.82s on Testnet).
    const SMALL_TYPE_SCRIPTS_LIMIT: i64 = 1000;
    let mut small_type_script_ids: std::collections::HashMap<i64, Vec<i64>> =
        std::collections::HashMap::new();
    let mut mega_type_cids: Vec<i64> = Vec::new();
    let mut mega_type_hashes: Vec<Vec<u8>> = Vec::new();
    for entry in &entries {
        if !entry.is_lock && entry.is_type && !entry.raw_hashes.is_empty() {
            let ts_ids: Vec<i64> = sqlx::query_scalar(
                "SELECT id FROM type_scripts WHERE code_hash = ANY($1) LIMIT $2",
            )
            .bind(&entry.raw_hashes)
            .bind(SMALL_TYPE_SCRIPTS_LIMIT + 1)
            .fetch_all(pool)
            .await?;
            if (ts_ids.len() as i64) <= SMALL_TYPE_SCRIPTS_LIMIT {
                small_type_script_ids.insert(entry.cid, ts_ids);
            } else {
                for h in &entry.raw_hashes {
                    mega_type_cids.push(entry.cid);
                    mega_type_hashes.push(h.clone());
                }
            }
        }
    }

    let mut mega_type_addr_counts: std::collections::HashMap<i64, i64> =
        std::collections::HashMap::new();
    if !mega_type_cids.is_empty() {
        let mut tx = pool.begin().await?;
        sqlx::query("SET LOCAL work_mem = '128MB'")
            .execute(&mut *tx)
            .await?;
        // Every contract in `mega_type_cids` has >1,000 `type_scripts` rows (high MCV skew).
        // `SET LOCAL enable_nestloop = off` prevents Nested Loop cold-cache random I/O into
        // `cell_outputs_live` (55.52s cold on Testnet), while `AND ts.code_hash = ANY($2)`
        // lets PostgreSQL push the 9 code_hashes into `Bitmap Index Scan` on
        // `index_type_scripts_on_code_hash_and_hash_type_and_args` instead of Seq Scanning
        // all of `type_scripts` (which caused 22.24s warm / 65.41s cold without the predicate).
        sqlx::query("SET LOCAL enable_nestloop = off")
            .execute(&mut *tx)
            .await?;
        let rows = sqlx::query(
            "SELECT target.cid, COUNT(DISTINCT co.address_id)::bigint AS cnt \
             FROM UNNEST($1::bigint[], $2::bytea[]) AS target(cid, code_hash) \
             JOIN type_scripts ts ON ts.code_hash = target.code_hash \
             JOIN cell_outputs co ON co.type_script_id = ts.id \
             WHERE co.status = 0 \
               AND co.type_script_id IS NOT NULL \
               AND ts.code_hash = ANY($2) \
             GROUP BY target.cid",
        )
        .bind(&mega_type_cids)
        .bind(&mega_type_hashes)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        for r in rows {
            let cid: i64 = r.try_get("cid")?;
            let cnt: i64 = r.try_get("cnt")?;
            mega_type_addr_counts.insert(cid, cnt);
        }
    }

    let mut updated = 0usize;
    for entry in entries {
        let cid = entry.cid;

        // All contract_cell_ids pointing to this contract (direct code deps + dep_groups)
        let contract_cell_ids: Vec<i64> = sqlx::query_scalar(
            "SELECT DISTINCT contract_cell_id FROM cell_deps_out_points \
             WHERE deployed_cell_output_id = $1 AND contract_cell_id IS NOT NULL",
        )
        .bind(entry.deployed_id)
        .fetch_all(pool)
        .await?;

        let h24_tx_count: i64 = if !contract_cell_ids.is_empty() {
            sqlx::query_scalar(
                "SELECT COUNT(DISTINCT cd.ckb_transaction_id)::bigint \
                 FROM cell_dependencies cd \
                 JOIN ckb_transactions ct ON ct.id = cd.ckb_transaction_id \
                 WHERE cd.contract_cell_id = ANY($1) \
                   AND cd.block_number >= $3 \
                   AND ct.tx_status = 2 AND ct.block_timestamp >= $2",
            )
            .bind(&contract_cell_ids)
            .bind(cutoff_ms)
            .bind(min_block_24h)
            .fetch_one(pool)
            .await?
        } else {
            0
        };

        // Referring live cells distinct address count (matching Contract.referring_cells_query)
        let addr_cnt: i64 = if entry.raw_hashes.is_empty() {
            0
        } else if entry.is_lock {
            // Distinct lock_script code_hashes have strictly disjoint address sets (each address has 1 lock_script).
            entry
                .raw_hashes
                .iter()
                .map(|h| lock_addr_counts.get(h).copied().unwrap_or(0))
                .sum()
        } else if entry.is_type {
            if let Some(type_script_ids) = small_type_script_ids.get(&cid) {
                if type_script_ids.is_empty() {
                    0
                } else {
                    sqlx::query_scalar(
                        "SELECT COUNT(DISTINCT co.address_id)::bigint \
                         FROM cell_outputs co \
                         WHERE co.status = 0 AND co.type_script_id = ANY($1)",
                    )
                    .bind(type_script_ids)
                    .fetch_one(pool)
                    .await?
                }
            } else {
                mega_type_addr_counts.get(&cid).copied().unwrap_or(0)
            }
        } else {
            0
        };

        retry_on_deadlock(|| async {
            sqlx::query(
                "UPDATE contracts SET \
                    h24_ckb_transactions_count = $2, \
                    addresses_count = $3, \
                    updated_at = NOW() \
                 WHERE id = $1",
            )
            .bind(cid)
            .bind(h24_tx_count as i32)
            .bind(addr_cnt as i32)
            .execute(pool)
            .await
            .map_err(anyhow::Error::from)
        })
        .await?;
        updated += 1;
    }

    Ok(updated)
}

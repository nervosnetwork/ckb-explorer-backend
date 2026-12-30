use crate::watermarks::{decode_hex_bytea, get_watermark_with_updated_at, set_watermark};
use anyhow::{anyhow, Context, Result};
use ckb_explorer_core::Config;
use redis::AsyncCommands;
use serde_json::{json, Value};
use sqlx::{PgPool, Row};
use std::collections::{HashMap, HashSet};
use std::time::Duration;

const WATERMARK_HOLDER_ALLOC: &str = "udt_holder_allocation";
const IGNORED_CKB_ALERT_MSG: &str =
    "CKB v0.105.* have bugs. Please upgrade to the latest version.";

/// Recompute `udt_holder_allocations` for dirty published UDTs (every 10m).
/// Reads dirty UDTs from BOTH PostgreSQL (`udts.updated_at >= last_run`) and (if `REDIS_URL` is configured)
/// legacy Redis set `udt_holder_allocation` — eliminating Redis as a required dependency!
pub async fn refresh_udt_holder_allocations(pool: &PgPool, cfg: &Config) -> Result<usize> {
    // Capture `run_started_pg_ts` from PostgreSQL's own clock BEFORE scanning so clock skew
    // between worker & PG cannot miss updates, and apply a 60s idempotent overlap margin so
    // transactions that started just before `run_started_pg_ts` and committed mid-scan are
    // picked up on the next tick.
    let run_started_pg_ts: i64 =
        sqlx::query_scalar("SELECT EXTRACT(EPOCH FROM NOW())::bigint")
            .fetch_one(pool)
            .await?;
    let mut dirty_hashes: HashSet<String> = HashSet::new();

    // 1. Discover dirty UDTs from PG since last run (including UDTs whose holders received new BTC address mappings).
    //    On first startup against an existing populated DB (e.g. cutover from Ruby where thousands of UDTs
    //    already have `udt_holder_allocations` rows), look back 20 minutes instead of full-scanning all
    //    historical UDTs so startup never triggers a multi-minute RDS read storm.
    let last_run = get_watermark_with_updated_at(pool, WATERMARK_HOLDER_ALLOC).await?;
    let effective_since_ts: Option<i64> = match last_run {
        Some((last_ts, _)) => Some(last_ts.saturating_sub(60)),
        None => {
            let has_existing: bool =
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM udt_holder_allocations)")
                    .fetch_one(pool)
                    .await?;
            if has_existing {
                Some(run_started_pg_ts.saturating_sub(1200))
            } else {
                None
            }
        }
    };
    let pg_dirty: Vec<String> = if let Some(since_ts) = effective_since_ts {
        let since = chrono::DateTime::from_timestamp(since_ts, 0)
            .unwrap_or_else(chrono::Utc::now)
            .naive_utc();
        sqlx::query_scalar(
            "SELECT type_hash FROM udts \
             WHERE udt_type IN (4, 5, 6) AND published = true AND updated_at >= $1 \
             UNION \
             SELECT DISTINCT u.type_hash \
             FROM udts u \
             JOIN udt_accounts ua ON ua.udt_id = u.id \
             JOIN bitcoin_address_mappings bam ON bam.ckb_address_id = ua.address_id \
             WHERE u.udt_type IN (4, 5, 6) AND u.published = true AND bam.updated_at >= $1",
        )
        .bind(since)
        .fetch_all(pool)
        .await?
    } else {
        sqlx::query_scalar(
            "SELECT type_hash FROM udts \
             WHERE udt_type IN (4, 5, 6) AND published = true",
        )
        .fetch_all(pool)
        .await?
    };
    dirty_hashes.extend(pg_dirty);

    // 2. Optionally drain legacy Redis set `udt_holder_allocation` if REDIS_URL is configured
    let mut redis_members: Vec<String> = Vec::new();
    let mut redis_conn = if let Some(url) = cfg.redis_url.as_deref().filter(|s| !s.is_empty()) {
        match redis::Client::open(url) {
            Ok(client) => client.get_multiplexed_async_connection().await.ok(),
            Err(_) => None,
        }
    } else {
        None
    };
    if let Some(conn) = &mut redis_conn {
        if let Ok(members) = conn.smembers::<_, Vec<String>>("udt_holder_allocation").await {
            for m in members {
                dirty_hashes.insert(m.clone());
                redis_members.push(m);
            }
        }
    }

    let mut updated = 0usize;
    for type_hash in &dirty_hashes {
        let Some(udt_id) = sqlx::query_scalar::<_, i64>(
            "SELECT id FROM udts WHERE type_hash = $1 AND published = true LIMIT 1",
        )
        .bind(type_hash)
        .fetch_optional(pool)
        .await?
        else {
            continue;
        };

        recompute_single_udt_holder_allocation(pool, udt_id).await?;
        updated += 1;

        if let Some(conn) = &mut redis_conn {
            if redis_members.iter().any(|m| m == type_hash) {
                let _: Result<(), _> = conn.srem("udt_holder_allocation", type_hash).await;
            }
        }
    }

    set_watermark(pool, WATERMARK_HOLDER_ALLOC, run_started_pg_ts).await?;
    Ok(updated)
}

pub async fn recompute_single_udt_holder_allocation(pool: &PgPool, udt_id: i64) -> Result<()> {
    let mut db_tx = pool.begin().await?;

    // Compute BOTH BTC holder count and CKB per-lock-script holder counts in ONE query so
    // `udt_accounts` and `bitcoin_address_mappings` (which lacks a leading `ckb_address_id` index)
    // are each scanned at most once per UDT instead of twice.
    let alloc_rows = sqlx::query(
        "WITH holders AS MATERIALIZED ( \
            SELECT DISTINCT address_id \
            FROM udt_accounts \
            WHERE udt_id = $1 AND amount > 0 \
         ), \
         btc_mapped AS MATERIALIZED ( \
            SELECT bam.ckb_address_id, bam.bitcoin_address_id \
            FROM bitcoin_address_mappings bam \
            JOIN holders h ON h.address_id = bam.ckb_address_id \
         ), \
         btc_ckb_addrs AS MATERIALIZED ( \
            SELECT DISTINCT ckb_address_id FROM btc_mapped \
         ) \
         SELECT NULL::bytea AS code_hash, \
                COUNT(DISTINCT bitcoin_address_id)::bigint AS cnt, \
                true AS is_btc \
         FROM btc_mapped \
         UNION ALL \
         SELECT ls.code_hash, \
                COUNT(DISTINCT ls.id)::bigint AS cnt, \
                false AS is_btc \
         FROM holders h \
         LEFT JOIN btc_ckb_addrs bm ON bm.ckb_address_id = h.address_id \
         JOIN addresses a ON a.id = h.address_id \
         JOIN lock_scripts ls ON ls.id = a.lock_script_id \
         WHERE bm.ckb_address_id IS NULL \
         GROUP BY ls.code_hash",
    )
    .bind(udt_id)
    .fetch_all(&mut *db_tx)
    .await?;

    let mut btc_holders: i64 = 0;
    let mut ckb_groups: Vec<(Vec<u8>, i64)> = Vec::new();
    for r in alloc_rows {
        let is_btc: bool = r.try_get("is_btc")?;
        let cnt: i64 = r.try_get("cnt")?;
        if is_btc {
            btc_holders = cnt;
        } else if let Some(ch) = r.try_get::<Option<Vec<u8>>, _>("code_hash")? {
            ckb_groups.push((ch, cnt));
        }
    }

    // 1. BTC holder count (`contract_id IS NULL`)
    let btc_row_id: Option<i64> = sqlx::query_scalar(
        "SELECT id FROM udt_holder_allocations WHERE udt_id = $1 AND contract_id IS NULL LIMIT 1",
    )
    .bind(udt_id)
    .fetch_optional(&mut *db_tx)
    .await?;

    if let Some(rid) = btc_row_id {
        sqlx::query(
            "UPDATE udt_holder_allocations SET btc_holder_count = $2, updated_at = NOW() WHERE id = $1",
        )
        .bind(rid)
        .bind(btc_holders as i32)
        .execute(&mut *db_tx)
        .await?;
    } else {
        sqlx::query(
            "INSERT INTO udt_holder_allocations \
                (udt_id, contract_id, ckb_holder_count, btc_holder_count, created_at, updated_at) \
             VALUES ($1, NULL, 0, $2, NOW(), NOW())",
        )
        .bind(udt_id)
        .bind(btc_holders as i32)
        .execute(&mut *db_tx)
        .await?;
    }

    // 2. CKB per-lock-contract holder counts (excluding BTC-mapped addresses)
    let mut new_contract_counts: HashMap<i64, i32> = HashMap::new();
    for (code_hash_raw, cnt) in ckb_groups {
        let code_hash_hex = decode_hex_bytea(&code_hash_raw);
        let contract_id: Option<i64> = sqlx::query_scalar(
            "SELECT id FROM contracts \
             WHERE type_hash = $1 AND is_lock_script = true LIMIT 1",
        )
        .bind(code_hash_hex.as_bytes())
        .fetch_optional(&mut *db_tx)
        .await?;
        if let Some(cid) = contract_id {
            new_contract_counts.insert(cid, cnt as i32);
        }
    }

    // Remove stale contract rows for this udt_id
    let keep_ids: Vec<i64> = new_contract_counts.keys().copied().collect();
    if keep_ids.is_empty() {
        sqlx::query(
            "DELETE FROM udt_holder_allocations WHERE udt_id = $1 AND contract_id IS NOT NULL",
        )
        .bind(udt_id)
        .execute(&mut *db_tx)
        .await?;
    } else {
        sqlx::query(
            "DELETE FROM udt_holder_allocations \
             WHERE udt_id = $1 AND contract_id IS NOT NULL AND NOT (contract_id = ANY($2))",
        )
        .bind(udt_id)
        .bind(&keep_ids)
        .execute(&mut *db_tx)
        .await?;
    }

    for (cid, cnt) in new_contract_counts {
        let existing: Option<i64> = sqlx::query_scalar(
            "SELECT id FROM udt_holder_allocations WHERE udt_id = $1 AND contract_id = $2 LIMIT 1",
        )
        .bind(udt_id)
        .bind(cid)
        .fetch_optional(&mut *db_tx)
        .await?;
        if let Some(rid) = existing {
            sqlx::query(
                "UPDATE udt_holder_allocations SET ckb_holder_count = $2, updated_at = NOW() WHERE id = $1",
            )
            .bind(rid)
            .bind(cnt)
            .execute(&mut *db_tx)
            .await?;
        } else {
            sqlx::query(
                "INSERT INTO udt_holder_allocations \
                    (udt_id, contract_id, ckb_holder_count, btc_holder_count, created_at, updated_at) \
                 VALUES ($1, $2, $3, 0, NOW(), NOW())",
            )
            .bind(udt_id)
            .bind(cid)
            .bind(cnt)
            .execute(&mut *db_tx)
            .await?;
        }
    }

    db_tx.commit().await?;
    Ok(())
}

/// 30-minute `bitcoin_statistics` refresh (replaces `BitcoinStatistic.refresh`).
pub async fn refresh_bitcoin_statistics(pool: &PgPool) -> Result<()> {
    let now_secs = chrono::Utc::now().timestamp();
    let end_secs = (now_secs / 60) * 60;
    let start_secs = end_secs - 1800;
    let ts_ms = end_secs * 1000;

    let addr_cnt: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM bitcoin_addresses \
         WHERE created_at BETWEEN (to_timestamp($1) AT TIME ZONE 'UTC') AND (to_timestamp($2) AT TIME ZONE 'UTC')",
    )
    .bind(start_secs as f64)
    .bind(end_secs as f64)
    .fetch_one(pool)
    .await?;

    let tx_cnt: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM bitcoin_transactions \
         WHERE created_at BETWEEN (to_timestamp($1) AT TIME ZONE 'UTC') AND (to_timestamp($2) AT TIME ZONE 'UTC')",
    )
    .bind(start_secs as f64)
    .bind(end_secs as f64)
    .fetch_one(pool)
    .await?;

    let existing: Option<i64> = sqlx::query_scalar(
        "SELECT id FROM bitcoin_statistics WHERE timestamp = $1 LIMIT 1",
    )
    .bind(ts_ms)
    .fetch_optional(pool)
    .await?;

    if let Some(id) = existing {
        sqlx::query(
            "UPDATE bitcoin_statistics SET transactions_count = $2, addresses_count = $3 WHERE id = $1",
        )
        .bind(id)
        .bind(tx_cnt as i32)
        .bind(addr_cnt as i32)
        .execute(pool)
        .await?;
    } else {
        sqlx::query(
            "INSERT INTO bitcoin_statistics (timestamp, transactions_count, addresses_count) \
             VALUES ($1, $2, $3)",
        )
        .bind(ts_ms)
        .bind(tx_cnt as i32)
        .bind(addr_cnt as i32)
        .execute(pool)
        .await?;
    }
    Ok(())
}

/// Hourly refresh of materialized views `average_block_time_by_hour` & `rolling_avg_block_time`
/// (replaces `AverageBlockTimeGenerator`).
/// Only falls back to non-concurrent refresh when PostgreSQL reports that the materialized view
/// is not yet populated (`0A000`/`55000` with `"not populated"`), so timeouts or transient errors
/// NEVER acquire an `ACCESS EXCLUSIVE` lock blocking live APIs!
pub async fn refresh_average_block_time_views(pool: &PgPool) -> Result<()> {
    for view in ["average_block_time_by_hour", "rolling_avg_block_time"] {
        let concurrent = format!("REFRESH MATERIALIZED VIEW CONCURRENTLY {view}");
        if let Err(err) = sqlx::query(&concurrent).execute(pool).await {
            let is_unpopulated = matches!(
                &err,
                sqlx::Error::Database(db_err)
                    if matches!(db_err.code().as_deref(), Some("0A000") | Some("55000"))
                        && db_err.message().contains("not populated")
            );
            if is_unpopulated {
                tracing::info!(view, "materialized view unpopulated; running initial non-concurrent refresh");
                let plain = format!("REFRESH MATERIALIZED VIEW {view}");
                sqlx::query(&plain)
                    .execute(pool)
                    .await
                    .with_context(|| format!("failed initial refresh of materialized view {view}"))?;
            } else {
                return Err(err).with_context(|| {
                    format!("failed to concurrently refresh materialized view {view}")
                });
            }
        }
    }
    Ok(())
}

/// Hourly `statistic_infos` refresh: `blockchain_info` (from CKB RPC) and `transaction_fee_rates` (last 10k txs).
///
/// `confirmation_time` is only populated when `poolsyncer` captures a transaction before it is
/// committed. When `poolsyncer` is stopped (or just restarted with <10k new txs), an unbounded
/// `WHERE confirmation_time > 0 ORDER BY id DESC LIMIT 10000` scans tens of millions of recent
/// `NULL` rows backward across months (~85 min on Testnet).
/// To guarantee bounded millisecond-to-second latency in every regime:
/// 1. Probe the last 24h via `ckb_transactions_committed_block_timestamp_id_idx` (`<20ms`).
///    If no tx in the last 24h has `confirmation_time > 0` and `transaction_fee_rates` already has
///    cached entries, preserve the cached array unchanged.
/// 2. Otherwise query strictly within a 7-day window in index order
///    (`ORDER BY block_timestamp DESC NULLS LAST, id ASC LIMIT 10000`) and sort by `id DESC` in memory.
pub async fn refresh_statistic_info_hourly(pool: &PgPool, cfg: &Config) -> Result<()> {
    const PROBE_WINDOW_MS: i64 = 24 * 3600 * 1000;
    const LOOKBACK_WINDOW_MS: i64 = 7 * 86_400 * 1000;

    let blockchain_info = match fetch_filtered_blockchain_info(&cfg.ckb_node_url).await {
        Ok(info) => Some(info),
        Err(err) => {
            tracing::warn!(error = %err, "get_blockchain_info RPC failed; keeping previous value");
            None
        }
    };

    let sid = ensure_statistic_info_row(pool).await?;
    let existing_len: i32 = sqlx::query_scalar(
        "SELECT COALESCE( \
             CASE WHEN jsonb_typeof(transaction_fee_rates) = 'array' \
                  THEN jsonb_array_length(transaction_fee_rates) \
                  ELSE 0 \
             END, \
             0 \
         ) \
         FROM statistic_infos WHERE id = $1",
    )
    .bind(sid)
    .fetch_one(pool)
    .await?;

    let tip_ts_ms: Option<i64> = sqlx::query_scalar(
        "SELECT timestamp FROM blocks \
         WHERE timestamp IS NOT NULL \
         ORDER BY timestamp DESC NULLS LAST LIMIT 1",
    )
    .fetch_optional(pool)
    .await?;

    let fee_rates_opt: Option<Value> = if let Some(tip_ts) = tip_ts_ms {
        let probe_cutoff = tip_ts.saturating_sub(PROBE_WINDOW_MS);
        let has_recent: bool = sqlx::query_scalar(
            "SELECT EXISTS( \
                 SELECT 1 FROM ckb_transactions \
                 WHERE tx_status = 2 \
                   AND block_timestamp >= $1 \
                   AND bytes > 0 \
                   AND transaction_fee > 0 \
                   AND confirmation_time > 0 \
             )",
        )
        .bind(probe_cutoff)
        .fetch_one(pool)
        .await?;

        if !has_recent && existing_len > 0 {
            tracing::debug!(
                existing_len,
                "no committed txs with confirmation_time > 0 in last 24h; keeping cached transaction_fee_rates"
            );
            None
        } else {
            let lookback_cutoff = tip_ts.saturating_sub(LOOKBACK_WINDOW_MS);
            let fee_rows = sqlx::query(
                "SELECT id, FLOOR(EXTRACT(EPOCH FROM (created_at AT TIME ZONE 'UTC')))::bigint AS ts, \
                        transaction_fee, bytes, confirmation_time \
                 FROM ckb_transactions \
                 WHERE tx_status = 2 \
                   AND block_timestamp >= $1 \
                   AND bytes > 0 \
                   AND transaction_fee > 0 \
                   AND confirmation_time > 0 \
                 ORDER BY block_timestamp DESC NULLS LAST, id ASC \
                 LIMIT 10000",
            )
            .bind(lookback_cutoff)
            .fetch_all(pool)
            .await?;

            let mut parsed: Vec<(i64, Value)> = fee_rows
                .into_iter()
                .filter_map(|r| {
                    let id: i64 = r.try_get("id").ok()?;
                    let ts: i64 = r.try_get("ts").ok()?;
                    let fee: i64 = r.try_get("transaction_fee").ok()?;
                    let bytes: i64 = r.try_get("bytes").ok()?;
                    let conf: i64 = r.try_get("confirmation_time").ok()?;
                    Some((
                        id,
                        json!({
                            "id": id,
                            "timestamp": ts,
                            "fee_rate": (fee as f64) / (bytes as f64),
                            "confirmation_time": conf,
                        }),
                    ))
                })
                .collect();
            parsed.sort_by_key(|a| std::cmp::Reverse(a.0));
            let fee_rates: Vec<Value> = parsed.into_iter().map(|(_, v)| v).collect();
            if fee_rates.is_empty() && existing_len > 0 {
                None
            } else {
                Some(Value::Array(fee_rates))
            }
        }
    } else if existing_len > 0 {
        None
    } else {
        Some(Value::Array(Vec::new()))
    };

    sqlx::query(
        "UPDATE statistic_infos SET \
            blockchain_info = COALESCE($2, blockchain_info), \
            transaction_fee_rates = COALESCE($3, transaction_fee_rates), \
            updated_at = NOW() \
         WHERE id = $1",
    )
    .bind(sid)
    .bind(blockchain_info.as_deref())
    .bind(&fee_rates_opt)
    .execute(pool)
    .await?;

    Ok(())
}

/// 4-hour `statistic_infos` refresh: `address_balance_ranking` (top 50) & `last_n_days_transaction_fee_rates` (20 days).
pub async fn refresh_statistic_info_4h(pool: &PgPool) -> Result<()> {
    let rank_rows = sqlx::query(
        "SELECT address_hash, balance::text AS bal \
         FROM addresses \
         WHERE visible = true AND balance > 0 \
         ORDER BY balance DESC LIMIT 50",
    )
    .fetch_all(pool)
    .await?;

    let ranking: Vec<Value> = rank_rows
        .into_iter()
        .enumerate()
        .filter_map(|(idx, r)| {
            let addr_bytes: Vec<u8> = r.try_get("address_hash").ok()?;
            let addr = String::from_utf8(addr_bytes).ok()?;
            let bal: String = r.try_get("bal").ok()?;
            Some(json!({
                "address": addr,
                "balance": bal,
                "ranking": (idx + 1).to_string(),
            }))
        })
        .collect();
    let ranking_val = Value::Array(ranking);

    let cutoff_ms = chrono::Utc::now().timestamp_millis() - 20 * 86_400 * 1000;
    let boundary_num: Option<i64> = sqlx::query_scalar(
        "SELECT number FROM blocks \
         WHERE timestamp <= $1 AND timestamp IS NOT NULL \
         ORDER BY timestamp DESC NULLS LAST LIMIT 1",
    )
    .bind(cutoff_ms)
    .fetch_optional(pool)
    .await?;
    let lower_block_num = boundary_num.map(|n| n.saturating_sub(100)).unwrap_or(0);
    let daily_fee_rows = sqlx::query(
        "SELECT (block_timestamp / 86400000)::integer AS day_idx, \
                (SUM(transaction_fee / bytes) / COUNT(*))::text AS fee_rate \
         FROM ckb_transactions \
         WHERE tx_status = 2 AND block_number >= $1 AND block_timestamp >= $2 \
           AND bytes > 0 AND transaction_fee > 0 \
         GROUP BY 1 ORDER BY 1 ASC",
    )
    .bind(lower_block_num)
    .bind(cutoff_ms)
    .fetch_all(pool)
    .await?;

    let last_n_days: Vec<Value> = daily_fee_rows
        .into_iter()
        .filter_map(|r| {
            let day_idx: i32 = r.try_get("day_idx").ok()?;
            let fee_rate: String = r.try_get("fee_rate").ok()?;
            let dt = chrono::DateTime::from_timestamp((day_idx as i64) * 86_400, 0)?;
            Some(json!({
                "date": dt.format("%Y-%m-%d").to_string(),
                "fee_rate": fee_rate,
            }))
        })
        .collect();
    let last_n_val = Value::Array(last_n_days);

    let sid = ensure_statistic_info_row(pool).await?;
    sqlx::query(
        "UPDATE statistic_infos SET \
            address_balance_ranking = $2, \
            last_n_days_transaction_fee_rates = $3, \
            updated_at = NOW() \
         WHERE id = $1",
    )
    .bind(sid)
    .bind(&ranking_val)
    .bind(&last_n_val)
    .execute(pool)
    .await?;

    Ok(())
}

async fn ensure_statistic_info_row(pool: &PgPool) -> Result<i64> {
    if let Some(id) =
        sqlx::query_scalar::<_, i64>("SELECT id FROM statistic_infos ORDER BY id ASC LIMIT 1")
            .fetch_optional(pool)
            .await?
    {
        return Ok(id);
    }
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO statistic_infos (created_at, updated_at) VALUES (NOW(), NOW()) RETURNING id",
    )
    .fetch_one(pool)
    .await?;
    Ok(id)
}

async fn fetch_filtered_blockchain_info(ckb_node_url: &str) -> Result<String> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let resp = client
        .post(ckb_node_url)
        .json(&json!({"id": 1, "jsonrpc": "2.0", "method": "get_blockchain_info", "params": []}))
        .send()
        .await?;
    if !resp.status().is_success() {
        return Err(anyhow!(
            "get_blockchain_info returned HTTP {}",
            resp.status()
        ));
    }
    let val: Value = resp.json().await?;
    if let Some(err) = val.get("error").filter(|v| !v.is_null()) {
        return Err(anyhow!("get_blockchain_info RPC error: {err}"));
    }
    let mut result = val
        .get("result")
        .filter(|v| v.is_object())
        .cloned()
        .ok_or_else(|| anyhow!("missing object result in get_blockchain_info"))?;
    if let Some(alerts) = result.get_mut("alerts").and_then(|v| v.as_array_mut()) {
        alerts.retain(|a| {
            a.get("message").and_then(|m| m.as_str()) != Some(IGNORED_CKB_ALERT_MSG)
        });
    }
    Ok(serde_json::to_string(&result)?)
}

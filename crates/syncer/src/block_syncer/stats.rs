use anyhow::{Context, Result};
use bigdecimal::{BigDecimal, RoundingMode, ToPrimitive};
use ckb_explorer_core::Config;
use sqlx::{PgConnection, Postgres, Row, Transaction};

/// Format a `BigDecimal` ratio to Ruby-compatible precision (max 18 fractional digits, stripped trailing zeros)
/// instead of Rust `BigDecimal`'s default 100-digit division output.
fn format_ratio(bd: BigDecimal) -> String {
    bd.with_scale_round(18, RoundingMode::HalfUp)
        .normalized()
        .to_plain_string()
}

/// Upsert `epoch_statistics` for `epoch_number` (> 0) if all blocks of the epoch are present.
/// Exact parity with `Charts::EpochStatisticGenerator` and `EpochStatistic#reset!`.
pub async fn maybe_upsert_epoch_statistic(
    db_tx: &mut Transaction<'_, Postgres>,
    epoch_number: i64,
    epoch_length: i64,
) -> Result<bool> {
    if epoch_number <= 0 || epoch_length <= 0 {
        return Ok(false);
    }
    let block_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*)::bigint FROM blocks WHERE epoch = $1")
            .bind(epoch_number)
            .fetch_one(&mut **db_tx)
            .await?;
    if block_count != epoch_length {
        return Ok(false);
    }

    let summary = sqlx::query(
        "WITH epoch_blocks AS MATERIALIZED ( \
            SELECT number, timestamp, difficulty, uncles_count, block_size, cycles \
            FROM blocks WHERE epoch = $1 \
         ) \
         SELECT \
            MIN(number)::bigint AS min_number, \
            MAX(number)::bigint AS max_number, \
            (SELECT difficulty FROM epoch_blocks ORDER BY number ASC LIMIT 1) AS difficulty, \
            (SELECT timestamp FROM epoch_blocks ORDER BY number ASC LIMIT 1) AS first_ts, \
            (SELECT timestamp FROM epoch_blocks ORDER BY number DESC LIMIT 1) AS last_ts, \
            COALESCE(SUM(uncles_count), 0)::bigint AS total_uncles, \
            (SELECT number FROM epoch_blocks WHERE block_size IS NOT NULL ORDER BY block_size DESC, number ASC LIMIT 1) AS largest_block_number, \
            (SELECT block_size FROM epoch_blocks WHERE block_size IS NOT NULL ORDER BY block_size DESC, number ASC LIMIT 1) AS largest_block_size, \
            (SELECT cycles FROM epoch_blocks WHERE cycles IS NOT NULL ORDER BY cycles DESC, number ASC LIMIT 1) AS max_block_cycles \
         FROM epoch_blocks",
    )
    .bind(epoch_number)
    .fetch_one(&mut **db_tx)
    .await
    .context("failed to aggregate epoch_statistics from blocks")?;

    let min_number: i64 = summary.try_get("min_number")?;
    let max_number: i64 = summary.try_get("max_number")?;
    let difficulty: Option<BigDecimal> = summary.try_get("difficulty")?;
    let first_ts: i64 = summary.try_get("first_ts")?;
    let last_ts: i64 = summary.try_get("last_ts")?;
    let total_uncles: i64 = summary.try_get("total_uncles")?;
    let largest_block_number: Option<i64> = summary.try_get("largest_block_number")?;
    let largest_block_size: Option<i64> = summary.try_get("largest_block_size")?;
    let max_block_cycles: Option<i64> = summary.try_get("max_block_cycles")?;

    let epoch_time = last_ts - first_ts;
    let diff_str = difficulty
        .as_ref()
        .map(|d| d.with_scale(0).to_string())
        .unwrap_or_else(|| "0".to_string());
    let uncle_rate = if block_count > 0 {
        format_ratio(BigDecimal::from(total_uncles) / BigDecimal::from(block_count))
    } else {
        "0".to_string()
    };
    let hash_rate = if epoch_time > 0 {
        difficulty
            .as_ref()
            .map(|d| format_ratio((d * BigDecimal::from(epoch_length)) / BigDecimal::from(epoch_time)))
            .unwrap_or_else(|| "0".to_string())
    } else {
        "0".to_string()
    };

    // Materialize this single epoch's committed txs ONCE via `ckb_transactions_committed_block_number_idx`
    // (range scan when contiguous, matching all real CKB epochs; fallback to block_id = ANY for sparse tests)
    // instead of joining blocks inside 3 separate scalar subqueries (which scanned 500s+ on testnet).
    let tx_row = if max_number.saturating_sub(min_number) + 1 == block_count {
        sqlx::query(
            "WITH epoch_txs AS MATERIALIZED ( \
                SELECT id, tx_hash, bytes, cycles \
                FROM ckb_transactions \
                WHERE tx_status = 2 AND block_number BETWEEN $1 AND $2 \
             ) \
             SELECT \
                (SELECT tx_hash FROM epoch_txs WHERE bytes IS NOT NULL ORDER BY bytes DESC, id ASC LIMIT 1) AS largest_tx_hash, \
                (SELECT bytes FROM epoch_txs WHERE bytes IS NOT NULL ORDER BY bytes DESC, id ASC LIMIT 1) AS largest_tx_bytes, \
                (SELECT cycles FROM epoch_txs WHERE cycles IS NOT NULL ORDER BY cycles DESC, id ASC LIMIT 1) AS max_tx_cycles",
        )
        .bind(min_number)
        .bind(max_number)
        .fetch_one(&mut **db_tx)
        .await
        .context("failed to aggregate epoch_statistics from ckb_transactions")?
    } else {
        let epoch_block_ids: Vec<i64> =
            sqlx::query_scalar("SELECT id FROM blocks WHERE epoch = $1")
                .bind(epoch_number)
                .fetch_all(&mut **db_tx)
                .await?;
        sqlx::query(
            "WITH epoch_txs AS MATERIALIZED ( \
                SELECT id, tx_hash, bytes, cycles \
                FROM ckb_transactions \
                WHERE tx_status = 2 AND block_id = ANY($1) \
             ) \
             SELECT \
                (SELECT tx_hash FROM epoch_txs WHERE bytes IS NOT NULL ORDER BY bytes DESC, id ASC LIMIT 1) AS largest_tx_hash, \
                (SELECT bytes FROM epoch_txs WHERE bytes IS NOT NULL ORDER BY bytes DESC, id ASC LIMIT 1) AS largest_tx_bytes, \
                (SELECT cycles FROM epoch_txs WHERE cycles IS NOT NULL ORDER BY cycles DESC, id ASC LIMIT 1) AS max_tx_cycles",
        )
        .bind(&epoch_block_ids)
        .fetch_one(&mut **db_tx)
        .await
        .context("failed to aggregate epoch_statistics from ckb_transactions")?
    };

    let largest_tx_hash_raw: Option<Vec<u8>> = tx_row.try_get("largest_tx_hash")?;
    let largest_tx_hash_ascii: Option<Vec<u8>> =
        largest_tx_hash_raw.map(|raw| format!("0x{}", hex::encode(&raw)).into_bytes());
    let largest_tx_bytes: Option<i64> = tx_row.try_get("largest_tx_bytes")?;
    let max_tx_cycles: Option<i64> = tx_row.try_get("max_tx_cycles")?;

    sqlx::query(
        "INSERT INTO epoch_statistics \
            (epoch_number, difficulty, uncle_rate, hash_rate, epoch_time, epoch_length, \
             largest_block_number, largest_block_size, largest_tx_hash, largest_tx_bytes, \
             max_block_cycles, max_tx_cycles, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, NOW(), NOW()) \
         ON CONFLICT (epoch_number) DO UPDATE SET \
            difficulty = EXCLUDED.difficulty, \
            uncle_rate = EXCLUDED.uncle_rate, \
            hash_rate = EXCLUDED.hash_rate, \
            epoch_time = EXCLUDED.epoch_time, \
            epoch_length = EXCLUDED.epoch_length, \
            largest_block_number = EXCLUDED.largest_block_number, \
            largest_block_size = EXCLUDED.largest_block_size, \
            largest_tx_hash = EXCLUDED.largest_tx_hash, \
            largest_tx_bytes = EXCLUDED.largest_tx_bytes, \
            max_block_cycles = EXCLUDED.max_block_cycles, \
            max_tx_cycles = EXCLUDED.max_tx_cycles, \
            updated_at = NOW()",
    )
    .bind(epoch_number)
    .bind(&diff_str)
    .bind(&uncle_rate)
    .bind(&hash_rate)
    .bind(epoch_time)
    .bind(epoch_length as i32)
    .bind(largest_block_number.map(|n| n as i32))
    .bind(largest_block_size.map(|n| n as i32))
    .bind(largest_tx_hash_ascii.as_deref())
    .bind(largest_tx_bytes.map(|n| n as i32))
    .bind(max_block_cycles)
    .bind(max_tx_cycles)
    .execute(&mut **db_tx)
    .await
    .context("failed to upsert epoch_statistics")?;

    Ok(true)
}

/// Remove `epoch_statistics` row when reverting a block from that epoch.
pub async fn delete_epoch_statistic(
    db_tx: &mut Transaction<'_, Postgres>,
    epoch_number: i64,
) -> Result<()> {
    sqlx::query("DELETE FROM epoch_statistics WHERE epoch_number = $1")
        .bind(epoch_number)
        .execute(&mut **db_tx)
        .await
        .context("failed to delete reverted epoch_statistics")?;
    Ok(())
}

/// Refresh the 4 lightweight chain metrics on `statistic_infos` singleton row:
/// `transactions_last_24hrs`, `transactions_count_per_minute`, `average_block_time`, `hash_rate`.
pub async fn refresh_light_statistic_infos(conn: &mut PgConnection, cfg: &Config) -> Result<()> {
    let tip: Option<(i64, i64)> =
        sqlx::query_as("SELECT number, timestamp FROM blocks ORDER BY number DESC LIMIT 1")
            .fetch_optional(&mut *conn)
            .await?;
    let Some((tip_number, _tip_ts)) = tip else {
        return Ok(());
    };

    // 1. transactions_last_24hrs: anchor by `index_blocks_on_timestamp` (DESC NULLS LAST, 1 lookup)
    //    then scan the hot sequential tail on `index_blocks_on_number` (with 100-block jitter margin).
    let cutoff_ms = chrono::Utc::now().timestamp_millis() - 24 * 3600 * 1000;
    let boundary_num: Option<i64> = sqlx::query_scalar(
        "SELECT number FROM blocks \
         WHERE timestamp <= $1 AND timestamp IS NOT NULL \
         ORDER BY timestamp DESC NULLS LAST LIMIT 1",
    )
    .bind(cutoff_ms)
    .fetch_optional(&mut *conn)
    .await?;
    let lower_bound_num = boundary_num.map(|n| n.saturating_sub(100)).unwrap_or(0);
    let tx_24h: i64 = sqlx::query_scalar(
        "SELECT COALESCE(SUM(ckb_transactions_count), 0)::bigint \
         FROM blocks WHERE number >= $1 AND timestamp > $2",
    )
    .bind(lower_bound_num)
    .bind(cutoff_ms)
    .fetch_one(&mut *conn)
    .await?;

    // 2. transactions_count_per_minute (last 100 blocks)
    let tpm_start = (tip_number - 99).max(0);
    let tpm_ts: Vec<i64> = sqlx::query_scalar(
        "SELECT timestamp FROM blocks WHERE number IN ($1, $2) ORDER BY number DESC",
    )
    .bind(tpm_start)
    .bind(tip_number)
    .fetch_all(&mut *conn)
    .await?;
    let tx_per_min: Option<i64> = if tpm_ts.len() == 2 && tpm_ts[0] > tpm_ts[1] {
        let tx_cnt: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(ckb_transactions_count), 0)::bigint \
             FROM blocks WHERE number BETWEEN $1 AND $2",
        )
        .bind(tpm_start)
        .bind(tip_number)
        .fetch_one(&mut *conn)
        .await?;
        let total_ms = tpm_ts[0] - tpm_ts[1];
        let per_min = (BigDecimal::from(tx_cnt) * BigDecimal::from(60_000i64))
            / BigDecimal::from(total_ms);
        per_min.with_scale_round(0, RoundingMode::Down).to_i64()
    } else {
        None
    };

    // 3. average_block_time
    let abt_interval = cfg.average_block_time_interval.max(1);
    let abt_start = (tip_number - abt_interval + 1).max(0);
    let abt_ts: Vec<i64> = sqlx::query_scalar(
        "SELECT timestamp FROM blocks WHERE number IN ($1, $2) ORDER BY number DESC",
    )
    .bind(abt_start)
    .bind(tip_number)
    .fetch_all(&mut *conn)
    .await?;
    let avg_block_time: Option<f64> = if abt_ts.len() == 2 {
        let blocks_cnt = if tip_number > abt_interval {
            abt_interval
        } else {
            tip_number
        };
        if blocks_cnt > 0 {
            Some((abt_ts[0] - abt_ts[1]) as f64 / blocks_cnt as f64)
        } else {
            None
        }
    } else {
        None
    };

    // 4. hash_rate (last hash_rate_statistical_interval blocks + their uncles)
    let hr_interval = cfg.hash_rate_statistical_interval.max(1);
    let hr_rows = sqlx::query(
        "SELECT id, timestamp, difficulty FROM blocks \
         WHERE number <= $1 ORDER BY number DESC LIMIT $2",
    )
    .bind(tip_number)
    .bind(hr_interval)
    .fetch_all(&mut *conn)
    .await?;

    let hash_rate: Option<BigDecimal> = if hr_rows.len() >= 2 {
        let first_ts: i64 = hr_rows[0].try_get("timestamp")?;
        let last_ts: i64 = hr_rows[hr_rows.len() - 1].try_get("timestamp")?;
        let total_time = first_ts - last_ts;
        if total_time > 0 {
            let mut block_ids: Vec<i64> = Vec::with_capacity(hr_rows.len());
            let mut total_diff = BigDecimal::from(0u8);
            for r in &hr_rows {
                block_ids.push(r.try_get("id")?);
                if let Some(d) = r.try_get::<Option<BigDecimal>, _>("difficulty")? {
                    total_diff += d;
                }
            }
            let uncle_diff: Option<BigDecimal> = sqlx::query_scalar(
                "SELECT SUM(difficulty) FROM uncle_blocks WHERE block_id = ANY($1)",
            )
            .bind(&block_ids)
            .fetch_one(&mut *conn)
            .await?;
            if let Some(ud) = uncle_diff {
                total_diff += ud;
            }
            Some((total_diff / BigDecimal::from(total_time)).with_scale_round(6, RoundingMode::Down))
        } else {
            None
        }
    } else {
        None
    };

    // Upsert singleton statistic_infos row
    let existing_id: Option<i64> =
        sqlx::query_scalar("SELECT id FROM statistic_infos ORDER BY id ASC LIMIT 1")
            .fetch_optional(&mut *conn)
            .await?;
    if let Some(id) = existing_id {
        sqlx::query(
            "UPDATE statistic_infos SET \
                transactions_last_24hrs = $2, \
                transactions_count_per_minute = COALESCE($3, transactions_count_per_minute), \
                average_block_time = COALESCE($4, average_block_time), \
                hash_rate = COALESCE($5, hash_rate), \
                updated_at = NOW() \
             WHERE id = $1",
        )
        .bind(id)
        .bind(tx_24h)
        .bind(tx_per_min)
        .bind(avg_block_time)
        .bind(&hash_rate)
        .execute(&mut *conn)
        .await?;
    } else {
        sqlx::query(
            "INSERT INTO statistic_infos \
                (transactions_last_24hrs, transactions_count_per_minute, average_block_time, \
                 hash_rate, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, NOW(), NOW())",
        )
        .bind(tx_24h)
        .bind(tx_per_min)
        .bind(avg_block_time)
        .bind(&hash_rate)
        .execute(&mut *conn)
        .await?;
    }

    Ok(())
}

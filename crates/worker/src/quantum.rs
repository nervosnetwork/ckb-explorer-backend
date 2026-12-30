use anyhow::{bail, Context, Result};
use bigdecimal::BigDecimal;
use chrono::{Days, NaiveDate};
use ckb_explorer_core::quantum::{deployment, midnight, totals, Deployment};
use sqlx::PgPool;

async fn snapshot(pool: &PgPool, lock: Deployment, day: NaiveDate) -> Result<bool> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await?;
    // A reorg can roll the indexer back into a day that already has a supply row.
    // Check the tip in the same snapshot as the historical cells.
    let supply: Option<BigDecimal> = sqlx::query_scalar(
        "SELECT trunc(circulating_supply) FROM daily_statistics
         WHERE created_at_unixtimestamp = $1 AND circulating_supply IS NOT NULL
           AND (SELECT MAX(timestamp) FROM blocks) >= ($1::bigint + 86400) * 1000",
    )
    .bind(midnight(day))
    .fetch_optional(&mut *tx)
    .await?;
    let Some(supply) = supply else {
        tx.rollback().await?;
        return Ok(false);
    };
    let t = totals(&mut tx, lock, Some(day)).await?;
    sqlx::query(
        "INSERT INTO quantum_statistics
            (stat_date,sphincs_capacity,sphincs_dao_capacity,sphincs_addresses_count,
             sphincs_live_cells_count,circulating_supply,created_at,updated_at)
         VALUES ($1,$2,$3,$4,$5,$6,now() AT TIME ZONE 'UTC',now() AT TIME ZONE 'UTC')
         ON CONFLICT (stat_date) DO UPDATE SET
            sphincs_capacity = excluded.sphincs_capacity,
            sphincs_dao_capacity = excluded.sphincs_dao_capacity,
            sphincs_addresses_count = excluded.sphincs_addresses_count,
            sphincs_live_cells_count = excluded.sphincs_live_cells_count,
            circulating_supply = excluded.circulating_supply,
            updated_at = excluded.updated_at",
    )
    .bind(day)
    .bind(t.sphincs_capacity)
    .bind(t.sphincs_dao_capacity)
    .bind(t.sphincs_addresses_count)
    .bind(t.sphincs_live_cells_count)
    .bind(supply)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}

/// Reconcile completed UTC+8 days. A forced backfill also rebuilds existing rows.
/// Read fork events without consuming the legacy chart worker's pending queue.
pub async fn sync(
    pool: &PgPool,
    network: &str,
    today: NaiveDate,
    backfill: Option<u32>,
) -> Result<usize> {
    let lock = deployment(network)?;
    let days = backfill.unwrap_or(30);
    if days == 0 {
        bail!("days must be positive");
    }
    let mut first = today
        .checked_sub_days(Days::new(days.into()))
        .context("invalid backfill period")?;
    if backfill.is_none() {
        let oldest: Option<NaiveDate> =
            sqlx::query_scalar("SELECT min(stat_date) FROM quantum_statistics")
                .fetch_one(pool)
                .await?;
        if let Some(oldest) = oldest {
            first = first.min(oldest);
        }
    }
    let dates: Vec<NaiveDate> = sqlx::query_scalar(
        "WITH days AS (
           SELECT created_at_unixtimestamp::bigint AS ts, circulating_supply,
                  (to_timestamp(created_at_unixtimestamp) AT TIME ZONE 'Asia/Shanghai')::date AS day
           FROM daily_statistics WHERE created_at_unixtimestamp >= $1 AND created_at_unixtimestamp < $2
             AND circulating_supply IS NOT NULL AND (created_at_unixtimestamp + 28800::bigint) % 86400 = 0
         )
         SELECT d.day FROM days d LEFT JOIN quantum_statistics q ON q.stat_date = d.day
         WHERE $3 OR q.stat_date IS NULL OR q.circulating_supply <> trunc(d.circulating_supply)
            OR EXISTS (SELECT 1 FROM forked_events f WHERE f.created_at >= q.updated_at
                       AND f.block_timestamp < (d.ts + 86400) * 1000)
         ORDER BY d.ts DESC",
    )
    .bind(midnight(first))
    .bind(midnight(today))
    .bind(backfill.is_some())
    .fetch_all(pool)
    .await?;
    let mut saved = 0;
    for day in dates {
        if snapshot(pool, lock, day)
            .await
            .with_context(|| format!("snapshot {day}"))?
        {
            saved += 1;
        }
    }
    Ok(saved)
}

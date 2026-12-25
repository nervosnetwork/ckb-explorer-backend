//! The read API and daily job use the same lock selection and cell accounting.
use anyhow::{bail, Context, Result};
use bigdecimal::BigDecimal;
use chrono::{Days, FixedOffset, NaiveDate, Utc};
use sqlx::{PgConnection, PgPool};

pub fn zone() -> FixedOffset {
    FixedOffset::east_opt(8 * 3600).unwrap()
}

pub fn today() -> NaiveDate {
    Utc::now().with_timezone(&zone()).date_naive()
}

fn midnight(day: NaiveDate) -> i64 {
    day.and_hms_opt(0, 0, 0)
        .unwrap()
        .and_local_timezone(zone())
        .unwrap()
        .timestamp()
}

#[derive(Clone, Copy)]
pub struct Deployment {
    pub code_hash: &'static str,
    pub hash_type: &'static str,
    pub prefix: &'static str,
}

// User locks from https://github.com/nervosnetwork/quantum-resistant-lock-script#deployment
pub fn deployment(network: &str) -> Result<Deployment> {
    Ok(match network {
        "mainnet" => Deployment {
            code_hash: "0x302d35982f865ebcbedb9a9360e40530ed32adb8e10b42fbbe70d8312ff7cedf",
            hash_type: "type",
            prefix: "ckb",
        },
        "testnet" => Deployment {
            code_hash: "0x147ecbb5c5127d982ee1362d2c2bb4267803da2eb006d150e88af6caaa0a7eaf",
            hash_type: "data2",
            prefix: "ckt",
        },
        _ => bail!("unsupported CKB_NET_MODE {network}"),
    })
}

#[derive(sqlx::FromRow)]
pub struct Totals {
    pub sphincs_capacity: BigDecimal,
    pub sphincs_dao_capacity: BigDecimal,
    pub sphincs_live_cells_count: i64,
    pub sphincs_addresses_count: i64,
}

/// A cell spent exactly at the next midnight was live at the end of this day.
/// Keep a separate current predicate so PostgreSQL can prune the dead partition.
pub async fn totals(
    conn: &mut PgConnection,
    lock: Deployment,
    day: Option<NaiveDate>,
) -> Result<Totals> {
    let predicate = if day.is_some() {
        "status IN (0,1) AND block_timestamp < $3 AND (status = 0 OR consumed_block_timestamp >= $3)"
    } else {
        "status = 0"
    };
    let sql = format!(
        "SELECT COALESCE(TRUNC(SUM(capacity)),0) AS sphincs_capacity,
                COALESCE(TRUNC(SUM(capacity) FILTER (WHERE cell_type IN (1,2))),0) AS sphincs_dao_capacity,
                COUNT(*) AS sphincs_live_cells_count,
                COUNT(DISTINCT address_id) FILTER (WHERE capacity > 0) AS sphincs_addresses_count
         FROM cell_outputs WHERE {predicate}
           AND lock_script_id IN (SELECT id FROM lock_scripts
               WHERE code_hash = decode($1,'hex') AND hash_type = $2 AND length(args) = 66)"
    );
    let mut query = sqlx::query_as(&sql)
        .bind(&lock.code_hash[2..])
        .bind(lock.hash_type);
    if let Some(day) = day {
        let cutoff = midnight(day.succ_opt().context("invalid snapshot day")?) * 1000;
        query = query.bind(BigDecimal::from(cutoff));
    }
    Ok(query.fetch_one(conn).await?)
}

async fn snapshot(pool: &PgPool, lock: Deployment, day: NaiveDate) -> Result<bool> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await?;
    let supply: Option<BigDecimal> = sqlx::query_scalar(
        "SELECT trunc(circulating_supply) FROM daily_statistics
         WHERE created_at_unixtimestamp = $1 AND circulating_supply IS NOT NULL",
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
    let yesterday = today.pred_opt().context("invalid snapshot date")?;
    let dates: Vec<NaiveDate> = sqlx::query_scalar(
        "WITH days AS (
           SELECT created_at_unixtimestamp::bigint AS ts, circulating_supply,
                  (to_timestamp(created_at_unixtimestamp) AT TIME ZONE 'Asia/Shanghai')::date AS day
           FROM daily_statistics WHERE created_at_unixtimestamp >= $1 AND created_at_unixtimestamp < $2
             AND circulating_supply IS NOT NULL AND (created_at_unixtimestamp + 28800::bigint) % 86400 = 0
         )
         SELECT d.day FROM days d LEFT JOIN quantum_statistics q ON q.stat_date = d.day
         WHERE $3 OR d.day = $4 OR q.stat_date IS NULL OR q.circulating_supply <> trunc(d.circulating_supply)
            OR EXISTS (SELECT 1 FROM forked_events f WHERE f.created_at >= q.updated_at
                       AND f.block_timestamp < (d.ts + 86400) * 1000)
         ORDER BY d.ts DESC",
    )
    .bind(midnight(first))
    .bind(midnight(today))
    .bind(backfill.is_some())
    .bind(yesterday)
    .fetch_all(pool)
    .await?;
    let mut saved = 0;
    let mut saved_yesterday = false;
    for day in dates {
        if snapshot(pool, lock, day)
            .await
            .with_context(|| format!("snapshot {day}"))?
        {
            saved += 1;
            saved_yesterday |= day == yesterday;
        }
    }
    // Repair older gaps even when the latest supply is late. The scheduled job
    // must still signal failure so the timer's retry policy can pick it up.
    if backfill.is_none() && !saved_yesterday {
        bail!("missing daily circulating supply for {yesterday}, stored {saved} older snapshots");
    }
    Ok(saved)
}

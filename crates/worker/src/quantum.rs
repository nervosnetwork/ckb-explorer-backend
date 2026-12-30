use crate::daily_snapshots::{BUG_BOUNTY_ADDR, BURN_QUOTA_SHANNONS, INITIAL_SUPPLY_SHANNONS};
use anyhow::{bail, Context, Result};
use bigdecimal::{BigDecimal, ToPrimitive};
use chrono::{Days, NaiveDate, SecondsFormat, Utc};
use ckb_explorer_core::{
    cache::CacheStore,
    db::hash_bytea_variants,
    external::address_to_lock_hash,
    quantum::{self, deployment, midnight, totals, Deployment},
};
use ckb_explorer_syncer::codecs::parse_dao_header;
use serde::Serialize;
use sqlx::PgPool;

// Allow delayed or missed refreshes without serving stale statistics indefinitely.
pub const CURRENT_INTERVAL_SECS: u64 = 10 * 60;
const CURRENT_TTL_SECS: u64 = 3 * CURRENT_INTERVAL_SECS;

#[derive(Serialize)]
struct Current<'a> {
    network: &'a str,
    sphincs_capacity: String,
    sphincs_dao_capacity: String,
    sphincs_live_cells_count: i64,
    sphincs_addresses_count: i64,
    circulating_supply: String,
    circulation_ratio: String,
    block_number: i64,
    updated_at: String,
}

#[derive(sqlx::FromRow)]
struct Tip {
    number: i64,
    dao: String,
    timestamp: i64,
    epoch: Option<i64>,
    epoch_index: Option<i64>,
    epoch_length: Option<i64>,
}

// During initial sync the tip can still be in the genesis vesting period.
// Rails MarketData uses the midpoint of each release epoch when the lock is
// indexed and falls back to a UTC calendar date otherwise. Its two first
// releases share a cache key, populated by ecosystem_locked first.
async fn genesis_locked(conn: &mut sqlx::PgConnection, tip: &Tip) -> Result<i128> {
    if tip.timestamp >= 1_672_444_800_000 && tip.epoch.is_none_or(|e| e > 6844) {
        return Ok(0);
    }
    // Each release removes the indicated basis points of the initial supply.
    // The first releases 374 ecosystem + 250 team + 125 partners + 200 reserve
    // and 1/3 of the private sale. Subtracting the repeating 2/3 team share
    // before Rails' final to_i leaves one fewer circulating shannon.
    const BP: i128 = INITIAL_SUPPLY_SHANNONS / 10_000;
    let releases = [
        (
            "0x25b8a58702ce01d3bf84bd2f21da8d4782556d25dfe1135049967b905048c7dd",
            1366,
            "2020-07-01",
            (374 + 250 + 125 + 200) * BP + 1400 * BP / 3 + 1,
        ),
        (
            "0xbe21db25031ad6ae25e7957814b707476105c5cd840813996f517c8eec99a29c",
            2464,
            "2020-12-31",
            425 * BP,
        ),
        (
            "0xe11d4d42d25d24238807d1dbf650026ce2c6d3b2319ae57cc6f493b9db58b503",
            3190,
            "2021-05-01",
            375 * BP,
        ),
        (
            "0x5c66870a94d8f6243b187cf21794a9349dd126fa6845798cd42e550083e7a81c",
            5380,
            "2022-05-01",
            750 * BP,
        ),
        (
            "0x298df4a8b44ee9746571fe5a23305412680b2da22b8545c9b29ceef50278d7cd",
            6844,
            "2022-12-31",
            850 * BP,
        ),
    ];
    let mut locked = 0;
    for (hash, epoch, date, amount) in releases {
        let indexed: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT FROM addresses WHERE lock_hash = ANY($1))")
                .bind(hash_bytea_variants(hash))
                .fetch_one(&mut *conn)
                .await?;
        let pending = match (indexed, tip.epoch, tip.epoch_index, tip.epoch_length) {
            (true, Some(e), Some(i), Some(len)) if len > 0 => {
                e < epoch || (e == epoch && i * 2 < len)
            }
            _ => {
                tip.timestamp
                    < date
                        .parse::<NaiveDate>()?
                        .and_hms_opt(0, 0, 0)
                        .unwrap()
                        .and_utc()
                        .timestamp_millis()
            }
        };
        if pending {
            locked += amount;
        }
    }
    Ok(locked)
}

/// Refresh unconditionally on every worker tick. Publish only a complete snapshot.
pub async fn refresh_current(pool: &PgPool, network: &str, cache: &dyn CacheStore) -> Result<()> {
    let lock = deployment(network)?;
    // Pin the tip, live cells and circulating supply to one indexer snapshot.
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await?;
    let tip: Option<Tip> = sqlx::query_as(
        "SELECT number, dao, timestamp, epoch, (number-start_number)::bigint AS epoch_index,
                length::bigint AS epoch_length FROM blocks WHERE number IS NOT NULL ORDER BY number DESC LIMIT 1",
    )
    .fetch_optional(&mut *tx)
    .await?;
    let Some(tip) = tip else {
        return Ok(());
    };
    let dao = parse_dao_header(&tip.dao).context("invalid DAO in indexed tip")?;
    let bounty: Option<BigDecimal> = sqlx::query_scalar(
        "SELECT COALESCE(balance,0) FROM addresses WHERE lock_hash = ANY($1) LIMIT 1",
    )
    .bind(hash_bytea_variants(&address_to_lock_hash(BUG_BOUNTY_ADDR)))
    .fetch_optional(&mut *tx)
    .await?;
    let bounty = bounty
        .unwrap_or_default()
        .to_i128()
        .context("invalid bounty balance")?;
    let supply = BigDecimal::from(
        i128::from(dao.c_i)
            - i128::from(dao.s_i)
            - BURN_QUOTA_SHANNONS
            - bounty
            - genesis_locked(&mut tx, &tip).await?,
    );
    let t = totals(&mut tx, lock, None).await?;
    tx.commit().await?;

    let body = serde_json::to_string(&Current {
        network,
        sphincs_capacity: t.sphincs_capacity.to_plain_string(),
        sphincs_dao_capacity: t.sphincs_dao_capacity.to_plain_string(),
        sphincs_live_cells_count: t.sphincs_live_cells_count,
        sphincs_addresses_count: t.sphincs_addresses_count,
        circulating_supply: supply.to_plain_string(),
        circulation_ratio: quantum::ratio(&t.sphincs_capacity, &supply),
        block_number: tip.number,
        updated_at: Utc::now()
            .with_timezone(&quantum::zone())
            .to_rfc3339_opts(SecondsFormat::Secs, false),
    })?;
    cache
        .set(
            &quantum::current_cache_key(network),
            &body,
            CURRENT_TTL_SECS,
        )
        .await;
    Ok(())
}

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

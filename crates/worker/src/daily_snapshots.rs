use crate::dao_metrics::load_block_daos;
use crate::watermarks::{
    beijing_beginning_of_day, decode_hex_bytea, get_watermark, set_watermark, BEIJING_OFFSET_SECS,
};
use anyhow::{Context, Result};
use bigdecimal::{BigDecimal, RoundingMode};
use chrono::{DateTime, FixedOffset, Months};
use ckb_explorer_core::external::address_to_lock_hash;
use ckb_explorer_core::Config;
use ckb_explorer_syncer::block_syncer::stats::maybe_upsert_epoch_statistic;
use ckb_explorer_syncer::codecs::{calc_dao_interest, parse_dao_header};
use futures_util::TryStreamExt;
use serde_json::{json, Value};
use sqlx::{PgPool, Row};
use std::collections::{HashMap, HashSet};
use std::str::FromStr;

fn format_ratio(bd: BigDecimal) -> String {
    bd.with_scale_round(18, RoundingMode::HalfUp)
        .normalized()
        .to_plain_string()
}

pub(super) const INITIAL_SUPPLY_SHANNONS: i128 = 3_360_000_000_000_000_000; // 33.6B CKB * 10^8
pub(super) const BURN_QUOTA_SHANNONS: i128 = 840_000_000_000_000_000; // 8.4B CKB * 10^8
const MAINNET_GENESIS_TS_MS: i64 = 1_573_852_190_812;
const TESTNET_GENESIS_TS_MS: i64 = 1_589_276_230_000;
pub(super) const BUG_BOUNTY_ADDR: &str = "ckb1qyqy6mtud5sgctjwgg6gydd0ea05mr339lnslczzrc";

// UTC release timestamps (ms) matching Ruby `MarketData` vesting lock tranches.
const TS_2020_05_01_MS: i64 = 1_588_291_200_000;
const TS_2020_07_01_MS: i64 = 1_593_561_600_000;
const TS_2020_12_31_MS: i64 = 1_609_372_800_000;
const TS_2021_05_01_MS: i64 = 1_619_827_200_000;
const TS_2022_05_01_MS: i64 = 1_651_363_200_000;
const TS_2022_12_31_MS: i64 = 1_672_444_800_000;

/// Compute the 5 deterministic historical vesting lock tranches from Ruby `MarketData`
/// (all 0 after `2022-12-31 00:00:00 UTC`).
fn compute_vesting_locked_capacity(tip_ts_ms: i64) -> i128 {
    if tip_ts_ms >= TS_2022_12_31_MS {
        return 0;
    }
    let ecosystem_quota = INITIAL_SUPPLY_SHANNONS * 17 / 100;
    let team_quota = INITIAL_SUPPLY_SHANNONS * 15 / 100;
    let private_sale_quota = INITIAL_SUPPLY_SHANNONS * 14 / 100;
    let founding_partner_quota = INITIAL_SUPPLY_SHANNONS * 5 / 100;
    let foundation_reserve_quota = INITIAL_SUPPLY_SHANNONS * 2 / 100;

    let ecosystem = if tip_ts_ms < TS_2020_07_01_MS {
        ecosystem_quota * 97 / 100
    } else if tip_ts_ms < TS_2020_12_31_MS {
        ecosystem_quota * 75 / 100
    } else {
        ecosystem_quota * 50 / 100
    };
    let team = if tip_ts_ms < TS_2020_05_01_MS {
        team_quota * 2 / 3
    } else if tip_ts_ms < TS_2021_05_01_MS {
        team_quota / 2
    } else if tip_ts_ms < TS_2022_05_01_MS {
        team_quota / 3
    } else {
        0
    };
    let private_sale = if tip_ts_ms < TS_2020_05_01_MS {
        private_sale_quota / 3
    } else {
        0
    };
    let founding_partners = if tip_ts_ms < TS_2020_05_01_MS {
        founding_partner_quota
    } else if tip_ts_ms < TS_2021_05_01_MS {
        founding_partner_quota * 75 / 100
    } else if tip_ts_ms < TS_2022_05_01_MS {
        founding_partner_quota * 50 / 100
    } else {
        0
    };
    let foundation_reserve = if tip_ts_ms < TS_2020_07_01_MS {
        foundation_reserve_quota
    } else {
        0
    };

    ecosystem + team + private_sale + founding_partners + foundation_reserve
}

/// Latest synced block timestamp (ms) used to guard daily snapshots against persisting partial days
/// when BlockSyncer lags past midnight Beijing time.
async fn latest_committed_block_ts_ms(pool: &PgPool) -> Result<Option<i64>> {
    let ts: Option<i64> = sqlx::query_scalar("SELECT MAX(timestamp) FROM blocks")
        .fetch_one(pool)
        .await?;
    Ok(ts)
}

/// Catch up missing `daily_statistics` rows up to yesterday (Beijing day boundary) AND
/// repair any cross-day historical `forked_events` (`status = 0`, replacing `Charts::ForkedEventProcessor`).
pub async fn run_daily_statistics_and_fork_repair(pool: &PgPool, cfg: &Config) -> Result<usize> {
    let mut generated = 0usize;
    let Some(max_block_ts_ms) = latest_committed_block_ts_ms(pool).await? else {
        return Ok(0);
    };

    // 1. Cross-day forked_events repair (`Charts::ForkedEventProcessor`):
    //    Rebuilds BOTH affected `epoch_statistics` AND the contiguous range of `daily_statistics`
    //    from the earliest affected day through the latest generated day.
    let pending_forks = sqlx::query(
        "SELECT id, COALESCE(epoch_number, 0)::bigint AS ep, COALESCE(block_timestamp, 0)::bigint AS bts \
         FROM forked_events WHERE status = 0",
    )
    .fetch_all(pool)
    .await?;

    if !pending_forks.is_empty() {
        let latest_ds: Option<(i32, i64)> = sqlx::query_as(
            "SELECT created_at_unixtimestamp, COALESCE(block_timestamp, 0)::bigint \
             FROM daily_statistics \
             WHERE created_at_unixtimestamp IS NOT NULL \
             ORDER BY created_at_unixtimestamp DESC LIMIT 1",
        )
        .fetch_optional(pool)
        .await?;

        let mut fork_ids: Vec<i64> = Vec::with_capacity(pending_forks.len());
        let mut epochs_to_repair: HashSet<i64> = HashSet::new();
        let mut min_affected_day: Option<i64> = None;

        for r in pending_forks {
            let fid: i64 = r.try_get("id")?;
            let ep: i64 = r.try_get("ep")?;
            let bts: i64 = r.try_get("bts")?;
            fork_ids.push(fid);
            if ep > 0 {
                epochs_to_repair.insert(ep);
            }
            if let Some((_latest_day_ts, latest_block_ts)) = latest_ds {
                if bts < latest_block_ts {
                    let affected_day = beijing_beginning_of_day(bts / 1000);
                    min_affected_day = Some(match min_affected_day {
                        Some(prev) => prev.min(affected_day),
                        None => affected_day,
                    });
                }
            }
        }

        // Sync-completeness guard: if a cross-day reorg just rolled back tip, wait until
        // BlockSyncer finishes re-syncing past the end of `latest_day_ts` before repairing
        // `daily_statistics` and marking `forked_events.status = 1`.
        let can_repair_daily = match (min_affected_day, latest_ds) {
            (Some(_), Some((latest_day_ts, _))) => {
                let latest_day_end_ms = (latest_day_ts as i64 + 86_400) * 1000 - 1;
                max_block_ts_ms > latest_day_end_ms
            }
            _ => true,
        };

        if !can_repair_daily {
            tracing::warn!(
                max_block_ts_ms,
                latest_ds_day = ?latest_ds.map(|(d, _)| d),
                "deferring forked_events daily_statistics repair until BlockSyncer catches up past latest generated day"
            );
        } else {
            // Repair affected completed epochs (> 0)
            let mut sorted_epochs: Vec<i64> = epochs_to_repair.into_iter().collect();
            sorted_epochs.sort_unstable();
            for ep in sorted_epochs {
                let ep_len: Option<i64> = sqlx::query_scalar(
                    "SELECT MAX(COALESCE(length, 0))::bigint FROM blocks WHERE epoch = $1",
                )
                .bind(ep)
                .fetch_optional(pool)
                .await?
                .flatten();
                if let Some(len) = ep_len.filter(|&l| l > 0) {
                    let mut db_tx = pool.begin().await?;
                    let _ = maybe_upsert_epoch_statistic(&mut db_tx, ep, len).await?;
                    db_tx.commit().await?;
                }
            }

            // Repair contiguous range of daily_statistics from earliest affected day through latest_day_ts
            if let (Some(start_day), Some((latest_day_ts, _))) = (min_affected_day, latest_ds) {
                let mut cursor = start_day;
                while cursor <= latest_day_ts as i64 {
                    if generate_daily_statistic_for_day(pool, cfg, cursor).await? {
                        generated += 1;
                    }
                    cursor += 86_400;
                }
            }

            sqlx::query("UPDATE forked_events SET status = 1, updated_at = NOW() WHERE id = ANY($1)")
                .bind(&fork_ids)
                .execute(pool)
                .await?;
        }
    }

    // 2. Daily catch-up up to yesterday (Beijing TZ), strictly gated on `MAX(blocks.timestamp) > day_end_ms`
    //    so a lagging BlockSyncer NEVER permanently persists a partial-day snapshot.
    let today_start = beijing_beginning_of_day(chrono::Utc::now().timestamp());
    let yesterday_start = today_start - 86_400;

    let last_day: Option<i32> = sqlx::query_scalar(
        "SELECT created_at_unixtimestamp FROM daily_statistics \
         WHERE created_at_unixtimestamp IS NOT NULL \
         ORDER BY created_at_unixtimestamp DESC LIMIT 1",
    )
    .fetch_optional(pool)
    .await?;

    let mut cursor = if let Some(last) = last_day {
        (last as i64) + 86_400
    } else {
        let genesis_ts: Option<i64> =
            sqlx::query_scalar("SELECT timestamp FROM blocks WHERE number = 0 LIMIT 1")
                .fetch_optional(pool)
                .await?;
        let Some(gts) = genesis_ts else {
            return Ok(generated);
        };
        beijing_beginning_of_day(gts / 1000)
    };

    while cursor <= yesterday_start {
        let day_end_ms = (cursor + 86_400) * 1000 - 1;
        if max_block_ts_ms <= day_end_ms {
            break;
        }
        if generate_daily_statistic_for_day(pool, cfg, cursor).await? {
            generated += 1;
        }
        cursor += 86_400;
    }

    Ok(generated)
}

/// Compute and upsert a single `daily_statistics` row for `day_start_unix` (Beijing 00:00:00 UTC+8).
/// Returns `Ok(true)` if a row was generated/upserted, `Ok(false)` if the day had 0 committed txs.
pub async fn generate_daily_statistic_for_day(
    pool: &PgPool,
    cfg: &Config,
    day_start_unix: i64,
) -> Result<bool> {
    let started_at_ms = day_start_unix * 1000;
    let ended_at_ms = (day_start_unix + 86_400) * 1000 - 1;

    let tx_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM ckb_transactions \
         WHERE tx_status = 2 AND block_timestamp BETWEEN $1 AND $2",
    )
    .bind(started_at_ms)
    .bind(ended_at_ms)
    .fetch_one(pool)
    .await?;
    if tx_count == 0 {
        return Ok(false);
    }

    // Resolve start & tip blocks for this day (bounded to [started_at_ms, ended_at_ms] so PG
    // uses `index_blocks_on_timestamp` over ~10k rows instead of scanning `index_blocks_on_number`).
    let start_block = find_day_boundary_block(pool, started_at_ms, ended_at_ms, true).await?;
    let tip_block = find_day_boundary_block(pool, started_at_ms, ended_at_ms, false).await?;
    let (Some(start_b), Some(tip_b)) = (start_block, tip_block) else {
        return Ok(false);
    };
    let tip_dao = parse_dao_header(&tip_b.dao).unwrap_or(ckb_explorer_syncer::codecs::DaoHeader {
        c_i: 0,
        ar_i: 1,
        s_i: 0,
        u_i: 0,
    });

    // Load yesterday's daily_statistics (if any) for incremental counters
    let yday = load_yesterday_stats(pool, day_start_unix).await?;

    // 1. addresses_count
    let new_addrs: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM addresses WHERE block_timestamp BETWEEN $1 AND $2",
    )
    .bind(started_at_ms)
    .bind(ended_at_ms)
    .fetch_one(pool)
    .await?;
    let addresses_count = yday.addresses_count + new_addrs;

    // 2. DAO deposit, withdraw, depositors, compensation, avg deposit time
    let daily_dao_deposit = query_numeric_i128(
        pool,
        "SELECT COALESCE(SUM(value), 0)::text FROM dao_events \
         WHERE status = 1 AND event_type = 0 AND block_timestamp BETWEEN $1 AND $2",
        started_at_ms,
        ended_at_ms,
    )
    .await?;
    let daily_dao_withdraw = query_numeric_i128(
        pool,
        "SELECT COALESCE(SUM(value), 0)::text FROM dao_events \
         WHERE status = 1 AND event_type = 2 AND block_timestamp BETWEEN $1 AND $2",
        started_at_ms,
        ended_at_ms,
    )
    .await?;
    let total_dao_deposit = yday.total_dao_deposit + daily_dao_deposit - daily_dao_withdraw;

    // NULL-safe NOT EXISTS + point-in-time `consumed_block_timestamp` check so historical fork repairs
    // and multi-day catch-ups match the exact depositor set as of that day!
    let daily_dao_depositors_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT de.address_id)::bigint FROM dao_events de \
         WHERE de.status = 1 AND de.event_type = 0 AND de.block_timestamp BETWEEN $1 AND $2 \
           AND de.address_id IS NOT NULL \
           AND NOT EXISTS ( \
               SELECT 1 FROM dao_events de2 \
               WHERE de2.address_id = de.address_id \
                 AND de2.status = 1 AND de2.event_type = 0 \
                 AND de2.block_timestamp <= $1 \
                 AND (de2.consumed_block_timestamp > $1 OR de2.consumed_block_timestamp IS NULL) \
           )",
    )
    .bind(BigDecimal::from(started_at_ms))
    .bind(BigDecimal::from(ended_at_ms))
    .fetch_one(pool)
    .await?;
    let total_depositors_count = yday.total_depositors_count + daily_dao_depositors_count;

    let dao_depositors_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT address_id)::bigint FROM dao_events \
         WHERE status = 1 AND event_type = 0 \
           AND block_timestamp <= $1 \
           AND (consumed_block_timestamp > $1 OR consumed_block_timestamp IS NULL)",
    )
    .bind(BigDecimal::from(ended_at_ms))
    .fetch_one(pool)
    .await?;

    // Unmade & phase-1 unclaimed compensation at `ended_at_ms`, plus average deposit time
    let (unmade_interest, phase1_interest, avg_deposit_time_str) =
        compute_day_dao_unclaimed_and_avg_time(pool, ended_at_ms, tip_dao.ar_i).await?;
    let unclaimed_compensation = unmade_interest + phase1_interest;

    let claimed_today = query_numeric_i128(
        pool,
        "SELECT COALESCE(SUM(value), 0)::text FROM dao_events \
         WHERE status = 1 AND event_type = 3 AND block_timestamp BETWEEN $1 AND $2",
        started_at_ms,
        ended_at_ms,
    )
    .await?;
    let claimed_compensation = yday.claimed_compensation + claimed_today;
    let deposit_compensation = unclaimed_compensation + claimed_compensation;

    // 3. Estimated APC (exact RFC-0023 NervosDAO logarithmic integral matching DaoContract#estimated_apc)
    let epoch_idx = (tip_b.number - tip_b.start_number).max(0);
    let estimated_apc = compute_estimated_apc(tip_b.epoch, epoch_idx, tip_b.length.max(1));

    // 4. Mining reward, treasury, total_supply, knowledge_size, locked_capacity, circulating_supply, circulation_ratio
    // Bind `i64` directly against `blocks.timestamp` (bigint) to preserve `index_blocks_on_timestamp`!
    let mining_reward_today_str: String = sqlx::query_scalar(
        "SELECT COALESCE(SUM(secondary_reward), 0)::text FROM blocks \
         WHERE timestamp BETWEEN $1 AND $2",
    )
    .bind(started_at_ms)
    .bind(ended_at_ms)
    .fetch_one(pool)
    .await?;
    let mining_reward_today = parse_i128_decimal(&mining_reward_today_str).unwrap_or(0);
    let mining_reward = yday.mining_reward + mining_reward_today;
    let treasury_amount = (tip_dao.s_i as i128).saturating_sub(unmade_interest).max(0);
    let total_supply = (tip_dao.c_i as i128)
        .saturating_sub(BURN_QUOTA_SHANNONS)
        .saturating_sub(treasury_amount)
        .max(0);
    let knowledge_size = (tip_dao.u_i as i128)
        .saturating_sub(BURN_QUOTA_SHANNONS * 6 / 10)
        .max(0);

    // Query bug bounty balance by canonical `lock_hash` (addresses.address_hash stores CKB2021 full format!),
    // plus pre-2023 vesting tranches matching Ruby `MarketData`.
    let bug_bounty_lock_hash = address_to_lock_hash(BUG_BOUNTY_ADDR);
    let bug_bounty_balance: i128 = sqlx::query_scalar::<_, Option<String>>(
        "SELECT balance::text FROM addresses WHERE lock_hash = $1 LIMIT 1",
    )
    .bind(bug_bounty_lock_hash.as_bytes())
    .fetch_optional(pool)
    .await?
    .flatten()
    .and_then(|s| parse_i128_decimal(&s))
    .unwrap_or(0);
    let locked_capacity = bug_bounty_balance + compute_vesting_locked_capacity(tip_b.timestamp);
    let circulating_supply = (tip_dao.c_i as i128)
        .saturating_sub(tip_dao.s_i as i128)
        .saturating_sub(BURN_QUOTA_SHANNONS)
        .saturating_sub(locked_capacity)
        .max(0);
    let circulation_ratio = if circulating_supply > 0 {
        (BigDecimal::from(total_dao_deposit) / BigDecimal::from(circulating_supply))
            .with_scale_round(18, RoundingMode::HalfUp)
            .normalized()
    } else {
        BigDecimal::from(0u8)
    };

    // 5. Live/dead cells count & occupied_capacity (strictly committed partitions: status IN (0, 1)!)
    let created_cells_today: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM cell_outputs \
         WHERE status IN (0, 1) AND block_timestamp BETWEEN $1 AND $2",
    )
    .bind(BigDecimal::from(started_at_ms))
    .bind(BigDecimal::from(ended_at_ms))
    .fetch_one(pool)
    .await?;
    let dead_cells_today: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM cell_outputs \
         WHERE status = 1 AND consumed_block_timestamp BETWEEN $1 AND $2",
    )
    .bind(BigDecimal::from(started_at_ms))
    .bind(BigDecimal::from(ended_at_ms))
    .fetch_one(pool)
    .await?;
    let live_cells_count = (yday.live_cells_count + created_cells_today - dead_cells_today).max(0);
    let dead_cells_count = yday.dead_cells_count + dead_cells_today;

    let occupied_capacity_str: String = sqlx::query_scalar(
        "SELECT ( \
            COALESCE((SELECT SUM(occupied_capacity) FROM cell_outputs \
                      WHERE status = 0 AND block_timestamp <= $1), 0) + \
            COALESCE((SELECT SUM(occupied_capacity) FROM cell_outputs \
                      WHERE status = 1 AND block_timestamp <= $1 AND consumed_block_timestamp > $1), 0) \
         )::text",
    )
    .bind(BigDecimal::from(ended_at_ms))
    .fetch_one(pool)
    .await?;
    let occupied_capacity = BigDecimal::from_str(&occupied_capacity_str).unwrap_or_else(|_| BigDecimal::from(0u8));

    // 6. Block difficulty, hash rate, uncle rate, total_tx_fee
    let day_block_stats = sqlx::query(
        "SELECT COUNT(*)::bigint AS cnt, \
                COALESCE(SUM(uncles_count), 0)::bigint AS uncles, \
                COALESCE(SUM(total_transaction_fee), 0)::text AS fees \
         FROM blocks WHERE timestamp BETWEEN $1 AND $2",
    )
    .bind(started_at_ms)
    .bind(ended_at_ms)
    .fetch_one(pool)
    .await?;
    let total_blocks_count: i64 = day_block_stats.try_get("cnt")?;
    let total_uncles: i64 = day_block_stats.try_get("uncles")?;
    let total_tx_fee = BigDecimal::from_str(&day_block_stats.try_get::<String, _>("fees")?)
        .unwrap_or_else(|_| BigDecimal::from(0u8));

    let epoch_diffs = sqlx::query(
        "SELECT epoch, \
                (ARRAY_AGG(difficulty ORDER BY number ASC))[1] AS diff, \
                (MAX(number) - MIN(number) + 1)::bigint AS span \
         FROM blocks \
         WHERE timestamp BETWEEN $1 AND $2 \
         GROUP BY epoch",
    )
    .bind(started_at_ms)
    .bind(ended_at_ms)
    .fetch_all(pool)
    .await?;

    let mut total_diff = BigDecimal::from(0u8);
    for r in epoch_diffs {
        if let Some(d) = r.try_get::<Option<BigDecimal>, _>("diff")? {
            let span: i64 = r.try_get("span")?;
            total_diff += d * BigDecimal::from(span);
        }
    }
    let elapsed_ms = (tip_b.timestamp - start_b.timestamp).max(1);
    let avg_hash_rate = format_ratio(&total_diff / BigDecimal::from(elapsed_ms));
    let avg_difficulty = if total_blocks_count > 0 {
        format_ratio(&total_diff / BigDecimal::from(total_blocks_count))
    } else {
        "0".to_string()
    };
    let uncle_rate = if total_blocks_count > 0 {
        format_ratio(BigDecimal::from(total_uncles) / BigDecimal::from(total_blocks_count))
    } else {
        "0".to_string()
    };

    // 7. JSONB distributions & HODL wave & holder_count & active address contract distribution
    let addr_bal_dist = compute_address_balance_distribution(pool).await?;
    let block_time_dist = compute_block_time_distribution(pool, tip_b.number).await?;
    let epoch_time_dist = compute_epoch_time_distribution(pool).await?;
    let epoch_len_dist = compute_epoch_length_distribution(pool, tip_b.epoch).await?;
    let ckb_hodl_wave = compute_ckb_hodl_wave(pool, cfg, started_at_ms).await?;
    let holder_count = compute_holder_count(pool, started_at_ms).await?;
    let activity_dist =
        compute_activity_address_contract_distribution(pool, started_at_ms, ended_at_ms).await?;

    sqlx::query(
        "INSERT INTO daily_statistics \
            (created_at_unixtimestamp, block_timestamp, transactions_count, addresses_count, \
             daily_dao_deposit, total_dao_deposit, daily_dao_depositors_count, total_depositors_count, \
             dao_depositors_count, unclaimed_compensation, claimed_compensation, deposit_compensation, \
             average_deposit_time, estimated_apc, mining_reward, treasury_amount, live_cells_count, \
             dead_cells_count, avg_hash_rate, avg_difficulty, uncle_rate, total_tx_fee, \
             occupied_capacity, address_balance_distribution, circulating_supply, circulation_ratio, \
             total_supply, knowledge_size, locked_capacity, block_time_distribution, \
             epoch_time_distribution, epoch_length_distribution, ckb_hodl_wave, holder_count, \
             activity_address_contract_distribution, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, \
                 $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34, \
                 $35, NOW(), NOW()) \
         ON CONFLICT (created_at_unixtimestamp) DO UPDATE SET \
            block_timestamp = EXCLUDED.block_timestamp, \
            transactions_count = EXCLUDED.transactions_count, \
            addresses_count = EXCLUDED.addresses_count, \
            daily_dao_deposit = EXCLUDED.daily_dao_deposit, \
            total_dao_deposit = EXCLUDED.total_dao_deposit, \
            daily_dao_depositors_count = EXCLUDED.daily_dao_depositors_count, \
            total_depositors_count = EXCLUDED.total_depositors_count, \
            dao_depositors_count = EXCLUDED.dao_depositors_count, \
            unclaimed_compensation = EXCLUDED.unclaimed_compensation, \
            claimed_compensation = EXCLUDED.claimed_compensation, \
            deposit_compensation = EXCLUDED.deposit_compensation, \
            average_deposit_time = EXCLUDED.average_deposit_time, \
            estimated_apc = EXCLUDED.estimated_apc, \
            mining_reward = EXCLUDED.mining_reward, \
            treasury_amount = EXCLUDED.treasury_amount, \
            live_cells_count = EXCLUDED.live_cells_count, \
            dead_cells_count = EXCLUDED.dead_cells_count, \
            avg_hash_rate = EXCLUDED.avg_hash_rate, \
            avg_difficulty = EXCLUDED.avg_difficulty, \
            uncle_rate = EXCLUDED.uncle_rate, \
            total_tx_fee = EXCLUDED.total_tx_fee, \
            occupied_capacity = EXCLUDED.occupied_capacity, \
            address_balance_distribution = EXCLUDED.address_balance_distribution, \
            circulating_supply = EXCLUDED.circulating_supply, \
            circulation_ratio = EXCLUDED.circulation_ratio, \
            total_supply = EXCLUDED.total_supply, \
            knowledge_size = EXCLUDED.knowledge_size, \
            locked_capacity = EXCLUDED.locked_capacity, \
            block_time_distribution = EXCLUDED.block_time_distribution, \
            epoch_time_distribution = EXCLUDED.epoch_time_distribution, \
            epoch_length_distribution = EXCLUDED.epoch_length_distribution, \
            ckb_hodl_wave = EXCLUDED.ckb_hodl_wave, \
            holder_count = EXCLUDED.holder_count, \
            activity_address_contract_distribution = EXCLUDED.activity_address_contract_distribution, \
            updated_at = NOW()",
    )
    .bind(day_start_unix as i32)
    .bind(BigDecimal::from(tip_b.timestamp))
    .bind(tx_count.to_string())
    .bind(addresses_count.to_string())
    .bind(BigDecimal::from(daily_dao_deposit))
    .bind(total_dao_deposit.to_string())
    .bind(daily_dao_depositors_count as i32)
    .bind(total_depositors_count.to_string())
    .bind(dao_depositors_count.to_string())
    .bind(unclaimed_compensation.to_string())
    .bind(claimed_compensation.to_string())
    .bind(deposit_compensation.to_string())
    .bind(&avg_deposit_time_str)
    .bind(&estimated_apc)
    .bind(mining_reward.to_string())
    .bind(treasury_amount.to_string())
    .bind(live_cells_count.to_string())
    .bind(dead_cells_count.to_string())
    .bind(&avg_hash_rate)
    .bind(&avg_difficulty)
    .bind(&uncle_rate)
    .bind(&total_tx_fee)
    .bind(&occupied_capacity)
    .bind(&addr_bal_dist)
    .bind(BigDecimal::from(circulating_supply))
    .bind(&circulation_ratio)
    .bind(BigDecimal::from(total_supply))
    .bind(BigDecimal::from(knowledge_size))
    .bind(BigDecimal::from(locked_capacity))
    .bind(&block_time_dist)
    .bind(&epoch_time_dist)
    .bind(&epoch_len_dist)
    .bind(&ckb_hodl_wave)
    .bind(holder_count as i32)
    .bind(&activity_dist)
    .execute(pool)
    .await
    .context("failed to upsert daily_statistics")?;

    Ok(true)
}

/// Daily `udt_hourly_statistics` snapshot (replaces `GenerateUdtHourlyStatisticWorker`, optimized SQL).
/// Gated on `MAX(blocks.timestamp) > day_end_ms`, reuses the previous day's `amount` for UDTs with
/// zero activity since the last snapshot, and computes active/new UDT amounts in small 50-UDT batches
/// via a single-pass `type_scripts.script_hash -> cell_outputs.type_script_id` index scan instead of
/// joining all `udt_transactions` against `cell_outputs` twice.
pub async fn run_udt_hourly_statistics(pool: &PgPool) -> Result<usize> {
    let Some(max_block_ts_ms) = latest_committed_block_ts_ms(pool).await? else {
        return Ok(0);
    };
    let today_start = beijing_beginning_of_day(chrono::Utc::now().timestamp());
    let yesterday_start = today_start - 86_400;

    const WATERMARK_UDT_HOURLY: &str = "udt_hourly_statistics";
    // `udt_hourly_statistics` has no standalone index on `created_at_unixtimestamp` (only `(udt_id, created_at_unixtimestamp)`),
    // so sorting by `created_at_unixtimestamp DESC` full-scanned the table (~12.7s). Check `sync_watermarks`
    // first, falling back to `ORDER BY id DESC LIMIT 1` (PK index lookup, <0.5ms) on first run.
    let last_ts: Option<i64> = match get_watermark(pool, WATERMARK_UDT_HOURLY).await? {
        Some(t) if t > 0 => Some(t),
        _ => {
            let db_ts: Option<i32> = sqlx::query_scalar(
                "SELECT created_at_unixtimestamp FROM udt_hourly_statistics \
                 WHERE created_at_unixtimestamp IS NOT NULL \
                 ORDER BY id DESC LIMIT 1",
            )
            .fetch_optional(pool)
            .await?;
            if let Some(t) = db_ts {
                set_watermark(pool, WATERMARK_UDT_HOURLY, t as i64).await?;
                Some(t as i64)
            } else {
                None
            }
        }
    };

    let mut cursor = match last_ts {
        Some(t) if t >= yesterday_start => return Ok(0),
        Some(t) => t + 86_400,
        None => yesterday_start,
    };

    let mut missing_days: Vec<i32> = Vec::new();
    while cursor <= yesterday_start {
        let day_end_ms = (cursor + 86_400) * 1000 - 1;
        if max_block_ts_ms <= day_end_ms {
            break;
        }
        missing_days.push(cursor as i32);
        cursor += 86_400;
    }
    if missing_days.is_empty() {
        return Ok(0);
    }

    let target_udt_ids: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM udts WHERE udt_type IN (5, 6, 3, 7) AND published = true ORDER BY id ASC",
    )
    .fetch_all(pool)
    .await?;
    if target_udt_ids.is_empty() {
        if let Some(&max_day) = missing_days.last() {
            set_watermark(pool, WATERMARK_UDT_HOURLY, max_day as i64).await?;
        }
        return Ok(0);
    }

    // 1. Pure index-only count on `udt_transactions` PK `(udt_id, ckb_transaction_id)` — no join to `ckb_transactions`.
    let tx_rows = sqlx::query(
        "SELECT ut.udt_id, COUNT(*)::integer AS tx_cnt \
         FROM udt_transactions ut \
         WHERE ut.udt_id = ANY($1) \
         GROUP BY ut.udt_id",
    )
    .bind(&target_udt_ids)
    .fetch_all(pool)
    .await?;
    let mut tx_counts: HashMap<i64, i32> = HashMap::with_capacity(tx_rows.len());
    for r in tx_rows {
        tx_counts.insert(r.try_get("udt_id")?, r.try_get("tx_cnt")?);
    }

    // 2. Holders count from compact `udt_holder_allocations`.
    let holder_rows = sqlx::query(
        "SELECT udt_id, COALESCE(SUM(ckb_holder_count + btc_holder_count), 0)::integer AS cnt \
         FROM udt_holder_allocations \
         WHERE udt_id = ANY($1) \
         GROUP BY udt_id",
    )
    .bind(&target_udt_ids)
    .fetch_all(pool)
    .await?;
    let mut holders: HashMap<i64, i32> = HashMap::with_capacity(holder_rows.len());
    for r in holder_rows {
        holders.insert(r.try_get("udt_id")?, r.try_get("cnt")?);
    }

    // 3. Incremental carry-forward for `amount`: UDTs that already have a snapshot at `prev_ts`,
    //    had zero committed transactions since `prev_ts`, and have an unchanged tx count can
    //    carry forward `prev_amount` in 0ms without touching `cell_outputs`.
    let mut amounts: HashMap<i64, BigDecimal> = HashMap::with_capacity(target_udt_ids.len());
    let mut dirty_udt_ids: Vec<i64> = Vec::new();

    if let Some(prev_ts) = last_ts {
        let prev_rows = sqlx::query(
            "SELECT udt_id, COALESCE(ckb_transactions_count, 0) AS tx_cnt, COALESCE(amount, 0) AS amt \
             FROM udt_hourly_statistics \
             WHERE udt_id = ANY($1) AND created_at_unixtimestamp = $2",
        )
        .bind(&target_udt_ids)
        .bind(prev_ts as i32)
        .fetch_all(pool)
        .await?;
        let mut prev_map: HashMap<i64, (i32, BigDecimal)> = HashMap::with_capacity(prev_rows.len());
        for r in prev_rows {
            prev_map.insert(
                r.try_get("udt_id")?,
                (r.try_get("tx_cnt")?, r.try_get("amt")?),
            );
        }

        // Conservative lower bound (`prev_ts * 1000`, start of previous snapshot day) uses
        // `ckb_transactions_committed_block_timestamp_id_idx` + `index_udt_transactions_on_ckb_transaction_id`.
        let active_ids: Vec<i64> = sqlx::query_scalar(
            "SELECT DISTINCT ut.udt_id \
             FROM ckb_transactions ct \
             JOIN udt_transactions ut ON ut.ckb_transaction_id = ct.id \
             WHERE ct.tx_status = 2 AND ct.block_timestamp >= $1",
        )
        .bind(prev_ts * 1000)
        .fetch_all(pool)
        .await?;
        let active_set: HashSet<i64> = active_ids.into_iter().collect();

        for &uid in &target_udt_ids {
            let cur_tx_cnt = tx_counts.get(&uid).copied().unwrap_or(0);
            if let Some((prev_tx_cnt, prev_amt)) = prev_map.get(&uid) {
                if *prev_tx_cnt == cur_tx_cnt && !active_set.contains(&uid) {
                    amounts.insert(uid, prev_amt.clone());
                    continue;
                }
            }
            dirty_udt_ids.push(uid);
        }
    } else {
        dirty_udt_ids.extend_from_slice(&target_udt_ids);
    }

    // 4. Recompute `amount` for active/new UDTs by first resolving `(udt_id, type_script_id)`
    //    and querying `cell_outputs WHERE type_script_id = $1 AND status IN (0, 1)` per UDT.
    //    Passing 30-50 UDTs in a single `JOIN cell_outputs` caused PostgreSQL to pick a Hash Join
    //    with a full sequential scan of `cell_outputs_dead` (142.75s on Testnet); querying each
    //    `type_script_id` directly guarantees `cell_outputs_{live,dead}_type_script_id_idx` scans.
    if !dirty_udt_ids.is_empty() {
        let mut ts_pairs: Vec<(i64, i64)> = Vec::with_capacity(dirty_udt_ids.len());
        for chunk in dirty_udt_ids.chunks(500) {
            let rows = sqlx::query(
                "SELECT u.id AS udt_id, ts.id AS ts_id \
                 FROM udts u \
                 JOIN type_scripts ts ON ts.script_hash = u.type_hash \
                 WHERE u.id = ANY($1)",
            )
            .bind(chunk)
            .fetch_all(pool)
            .await?;
            for r in rows {
                ts_pairs.push((r.try_get("udt_id")?, r.try_get("ts_id")?));
            }
        }
        for (uid, ts_id) in ts_pairs {
            let amt: BigDecimal = sqlx::query_scalar(
                "SELECT GREATEST( \
                            COALESCE(SUM(udt_amount) FILTER (WHERE status = 1), 0), \
                            COALESCE(SUM(udt_amount), 0) \
                        )::numeric(40,0) \
                 FROM cell_outputs \
                 WHERE type_script_id = $1 AND status IN (0, 1)",
            )
            .bind(ts_id)
            .fetch_one(pool)
            .await?;
            amounts.insert(uid, amt);
        }
    }

    // 5. Batch-upsert all (udt_id, day_ts) rows atomically in 1,000-row UNNEST chunks.
    let zero = BigDecimal::from(0u8);
    let total_rows = target_udt_ids.len() * missing_days.len();
    let mut udt_col: Vec<i64> = Vec::with_capacity(total_rows);
    let mut tx_col: Vec<i32> = Vec::with_capacity(total_rows);
    let mut amt_col: Vec<BigDecimal> = Vec::with_capacity(total_rows);
    let mut holder_col: Vec<i32> = Vec::with_capacity(total_rows);
    let mut ts_col: Vec<i32> = Vec::with_capacity(total_rows);

    for &day_ts in &missing_days {
        for &uid in &target_udt_ids {
            udt_col.push(uid);
            tx_col.push(tx_counts.get(&uid).copied().unwrap_or(0));
            amt_col.push(amounts.get(&uid).cloned().unwrap_or_else(|| zero.clone()));
            holder_col.push(holders.get(&uid).copied().unwrap_or(0));
            ts_col.push(day_ts);
        }
    }

    let mut db_tx = pool.begin().await?;
    let mut rows_affected = 0usize;
    let mut offset = 0usize;
    while offset < total_rows {
        let end = (offset + 1000).min(total_rows);
        let res = sqlx::query(
            "INSERT INTO udt_hourly_statistics \
                (udt_id, ckb_transactions_count, amount, holders_count, created_at_unixtimestamp, \
                 created_at, updated_at) \
             SELECT v.udt_id, v.tx_cnt, v.amt, v.holders_cnt, v.ts, NOW(), NOW() \
             FROM UNNEST($1::bigint[], $2::integer[], $3::numeric[], $4::integer[], $5::integer[]) \
                  AS v(udt_id, tx_cnt, amt, holders_cnt, ts) \
             ON CONFLICT (udt_id, created_at_unixtimestamp) DO UPDATE SET \
                ckb_transactions_count = EXCLUDED.ckb_transactions_count, \
                amount = EXCLUDED.amount, \
                holders_count = EXCLUDED.holders_count, \
                updated_at = NOW()",
        )
        .bind(&udt_col[offset..end])
        .bind(&tx_col[offset..end])
        .bind(&amt_col[offset..end])
        .bind(&holder_col[offset..end])
        .bind(&ts_col[offset..end])
        .execute(&mut *db_tx)
        .await
        .context("failed to upsert udt_hourly_statistics batch")?;
        rows_affected += res.rows_affected() as usize;
        offset = end;
    }
    db_tx.commit().await?;

    if let Some(&max_day) = missing_days.last() {
        set_watermark(pool, WATERMARK_UDT_HOURLY, max_day as i64).await?;
    }

    Ok(rows_affected)
}

/// Daily 6-metric `rgbpp_assets_statistics` snapshot (replaces `GenerateRgbppAssetsStatisticWorker`).
/// Gated on `MAX(blocks.timestamp) > day_end_ms`, evaluates ALL missing days in a single pass:
/// - `ft_txs` / `dob_txs` use a single-snapshot `total_all_time - tail_after(ended_ms)` CTE so we
///   never join full-history `udt_transactions` / `token_transfers` against `ckb_transactions_committed`.
/// - `btc_holders` / `ckb_holders` compute `MIN(created_at)` per address once across all missing days.
pub async fn run_rgbpp_assets_statistics(pool: &PgPool) -> Result<usize> {
    let Some(max_block_ts_ms) = latest_committed_block_ts_ms(pool).await? else {
        return Ok(0);
    };
    let today_start = beijing_beginning_of_day(chrono::Utc::now().timestamp());
    let yesterday_start = today_start - 86_400;

    const WATERMARK_RGBPP_ASSETS: &str = "rgbpp_assets_statistics";
    let last_ts: Option<i64> = match get_watermark(pool, WATERMARK_RGBPP_ASSETS).await? {
        Some(t) if t > 0 => Some(t),
        _ => {
            // Use composite unique index `(indicator, network, created_at_unixtimestamp)` backward scan (<0.2ms),
            // falling back to PK backward scan if indicator=0/network=0 is somehow absent.
            let db_ts: Option<i32> = match sqlx::query_scalar(
                "SELECT created_at_unixtimestamp FROM rgbpp_assets_statistics \
                 WHERE indicator = 0 AND network = 0 AND created_at_unixtimestamp IS NOT NULL \
                 ORDER BY created_at_unixtimestamp DESC LIMIT 1",
            )
            .fetch_optional(pool)
            .await?
            {
                Some(t) => Some(t),
                None => {
                    sqlx::query_scalar(
                        "SELECT created_at_unixtimestamp FROM rgbpp_assets_statistics \
                         WHERE created_at_unixtimestamp IS NOT NULL \
                         ORDER BY id DESC LIMIT 1",
                    )
                    .fetch_optional(pool)
                    .await?
                }
            };
            if let Some(t) = db_ts {
                set_watermark(pool, WATERMARK_RGBPP_ASSETS, t as i64).await?;
                Some(t as i64)
            } else {
                None
            }
        }
    };

    let mut cursor = match last_ts {
        Some(t) if t >= yesterday_start => return Ok(0),
        Some(t) => t + 86_400,
        None => yesterday_start,
    };

    let mut missing_days: Vec<i64> = Vec::new();
    while cursor <= yesterday_start {
        let ended_ms = (cursor + 86_400) * 1000 - 1;
        if max_block_ts_ms <= ended_ms {
            break;
        }
        missing_days.push(cursor);
        cursor += 86_400;
    }
    if missing_days.is_empty() {
        return Ok(0);
    }

    let day_ts_i32: Vec<i32> = missing_days.iter().map(|&d| d as i32).collect();
    let ended_ms_vec: Vec<i64> = missing_days.iter().map(|&d| (d + 86_400) * 1000 - 1).collect();
    let ended_secs_vec: Vec<i64> = missing_days.iter().map(|&d| d + 86_399).collect();
    let next_day_secs_vec: Vec<f64> = missing_days.iter().map(|&d| (d + 86_400) as f64).collect();
    let min_ended_ms = ended_ms_vec[0];

    // 1. (ft_count=0, global=0) across all missing days
    let ft_count_rows = sqlx::query(
        "SELECT d.day_ts, \
                (SELECT COUNT(*)::bigint FROM udts u \
                 WHERE u.udt_type IN (5, 6) AND u.block_timestamp <= d.ended_ms) AS val \
         FROM UNNEST($1::integer[], $2::bigint[]) AS d(day_ts, ended_ms)",
    )
    .bind(&day_ts_i32)
    .bind(&ended_ms_vec)
    .fetch_all(pool)
    .await?;
    let mut ft_counts: HashMap<i32, i64> = HashMap::with_capacity(missing_days.len());
    for r in ft_count_rows {
        ft_counts.insert(r.try_get("day_ts")?, r.try_get("val")?);
    }

    // 2. (dob_count=1, global=0) across all missing days
    let dob_count_rows = sqlx::query(
        "SELECT d.day_ts, \
                (SELECT COUNT(*)::bigint FROM token_collections tc \
                 WHERE tc.standard = 'spore' AND tc.block_timestamp <= d.ended_ms) AS val \
         FROM UNNEST($1::integer[], $2::bigint[]) AS d(day_ts, ended_ms)",
    )
    .bind(&day_ts_i32)
    .bind(&ended_ms_vec)
    .fetch_all(pool)
    .await?;
    let mut dob_counts: HashMap<i32, i64> = HashMap::with_capacity(missing_days.len());
    for r in dob_count_rows {
        dob_counts.insert(r.try_get("day_ts")?, r.try_get("val")?);
    }

    // 3. (transactions_count=3, btc=2) across all missing days
    let btc_tx_rows = sqlx::query(
        "SELECT d.day_ts, \
                (SELECT COUNT(*)::bigint FROM bitcoin_transactions bt \
                 WHERE bt.time <= d.ended_secs) AS val \
         FROM UNNEST($1::integer[], $2::bigint[]) AS d(day_ts, ended_secs)",
    )
    .bind(&day_ts_i32)
    .bind(&ended_secs_vec)
    .fetch_all(pool)
    .await?;
    let mut btc_tx_counts: HashMap<i32, i64> = HashMap::with_capacity(missing_days.len());
    for r in btc_tx_rows {
        btc_tx_counts.insert(r.try_get("day_ts")?, r.try_get("val")?);
    }

    // 4a. xUDT committed tx count per day via single-MVCC-snapshot `total_all_time - tail_after(ended_ms)`:
    //     `total` runs index-only over `udt_transactions` (no join to `ckb_transactions_committed`),
    //     while `tail` only touches recent committed txs with `block_timestamp > min_ended_ms`.
    let ft_tx_rows = sqlx::query(
        "WITH total AS MATERIALIZED ( \
            SELECT COUNT(DISTINCT ut.ckb_transaction_id)::bigint AS cnt \
            FROM udt_transactions ut \
            JOIN udts u ON u.id = ut.udt_id \
            WHERE u.udt_type IN (5, 6) \
         ), \
         tail AS MATERIALIZED ( \
            SELECT DISTINCT ct.id, ct.block_timestamp \
            FROM ckb_transactions ct \
            JOIN udt_transactions ut ON ut.ckb_transaction_id = ct.id \
            JOIN udts u ON u.id = ut.udt_id \
            WHERE ct.tx_status = 2 \
              AND ct.block_timestamp > $1 \
              AND u.udt_type IN (5, 6) \
         ) \
         SELECT d.day_ts, \
                GREATEST( \
                    0::bigint, \
                    (SELECT cnt FROM total) - \
                    (SELECT COUNT(*)::bigint FROM tail t WHERE t.block_timestamp > d.ended_ms) \
                ) AS val \
         FROM UNNEST($2::integer[], $3::bigint[]) AS d(day_ts, ended_ms)",
    )
    .bind(min_ended_ms)
    .bind(&day_ts_i32)
    .bind(&ended_ms_vec)
    .fetch_all(pool)
    .await?;
    let mut ft_tx_counts: HashMap<i32, i64> = HashMap::with_capacity(missing_days.len());
    for r in ft_tx_rows {
        ft_tx_counts.insert(r.try_get("day_ts")?, r.try_get("val")?);
    }

    // 4b. Spore DOB committed tx count per day via the same single-snapshot `total - tail` CTE.
    let dob_tx_rows = sqlx::query(
        "WITH total AS MATERIALIZED ( \
            SELECT COUNT(DISTINCT tt.transaction_id)::bigint AS cnt \
            FROM token_transfers tt \
            JOIN token_items ti ON ti.id = tt.item_id \
            JOIN token_collections tc ON tc.id = ti.collection_id \
            WHERE tc.standard = 'spore' \
         ), \
         tail AS MATERIALIZED ( \
            SELECT DISTINCT ct.id, ct.block_timestamp \
            FROM ckb_transactions ct \
            JOIN token_transfers tt ON tt.transaction_id = ct.id \
            JOIN token_items ti ON ti.id = tt.item_id \
            JOIN token_collections tc ON tc.id = ti.collection_id \
            WHERE ct.tx_status = 2 \
              AND ct.block_timestamp > $1 \
              AND tc.standard = 'spore' \
         ) \
         SELECT d.day_ts, \
                GREATEST( \
                    0::bigint, \
                    (SELECT cnt FROM total) - \
                    (SELECT COUNT(*)::bigint FROM tail t WHERE t.block_timestamp > d.ended_ms) \
                ) AS val \
         FROM UNNEST($2::integer[], $3::bigint[]) AS d(day_ts, ended_ms)",
    )
    .bind(min_ended_ms)
    .bind(&day_ts_i32)
    .bind(&ended_ms_vec)
    .fetch_all(pool)
    .await?;
    let mut dob_tx_counts: HashMap<i32, i64> = HashMap::with_capacity(missing_days.len());
    for r in dob_tx_rows {
        dob_tx_counts.insert(r.try_get("day_ts")?, r.try_get("val")?);
    }

    // 5 & 6. Single-pass `btc_holders` (indicator=2, network=2) and `ckb_holders` (indicator=2, network=1)
    //        across ALL missing days (`MIN(created_at) < cutoff` <=> `EXISTS(created_at < cutoff)`).
    let holder_rows = sqlx::query(
        "WITH qualifying_addrs AS MATERIALIZED ( \
            SELECT ua.address_id, MIN(ua.created_at) AS first_at \
            FROM udt_accounts ua \
            JOIN udts u ON u.id = ua.udt_id \
            WHERE u.udt_type IN (5, 6, 3, 7) AND u.published = true AND ua.amount > 0 \
            GROUP BY ua.address_id \
         ), \
         btc_first AS MATERIALIZED ( \
            SELECT bam.bitcoin_address_id, MIN(bam.created_at) AS first_at \
            FROM bitcoin_address_mappings bam \
            JOIN qualifying_addrs qa ON qa.address_id = bam.ckb_address_id \
            GROUP BY bam.bitcoin_address_id \
         ) \
         SELECT d.day_ts, \
                (SELECT COUNT(*)::bigint FROM btc_first bf \
                 WHERE bf.first_at < (to_timestamp(d.next_day_secs) AT TIME ZONE 'UTC')) AS btc_holders, \
                (SELECT COUNT(*)::bigint FROM qualifying_addrs qa \
                 WHERE qa.first_at < (to_timestamp(d.next_day_secs) AT TIME ZONE 'UTC')) AS ckb_holders \
         FROM UNNEST($1::integer[], $2::double precision[]) AS d(day_ts, next_day_secs)",
    )
    .bind(&day_ts_i32)
    .bind(&next_day_secs_vec)
    .fetch_all(pool)
    .await?;
    let mut btc_holders_map: HashMap<i32, i64> = HashMap::with_capacity(missing_days.len());
    let mut ckb_holders_map: HashMap<i32, i64> = HashMap::with_capacity(missing_days.len());
    for r in holder_rows {
        let day_ts: i32 = r.try_get("day_ts")?;
        btc_holders_map.insert(day_ts, r.try_get("btc_holders")?);
        ckb_holders_map.insert(day_ts, r.try_get("ckb_holders")?);
    }

    // Persist all missing days' 6 metrics atomically in one transaction.
    let total_metrics = missing_days.len() * 6;
    let mut ind_col: Vec<i32> = Vec::with_capacity(total_metrics);
    let mut net_col: Vec<i32> = Vec::with_capacity(total_metrics);
    let mut val_col: Vec<BigDecimal> = Vec::with_capacity(total_metrics);
    let mut ts_col: Vec<i32> = Vec::with_capacity(total_metrics);

    for &day_ts in &day_ts_i32 {
        let ft_count = ft_counts.get(&day_ts).copied().unwrap_or(0);
        let dob_count = dob_counts.get(&day_ts).copied().unwrap_or(0);
        let btc_tx_count = btc_tx_counts.get(&day_ts).copied().unwrap_or(0);
        let ckb_tx_count = ft_tx_counts.get(&day_ts).copied().unwrap_or(0)
            + dob_tx_counts.get(&day_ts).copied().unwrap_or(0);
        let btc_holders = btc_holders_map.get(&day_ts).copied().unwrap_or(0);
        let ckb_holders = ckb_holders_map.get(&day_ts).copied().unwrap_or(0);

        for (indicator, network, val) in [
            (0, 0, ft_count),
            (1, 0, dob_count),
            (3, 2, btc_tx_count),
            (3, 1, ckb_tx_count),
            (2, 2, btc_holders),
            (2, 1, ckb_holders),
        ] {
            ind_col.push(indicator);
            net_col.push(network);
            val_col.push(BigDecimal::from(val));
            ts_col.push(day_ts);
        }
    }

    let mut db_tx = pool.begin().await?;
    sqlx::query(
        "INSERT INTO rgbpp_assets_statistics \
            (indicator, network, value, created_at_unixtimestamp, created_at, updated_at) \
         SELECT v.ind, v.net, v.val, v.ts, NOW(), NOW() \
         FROM UNNEST($1::integer[], $2::integer[], $3::numeric[], $4::integer[]) \
              AS v(ind, net, val, ts) \
         ON CONFLICT (indicator, network, created_at_unixtimestamp) DO UPDATE SET \
            value = EXCLUDED.value, updated_at = NOW()",
    )
    .bind(&ind_col)
    .bind(&net_col)
    .bind(&val_col)
    .bind(&ts_col)
    .execute(&mut *db_tx)
    .await
    .context("failed to upsert rgbpp_assets_statistics")?;
    db_tx.commit().await?;

    if let Some(&last_day) = missing_days.last() {
        set_watermark(pool, WATERMARK_RGBPP_ASSETS, last_day).await?;
    }

    Ok(total_metrics)
}

// ---------------------------------------------------------------------------
// Internal helpers for DailyStatistic
// ---------------------------------------------------------------------------

struct DayBlockRow {
    number: i64,
    timestamp: i64,
    epoch: i64,
    start_number: i64,
    length: i64,
    dao: String,
}

async fn find_day_boundary_block(
    pool: &PgPool,
    started_at_ms: i64,
    ended_at_ms: i64,
    is_start: bool,
) -> Result<Option<DayBlockRow>> {
    // Materialize the 1-day timestamp slice via `index_blocks_on_timestamp` (~10k rows) before
    // ordering by `number`. Writing `WHERE timestamp BETWEEN $1 AND $2 ORDER BY number ASC LIMIT 1`
    // directly fooled PostgreSQL into scanning `index_blocks_on_number` from block #0 (692s!).
    let sql = if is_start {
        "WITH day_blocks AS MATERIALIZED ( \
            SELECT number, timestamp, epoch, COALESCE(start_number, 0)::bigint AS start_number, \
                   COALESCE(length, 0)::bigint AS length, COALESCE(dao, '') AS dao \
            FROM blocks WHERE timestamp BETWEEN $1 AND $2 \
         ) \
         SELECT * FROM day_blocks ORDER BY number ASC LIMIT 1"
    } else {
        "WITH day_blocks AS MATERIALIZED ( \
            SELECT number, timestamp, epoch, COALESCE(start_number, 0)::bigint AS start_number, \
                   COALESCE(length, 0)::bigint AS length, COALESCE(dao, '') AS dao \
            FROM blocks WHERE timestamp BETWEEN $1 AND $2 \
         ) \
         SELECT * FROM day_blocks ORDER BY number DESC LIMIT 1"
    };
    let row = sqlx::query(sql)
        .bind(started_at_ms)
        .bind(ended_at_ms)
        .fetch_optional(pool)
        .await?;
    let Some(r) = row else {
        return Ok(None);
    };
    Ok(Some(DayBlockRow {
        number: r.try_get("number")?,
        timestamp: r.try_get("timestamp")?,
        epoch: r.try_get("epoch")?,
        start_number: r.try_get("start_number")?,
        length: r.try_get("length")?,
        dao: r.try_get("dao")?,
    }))
}

#[derive(Default)]
struct YesterdayStats {
    addresses_count: i64,
    total_dao_deposit: i128,
    total_depositors_count: i64,
    claimed_compensation: i128,
    mining_reward: i128,
    live_cells_count: i64,
    dead_cells_count: i64,
}

async fn load_yesterday_stats(pool: &PgPool, day_start_unix: i64) -> Result<YesterdayStats> {
    let row = sqlx::query(
        "SELECT addresses_count, total_dao_deposit, total_depositors_count, \
                claimed_compensation, mining_reward, live_cells_count, dead_cells_count \
         FROM daily_statistics \
         WHERE created_at_unixtimestamp < $1 \
         ORDER BY created_at_unixtimestamp DESC LIMIT 1",
    )
    .bind(day_start_unix as i32)
    .fetch_optional(pool)
    .await?;

    let Some(r) = row else {
        return Ok(YesterdayStats::default());
    };
    let parse_i64 = |col: &str| -> i64 {
        r.try_get::<Option<String>, _>(col)
            .ok()
            .flatten()
            .and_then(|s| parse_i128_decimal(&s))
            .unwrap_or(0) as i64
    };
    let parse_i128 = |col: &str| -> i128 {
        r.try_get::<Option<String>, _>(col)
            .ok()
            .flatten()
            .and_then(|s| parse_i128_decimal(&s))
            .unwrap_or(0)
    };
    Ok(YesterdayStats {
        addresses_count: parse_i64("addresses_count"),
        total_dao_deposit: parse_i128("total_dao_deposit"),
        total_depositors_count: parse_i64("total_depositors_count"),
        claimed_compensation: parse_i128("claimed_compensation"),
        mining_reward: parse_i128("mining_reward"),
        live_cells_count: parse_i64("live_cells_count"),
        dead_cells_count: parse_i64("dead_cells_count"),
    })
}

fn parse_i128_decimal(s: &str) -> Option<i128> {
    BigDecimal::from_str(s.trim())
        .ok()
        .and_then(|bd| bd.with_scale(0).to_string().parse::<i128>().ok())
}

async fn query_numeric_i128(pool: &PgPool, sql: &str, a: i64, b: i64) -> Result<i128> {
    let s: String = sqlx::query_scalar(sql)
        .bind(BigDecimal::from(a))
        .bind(BigDecimal::from(b))
        .fetch_one(pool)
        .await?;
    Ok(parse_i128_decimal(&s).unwrap_or(0))
}

async fn compute_day_dao_unclaimed_and_avg_time(
    pool: &PgPool,
    ended_at_ms: i64,
    tip_ar_i: u64,
) -> Result<(i128, i128, String)> {
    let ended_bd = BigDecimal::from(ended_at_ms);

    // Stream unmade deposit cells as of ended_at_ms in O(1) Rust RAM (partition-pruned to committed live/dead cells).
    let mut unmade_stream = sqlx::query(
        "SELECT co.capacity::bigint AS cap, \
                COALESCE(co.occupied_capacity, 0)::bigint AS occ, \
                COALESCE(co.block_timestamp, 0)::bigint AS bts, \
                COALESCE(NULLIF(co.dao, ''), b.dao, '') AS dao \
         FROM dao_events de \
         JOIN cell_outputs co ON co.id = de.cell_output_id AND co.status IN (0, 1) \
         LEFT JOIN blocks b ON b.id = co.block_id::bigint \
         WHERE de.status = 1 AND de.event_type = 0 \
           AND de.block_timestamp <= $1 \
           AND (de.consumed_block_timestamp > $1 OR de.consumed_block_timestamp IS NULL)",
    )
    .bind(&ended_bd)
    .fetch(pool);

    let mut unmade_interest: i128 = 0;
    let mut weighted_ms: i128 = 0;
    let mut total_cap: i128 = 0;

    while let Some(r) = unmade_stream.try_next().await? {
        let cap: i64 = r.try_get("cap")?;
        let occ: i64 = r.try_get("occ")?;
        let bts: i64 = r.try_get("bts")?;
        let dao_hex: String = r.try_get("dao")?;
        if let Some(dep_hdr) = parse_dao_header(&dao_hex) {
            unmade_interest += calc_dao_interest(cap, occ, dep_hdr.ar_i, tip_ar_i) as i128;
        }
        total_cap += cap as i128;
        weighted_ms += (cap as i128) * ((ended_at_ms - bts).max(0) as i128);
    }
    drop(unmade_stream);

    // Phase-1 withdrawing cells as of ended_at_ms: split into UNION ALL of two index-friendly
    // branches (`cell_output_id IS NOT NULL` via PK vs legacy `cell_output_id IS NULL` via
    // `(ckb_transaction_id, cell_index, status)`) to avoid cross-column OR scans on cell_outputs_dead.
    let phase1_rows = sqlx::query(
        "SELECT co.capacity::bigint AS cap, \
                COALESCE(co.occupied_capacity, 0)::bigint AS occ, \
                COALESCE(co.block_timestamp, 0)::bigint AS wd_bts, \
                COALESCE(NULLIF(co.dao, ''), b.dao, '') AS wd_dao, \
                cd.data AS cell_data \
         FROM dao_events de \
         JOIN cell_outputs co ON co.id = de.cell_output_id AND co.status IN (0, 1) \
         LEFT JOIN blocks b ON b.id = co.block_id::bigint \
         LEFT JOIN cell_data cd ON cd.cell_output_id = co.id \
         WHERE co.cell_type = 2 \
           AND de.status = 1 AND de.event_type = 2 AND de.cell_output_id IS NOT NULL \
           AND de.block_timestamp <= $1 \
           AND (de.consumed_block_timestamp > $1 OR de.consumed_block_timestamp IS NULL) \
         UNION ALL \
         SELECT co.capacity::bigint AS cap, \
                COALESCE(co.occupied_capacity, 0)::bigint AS occ, \
                COALESCE(co.block_timestamp, 0)::bigint AS wd_bts, \
                COALESCE(NULLIF(co.dao, ''), b.dao, '') AS wd_dao, \
                cd.data AS cell_data \
         FROM dao_events de \
         JOIN cell_outputs co ON co.ckb_transaction_id = de.ckb_transaction_id \
              AND co.cell_index = de.cell_index AND co.status IN (0, 1) \
         LEFT JOIN blocks b ON b.id = co.block_id::bigint \
         LEFT JOIN cell_data cd ON cd.cell_output_id = co.id \
         WHERE co.cell_type = 2 \
           AND de.status = 1 AND de.event_type = 2 AND de.cell_output_id IS NULL \
           AND de.block_timestamp <= $1 \
           AND (de.consumed_block_timestamp > $1 OR de.consumed_block_timestamp IS NULL)",
    )
    .bind(&ended_bd)
    .fetch_all(pool)
    .await?;

    let mut dep_nums: HashSet<i64> = HashSet::new();
    let mut wd_items: Vec<(i64, i64, i64, String, i64)> = Vec::new();
    for r in phase1_rows {
        let cap: i64 = r.try_get("cap")?;
        let occ: i64 = r.try_get("occ")?;
        let wd_bts: i64 = r.try_get("wd_bts")?;
        let wd_dao: String = r.try_get("wd_dao")?;
        let data: Option<Vec<u8>> = r.try_get("cell_data")?;
        if let Some(raw) = data.as_deref().filter(|b| b.len() >= 8) {
            let dep_num = u64::from_le_bytes(raw[0..8].try_into().unwrap()) as i64;
            dep_nums.insert(dep_num);
            wd_items.push((cap, occ, wd_bts, wd_dao, dep_num));
        }
    }

    let dep_daos = load_block_daos(pool, &dep_nums).await?;
    let mut dep_timestamps: HashMap<i64, i64> = HashMap::new();
    if !dep_nums.is_empty() {
        let nums: Vec<i64> = dep_nums.iter().copied().collect();
        let rows = sqlx::query("SELECT number, timestamp FROM blocks WHERE number = ANY($1)")
            .bind(&nums)
            .fetch_all(pool)
            .await?;
        for r in rows {
            dep_timestamps.insert(r.try_get("number")?, r.try_get("timestamp")?);
        }
    }

    let mut phase1_interest: i128 = 0;
    for (cap, occ, wd_bts, wd_dao, dep_num) in wd_items {
        if let (Some(dep_hex), Some(wd_hdr)) = (dep_daos.get(&dep_num), parse_dao_header(&wd_dao)) {
            if let Some(dep_hdr) = parse_dao_header(dep_hex) {
                phase1_interest += calc_dao_interest(cap, occ, dep_hdr.ar_i, wd_hdr.ar_i) as i128;
            }
        }
        if let Some(&dep_ts) = dep_timestamps.get(&dep_num) {
            total_cap += cap as i128;
            weighted_ms += (cap as i128) * ((wd_bts - dep_ts).max(0) as i128);
        }
    }

    let avg_days = if total_cap > 0 {
        let days = BigDecimal::from(weighted_ms)
            / BigDecimal::from(total_cap)
            / BigDecimal::from(86_400_000i64);
        days.with_scale_round(3, RoundingMode::Down)
            .normalized()
            .to_plain_string()
    } else {
        "0".to_string()
    };

    Ok((unmade_interest, phase1_interest, avg_days))
}

/// Exact RFC-0023 `DaoContract#estimated_apc` (2190 epochs/year, 8760-epoch 4-year halving checkpoints,
/// piecewise logarithmic integral, `.truncate(4)` without trailing zeros).
pub fn compute_estimated_apc(epoch_number: i64, epoch_index: i64, epoch_length: i64) -> String {
    const GENESIS_ISSUANCE: f64 = 33_600_000_000.0;
    const ANNUAL_PRIMARY_ISSUANCE_BASE: f64 = GENESIS_ISSUANCE / 8.0; // 4.2B
    const PRIMARY_ISSUANCE_PER_YEAR_BASE: f64 = 4_200_000_000.0;
    const EPOCHS_IN_ONE_NATURAL_YEAR: f64 = 2190.0;
    const YEARS_IN_PERIOD: f64 = 4.0;
    const EPOCHS_IN_PERIOD: f64 = EPOCHS_IN_ONE_NATURAL_YEAR * YEARS_IN_PERIOD; // 8760.0
    const SECONDARY_ISSUANCE_PER_EPOCH: f64 = 1_344_000_000.0 / 2190.0;

    let start_epoch_number = epoch_number.max(0) as f64;
    let scaled_end_epoch_number = start_epoch_number + EPOCHS_IN_ONE_NATURAL_YEAR - 1.0;
    let ratio = 1.0;

    let checkpoint_start = ((start_epoch_number + 1.0) / EPOCHS_IN_PERIOD).ceil() * EPOCHS_IN_PERIOD;
    let checkpoint_end =
        ((scaled_end_epoch_number + 1.0) / EPOCHS_IN_PERIOD).floor() * EPOCHS_IN_PERIOD;

    let mut checkpoints: Vec<i64> = Vec::new();
    if checkpoint_end >= checkpoint_start {
        let size = ((checkpoint_end - checkpoint_start) / EPOCHS_IN_PERIOD) as i64 + 1;
        for idx in 0..size {
            let cp = (idx as f64 * EPOCHS_IN_PERIOD + checkpoint_start - 1.0) as i64;
            checkpoints.push(cp);
        }
    }
    let start_i = start_epoch_number as i64;
    let end_i = scaled_end_epoch_number as i64;
    if checkpoints.is_empty() || checkpoints[0] > start_i {
        checkpoints.insert(0, start_i);
    }
    if *checkpoints.last().unwrap() < end_i {
        checkpoints.push(end_i);
    }

    let norm_len = epoch_length.max(1);
    let norm_index = (epoch_index.max(0) * 1800) / norm_len;

    let alpha_fn = |start_num: f64| -> f64 {
        let period = ((start_num + 1.0) / EPOCHS_IN_PERIOD).floor() as i32;
        let p = PRIMARY_ISSUANCE_PER_YEAR_BASE / 2.0_f64.powi(period) / EPOCHS_IN_ONE_NATURAL_YEAR;
        p / SECONDARY_ISSUANCE_PER_EPOCH
    };

    let primary_issuance = |start_num: f64| -> f64 {
        let periods = (start_num / EPOCHS_IN_PERIOD).floor() as i32;
        let mut sum = GENESIS_ISSUANCE;
        for item in 0..periods {
            sum += (ANNUAL_PRIMARY_ISSUANCE_BASE * YEARS_IN_PERIOD) / 2.0_f64.powi(item);
        }
        sum + (ANNUAL_PRIMARY_ISSUANCE_BASE
            * ((start_num + 1.0 - (periods as f64) * EPOCHS_IN_PERIOD)
                / EPOCHS_IN_ONE_NATURAL_YEAR))
            / 2.0_f64.powi(periods)
    };

    let secondary_issuance = |start_num: f64| -> f64 {
        let deposit_fraction = start_num + (norm_index / 1800) as f64;
        let epochs = if deposit_fraction > 0.0 {
            deposit_fraction + 1.0
        } else {
            deposit_fraction
        };
        epochs * SECONDARY_ISSUANCE_PER_EPOCH
    };

    let mut compound = 1.0_f64;
    for win in checkpoints.windows(2) {
        let s_num = win[0] as f64;
        let e_num = win[1] as f64;
        let a = alpha_fn(s_num);
        let sn = SECONDARY_ISSUANCE_PER_EPOCH * (e_num - s_num);
        let total = primary_issuance(s_num) + secondary_issuance(s_num);
        if total > 0.0 {
            let r = (1.0 + (a + 1.0) * sn / total).ln() / (a + 1.0);
            compound *= 1.0 + r;
        }
    }

    let rate = compound - 1.0;
    let apc = (rate * 100.0) / ratio;
    BigDecimal::from_str(&format!("{apc:.12}"))
        .unwrap_or_else(|_| BigDecimal::from(0u8))
        .with_scale_round(4, RoundingMode::Down)
        .normalized()
        .to_plain_string()
}

async fn compute_address_balance_distribution(pool: &PgPool) -> Result<Value> {
    // Compute all 9 balance buckets in ONE single pass via `index_addresses_on_balance`
    // (`WHERE visible = true AND balance > 0`) instead of 9 separate scans (64.3s on Testnet).
    // Emit JSON numbers (not strings!) matching Ruby DailyStatistic JSONB schema.
    let row = sqlx::query(
        "SELECT \
            COUNT(*) FILTER (WHERE balance <= 10000000000)::bigint AS b0, \
            COUNT(*) FILTER (WHERE balance > 10000000000 AND balance <= 100000000000)::bigint AS b1, \
            COUNT(*) FILTER (WHERE balance > 100000000000 AND balance <= 1000000000000)::bigint AS b2, \
            COUNT(*) FILTER (WHERE balance > 1000000000000 AND balance <= 10000000000000)::bigint AS b3, \
            COUNT(*) FILTER (WHERE balance > 10000000000000 AND balance <= 100000000000000)::bigint AS b4, \
            COUNT(*) FILTER (WHERE balance > 100000000000000 AND balance <= 1000000000000000)::bigint AS b5, \
            COUNT(*) FILTER (WHERE balance > 1000000000000000 AND balance <= 10000000000000000)::bigint AS b6, \
            COUNT(*) FILTER (WHERE balance > 10000000000000000 AND balance <= 100000000000000000)::bigint AS b7, \
            COUNT(*) FILTER (WHERE balance > 100000000000000000)::bigint AS b8 \
         FROM addresses \
         WHERE visible = true AND balance > 0",
    )
    .fetch_one(pool)
    .await?;

    let labels: [i64; 9] = [
        100,
        1_000,
        10_000,
        100_000,
        1_000_000,
        10_000_000,
        100_000_000,
        1_000_000_000,
        10_000_000_000,
    ];
    let cols = ["b0", "b1", "b2", "b3", "b4", "b5", "b6", "b7", "b8"];
    let mut out = Vec::with_capacity(9);
    let mut cumulative = 0i64;
    for (label, col) in labels.into_iter().zip(cols) {
        let cnt: i64 = row.try_get(col)?;
        cumulative += cnt;
        out.push(json!([label, cnt, cumulative]));
    }
    Ok(Value::Array(out))
}

async fn compute_block_time_distribution(pool: &PgPool, tip_number: i64) -> Result<Value> {
    let start_num = (tip_number - 49_999).max(0);
    let rows = sqlx::query(
        "SELECT LEAST(500, GREATEST(1, ((block_time - 1) / 100 + 1)::integer)) AS bucket, \
                COUNT(*)::bigint AS cnt \
         FROM blocks \
         WHERE number BETWEEN $1 AND $2 AND block_time > 0 AND block_time <= 50000 \
         GROUP BY 1",
    )
    .bind(start_num)
    .bind(tip_number)
    .fetch_all(pool)
    .await?;

    let mut counts = vec![0i64; 500];
    for r in rows {
        let b: i32 = r.try_get("bucket")?;
        let c: i64 = r.try_get("cnt")?;
        if (1..=500).contains(&b) {
            counts[(b - 1) as usize] = c;
        }
    }
    let out: Vec<Value> = counts
        .into_iter()
        .enumerate()
        .map(|(i, c)| json!([((i + 1) as f64) / 10.0, c]))
        .collect();
    Ok(Value::Array(out))
}

async fn compute_epoch_time_distribution(pool: &PgPool) -> Result<Value> {
    let rows = sqlx::query("SELECT epoch_time FROM epoch_statistics WHERE epoch_time > 0")
        .fetch_all(pool)
        .await?;

    // 121 buckets: [0..=180] (idx 0), [181..=299] (idx 1..=119), [>299] (idx 120)
    let mut counts = vec![0i64; 121];
    for r in rows {
        let et_ms: i64 = r.try_get("epoch_time")?;
        if et_ms <= 180 * 60_000 {
            counts[0] += 1;
        } else if et_ms > 299 * 60_000 {
            counts[120] += 1;
        } else {
            let mins = ((et_ms - 1) / 60_000) + 1; // 181..=299
            let idx = (mins - 180) as usize;
            if idx < 121 {
                counts[idx] += 1;
            }
        }
    }
    let mut out = Vec::with_capacity(121);
    out.push(json!([180i64, counts[0]]));
    for (offset, &c) in counts[1..].iter().enumerate() {
        out.push(json!([(181 + offset) as i64, c]));
    }
    Ok(Value::Array(out))
}

async fn compute_epoch_length_distribution(pool: &PgPool, tip_epoch: i64) -> Result<Value> {
    let start_ep = (tip_epoch - 499).max(0);
    let rows = sqlx::query(
        "SELECT epoch_length FROM epoch_statistics WHERE epoch_number BETWEEN $1 AND $2",
    )
    .bind(start_ep)
    .bind(tip_epoch)
    .fetch_all(pool)
    .await?;

    // 11 buckets: (700,800], (800,900], ..., (1700,1800]
    let mut counts = vec![0i64; 11];
    for r in rows {
        if let Some(len) = r.try_get::<Option<i32>, _>("epoch_length")? {
            if len > 700 && len <= 1800 {
                let idx = ((len - 701) / 100) as usize;
                if idx < 11 {
                    counts[idx] += 1;
                }
            }
        }
    }
    let out: Vec<Value> = counts
        .into_iter()
        .enumerate()
        .map(|(i, c)| json!([((i + 8) * 100) as i64, c]))
        .collect();
    Ok(Value::Array(out))
}

fn bjt_sub_months_ms(bjt_dt: DateTime<FixedOffset>, months: u32) -> i64 {
    bjt_dt
        .checked_sub_months(Months::new(months))
        .map(|d| d.timestamp() * 1000)
        .unwrap_or_else(|| bjt_dt.timestamp() * 1000 - (months as i64) * 30 * 86_400_000)
}

async fn compute_ckb_hodl_wave(pool: &PgPool, cfg: &Config, t_ms: i64) -> Result<Value> {
    let genesis_ts = if cfg.net_mode == "mainnet" {
        MAINNET_GENESIS_TS_MS
    } else {
        TESTNET_GENESIS_TS_MS
    };
    let day_ms: i64 = 86_400_000;
    let bjt_tz = FixedOffset::east_opt(BEIJING_OFFSET_SECS as i32).expect("valid +08:00");
    let bjt_dt = DateTime::from_timestamp(t_ms / 1000, 0)
        .unwrap_or_default()
        .with_timezone(&bjt_tz);

    // Calendar-exact boundaries matching Rails `years_ago` / `months_ago` / `weeks_ago` / `days_ago`.
    let y3_ms = bjt_sub_months_ms(bjt_dt, 36);
    let y1_ms = bjt_sub_months_ms(bjt_dt, 12);
    let m6_ms = bjt_sub_months_ms(bjt_dt, 6);
    let m3_ms = bjt_sub_months_ms(bjt_dt, 3);
    let m1_ms = bjt_sub_months_ms(bjt_dt, 1);
    let w1_ms = t_ms - 7 * day_ms;
    let d1_ms = t_ms - day_ms;

    // Tuple: (key, from_ms_opt, to_ms_inclusive, gate_boundary_ms_opt -> skip if genesis_ts > gate)
    let buckets: [(&str, Option<i64>, i64, Option<i64>); 8] = [
        ("over_three_years", None, y3_ms - 1, Some(y3_ms)),
        ("one_year_to_three_years", Some(y3_ms), y1_ms - 1, Some(y1_ms)),
        ("six_months_to_one_year", Some(y1_ms), m6_ms - 1, Some(m6_ms)),
        ("three_months_to_six_months", Some(m6_ms), m3_ms - 1, Some(m3_ms)),
        ("one_month_to_three_months", Some(m3_ms), m1_ms - 1, Some(m1_ms)),
        ("one_week_to_one_month", Some(m1_ms), w1_ms - 1, None),
        ("day_to_one_week", Some(w1_ms), d1_ms - 1, None),
        ("latest_day", Some(d1_ms), t_ms - 1, None),
    ];

    // Compute all 8 age buckets in ONE single pass over `cell_outputs_live` + ONE single pass over
    // `cell_outputs_dead` (`consumed_block_timestamp >= t_ms` via `cell_outputs_dead_consumed_block_timestamp_idx`)
    // instead of 8 separate pairs of scans (11.5s on Testnet).
    let row = sqlx::query(
        "SELECT \
            COALESCE(SUM(capacity) FILTER (WHERE block_timestamp <= $1), 0)::text AS b0, \
            COALESCE(SUM(capacity) FILTER (WHERE block_timestamp BETWEEN $2 AND $3), 0)::text AS b1, \
            COALESCE(SUM(capacity) FILTER (WHERE block_timestamp BETWEEN $4 AND $5), 0)::text AS b2, \
            COALESCE(SUM(capacity) FILTER (WHERE block_timestamp BETWEEN $6 AND $7), 0)::text AS b3, \
            COALESCE(SUM(capacity) FILTER (WHERE block_timestamp BETWEEN $8 AND $9), 0)::text AS b4, \
            COALESCE(SUM(capacity) FILTER (WHERE block_timestamp BETWEEN $10 AND $11), 0)::text AS b5, \
            COALESCE(SUM(capacity) FILTER (WHERE block_timestamp BETWEEN $12 AND $13), 0)::text AS b6, \
            COALESCE(SUM(capacity) FILTER (WHERE block_timestamp BETWEEN $14 AND $15), 0)::text AS b7 \
         FROM ( \
            SELECT capacity, block_timestamp FROM cell_outputs \
            WHERE status = 0 AND block_timestamp <= $15 \
            UNION ALL \
            SELECT capacity, block_timestamp FROM cell_outputs \
            WHERE status = 1 AND consumed_block_timestamp >= $16 AND block_timestamp <= $15 \
         ) u",
    )
    .bind(BigDecimal::from(y3_ms - 1))
    .bind(BigDecimal::from(y3_ms))
    .bind(BigDecimal::from(y1_ms - 1))
    .bind(BigDecimal::from(y1_ms))
    .bind(BigDecimal::from(m6_ms - 1))
    .bind(BigDecimal::from(m6_ms))
    .bind(BigDecimal::from(m3_ms - 1))
    .bind(BigDecimal::from(m3_ms))
    .bind(BigDecimal::from(m1_ms - 1))
    .bind(BigDecimal::from(m1_ms))
    .bind(BigDecimal::from(w1_ms - 1))
    .bind(BigDecimal::from(w1_ms))
    .bind(BigDecimal::from(d1_ms - 1))
    .bind(BigDecimal::from(d1_ms))
    .bind(BigDecimal::from(t_ms - 1))
    .bind(BigDecimal::from(t_ms))
    .fetch_one(pool)
    .await?;

    let cols = ["b0", "b1", "b2", "b3", "b4", "b5", "b6", "b7"];
    let mut map = serde_json::Map::new();
    let mut total_shannons: i128 = 0;

    for ((key, _from_opt, _to_ms, gate_ms), col) in buckets.into_iter().zip(cols) {
        if let Some(boundary) = gate_ms {
            if genesis_ts > boundary {
                map.insert(key.to_string(), json!(0.0));
                continue;
            }
        }
        let s: String = row.try_get(col)?;
        let shannons = parse_i128_decimal(&s).unwrap_or(0);
        total_shannons += shannons;
        let ckb = (BigDecimal::from(shannons) / BigDecimal::from(100_000_000i64))
            .with_scale(8)
            .to_plain_string();
        map.insert(key.to_string(), json!(ckb.parse::<f64>().unwrap_or(0.0)));
    }

    let total_ckb = (BigDecimal::from(total_shannons) / BigDecimal::from(100_000_000i64))
        .with_scale(8)
        .to_plain_string();
    map.insert(
        "total_supply".to_string(),
        json!(total_ckb.parse::<f64>().unwrap_or(0.0)),
    );
    Ok(Value::Object(map))
}

async fn compute_holder_count(pool: &PgPool, t_ms: i64) -> Result<i64> {
    let cnt: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM ( \
            SELECT address_id FROM cell_outputs WHERE status = 0 AND block_timestamp <= $1 \
            UNION \
            SELECT address_id FROM cell_outputs \
            WHERE status = 1 AND block_timestamp <= $1 AND consumed_block_timestamp >= $2 \
         ) t",
    )
    .bind(BigDecimal::from(t_ms - 1))
    .bind(BigDecimal::from(t_ms))
    .fetch_one(pool)
    .await?;
    Ok(cnt)
}

async fn compute_activity_address_contract_distribution(
    pool: &PgPool,
    started_at_ms: i64,
    ended_at_ms: i64,
) -> Result<Value> {
    let rows = sqlx::query(
        "WITH day_addrs AS ( \
            SELECT DISTINCT co.address_id::bigint AS addr_id \
            FROM cell_outputs co \
            JOIN blocks b ON co.block_id = b.id::numeric \
            WHERE co.status IN (0, 1) AND b.timestamp BETWEEN $1 AND $2 \
         ) \
         SELECT ls.code_hash, COUNT(*)::bigint AS cnt \
         FROM day_addrs da \
         JOIN addresses a ON a.id = da.addr_id \
         JOIN lock_scripts ls ON ls.id = a.lock_script_id \
         GROUP BY ls.code_hash \
         ORDER BY cnt DESC",
    )
    .bind(started_at_ms)
    .bind(ended_at_ms)
    .fetch_all(pool)
    .await?;

    let mut out = Vec::new();
    let mut others = 0i64;

    for r in rows {
        let code_hash_raw: Vec<u8> = r.try_get("code_hash")?;
        let cnt: i64 = r.try_get("cnt")?;
        let code_hash_hex = decode_hex_bytea(&code_hash_raw);
        let name: Option<String> = sqlx::query_scalar(
            "SELECT name FROM contracts \
             WHERE is_lock_script = true AND name IS NOT NULL AND name != '' \
               AND (type_hash = $1 OR data_hash = $1) \
             LIMIT 1",
        )
        .bind(code_hash_hex.as_bytes())
        .fetch_optional(pool)
        .await?;

        if let Some(n) = name {
            out.push(json!({ n: cnt }));
        } else {
            others += cnt;
        }
    }
    if others > 0 {
        out.push(json!({ "Others": others }));
    }
    Ok(Value::Array(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn computes_rfc0023_estimated_apc_matching_ruby() {
        // Exact golden values verified directly against Ruby `DaoContract#estimated_apc`:
        assert_eq!(compute_estimated_apc(0, 0, 1800), "3.7005");
        // Crosses first halving checkpoint at epoch 8760:
        assert_eq!(compute_estimated_apc(8000, 900, 1800), "2.4054");
        // Post-halving epoch 10000:
        assert_eq!(compute_estimated_apc(10000, 0, 1800), "2.2603");
    }

    #[test]
    fn computes_market_data_vesting_locked_capacity() {
        // Before 2020-05-01: all 5 tranches locked
        assert!(compute_vesting_locked_capacity(TS_2020_05_01_MS - 1) > 0);
        // Strictly decreasing across release dates
        assert!(
            compute_vesting_locked_capacity(TS_2020_05_01_MS)
                < compute_vesting_locked_capacity(TS_2020_05_01_MS - 1)
        );
        // After 2022-12-31 00:00:00 UTC: all vesting tranches unlocked (0)
        assert_eq!(compute_vesting_locked_capacity(TS_2022_12_31_MS), 0);
        assert_eq!(compute_vesting_locked_capacity(TS_2022_12_31_MS + 86_400_000), 0);
    }
}

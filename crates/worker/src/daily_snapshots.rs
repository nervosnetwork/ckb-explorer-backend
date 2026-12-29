use crate::dao_metrics::load_block_daos;
use crate::watermarks::{beijing_beginning_of_day, decode_hex_bytea};
use anyhow::{Context, Result};
use bigdecimal::BigDecimal;
use ckb_explorer_core::Config;
use ckb_explorer_syncer::codecs::{calc_dao_interest, parse_dao_header};
use serde_json::{json, Value};
use sqlx::{PgPool, Row};
use std::collections::{HashMap, HashSet};
use std::str::FromStr;

const BURN_QUOTA_SHANNONS: i128 = 840_000_000_000_000_000; // 8.4B CKB * 10^8
const MAINNET_GENESIS_TS_MS: i64 = 1_573_852_190_812;
const TESTNET_GENESIS_TS_MS: i64 = 1_589_276_230_000;
const BUG_BOUNTY_ADDR: &str = "ckb1qyqy6mtud5sgctjwgg6gydd0ea05mr339lnslczzrc";

/// Catch up missing `daily_statistics` rows up to yesterday (Beijing day boundary) AND
/// repair any cross-day historical `forked_events` (`status = 0`, replacing `Charts::ForkedEventProcessor`).
pub async fn run_daily_statistics_and_fork_repair(pool: &PgPool, cfg: &Config) -> Result<usize> {
    let mut generated = 0usize;

    // 1. Cross-day forked_events repair (`Charts::ForkedEventProcessor`)
    let pending_forks = sqlx::query(
        "SELECT id, block_timestamp::bigint AS bts FROM forked_events WHERE status = 0",
    )
    .fetch_all(pool)
    .await?;

    if !pending_forks.is_empty() {
        let latest_ds: Option<(i32, i64)> = sqlx::query_as(
            "SELECT created_at_unixtimestamp, COALESCE(block_timestamp, 0)::bigint \
             FROM daily_statistics ORDER BY created_at_unixtimestamp DESC LIMIT 1",
        )
        .fetch_optional(pool)
        .await?;

        let mut fork_ids: Vec<i64> = Vec::with_capacity(pending_forks.len());
        let mut days_to_repair: HashSet<i64> = HashSet::new();
        for r in pending_forks {
            let fid: i64 = r.try_get("id")?;
            let bts: i64 = r.try_get("bts")?;
            fork_ids.push(fid);
            if let Some((latest_day_ts, latest_block_ts)) = latest_ds {
                if bts < latest_block_ts {
                    let affected_day = beijing_beginning_of_day(bts / 1000);
                    days_to_repair.insert(affected_day);
                    days_to_repair.insert(latest_day_ts as i64);
                }
            }
        }
        let mut sorted_days: Vec<i64> = days_to_repair.into_iter().collect();
        sorted_days.sort_unstable();
        for day_ts in sorted_days {
            if generate_daily_statistic_for_day(pool, cfg, day_ts).await? {
                generated += 1;
            }
        }
        sqlx::query("UPDATE forked_events SET status = 1, updated_at = NOW() WHERE id = ANY($1)")
            .bind(&fork_ids)
            .execute(pool)
            .await?;
    }

    // 2. Daily catch-up up to yesterday (Beijing TZ)
    let today_start = beijing_beginning_of_day(chrono::Utc::now().timestamp());
    let yesterday_start = today_start - 86_400;

    let last_day: Option<i32> = sqlx::query_scalar(
        "SELECT created_at_unixtimestamp FROM daily_statistics ORDER BY created_at_unixtimestamp DESC LIMIT 1",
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

    // Resolve start & tip blocks for this day
    let start_block = find_day_boundary_block(pool, started_at_ms, true).await?;
    let tip_block = find_day_boundary_block(pool, ended_at_ms, false).await?;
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

    let daily_dao_depositors_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT address_id)::bigint FROM dao_events \
         WHERE status = 1 AND event_type = 0 AND block_timestamp BETWEEN $1 AND $2 \
           AND address_id NOT IN ( \
               SELECT address_id FROM dao_events \
               WHERE status = 1 AND event_type = 0 AND consumed_transaction_id IS NULL \
                 AND block_timestamp <= $1 \
           )",
    )
    .bind(BigDecimal::from(started_at_ms))
    .bind(BigDecimal::from(ended_at_ms))
    .fetch_one(pool)
    .await?;
    let total_depositors_count = yday.total_depositors_count + daily_dao_depositors_count;

    let dao_depositors_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT address_id)::bigint FROM dao_events \
         WHERE status = 1 AND event_type = 0 AND consumed_transaction_id IS NULL \
           AND block_timestamp <= $1",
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

    // 3. Estimated APC (NervosDAO formula matching DaoContract#estimated_apc)
    let fraction_epoch = if tip_b.length > 0 {
        tip_b.epoch as f64 + (tip_b.number - tip_b.start_number) as f64 / tip_b.length as f64
    } else {
        tip_b.epoch as f64
    };
    let estimated_apc = compute_estimated_apc(fraction_epoch);

    // 4. Mining reward, treasury, total_supply, knowledge_size, locked_capacity, circulating_supply, circulation_ratio
    let mining_reward_today = query_numeric_i128(
        pool,
        "SELECT COALESCE(SUM(secondary_reward), 0)::text FROM blocks \
         WHERE timestamp BETWEEN $1 AND $2",
        started_at_ms,
        ended_at_ms,
    )
    .await?;
    let mining_reward = yday.mining_reward + mining_reward_today;
    let treasury_amount = (tip_dao.s_i as i128).saturating_sub(unmade_interest).max(0);
    let total_supply = (tip_dao.c_i as i128)
        .saturating_sub(BURN_QUOTA_SHANNONS)
        .saturating_sub(treasury_amount)
        .max(0);
    let knowledge_size = (tip_dao.u_i as i128)
        .saturating_sub(BURN_QUOTA_SHANNONS * 6 / 10)
        .max(0);

    let bug_bounty_balance: i128 = sqlx::query_scalar::<_, Option<String>>(
        "SELECT balance::text FROM addresses WHERE address_hash = $1 LIMIT 1",
    )
    .bind(BUG_BOUNTY_ADDR.as_bytes())
    .fetch_optional(pool)
    .await?
    .flatten()
    .and_then(|s| parse_i128_decimal(&s))
    .unwrap_or(0);
    let locked_capacity = bug_bounty_balance;
    let circulating_supply = (tip_dao.c_i as i128)
        .saturating_sub(tip_dao.s_i as i128)
        .saturating_sub(BURN_QUOTA_SHANNONS)
        .saturating_sub(locked_capacity)
        .max(0);
    let circulation_ratio = if circulating_supply > 0 {
        BigDecimal::from(total_dao_deposit) / BigDecimal::from(circulating_supply)
    } else {
        BigDecimal::from(0u8)
    };

    // 5. Live/dead cells count & occupied_capacity
    let created_cells_today: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM cell_outputs WHERE block_timestamp BETWEEN $1 AND $2",
    )
    .bind(BigDecimal::from(started_at_ms))
    .bind(BigDecimal::from(ended_at_ms))
    .fetch_one(pool)
    .await?;
    let dead_cells_today: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM cell_outputs WHERE consumed_block_timestamp BETWEEN $1 AND $2",
    )
    .bind(BigDecimal::from(started_at_ms))
    .bind(BigDecimal::from(ended_at_ms))
    .fetch_one(pool)
    .await?;
    let live_cells_count = (yday.live_cells_count + created_cells_today - dead_cells_today).max(0);
    let dead_cells_count = yday.dead_cells_count + dead_cells_today;

    let occupied_capacity_str: String = sqlx::query_scalar(
        "SELECT COALESCE(SUM(occupied_capacity), 0)::text FROM cell_outputs \
         WHERE block_timestamp <= $1 \
           AND (consumed_block_timestamp > $1 OR consumed_block_timestamp = 0 OR consumed_block_timestamp IS NULL)",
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
    let avg_hash_rate = (&total_diff / BigDecimal::from(elapsed_ms)).to_plain_string();
    let avg_difficulty = if total_blocks_count > 0 {
        (&total_diff / BigDecimal::from(total_blocks_count)).to_plain_string()
    } else {
        "0".to_string()
    };
    let uncle_rate = if total_blocks_count > 0 {
        (BigDecimal::from(total_uncles) / BigDecimal::from(total_blocks_count)).to_plain_string()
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
pub async fn run_udt_hourly_statistics(pool: &PgPool) -> Result<usize> {
    let today_start = beijing_beginning_of_day(chrono::Utc::now().timestamp());
    let yesterday_start = today_start - 86_400;

    let last_ts: Option<i32> = sqlx::query_scalar(
        "SELECT created_at_unixtimestamp FROM udt_hourly_statistics \
         ORDER BY created_at_unixtimestamp DESC LIMIT 1",
    )
    .fetch_optional(pool)
    .await?;

    let target_ts = match last_ts {
        Some(t) if (t as i64) >= yesterday_start => return Ok(0),
        Some(t) => (t as i64) + 86_400,
        None => yesterday_start,
    };

    let res = sqlx::query(
        "WITH target_udts AS ( \
            SELECT id FROM udts WHERE udt_type IN (5, 6, 3, 7) AND published = true \
         ), \
         tx_stats AS ( \
            SELECT ut.udt_id, COUNT(*)::integer AS tx_cnt \
            FROM udt_transactions ut \
            JOIN target_udts tu ON tu.id = ut.udt_id \
            GROUP BY ut.udt_id \
         ), \
         in_amts AS ( \
            SELECT ut.udt_id, COALESCE(SUM(co.udt_amount), 0) AS amt \
            FROM udt_transactions ut \
            JOIN target_udts tu ON tu.id = ut.udt_id \
            JOIN cell_outputs co ON co.consumed_by_id = ut.ckb_transaction_id \
            GROUP BY ut.udt_id \
         ), \
         out_amts AS ( \
            SELECT ut.udt_id, COALESCE(SUM(co.udt_amount), 0) AS amt \
            FROM udt_transactions ut \
            JOIN target_udts tu ON tu.id = ut.udt_id \
            JOIN cell_outputs co ON co.ckb_transaction_id = ut.ckb_transaction_id \
            GROUP BY ut.udt_id \
         ), \
         holders AS ( \
            SELECT udt_id, COALESCE(SUM(ckb_holder_count + btc_holder_count), 0)::integer AS cnt \
            FROM udt_holder_allocations \
            GROUP BY udt_id \
         ) \
         INSERT INTO udt_hourly_statistics \
            (udt_id, ckb_transactions_count, amount, holders_count, created_at_unixtimestamp, \
             created_at, updated_at) \
         SELECT tu.id, \
                COALESCE(ts.tx_cnt, 0), \
                GREATEST(COALESCE(ia.amt, 0), COALESCE(oa.amt, 0))::numeric(40,0), \
                COALESCE(h.cnt, 0), \
                $1, NOW(), NOW() \
         FROM target_udts tu \
         LEFT JOIN tx_stats ts ON ts.udt_id = tu.id \
         LEFT JOIN in_amts ia ON ia.udt_id = tu.id \
         LEFT JOIN out_amts oa ON oa.udt_id = tu.id \
         LEFT JOIN holders h ON h.udt_id = tu.id \
         ON CONFLICT (udt_id, created_at_unixtimestamp) DO UPDATE SET \
            ckb_transactions_count = EXCLUDED.ckb_transactions_count, \
            amount = EXCLUDED.amount, \
            holders_count = EXCLUDED.holders_count, \
            updated_at = NOW()",
    )
    .bind(target_ts as i32)
    .execute(pool)
    .await
    .context("failed to generate udt_hourly_statistics")?;

    Ok(res.rows_affected() as usize)
}

/// Daily 6-metric `rgbpp_assets_statistics` snapshot (replaces `GenerateRgbppAssetsStatisticWorker`).
pub async fn run_rgbpp_assets_statistics(pool: &PgPool) -> Result<usize> {
    let today_start = beijing_beginning_of_day(chrono::Utc::now().timestamp());
    let yesterday_start = today_start - 86_400;

    let last_ts: Option<i32> = sqlx::query_scalar(
        "SELECT created_at_unixtimestamp FROM rgbpp_assets_statistics \
         ORDER BY created_at_unixtimestamp DESC LIMIT 1",
    )
    .fetch_optional(pool)
    .await?;

    let target_ts = match last_ts {
        Some(t) if (t as i64) >= yesterday_start => return Ok(0),
        Some(t) => (t as i64) + 86_400,
        None => yesterday_start,
    };

    let ended_secs = target_ts + 86_399;
    let ended_ms = (target_ts + 86_400) * 1000 - 1;

    // 1. (ft_count=0, global=0)
    let ft_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM udts WHERE udt_type IN (5, 6) AND block_timestamp <= $1",
    )
    .bind(ended_ms)
    .fetch_one(pool)
    .await?;

    // 2. (dob_count=1, global=0)
    let dob_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM token_collections \
         WHERE standard = 'spore' AND block_timestamp <= $1",
    )
    .bind(ended_ms)
    .fetch_one(pool)
    .await?;

    // 3. (transactions_count=3, btc=2)
    let btc_tx_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM bitcoin_transactions WHERE time <= $1",
    )
    .bind(ended_secs)
    .fetch_one(pool)
    .await?;

    // 4. (transactions_count=3, ckb=1) = |ft_tx_ids| + |dob_tx_ids|
    let ft_txs: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT ut.ckb_transaction_id)::bigint \
         FROM udt_transactions ut \
         JOIN udts u ON u.id = ut.udt_id \
         JOIN ckb_transactions ct ON ct.id = ut.ckb_transaction_id \
         WHERE u.udt_type IN (5, 6) AND ct.tx_status = 2 AND ct.block_timestamp <= $1",
    )
    .bind(ended_ms)
    .fetch_one(pool)
    .await?;
    let dob_txs: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT tt.transaction_id)::bigint \
         FROM token_transfers tt \
         JOIN token_items ti ON ti.id = tt.item_id \
         JOIN token_collections tc ON tc.id = ti.collection_id \
         JOIN ckb_transactions ct ON ct.id = tt.transaction_id \
         WHERE tc.standard = 'spore' AND ct.tx_status = 2 AND ct.block_timestamp <= $1",
    )
    .bind(ended_ms)
    .fetch_one(pool)
    .await?;
    let ckb_tx_count = ft_txs + dob_txs;

    // 5 & 6. holders_count (btc=2 and ckb=1)
    let btc_holders: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT bam.bitcoin_address_id)::bigint \
         FROM bitcoin_address_mappings bam \
         WHERE bam.created_at <= to_timestamp($1) \
           AND bam.ckb_address_id IN ( \
               SELECT DISTINCT ua.address_id FROM udt_accounts ua \
               JOIN udts u ON u.id = ua.udt_id \
               WHERE u.udt_type IN (5, 6, 3, 7) AND u.published = true AND ua.amount > 0 \
           )",
    )
    .bind(ended_secs as f64)
    .fetch_one(pool)
    .await?;

    let ckb_holders: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT ua.address_id)::bigint \
         FROM udt_accounts ua \
         JOIN udts u ON u.id = ua.udt_id \
         WHERE u.udt_type IN (5, 6, 3, 7) AND u.published = true \
           AND ua.amount > 0 AND ua.created_at <= to_timestamp($1)",
    )
    .bind(ended_secs as f64)
    .fetch_one(pool)
    .await?;

    let metrics: [(i32, i32, i64); 6] = [
        (0, 0, ft_count),
        (1, 0, dob_count),
        (3, 2, btc_tx_count),
        (3, 1, ckb_tx_count),
        (2, 2, btc_holders),
        (2, 1, ckb_holders),
    ];

    for (indicator, network, val) in metrics {
        sqlx::query(
            "INSERT INTO rgbpp_assets_statistics \
                (indicator, network, value, created_at_unixtimestamp, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, NOW(), NOW()) \
             ON CONFLICT (indicator, network, created_at_unixtimestamp) DO UPDATE SET \
                value = EXCLUDED.value, updated_at = NOW()",
        )
        .bind(indicator)
        .bind(network)
        .bind(BigDecimal::from(val))
        .bind(target_ts as i32)
        .execute(pool)
        .await?;
    }

    Ok(6)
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
    target_ms: i64,
    is_start: bool,
) -> Result<Option<DayBlockRow>> {
    let sql = if is_start {
        "SELECT number, timestamp, epoch, COALESCE(start_number, 0)::bigint AS start_number, \
                COALESCE(length, 0)::bigint AS length, COALESCE(dao, '') AS dao \
         FROM blocks WHERE timestamp >= $1 ORDER BY number ASC LIMIT 1"
    } else {
        "SELECT number, timestamp, epoch, COALESCE(start_number, 0)::bigint AS start_number, \
                COALESCE(length, 0)::bigint AS length, COALESCE(dao, '') AS dao \
         FROM blocks WHERE timestamp <= $1 ORDER BY number DESC LIMIT 1"
    };
    let row = sqlx::query(sql).bind(target_ms).fetch_optional(pool).await?;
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

    // Unmade deposit cells as of ended_at_ms
    let unmade_rows = sqlx::query(
        "SELECT co.capacity::bigint AS cap, \
                COALESCE(co.occupied_capacity, 0)::bigint AS occ, \
                COALESCE(co.block_timestamp, 0)::bigint AS bts, \
                COALESCE(NULLIF(co.dao, ''), b.dao, '') AS dao \
         FROM dao_events de \
         JOIN cell_outputs co ON co.id = de.cell_output_id \
         LEFT JOIN blocks b ON b.id = co.block_id::bigint \
         WHERE de.status = 1 AND de.event_type = 0 \
           AND de.block_timestamp <= $1 \
           AND (de.consumed_block_timestamp > $1 OR de.consumed_block_timestamp IS NULL)",
    )
    .bind(&ended_bd)
    .fetch_all(pool)
    .await?;

    let mut unmade_interest: i128 = 0;
    let mut weighted_ms: i128 = 0;
    let mut total_cap: i128 = 0;

    for r in unmade_rows {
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

    // Phase-1 withdrawing cells as of ended_at_ms
    let phase1_rows = sqlx::query(
        "SELECT co.capacity::bigint AS cap, \
                COALESCE(co.occupied_capacity, 0)::bigint AS occ, \
                COALESCE(co.block_timestamp, 0)::bigint AS wd_bts, \
                COALESCE(NULLIF(co.dao, ''), b.dao, '') AS wd_dao, \
                cd.data AS cell_data \
         FROM dao_events de \
         JOIN cell_outputs co ON co.ckb_transaction_id = de.ckb_transaction_id AND co.cell_index = de.cell_index \
         LEFT JOIN blocks b ON b.id = co.block_id::bigint \
         LEFT JOIN cell_data cd ON cd.cell_output_id = co.id \
         WHERE de.status = 1 AND de.event_type = 2 \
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
        days.with_scale(3).to_plain_string()
    } else {
        "0".to_string()
    };

    Ok((unmade_interest, phase1_interest, avg_days))
}

/// Exact `DaoContract#estimated_apc` (2190 epochs/year, 4-year halving checkpoints).
fn compute_estimated_apc(fraction_epoch: f64) -> String {
    const EPOCHS_PER_YEAR: f64 = 2190.0;
    const BASE_PRIMARY: f64 = 33_600_000_000.0; // 33.6B CKB genesis
    const SECONDARY_PER_YEAR: f64 = 1_344_000_000.0; // 1.344B CKB/year
    const PRIMARY_YEAR_0: f64 = 4_200_000_000.0; // 4.2B CKB/year before first halving

    let year = (fraction_epoch / EPOCHS_PER_YEAR).max(0.0);
    let mut cumulative_primary = BASE_PRIMARY;
    let mut full_halvings = 0u32;
    let mut rem_years = year;
    while rem_years >= 4.0 {
        cumulative_primary += 4.0 * PRIMARY_YEAR_0 / (2.0_f64).powi(full_halvings as i32);
        full_halvings += 1;
        rem_years -= 4.0;
    }
    let current_primary_rate = PRIMARY_YEAR_0 / (2.0_f64).powi(full_halvings as i32);
    cumulative_primary += rem_years * current_primary_rate;
    let cumulative_secondary = year * SECONDARY_PER_YEAR;
    let total_issuance = cumulative_primary + cumulative_secondary;
    if total_issuance <= 0.0 {
        return "0".to_string();
    }
    let apc = (SECONDARY_PER_YEAR / total_issuance) * 100.0;
    format!("{:.4}", (apc * 10_000.0).trunc() / 10_000.0)
}

async fn compute_address_balance_distribution(pool: &PgPool) -> Result<Value> {
    let bounds: [(i64, Option<i64>, &str); 9] = [
        (0, Some(100), "100"),
        (100, Some(1_000), "1000"),
        (1_000, Some(10_000), "10000"),
        (10_000, Some(100_000), "100000"),
        (100_000, Some(1_000_000), "1000000"),
        (1_000_000, Some(10_000_000), "10000000"),
        (10_000_000, Some(100_000_000), "100000000"),
        (100_000_000, Some(1_000_000_000), "1000000000"),
        (1_000_000_000, None, "10000000000"),
    ];
    let mut out = Vec::with_capacity(9);
    let mut cumulative = 0i64;
    for (low_ckb, high_ckb, label) in bounds {
        let low_sh = BigDecimal::from((low_ckb as i128) * 100_000_000);
        let cnt: i64 = if let Some(h) = high_ckb {
            let high_sh = BigDecimal::from((h as i128) * 100_000_000);
            sqlx::query_scalar(
                "SELECT COUNT(*)::bigint FROM addresses \
                 WHERE visible = true AND balance > $1 AND balance <= $2",
            )
            .bind(&low_sh)
            .bind(&high_sh)
            .fetch_one(pool)
            .await?
        } else {
            sqlx::query_scalar(
                "SELECT COUNT(*)::bigint FROM addresses WHERE visible = true AND balance > $1",
            )
            .bind(&low_sh)
            .fetch_one(pool)
            .await?
        };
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
        .map(|(i, c)| json!([format!("{:.1}", (i + 1) as f64 / 10.0), c]))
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
    out.push(json!(["180", counts[0]]));
    for (offset, &c) in counts[1..].iter().enumerate() {
        out.push(json!([(181 + offset).to_string(), c]));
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
        .map(|(i, c)| json!([((i + 8) * 100).to_string(), c]))
        .collect();
    Ok(Value::Array(out))
}

async fn compute_ckb_hodl_wave(pool: &PgPool, cfg: &Config, t_ms: i64) -> Result<Value> {
    let genesis_ts = if cfg.net_mode == "mainnet" {
        MAINNET_GENESIS_TS_MS
    } else {
        TESTNET_GENESIS_TS_MS
    };
    let day_ms: i64 = 86_400_000;
    let buckets: [(&str, Option<i64>, i64, Option<i64>); 8] = [
        ("over_three_years", None, t_ms - 1095 * day_ms - 1, Some(1095 * day_ms)),
        ("one_year_to_three_years", Some(t_ms - 1095 * day_ms), t_ms - 365 * day_ms - 1, Some(365 * day_ms)),
        ("six_months_to_one_year", Some(t_ms - 365 * day_ms), t_ms - 180 * day_ms - 1, Some(180 * day_ms)),
        ("three_months_to_six_months", Some(t_ms - 180 * day_ms), t_ms - 90 * day_ms - 1, Some(90 * day_ms)),
        ("one_month_to_three_months", Some(t_ms - 90 * day_ms), t_ms - 30 * day_ms - 1, Some(30 * day_ms)),
        ("one_week_to_one_month", Some(t_ms - 30 * day_ms), t_ms - 7 * day_ms - 1, None),
        ("day_to_one_week", Some(t_ms - 7 * day_ms), t_ms - day_ms - 1, None),
        ("latest_day", Some(t_ms - day_ms), t_ms - 1, None),
    ];

    let mut map = serde_json::Map::new();
    let mut total_shannons: i128 = 0;

    for (key, from_opt, to_ms, gate_dur) in buckets {
        if let Some(dur) = gate_dur {
            if genesis_ts + dur > t_ms {
                map.insert(key.to_string(), json!(0.0));
                continue;
            }
        }
        let shannons = if let Some(from_ms) = from_opt {
            let s: String = sqlx::query_scalar(
                "SELECT ( \
                    COALESCE((SELECT SUM(capacity) FROM cell_outputs \
                              WHERE status = 0 AND block_timestamp BETWEEN $1 AND $2), 0) + \
                    COALESCE((SELECT SUM(capacity) FROM cell_outputs \
                              WHERE status = 1 AND block_timestamp BETWEEN $1 AND $2 \
                                AND consumed_block_timestamp >= $3), 0) \
                 )::text",
            )
            .bind(BigDecimal::from(from_ms))
            .bind(BigDecimal::from(to_ms))
            .bind(BigDecimal::from(t_ms))
            .fetch_one(pool)
            .await?;
            parse_i128_decimal(&s).unwrap_or(0)
        } else {
            let s: String = sqlx::query_scalar(
                "SELECT ( \
                    COALESCE((SELECT SUM(capacity) FROM cell_outputs \
                              WHERE status = 0 AND block_timestamp <= $1), 0) + \
                    COALESCE((SELECT SUM(capacity) FROM cell_outputs \
                              WHERE status = 1 AND block_timestamp <= $1 \
                                AND consumed_block_timestamp >= $2), 0) \
                 )::text",
            )
            .bind(BigDecimal::from(to_ms))
            .bind(BigDecimal::from(t_ms))
            .fetch_one(pool)
            .await?;
            parse_i128_decimal(&s).unwrap_or(0)
        };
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
            JOIN blocks b ON b.id = co.block_id::bigint \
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

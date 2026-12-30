use anyhow::{Context, Result};
use bigdecimal::BigDecimal;
use ckb_explorer_syncer::codecs::{calc_dao_interest, parse_dao_header};
use sqlx::{PgPool, Row};
use std::collections::{HashMap, HashSet};

const DAO_CONTRACT_ID: i64 = 1;

/// Single-pass hourly refresh of BOTH `dao_contracts.unclaimed_compensation` AND per-address
/// `addresses.unclaimed_compensation` (merges `DaoContractUnclaimedCompensationGenerator` +
/// `AddressUnclaimedCompensationGenerator`).
pub async fn refresh_unclaimed_compensation(pool: &PgPool) -> Result<(i128, usize)> {
    let tip_dao_opt: Option<String> =
        sqlx::query_scalar("SELECT dao FROM blocks ORDER BY number DESC LIMIT 1")
            .fetch_optional(pool)
            .await?;
    let Some(tip_dao_hex) = tip_dao_opt else {
        return Ok((0, 0));
    };
    let Some(tip_dao) = parse_dao_header(&tip_dao_hex) else {
        return Ok((0, 0));
    };

    // 1. Live `nervos_dao_deposit` cells (cell_type = 1, status = 0) -> unmade interest against tip_dao.ar_i
    let deposit_rows = sqlx::query(
        "SELECT co.address_id::bigint AS addr_id, \
                co.capacity::bigint AS capacity, \
                COALESCE(co.occupied_capacity, 0)::bigint AS occupied_capacity, \
                COALESCE(NULLIF(co.dao, ''), b.dao, '') AS dao \
         FROM cell_outputs co \
         LEFT JOIN blocks b ON b.id = co.block_id::bigint \
         WHERE co.status = 0 AND co.cell_type = 1",
    )
    .fetch_all(pool)
    .await
    .context("failed to scan live nervos_dao_deposit cells")?;

    let mut per_addr: HashMap<i64, i128> = HashMap::new();
    let mut total_unmade: i128 = 0;

    for r in deposit_rows {
        let addr_id: i64 = r.try_get("addr_id")?;
        let cap: i64 = r.try_get("capacity")?;
        let occ: i64 = r.try_get("occupied_capacity")?;
        let dao_hex: String = r.try_get("dao")?;
        if let Some(dep_hdr) = parse_dao_header(&dao_hex) {
            let interest = calc_dao_interest(cap, occ, dep_hdr.ar_i, tip_dao.ar_i) as i128;
            total_unmade += interest;
            *per_addr.entry(addr_id).or_insert(0) += interest;
        }
    }

    // 2. Live `nervos_dao_withdrawing` cells (cell_type = 2, status = 0) -> phase-1 interest
    let withdrawing_rows = sqlx::query(
        "SELECT co.address_id::bigint AS addr_id, \
                co.capacity::bigint AS capacity, \
                COALESCE(co.occupied_capacity, 0)::bigint AS occupied_capacity, \
                COALESCE(NULLIF(co.dao, ''), b.dao, '') AS wd_dao, \
                cd.data AS cell_data \
         FROM cell_outputs co \
         LEFT JOIN blocks b ON b.id = co.block_id::bigint \
         LEFT JOIN cell_data cd ON cd.cell_output_id = co.id \
         WHERE co.status = 0 AND co.cell_type = 2",
    )
    .fetch_all(pool)
    .await
    .context("failed to scan live nervos_dao_withdrawing cells")?;

    // Collect distinct deposit block numbers so we look up their DAO headers in one SQL query.
    let mut dep_block_nums: HashSet<i64> = HashSet::new();
    let mut parsed_wd: Vec<(i64, i64, i64, String, i64)> = Vec::with_capacity(withdrawing_rows.len());
    for r in withdrawing_rows {
        let addr_id: i64 = r.try_get("addr_id")?;
        let cap: i64 = r.try_get("capacity")?;
        let occ: i64 = r.try_get("occupied_capacity")?;
        let wd_dao: String = r.try_get("wd_dao")?;
        let data: Option<Vec<u8>> = r.try_get("cell_data")?;
        if let Some(raw) = data.as_deref().filter(|b| b.len() >= 8) {
            let dep_num = u64::from_le_bytes(raw[0..8].try_into().unwrap()) as i64;
            dep_block_nums.insert(dep_num);
            parsed_wd.push((addr_id, cap, occ, wd_dao, dep_num));
        }
    }

    let dep_dao_map = load_block_daos(pool, &dep_block_nums).await?;
    let mut total_phase1: i128 = 0;

    for (addr_id, cap, occ, wd_dao, dep_num) in parsed_wd {
        if let (Some(dep_hex), Some(wd_hdr)) =
            (dep_dao_map.get(&dep_num), parse_dao_header(&wd_dao))
        {
            if let Some(dep_hdr) = parse_dao_header(dep_hex) {
                let interest = calc_dao_interest(cap, occ, dep_hdr.ar_i, wd_hdr.ar_i) as i128;
                total_phase1 += interest;
                *per_addr.entry(addr_id).or_insert(0) += interest;
            }
        }
    }

    let total_unclaimed = total_unmade + total_phase1;

    // Ensure singleton `dao_contracts` row (`id = 1`) exists and update `unclaimed_compensation`.
    sqlx::query(
        "INSERT INTO dao_contracts \
            (id, total_deposit, claimed_compensation, depositors_count, unclaimed_compensation, \
             created_at, updated_at) \
         VALUES ($1, 0, 0, 0, $2, NOW(), NOW()) \
         ON CONFLICT (id) DO UPDATE SET \
            unclaimed_compensation = EXCLUDED.unclaimed_compensation, \
            updated_at = NOW()",
    )
    .bind(DAO_CONTRACT_ID)
    .bind(BigDecimal::from(total_unclaimed))
    .execute(pool)
    .await
    .context("failed to update dao_contracts.unclaimed_compensation")?;

    // Update ALL addresses that are:
    //  1) current depositors (`is_depositor = true`),
    //  2) have a non-zero computed unclaimed compensation (including Phase-1 withdrawing cells when `dao_deposit == 0`), OR
    //  3) previously had a non-zero `unclaimed_compensation` (so completed Phase-2 withdrawals reset cleanly to 0).
    let existing_ids: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM addresses \
         WHERE is_depositor = true OR COALESCE(unclaimed_compensation, 0) != 0",
    )
    .fetch_all(pool)
    .await?;

    let mut target_id_set: HashSet<i64> = existing_ids.into_iter().collect();
    target_id_set.extend(per_addr.keys().copied());
    let mut target_ids: Vec<i64> = target_id_set.into_iter().collect();
    target_ids.sort_unstable();

    let mut updated_addrs = 0usize;
    for chunk in target_ids.chunks(500) {
        let mut ids = Vec::with_capacity(chunk.len());
        let mut vals = Vec::with_capacity(chunk.len());
        for &aid in chunk {
            ids.push(aid);
            vals.push(BigDecimal::from(per_addr.get(&aid).copied().unwrap_or(0)));
        }
        sqlx::query(
            "UPDATE addresses a SET unclaimed_compensation = v.val, updated_at = NOW() \
             FROM UNNEST($1::bigint[], $2::numeric[]) AS v(id, val) \
             WHERE a.id = v.id",
        )
        .bind(&ids)
        .bind(&vals)
        .execute(pool)
        .await?;
        updated_addrs += ids.len();
    }

    Ok((total_unclaimed, updated_addrs))
}

/// 6-hour refresh of `addresses.average_deposit_time` (days, integer `bigint`) for all active depositors
/// (replaces `AddressAverageDepositTimeGenerator`).
pub async fn refresh_average_deposit_time(pool: &PgPool) -> Result<usize> {
    let ended_at_ms = chrono::Utc::now().timestamp_millis();
    let res = sqlx::query(
        "WITH agg AS ( \
            SELECT co.address_id::bigint AS addr_id, \
                   SUM(co.capacity) AS total_cap, \
                   SUM(co.capacity * GREATEST(0, \
                       CASE WHEN co.consumed_by_id IS NOT NULL \
                            THEN co.consumed_block_timestamp \
                            ELSE $1::numeric \
                       END - co.block_timestamp \
                   )) AS weighted_ms \
            FROM cell_outputs co \
            JOIN addresses a ON co.address_id = a.id::numeric \
            WHERE a.is_depositor = true \
              AND co.status IN (0, 1) \
              AND co.cell_type = 1 \
            GROUP BY co.address_id::bigint \
         ), \
         computed AS ( \
            SELECT addr_id, \
                   CASE \
                       WHEN total_cap > 0 THEN GREATEST(0, TRUNC(weighted_ms / total_cap / 86400000))::bigint \
                       ELSE 0 \
                   END AS avg_days \
            FROM agg \
         ) \
         UPDATE addresses a SET \
            average_deposit_time = computed.avg_days, \
            updated_at = NOW() \
         FROM computed \
         WHERE a.id = computed.addr_id \
           AND a.average_deposit_time IS DISTINCT FROM computed.avg_days",
    )
    .bind(ended_at_ms)
    .execute(pool)
    .await
    .context("failed to refresh addresses.average_deposit_time")?;

    Ok(res.rows_affected() as usize)
}

pub async fn load_block_daos(
    pool: &PgPool,
    block_numbers: &HashSet<i64>,
) -> Result<HashMap<i64, String>> {
    let mut map = HashMap::new();
    if block_numbers.is_empty() {
        return Ok(map);
    }
    let nums: Vec<i64> = block_numbers.iter().copied().collect();
    let rows = sqlx::query("SELECT number, dao FROM blocks WHERE number = ANY($1)")
        .bind(&nums)
        .fetch_all(pool)
        .await?;
    for r in rows {
        let n: i64 = r.try_get("number")?;
        if let Some(d) = r.try_get::<Option<String>, _>("dao")? {
            map.insert(n, d);
        }
    }
    Ok(map)
}

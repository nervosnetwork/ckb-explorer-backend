//! Shared quantum adoption metrics and cache keys.
use anyhow::{bail, Context, Result};
use bigdecimal::{BigDecimal, RoundingMode, Zero};
use chrono::{FixedOffset, NaiveDate, Utc};
use sqlx::PgConnection;

pub fn current_cache_key(network: &str) -> String {
    format!("quantum_stats/current/v3/{network}")
}

// Match BigDecimal#round(12).to_s("F"), including the decimal point for zero.
pub fn ratio(capacity: &BigDecimal, supply: &BigDecimal) -> String {
    if supply <= &BigDecimal::zero() {
        return "0.0".into();
    }
    let mut value = (capacity / supply)
        .with_scale_round(12, RoundingMode::HalfUp)
        .normalized()
        .to_plain_string();
    if !value.contains('.') {
        value.push_str(".0");
    }
    value
}

pub fn zone() -> FixedOffset {
    FixedOffset::east_opt(8 * 3600).unwrap()
}

pub fn today() -> NaiveDate {
    Utc::now().with_timezone(&zone()).date_naive()
}

pub fn midnight(day: NaiveDate) -> i64 {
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

#[cfg(test)]
mod tests {
    use super::ratio;

    #[test]
    fn ratio_is_a_plain_fraction_rounded_half_up() {
        for (amount, supply, expected) in [
            (2, 3_i64, "0.666666666667"),
            (1, 2_000_000_000_000, "0.000000000001"),
            (1, 3_000_000_000_000, "0.0"),
            (1, 1, "1.0"),
            (1, 0, "0.0"),
            (1, -1, "0.0"),
        ] {
            assert_eq!(ratio(&amount.into(), &supply.into()), expected);
        }
    }
}

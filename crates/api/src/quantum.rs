//! Rails-compatible /api/v2/quantum_stats endpoints.
use crate::dbq::hash_bytea_variants;
use crate::http::{json_serialize, json_status, with_cache_control, JSON_API_CONTENT_TYPE, Q};
use crate::state::AppState;
use crate::v1::{circulating_shannons, parse_dao_fields, BUG_BOUNTY_ADDR};
use anyhow::{Context, Result};
use axum::{
    extract::{Path, Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use bech32::{FromBase32, Variant};
use bigdecimal::{BigDecimal, RoundingMode, ToPrimitive, Zero};
use chrono::{Days, NaiveDate, NaiveDateTime, SecondsFormat, Utc};
use ckb_explorer_core::{
    external::{address_to_lock_hash, payload_script_for_hrp, script_hash},
    quantum::{self, Deployment, Totals},
};
use serde::Serialize;
use serde_json::json;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/quantum_stats", get(current))
        .route("/quantum_stats/history", get(history))
        .route("/quantum_stats/address/{address}", get(address))
}

fn unavailable(err: anyhow::Error) -> Response {
    tracing::error!(error = ?err, "quantum statistics unavailable");
    json_status(
        StatusCode::SERVICE_UNAVAILABLE,
        json!({"error": "statistics unavailable"}),
    )
}

fn cached(body: String) -> Response {
    ([(header::CONTENT_TYPE, JSON_API_CONTENT_TYPE)], body).into_response()
}

// Match BigDecimal#round(12).to_s("F"), including the decimal point for zero.
fn ratio(capacity: &BigDecimal, supply: &BigDecimal) -> String {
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

async fn current(State(s): State<AppState>) -> Response {
    match read_current(&s).await {
        Ok(Some(body)) => cached(body),
        Ok(None) => json_status(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error":"waiting for indexed blocks"}),
        ),
        Err(err) => unavailable(err),
    }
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
    const BP: i128 = 3_360_000_000_000_000_000 / 10_000;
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

async fn read_current(s: &AppState) -> Result<Option<String>> {
    let network = &s.cfg.net_mode;
    let lock = quantum::deployment(network)?;
    let key = format!("quantum_stats/current/v3/{network}");
    if let Some(body) = s.cache_get(&key).await {
        return Ok(Some(body));
    }
    let Some(pool) = &s.pool else { return Ok(None) };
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
        return Ok(None);
    };
    let (issued, _, secondary, _) =
        parse_dao_fields(&tip.dao).context("invalid DAO in indexed tip")?;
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
        circulating_shannons(issued.into(), secondary.into(), bounty)
            - genesis_locked(&mut tx, &tip).await?,
    );
    let t = quantum::totals(&mut tx, lock, None).await?;
    tx.commit().await?;

    let body = serde_json::to_string(&Current {
        network,
        sphincs_capacity: t.sphincs_capacity.to_plain_string(),
        sphincs_dao_capacity: t.sphincs_dao_capacity.to_plain_string(),
        sphincs_live_cells_count: t.sphincs_live_cells_count,
        sphincs_addresses_count: t.sphincs_addresses_count,
        circulating_supply: supply.to_plain_string(),
        circulation_ratio: ratio(&t.sphincs_capacity, &supply),
        block_number: tip.number,
        updated_at: Utc::now()
            .with_timezone(&quantum::zone())
            .to_rfc3339_opts(SecondsFormat::Secs, false),
    })?;
    s.cache_put(&key, &body, 600).await;
    Ok(Some(body))
}

#[derive(sqlx::FromRow)]
struct Snapshot {
    stat_date: NaiveDate,
    #[sqlx(flatten)]
    totals: Totals,
    circulating_supply: BigDecimal,
}

#[derive(Serialize)]
struct HistoryPoint {
    stat_date: NaiveDate,
    sphincs_capacity: String,
    sphincs_dao_capacity: String,
    sphincs_addresses_count: i64,
    sphincs_live_cells_count: i64,
    circulating_supply: String,
    circulation_ratio: String,
}

async fn history(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    let invalid = || {
        json_status(
            StatusCode::UNPROCESSABLE_ENTITY,
            json!({"error":"invalid range"}),
        )
    };
    if q.keys().any(|k| k.starts_with("range[")) {
        return invalid();
    }
    let first = match q.get("range").map(String::as_str).unwrap_or("all") {
        "30d" => Some(quantum::today() - Days::new(30)),
        "90d" => Some(quantum::today() - Days::new(90)),
        "all" => None,
        _ => return invalid(),
    };
    match read_history(&s, first).await {
        Ok(body) => with_cache_control(cached(body), "max-age=300, public"),
        Err(err) => unavailable(err),
    }
}

async fn read_history(s: &AppState, first: Option<NaiveDate>) -> Result<String> {
    let pool = s.pool.as_ref().context("database offline")?;
    // Like Rails' scope.cache_key_with_version, invalidate after a backfill or fork.
    let (count, version): (i64, Option<NaiveDateTime>) = sqlx::query_as(
        "SELECT COUNT(*), MAX(updated_at) FROM quantum_statistics
         WHERE $1::date IS NULL OR stat_date >= $1",
    )
    .bind(first)
    .fetch_one(pool)
    .await?;
    let key = format!(
        "quantum_stats/history/{}/{first:?}/{count}/{version:?}",
        s.cfg.net_mode
    );
    if let Some(body) = s.cache_get(&key).await {
        return Ok(body);
    }
    let rows: Vec<Snapshot> = sqlx::query_as(
        "SELECT stat_date,sphincs_capacity,sphincs_dao_capacity,sphincs_addresses_count,
                sphincs_live_cells_count,circulating_supply
         FROM quantum_statistics WHERE $1::date IS NULL OR stat_date >= $1 ORDER BY stat_date",
    )
    .bind(first)
    .fetch_all(pool)
    .await?;
    let points: Vec<_> = rows
        .into_iter()
        .map(|row| {
            let t = row.totals;
            HistoryPoint {
                stat_date: row.stat_date,
                sphincs_capacity: t.sphincs_capacity.to_plain_string(),
                sphincs_dao_capacity: t.sphincs_dao_capacity.to_plain_string(),
                sphincs_addresses_count: t.sphincs_addresses_count,
                sphincs_live_cells_count: t.sphincs_live_cells_count,
                circulating_supply: row.circulating_supply.to_plain_string(),
                circulation_ratio: ratio(&t.sphincs_capacity, &row.circulating_supply),
            }
        })
        .collect();
    let body = serde_json::to_string(&points)?;
    s.cache_put(&key, &body, 300).await;
    Ok(body)
}

#[derive(Serialize)]
struct Lock {
    #[serde(skip)]
    hash: String,
    code_hash: String,
    hash_type: &'static str,
    args: String,
    quantum_resistant: bool,
}

#[derive(Serialize)]
struct AddressStats {
    address: String,
    #[serde(flatten)]
    lock: Lock,
    balance: String,
    live_cells_count: i64,
    dao_deposit: String,
}

fn parse_lock(address: &str, lock: Deployment) -> Option<Lock> {
    if address.len() > 1023 {
        return None;
    }
    let (hrp, data, variant) = bech32::decode(address).ok()?;
    if hrp != lock.prefix {
        return None;
    }
    let payload = Vec::<u8>::from_base32(&data).ok()?;
    match (payload.first()?, variant) {
        (0, Variant::Bech32m) | (2 | 4, Variant::Bech32) => (),
        (1, Variant::Bech32) if payload.len() == 22 || payload.get(1) == Some(&2) => (),
        _ => return None,
    }
    let (code, kind, args) = payload_script_for_hrp(&hrp, &payload)?;
    let hash_type = match kind {
        0 => "data",
        1 => "type",
        2 => "data1",
        4 => "data2",
        _ => return None,
    };
    let code_hash = format!("0x{}", hex::encode(&code));
    Some(Lock {
        hash: script_hash(&code, kind, &args),
        quantum_resistant: code_hash == lock.code_hash
            && hash_type == lock.hash_type
            && args.len() == 32,
        code_hash,
        hash_type,
        args: format!("0x{}", hex::encode(args)),
    })
}

async fn address(State(s): State<AppState>, Path(address): Path<String>) -> Response {
    let lock = match quantum::deployment(&s.cfg.net_mode) {
        Ok(lock) => lock,
        Err(err) => return unavailable(err),
    };
    let Some(lock) = parse_lock(&address, lock) else {
        return json_status(
            StatusCode::UNPROCESSABLE_ENTITY,
            json!({"error":"invalid address"}),
        );
    };
    let Some(pool) = &s.pool else {
        return unavailable(anyhow::anyhow!("database offline"));
    };
    // Per-address DAO balance includes deposits only. Both phases count in adoption.
    let amounts: Result<(String, i64, String), _> = sqlx::query_as(
        "SELECT COALESCE(TRUNC(SUM(capacity)),0)::text, COUNT(*),
                COALESCE(TRUNC(SUM(capacity) FILTER (WHERE cell_type = 1)),0)::text
         FROM cell_outputs WHERE status = 0 AND address_id IN
            (SELECT id FROM addresses WHERE lock_hash = ANY($1))",
    )
    .bind(hash_bytea_variants(&lock.hash))
    .fetch_one(pool)
    .await;
    match amounts {
        Ok((balance, live_cells_count, dao_deposit)) => json_serialize(&AddressStats {
            address,
            lock,
            balance,
            live_cells_count,
            dao_deposit,
        }),
        Err(err) => unavailable(err.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bech32::ToBase32;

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

    #[test]
    fn legacy_and_full_addresses_use_the_same_lock_hash() {
        let lock = quantum::deployment("mainnet").unwrap();
        let short = parse_lock(BUG_BOUNTY_ADDR, lock).unwrap();
        assert!(!short.quantum_resistant);
        let mut data = vec![0];
        data.extend(hex::decode(&short.code_hash[2..]).unwrap());
        data.push(1);
        data.extend(hex::decode(&short.args[2..]).unwrap());
        let address = bech32::encode("ckb", data.to_base32(), Variant::Bech32m).unwrap();
        assert_eq!(parse_lock(&address, lock).unwrap().hash, short.hash);
        let wrong = bech32::encode("ckb", data.to_base32(), Variant::Bech32).unwrap();
        assert!(parse_lock(&wrong, lock).is_none());
        assert!(parse_lock(&address, quantum::deployment("testnet").unwrap()).is_none());
    }
}

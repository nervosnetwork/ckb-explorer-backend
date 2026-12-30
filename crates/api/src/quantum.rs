//! Rails-compatible /api/v2/quantum_stats endpoints.
use crate::dbq::hash_bytea_variants;
use crate::http::{json_serialize, json_status, with_cache_control, JSON_API_CONTENT_TYPE, Q};
use crate::state::AppState;
use anyhow::{Context, Result};
use axum::{
    extract::{Path, Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use bech32::{FromBase32, Variant};
use bigdecimal::BigDecimal;
use chrono::{Days, NaiveDate, NaiveDateTime};
use ckb_explorer_core::{
    external::{payload_script_for_hrp, script_hash},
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

async fn current(State(s): State<AppState>) -> Response {
    let key = quantum::current_cache_key(&s.cfg.net_mode);
    match s.cache_get(&key).await {
        Some(body) => cached(body),
        None => json_status(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error":"waiting for indexed blocks"}),
        ),
    }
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
                circulation_ratio: quantum::ratio(&t.sphincs_capacity, &row.circulating_supply),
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
    fn legacy_and_full_addresses_use_the_same_lock_hash() {
        let lock = quantum::deployment("mainnet").unwrap();
        let short = parse_lock("ckb1qyqy6mtud5sgctjwgg6gydd0ea05mr339lnslczzrc", lock).unwrap();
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

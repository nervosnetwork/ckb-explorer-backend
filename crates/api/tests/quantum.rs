use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
    Router,
};
use ckb_explorer_api::{build_router, state::AppState};
use ckb_explorer_core::cache::CacheStore;
use ckb_explorer_worker::quantum::refresh_current;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tower::ServiceExt;

// Vectors generated with the CKB Ruby SDK for the same 32-byte arguments.
const MAIN: &str = "ckb1qqcz6dvc97r9a097mwdfxc8yq5cw6v4dhrsskshmhecdsvf07l8d7qg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zywals3z";
const TEST: &str = "ckt1qq28aja4c5f8mxpwuymz6tptksn8sq7696cqd52saz90dj42pfl27pq3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyg3zyj4ehmq";

async fn get(app: &Router, path: &str, expected: StatusCode) -> Value {
    let req = Request::get(format!("/api/v2/quantum_stats{path}"))
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), expected, "{path}");
    assert_eq!(
        res.headers()["content-type"],
        "application/vnd.api+json; charset=utf-8"
    );
    if path.starts_with("/history") && expected.is_success() {
        assert_eq!(res.headers()["cache-control"], "max-age=300, public");
    } else if expected.is_success() {
        assert_eq!(
            res.headers()["cache-control"],
            "max-age=0, private, must-revalidate"
        );
    } else {
        assert_eq!(res.headers()["cache-control"], "no-cache");
    }
    serde_json::from_slice(&to_bytes(res.into_body(), usize::MAX).await.unwrap()).unwrap()
}

#[tokio::test]
async fn validates_quantum_requests_before_querying() {
    let mut state = AppState::for_tests(None);
    state.cfg.net_mode = "mainnet".into();
    let app = build_router(state);
    assert_eq!(
        get(&app, "", StatusCode::SERVICE_UNAVAILABLE).await,
        json!({"error": "waiting for indexed blocks"})
    );
    for range in ["range=7d", "range=", "range%5B%5D=30d"] {
        assert_eq!(
            get(
                &app,
                &format!("/history?{range}"),
                StatusCode::UNPROCESSABLE_ENTITY
            )
            .await,
            json!({"error":"invalid range"})
        );
    }
    for addr in [
        TEST,
        "ckb1invalid",
        &format!("{MAIN}.json"),
        &format!("ckb1{}", "q".repeat(1020)),
    ] {
        assert_eq!(
            get(
                &app,
                &format!("/address/{addr}"),
                StatusCode::UNPROCESSABLE_ENTITY
            )
            .await,
            json!({"error":"invalid address"})
        );
    }
}

// Only use temporary tables, including when running against a seeded contract database.
async fn fixture() -> sqlx::PgPool {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL required");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query("SET search_path TO pg_temp")
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .idle_timeout(None)
        .max_lifetime(None)
        .connect(&url)
        .await
        .unwrap();
    for table in [
        "blocks",
        "lock_scripts",
        "addresses",
        "cell_outputs",
        "daily_statistics",
        "forked_events",
    ] {
        sqlx::query(&format!(
            "CREATE TEMP TABLE {table} AS SELECT * FROM public.{table} WITH NO DATA"
        ))
        .execute(&pool)
        .await
        .unwrap();
    }
    let ddl = include_str!("../../../scripts/quantum-statistics.sql").replace(
        "CREATE TABLE IF NOT EXISTS",
        "CREATE TEMP TABLE IF NOT EXISTS",
    );
    for _ in 0..2 {
        sqlx::raw_sql(&ddl).execute(&pool).await.unwrap();
    }
    pool
}

#[derive(Default)]
struct TestCache(Mutex<HashMap<String, String>>);

#[async_trait::async_trait]
impl CacheStore for TestCache {
    async fn get(&self, key: &str) -> Option<String> {
        self.0.lock().unwrap().get(key).cloned()
    }

    async fn set(&self, key: &str, value: &str, ttl_secs: u64) {
        if key.starts_with("quantum_stats/current/") {
            assert_eq!(ttl_secs, 30 * 60);
        }
        self.0.lock().unwrap().insert(key.into(), value.into());
    }
}

fn router(pool: &sqlx::PgPool, network: &str) -> Router {
    cached_router(Some(pool.clone()), network, &Arc::new(TestCache::default()))
}

fn cached_router(pool: Option<sqlx::PgPool>, network: &str, cache: &Arc<TestCache>) -> Router {
    let mut state = AppState::for_tests(pool);
    state.cache = cache.clone();
    state.cfg.net_mode = network.into();
    build_router(state)
}

const SEED: &str = include_str!("fixtures/quantum.sql");

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL with the Explorer schema"]
async fn indexed_totals_and_address_balances_match_rails() {
    use bech32::{ToBase32, Variant};
    let pool = fixture().await;
    let cache = Arc::new(TestCache::default());
    let main = cached_router(Some(pool.clone()), "mainnet", &cache);
    refresh_current(&pool, "mainnet", cache.as_ref())
        .await
        .unwrap();
    sqlx::raw_sql(SEED).execute(&pool).await.unwrap();
    // A populated database cannot satisfy a cold cache. Only the worker can fill it.
    get(&main, "", StatusCode::SERVICE_UNAVAILABLE).await;
    refresh_current(&pool, "mainnet", cache.as_ref())
        .await
        .unwrap();
    let mut current = get(&main, "", StatusCode::OK).await;
    let time = current
        .as_object_mut()
        .unwrap()
        .remove("updated_at")
        .unwrap();
    let time = chrono::DateTime::parse_from_rfc3339(time.as_str().unwrap()).unwrap();
    assert_eq!(time.offset().local_minus_utc(), 8 * 3600);
    assert_eq!(
        current,
        json!({
            "network":"mainnet","block_number":21325154,"sphincs_capacity":"32000000000",
            "sphincs_dao_capacity":"30000000000","sphincs_addresses_count":1,
            "sphincs_live_cells_count":3,"circulating_supply":"5000000000000000000",
            "circulation_ratio":"0.0000000064"
        })
    );
    let code = "0x302d35982f865ebcbedb9a9360e40530ed32adb8e10b42fbbe70d8312ff7cedf";
    assert_eq!(
        get(&main, &format!("/address/{MAIN}"), StatusCode::OK).await,
        json!({
            "address": MAIN, "code_hash": code, "hash_type":"type","args":format!("0x{}", "11".repeat(32)),
            "quantum_resistant":true, "balance":"32000000000","live_cells_count":3,"dao_deposit":"25000000000"
        })
    );
    let uppercase = get(
        &main,
        &format!("/address/{}", MAIN.to_ascii_uppercase()),
        StatusCode::OK,
    )
    .await;
    assert_eq!(uppercase["balance"], "32000000000");
    assert_eq!(uppercase["quantum_resistant"], true);
    // A correct deployment with short args is a valid address outside the metric.
    let mut payload = vec![0];
    payload.extend(hex::decode(&code[2..]).unwrap());
    payload.push(1);
    payload.extend([0x11; 20]);
    let short = bech32::encode("ckb", payload.to_base32(), Variant::Bech32m).unwrap();
    let other = get(&main, &format!("/address/{short}"), StatusCode::OK).await;
    assert_eq!(other["quantum_resistant"], false);
    assert_eq!(other["balance"], "0");
    let wrong = bech32::encode("ckb", payload.to_base32(), Variant::Bech32).unwrap();
    get(
        &main,
        &format!("/address/{wrong}"),
        StatusCode::UNPROCESSABLE_ENTITY,
    )
    .await;

    sqlx::query(
        "INSERT INTO cell_outputs (status,capacity,lock_script_id,address_id) VALUES (0,0,41,900)",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        get(&main, "", StatusCode::OK).await["sphincs_live_cells_count"],
        3
    );
    refresh_current(&pool, "mainnet", cache.as_ref())
        .await
        .unwrap();
    let with_zero = get(&main, "", StatusCode::OK).await;
    assert_eq!(with_zero["sphincs_addresses_count"], 1);
    assert_eq!(with_zero["sphincs_live_cells_count"], 4);
    let test = cached_router(Some(pool.clone()), "testnet", &cache);
    get(&test, "", StatusCode::SERVICE_UNAVAILABLE).await;
    refresh_current(&pool, "testnet", cache.as_ref())
        .await
        .unwrap();
    assert_eq!(get(&main, "", StatusCode::OK).await, with_zero);
    let stats = get(&test, "", StatusCode::OK).await;
    assert_eq!(stats["sphincs_capacity"], "9000000000");
    assert_eq!(stats["sphincs_live_cells_count"], 1);
    let addr = get(&test, &format!("/address/{TEST}"), StatusCode::OK).await;
    assert_eq!(addr["hash_type"], "data2");
    assert_eq!(addr["quantum_resistant"], true);
    assert_eq!(addr["balance"], "9000000000");
    get(
        &test,
        &format!("/address/{MAIN}"),
        StatusCode::UNPROCESSABLE_ENTITY,
    )
    .await;
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL with the Explorer schema"]
async fn failed_refresh_preserves_the_last_snapshot_without_an_api_database() {
    let pool = fixture().await;
    sqlx::raw_sql(SEED).execute(&pool).await.unwrap();
    let cache = Arc::new(TestCache::default());
    let app = cached_router(None, "mainnet", &cache);
    refresh_current(&pool, "mainnet", cache.as_ref())
        .await
        .unwrap();
    let last = get(&app, "", StatusCode::OK).await;
    sqlx::query("UPDATE blocks SET dao='invalid'")
        .execute(&pool)
        .await
        .unwrap();
    assert!(refresh_current(&pool, "mainnet", cache.as_ref())
        .await
        .is_err());
    assert_eq!(get(&app, "", StatusCode::OK).await, last);
    sqlx::query("DELETE FROM blocks")
        .execute(&pool)
        .await
        .unwrap();
    refresh_current(&pool, "mainnet", cache.as_ref())
        .await
        .unwrap();
    assert_eq!(get(&app, "", StatusCode::OK).await, last);
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL with the Explorer schema"]
async fn initial_sync_uses_tip_time_for_unreleased_supply() {
    let pool = fixture().await;
    sqlx::raw_sql(SEED).execute(&pool).await.unwrap();
    let cache = Arc::new(TestCache::default());
    let app = cached_router(None, "mainnet", &cache);
    // MarketData#call with the same DAO header and bounty, no indexed vesting addresses.
    for (ms, expected) in [
        (1_575_158_400_000_i64, "3717935999999999999"),
        (1_590_969_600_000, "3717935999999999999"),
        (1_596_240_000_000, "4193600000000000000"),
        (1_609_459_200_000, "4336400000000000000"),
        (1_622_505_600_000, "4462400000000000000"),
        (1_651_363_200_000, "4714400000000000000"),
        (1_672_531_200_000, "5000000000000000000"),
    ] {
        sqlx::query("UPDATE blocks SET timestamp=$1")
            .bind(ms)
            .execute(&pool)
            .await
            .unwrap();
        refresh_current(&pool, "mainnet", cache.as_ref())
            .await
            .unwrap();
        assert_eq!(
            get(&app, "", StatusCode::OK).await["circulating_supply"],
            expected,
            "{ms}"
        );
    }
    sqlx::raw_sql("INSERT INTO addresses (lock_hash) VALUES ('0x298df4a8b44ee9746571fe5a23305412680b2da22b8545c9b29ceef50278d7cd');
        UPDATE blocks SET epoch=6844, length=1800, start_number=number-899;")
        .execute(&pool).await.unwrap();
    refresh_current(&pool, "mainnet", cache.as_ref())
        .await
        .unwrap();
    assert_eq!(
        get(&app, "", StatusCode::OK).await["circulating_supply"],
        "4714400000000000000"
    );
    sqlx::query("UPDATE blocks SET number=number+1")
        .execute(&pool)
        .await
        .unwrap();
    refresh_current(&pool, "mainnet", cache.as_ref())
        .await
        .unwrap();
    assert_eq!(
        get(&app, "", StatusCode::OK).await["circulating_supply"],
        "5000000000000000000"
    );
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL with the Explorer schema"]
async fn snapshots_repair_gaps_and_forks_without_consuming_chart_events() {
    use ckb_explorer_worker::quantum::sync;
    let pool = fixture().await;
    sqlx::raw_sql(SEED).execute(&pool).await.unwrap();
    let main = router(&pool, "mainnet");
    let today = chrono::NaiveDate::from_ymd_opt(2026, 12, 22).unwrap();
    let net = "mainnet";
    assert!(sync(&pool, net, today, Some(0)).await.is_err());
    // Skip Dec 20 until its supply arrives. The current day is never a completed snapshot.
    sqlx::raw_sql("UPDATE daily_statistics SET circulating_supply=NULL
        WHERE created_at_unixtimestamp=(SELECT min(created_at_unixtimestamp)+86400 FROM daily_statistics);
        INSERT INTO daily_statistics(created_at_unixtimestamp,circulating_supply)
            SELECT max(created_at_unixtimestamp)+86400,100 FROM daily_statistics;")
        .execute(&pool).await.unwrap();
    assert_eq!(sync(&pool, net, today, None).await.unwrap(), 2);
    let rows = get(&main, "/history", StatusCode::OK).await;
    assert_eq!(rows.as_array().unwrap().len(), 2);
    assert_eq!(rows[0]["circulation_ratio"], "0.0");
    assert_eq!(rows[1]["stat_date"], "2026-12-21");
    sqlx::query("UPDATE daily_statistics SET circulating_supply=5000000000000000000 WHERE circulating_supply IS NULL")
        .execute(&pool).await.unwrap();
    assert_eq!(sync(&pool, net, today, None).await.unwrap(), 1);
    assert_eq!(sync(&pool, net, today, None).await.unwrap(), 0);
    let rows = get(&main, "/history?range=all", StatusCode::OK).await;
    assert_eq!(rows.as_array().unwrap().len(), 3);
    assert_eq!(
        rows[1],
        json!({
            "stat_date":"2026-12-20","sphincs_capacity":"33000000000","sphincs_dao_capacity":"30000000000",
            "sphincs_addresses_count":1,"sphincs_live_cells_count":3,
            "circulating_supply":"5000000000000000000","circulation_ratio":"0.0000000066"
        })
    );
    assert_eq!(rows[2]["sphincs_capacity"], "32000000000");
    sqlx::raw_sql(
        "INSERT INTO forked_events (block_timestamp,status,created_at)
        SELECT min(block_timestamp),0,now() AT TIME ZONE 'UTC' FROM cell_outputs;
        DELETE FROM cell_outputs WHERE status=1;",
    )
    .execute(&pool)
    .await
    .unwrap();
    // Defer fork repair until the indexer crosses the affected day boundary again.
    sqlx::query("UPDATE blocks SET timestamp = (SELECT min(block_timestamp) FROM cell_outputs)")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(sync(&pool, net, today, None).await.unwrap(), 0);
    sqlx::query("UPDATE blocks SET timestamp = 1798100010000")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(sync(&pool, net, today, None).await.unwrap(), 2);
    let rows = get(&main, "/history", StatusCode::OK).await;
    assert_eq!(rows[1]["sphincs_capacity"], "30000000000");
    assert_eq!(
        sqlx::query_scalar::<_, i16>("SELECT status FROM forked_events")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(sync(&pool, "testnet", today, Some(2)).await.unwrap(), 2);
    let rows = get(&router(&pool, "testnet"), "/history", StatusCode::OK).await;
    assert_eq!(rows[1]["sphincs_capacity"], "9000000000");
    // Supply can arrive on a later worker tick.
    sqlx::query("DELETE FROM quantum_statistics")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE daily_statistics SET circulating_supply = NULL")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(sync(&pool, net, today, None).await.unwrap(), 0);
    sqlx::query("UPDATE daily_statistics SET circulating_supply = 123")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(sync(&pool, net, today, None).await.unwrap(), 3);
    sqlx::query("UPDATE daily_statistics SET circulating_supply = 456")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(sync(&pool, net, today, None).await.unwrap(), 3);
    assert_eq!(sync(&pool, net, today, None).await.unwrap(), 0);
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL with the Explorer schema"]
async fn history_includes_utc8_cutoff_and_rounds_as_decimal_strings() {
    let pool = fixture().await;
    let main = router(&pool, "mainnet");
    sqlx::query("INSERT INTO quantum_statistics (stat_date,sphincs_capacity,circulating_supply,created_at,updated_at)
        SELECT $1::date - days, amount, supply, now(), now()
        FROM (VALUES (91,1,0),(90,2,3),(31,1,2000000000000),(30,1,1)) t(days,amount,supply)")
        .bind(ckb_explorer_core::quantum::today()).execute(&pool).await.unwrap();
    let rows = get(&main, "/history", StatusCode::OK).await;
    assert_eq!(rows[0]["circulation_ratio"], "0.0");
    assert_eq!(rows[1]["circulation_ratio"], "0.666666666667");
    assert_eq!(rows[2]["circulation_ratio"], "0.000000000001");
    assert_eq!(rows[3]["circulation_ratio"], "1.0");
    assert_eq!(
        get(&main, "/history?range=30d", StatusCode::OK).await,
        json!([rows[3]])
    );
    assert_eq!(
        get(&main, "/history?range=90d", StatusCode::OK).await,
        json!([rows[1], rows[2], rows[3]])
    );
}

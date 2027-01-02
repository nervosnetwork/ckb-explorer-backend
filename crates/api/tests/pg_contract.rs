//! PG-backed contract tests. Run with:
//!   TEST_DATABASE_URL=postgres://postgres@127.0.0.1:55432/ckb_explorer_test?host=/tmp \
//!     cargo test -p ckb-explorer-api --test pg_contract -- --ignored
//! (DB must be initialized from ../ckb-explorer/db/structure.sql + tests/parity/seed.sql)
use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use ckb_explorer_api::{build_router, state::AppState};
use tower::ServiceExt;

async fn app_with_pg() -> Option<axum::Router> {
    let url = std::env::var("TEST_DATABASE_URL").ok()?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect(&url)
        .await
        .ok()?;
    Some(build_router(AppState::for_tests(Some(pool))))
}
fn v1(uri: &str) -> Request<Body> {
    Request::builder()
        .method("GET")
        .uri(uri)
        .header("content-type", "application/vnd.api+json")
        .header("accept", "application/vnd.api+json")
        .body(Body::empty())
        .unwrap()
}
async fn j(resp: axum::response::Response) -> serde_json::Value {
    let b = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    serde_json::from_slice(&b).unwrap_or(serde_json::Value::Null)
}
const BLOCK_HASH: &str = "0xabababababababababababababababababababababababababababababababab";
const TX_HASH: &str = "0xcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd";
const TYPE_HASH: &str = "0x1111111111111111111111111111111111111111111111111111111111111111";

static PG_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL with seeded PG"]
async fn pg_blocks_and_tx() {
    let _guard = PG_LOCK.lock().await;
    let Some(app) = app_with_pg().await else {
        panic!("TEST_DATABASE_URL not set");
    };
    let r = app
        .clone()
        .oneshot(v1("/api/v1/blocks?page=1&page_size=10"))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(
        r.headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok()),
        Some("application/vnd.api+json; charset=utf-8")
    );
    assert_eq!(
        r.headers()
            .get("cache-control")
            .and_then(|v| v.to_str().ok()),
        Some("max-age=0, private, must-revalidate")
    );
    let v = j(r).await;
    assert_eq!(v["meta"]["total"], 1);
    assert_eq!(v["meta"]["total_pages"], 1);
    assert_eq!(v["meta"]["page_size"], 10);
    assert!(v["meta"].get("is_first_page").is_none());
    assert_eq!(v["data"][0]["type"], "block_list");
    assert_eq!(
        v["data"][0]["attributes"]["miner_hash"],
        "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
    );
    assert_eq!(v["data"][0]["attributes"]["number"], "1"); // stringified
    assert_eq!(v["data"][0]["attributes"]["transactions_count"], "1");
    let r = app
        .clone()
        .oneshot(v1(&format!("/api/v1/blocks/{BLOCK_HASH}")))
        .await
        .unwrap();
    let v = j(r).await;
    assert_eq!(v["data"]["type"], "block");
    assert_eq!(v["data"]["attributes"]["timestamp"], "1700000000000");
    assert_eq!(v["data"]["attributes"]["miner_reward"], "100001000");
    let r = app
        .clone()
        .oneshot(v1(&format!("/api/v1/transactions/{TX_HASH}")))
        .await
        .unwrap();
    let v = j(r).await;
    assert_eq!(v["data"]["type"], "ckb_transaction");
    assert_eq!(v["data"]["attributes"]["transaction_hash"], TX_HASH);
    assert_eq!(v["data"]["attributes"]["block_number"], "1");
    // display_outputs values are stringified (CkbUtils.hash_value_to_s) and INT2 status decodes accurately.
    let outs = v["data"]["attributes"]["display_outputs"]
        .as_array()
        .unwrap();
    assert!(!outs.is_empty());
    assert!(outs[0]["id"].is_string());
    assert!(outs[0]["cell_index"].is_string());
    assert_eq!(outs[0]["status"], "live");
    assert_eq!(outs[0]["consumed_tx_hash"], "");
    let r = app
        .clone()
        .oneshot(v1("/api/v1/transactions"))
        .await
        .unwrap();
    let v = j(r).await;
    assert!(v.get("meta").is_none());
    assert_eq!(v["data"][0]["type"], "ckb_transaction_list");
    let r = app
        .clone()
        .oneshot(v1("/api/v1/transactions?page=1&page_size=10"))
        .await
        .unwrap();
    let v = j(r).await;
    assert_eq!(v["meta"]["total"], 2);
    assert_eq!(v["data"][0]["type"], "ckb_transaction_list");
    let r = app
        .clone()
        .oneshot(v1("/api/v1/statistics"))
        .await
        .unwrap();
    let v = j(r).await;
    assert_eq!(v["data"]["type"], "index_statistic");
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL with seeded PG"]
async fn pg_address_udt_cells() {
    let Some(app) = app_with_pg().await else {
        panic!("TEST_DATABASE_URL not set");
    };
    // address by lock hash
    let lock = format!("0x{}", "ee".repeat(32));
    let r = app
        .clone()
        .oneshot(v1(&format!("/api/v1/addresses/{lock}")))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    assert_eq!(v["data"]["attributes"]["balance"], "10000000000");
    assert_eq!(v["data"]["attributes"]["is_special"], "false");
    // address live cells (CellOutputSerializer shape)
    let r = app
        .clone()
        .oneshot(v1(&format!(
            "/api/v1/address_live_cells/{lock}?page=1&page_size=10&sort=capacity.desc"
        )))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    let a = &v["data"][0]["attributes"];
    assert_eq!(a["block_number"], "1");
    assert_eq!(a["capacity"], "7000000000");
    assert!(a["cell_index"].is_number());
    assert_eq!(a["data"], "0xdeadbeef");
    assert!(a["lock_script"]["code_hash"].is_string());
    assert!(a["tags"].is_array());
    assert_eq!(a["extra_info"]["type"], "ckb");
    assert!(a.get("address_id").is_none());
    assert!(a.get("lock_script_id").is_none());

    // udt by type hash, udt_type enum rendered as string name
    let r = app
        .clone()
        .oneshot(v1(&format!("/api/v1/udts/{TYPE_HASH}")))
        .await
        .unwrap();
    let v = j(r).await;
    assert_eq!(v["data"]["attributes"]["symbol"], "TT");
    assert_eq!(v["data"]["attributes"]["udt_type"], "sudt");
    assert_eq!(v["data"]["attributes"]["decimal"], "8");
    // cell output data
    let r = app
        .clone()
        .oneshot(v1("/api/v1/cell_output_data/1"))
        .await
        .unwrap();
    let v = j(r).await;
    assert_eq!(v["data"]["attributes"]["data"], "0xdeadbeef");
    // suggest by block number
    let r = app
        .clone()
        .oneshot(v1("/api/v1/suggest_queries?q=1"))
        .await
        .unwrap();
    let v = j(r).await;
    assert_eq!(v["data"]["type"], "block");

    // The search dropdown filters an array even when only one block matches.
    let r = app
        .clone()
        .oneshot(v1("/api/v1/suggest_queries?q=1&filter_by=0"))
        .await
        .unwrap();
    let aggregate = j(r).await;
    assert_eq!(aggregate["data"], serde_json::json!([v["data"]]));

    let r = app
        .oneshot(v1("/api/v1/suggest_queries?q=1&filter_by=1"))
        .await
        .unwrap();
    let single = j(r).await;
    assert_eq!(single["data"], v["data"]);
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL with seeded PG"]
async fn pg_udt_write_and_verification_flow() {
    use ckb_explorer_core::external::Mailer;
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct TestMailer {
        sent: Mutex<Vec<(String, String, String)>>,
    }
    #[async_trait::async_trait]
    impl Mailer for TestMailer {
        async fn send_verification(&self, to: &str, token: &str, locale: &str) -> Result<(), String> {
            self.sent
                .lock()
                .unwrap()
                .push((to.to_string(), token.to_string(), locale.to_string()));
            Ok(())
        }
    }

    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL not set");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("pg connect");
    let mailer = Arc::new(TestMailer::default());
    let mut state = AppState::for_tests(Some(pool.clone()));
    state.mailer = mailer.clone();
    let app = build_router(state);

    let sudt_th = "0x9999999999999999999999999999999999999999999999999999999999999999";
    let xudt_th = "0x8888888888888888888888888888888888888888888888888888888888888888";

    // Clean any leftover test rows from a prior interrupted run
    let _ = sqlx::query("DELETE FROM udt_verifications WHERE udt_id IN (SELECT id FROM udts WHERE type_hash IN ($1, $2))")
        .bind(sudt_th)
        .bind(xudt_th)
        .execute(&pool)
        .await;
    let _ = sqlx::query("DELETE FROM udts WHERE type_hash IN ($1, $2)")
        .bind(sudt_th)
        .bind(xudt_th)
        .execute(&pool)
        .await;

    // Seed an unpublished sUDT without email (udt_type = 0) and an xUDT without email (udt_type = 5)
    let sudt_id: i64 = sqlx::query_scalar(
        "INSERT INTO udts (code_hash, hash_type, args, type_hash, udt_type, published, total_amount, created_at, updated_at) \
         VALUES ('\\x01', 'type', '0x01', $1, 0, false, 0, now(), now()) RETURNING id",
    )
    .bind(sudt_th)
    .fetch_one(&pool)
    .await
    .expect("insert sudt");

    let xudt_id: i64 = sqlx::query_scalar(
        "INSERT INTO udts (code_hash, hash_type, args, type_hash, symbol, full_name, decimal, udt_type, published, total_amount, created_at, updated_at) \
         VALUES ('\\x02', 'type', '0x02', $1, 'ORIG', 'Original XUDT', 8, 5, true, 0, now(), now()) RETURNING id",
    )
    .bind(xudt_th)
    .fetch_one(&pool)
    .await
    .expect("insert xudt");

    let put_v1 = |uri: &str, body: &str, xff: Option<&str>| {
        let mut b = Request::builder()
            .method("PUT")
            .uri(uri)
            .header("content-type", "application/vnd.api+json")
            .header("accept", "application/vnd.api+json");
        if let Some(ip) = xff {
            b = b.header("x-forwarded-for", ip);
        }
        b.body(Body::from(body.to_string())).unwrap()
    };

    // 1. First submit: blank email -> 400 / 1030
    let r = app
        .clone()
        .oneshot(put_v1(&format!("/api/v1/udts/{sudt_th}"), r#"{"symbol":"GWK"}"#, None))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(j(r).await[0]["code"], 1030);

    // 2. First submit: invalid email -> 400 / 1030
    let r = app
        .clone()
        .oneshot(put_v1(
            &format!("/api/v1/udts/{sudt_th}"),
            r#"{"symbol":"GWK","email":"not-an-email"}"#,
            None,
        ))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    let v = j(r).await;
    assert_eq!(v[0]["code"], 1030);
    assert!(v[0]["detail"].as_str().unwrap().contains("Not a valid email"));

    // 3. Send verification before email is set -> 400 / 1033
    let r = app
        .clone()
        .oneshot(put_v1(&format!("/api/v1/udt_verifications/{sudt_th}"), "", None))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(j(r).await[0]["code"], 1033);

    // 4. Valid first-time sUDT submit persists email + published=true + fields
    let r = app
        .clone()
        .oneshot(put_v1(
            &format!("/api/v1/udts/{sudt_th}"),
            r#"{"symbol":"GWK","full_name":"Godwoken","decimal":"8","description":"v1","operator_website":"https://gwk.test","icon_file":"https://img.test/a.png","email":"author@gwk.test"}"#,
            None,
        ))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let row: (String, String, i32, bool, String) = sqlx::query_as(
        "SELECT symbol, full_name, decimal, published, email FROM udts WHERE id = $1",
    )
    .bind(sudt_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(row, ("GWK".into(), "Godwoken".into(), 8, true, "author@gwk.test".into()));

    // 5. Subsequent update before verification record exists -> 404 / 1032
    let r = app
        .clone()
        .oneshot(put_v1(
            &format!("/api/v1/udts/{sudt_th}"),
            r#"{"description":"v2","token":"123456"}"#,
            None,
        ))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(j(r).await[0]["code"], 1032);

    // 6. Send verification code (zh_CN + X-Forwarded-For) -> 200 "ok", persists sent_at & last_ip
    let r = app
        .clone()
        .oneshot(put_v1(
            &format!("/api/v1/udt_verifications/{sudt_th}?locale=zh_CN"),
            "",
            Some("203.0.113.55, 10.0.0.1"),
        ))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let sent = mailer.sent.lock().unwrap().clone();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].0, "author@gwk.test");
    assert_eq!(sent[0].1.len(), 6);
    assert_eq!(sent[0].2, "zh_CN");
    let token = sent[0].1.clone();
    let stored_ip: Option<String> = sqlx::query_scalar(
        "SELECT host(last_ip) FROM udt_verifications WHERE udt_id = $1",
    )
    .bind(sudt_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(stored_ip.as_deref(), Some("203.0.113.55"));

    // 7. Immediate re-send within 1 minute -> 400 / 1036
    let r = app
        .clone()
        .oneshot(put_v1(&format!("/api/v1/udt_verifications/{sudt_th}"), "", None))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(j(r).await[0]["code"], 1036);

    // 8. Missing token -> 400 / 1037
    let r = app
        .clone()
        .oneshot(put_v1(&format!("/api/v1/udts/{sudt_th}"), r#"{"description":"v2"}"#, None))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(j(r).await[0]["code"], 1037);

    // 9. Wrong token -> 400 / 1035
    let r = app
        .clone()
        .oneshot(put_v1(
            &format!("/api/v1/udts/{sudt_th}"),
            r#"{"description":"v2","token":"000000999"}"#,
            None,
        ))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(j(r).await[0]["code"], 1035);

    // 10. Expired token (>10m old) -> 400 / 1034
    sqlx::query("UPDATE udt_verifications SET sent_at = now() - interval '11 minutes' WHERE udt_id = $1")
        .bind(sudt_id)
        .execute(&pool)
        .await
        .unwrap();
    let r = app
        .clone()
        .oneshot(put_v1(
            &format!("/api/v1/udts/{sudt_th}"),
            &format!(r#"{{"description":"v2","token":"{token}"}}"#),
            None,
        ))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    assert_eq!(j(r).await[0]["code"], 1034);

    // 11. Refresh sent_at within 10m -> valid token updates fields WITHOUT overwriting email
    sqlx::query("UPDATE udt_verifications SET sent_at = now() WHERE udt_id = $1")
        .bind(sudt_id)
        .execute(&pool)
        .await
        .unwrap();
    let r = app
        .clone()
        .oneshot(put_v1(
            &format!("/api/v1/udts/{sudt_th}"),
            &format!(r#"{{"description":"v2","email":"hijack@evil.test","token":"{token}"}}"#),
            None,
        ))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let (desc, email): (String, String) =
        sqlx::query_as("SELECT description, email FROM udts WHERE id = $1")
            .bind(sudt_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(desc, "v2");
    assert_eq!(email, "author@gwk.test");

    // 12. xUDT update must NOT overwrite symbol, full_name, or decimal
    let r = app
        .clone()
        .oneshot(put_v1(
            &format!("/api/v1/udts/{xudt_th}"),
            r#"{"symbol":"HACK","full_name":"Hacked","decimal":18,"description":"xudt desc","operator_website":"https://x.test","email":"x@test.com"}"#,
            None,
        ))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let xrow: (String, String, i32, String, String) = sqlx::query_as(
        "SELECT symbol, full_name, decimal, description, email FROM udts WHERE id = $1",
    )
    .bind(xudt_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        xrow,
        (
            "ORIG".into(),
            "Original XUDT".into(),
            8,
            "xudt desc".into(),
            "x@test.com".into()
        )
    );

    // Cleanup temporary rows
    let _ = sqlx::query("DELETE FROM udt_verifications WHERE udt_id IN ($1, $2)")
        .bind(sudt_id)
        .bind(xudt_id)
        .execute(&pool)
        .await;
    let _ = sqlx::query("DELETE FROM udts WHERE id IN ($1, $2)")
        .bind(sudt_id)
        .bind(xudt_id)
        .execute(&pool)
        .await;
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL with seeded PG"]
async fn pg_csv_exports_parity() {
    let _guard = PG_LOCK.lock().await;
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL required");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect pg");
    let app = build_router(AppState::for_tests(Some(pool.clone())));

    let get_csv_v1 = |uri: &str| {
        Request::builder()
            .method("GET")
            .uri(uri)
            .header("content-type", "application/vnd.api+json")
            .header("accept", "application/vnd.api+json")
            .body(Body::empty())
            .unwrap()
    };
    let get_csv_v2 = |uri: &str| {
        Request::builder()
            .method("GET")
            .uri(uri)
            .body(Body::empty())
            .unwrap()
    };
    async fn text(resp: axum::response::Response) -> (StatusCode, String) {
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, String::from_utf8_lossy(&bytes).to_string())
    }

    // Seed isolated blocks/txs/cells/DAO/UDT/Omiga/NFT rows for range & logic testing
    let b1_id: i64 = 900_001;
    let b2_id: i64 = 900_002;
    let b3_id: i64 = 900_003;
    let a1_id: i64 = 900_001;
    let a2_id: i64 = 900_002;
    let tx1_id: i64 = 900_001;
    let tx2_id: i64 = 900_002;
    let tx3_id: i64 = 900_003;
    let udt_x_id: i64 = 900_001;
    let udt_o_id: i64 = 900_002;
    let ts_x_id: i64 = 900_001;
    let btc_addr_id: i64 = 900_001;
    let coll_id: i64 = 900_001;
    let item_id: i64 = 900_001;

    let miner1 = "ckb1qcsvminer1111111111111111111111111111111111";
    let miner2 = "ckb1qcsvminer2222222222222222222222222222222222";
    let addr1 = "ckb1qcsvaddr11111111111111111111111111111111111";
    let addr2 = "ckb1qcsvaddr22222222222222222222222222222222222";
    let btc_owner = "bc1qcsvmergedowner00000000000000000000";
    let x_th = "0x9999999999999999999999999999999999999999999999999999999999990001";
    let o_th = "0x9999999999999999999999999999999999999999999999999999999999990002";
    let o_info_th_hex = "9999999999999999999999999999999999999999999999999999999999990003";

    // Cleanup any leftovers from interrupted runs
    for q in [
        "DELETE FROM token_transfers WHERE id IN (900001, 900002)",
        "DELETE FROM token_items WHERE id = 900001",
        "DELETE FROM token_collections WHERE id = 900001",
        "DELETE FROM bitcoin_address_mappings WHERE id IN (900001, 900002)",
        "DELETE FROM bitcoin_addresses WHERE id = 900001",
        "DELETE FROM omiga_inscription_infos WHERE id = 900001",
        "DELETE FROM udt_transactions WHERE udt_id IN (900001, 900002)",
        "DELETE FROM udts WHERE id IN (900001, 900002)",
        "DELETE FROM dao_events WHERE id IN (900001, 900002)",
        "DELETE FROM cell_data WHERE cell_output_id IN (900001, 900002, 900003, 900004, 900005, 900006, 900007)",
        "DELETE FROM cell_outputs WHERE id IN (900001, 900002, 900003, 900004, 900005, 900006, 900007)",
        "DELETE FROM account_books WHERE id IN (900001, 900002, 900003)",
        "DELETE FROM ckb_transactions WHERE id IN (900001, 900002, 900003)",
        "DELETE FROM blocks WHERE id IN (900001, 900002, 900003)",
        "DELETE FROM addresses WHERE id IN (900001, 900002)",
        "DELETE FROM type_scripts WHERE id = 900001",
    ] {
        let _ = sqlx::query(q).execute(&pool).await;
    }

    sqlx::query(
        "INSERT INTO type_scripts (id, args, code_hash, hash_type, script_hash, created_at, updated_at) \
         VALUES ($1, decode('a1','hex'), decode('0202020202020202020202020202020202020202020202020202020202020202','hex'), 'type', $2, now(), now())",
    )
    .bind(ts_x_id)
    .bind(x_th)
    .execute(&pool)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO addresses (id, balance, address_hash, ckb_transactions_count, lock_hash, dao_deposit, interest, live_cells_count, mined_blocks_count, lock_script_id, balance_occupied, created_at, updated_at) \
         VALUES ($1, 1000000000, $2, 2, decode('aa00000000000000000000000000000000000000000000000000000000000001','hex'), 999999999999, 0, 1, 0, 1, 0, now(), now()), \
                ($3, 1000000000, $4, 1, decode('aa00000000000000000000000000000000000000000000000000000000000002','hex'), 0, 0, 1, 0, 1, 0, now(), now())",
    )
    .bind(a1_id)
    .bind(addr1.as_bytes())
    .bind(a2_id)
    .bind(addr2.as_bytes())
    .execute(&pool)
    .await
    .unwrap();

    // 3 blocks at numbers 900010, 900011, 900012
    sqlx::query(
        "INSERT INTO blocks (id, block_hash, number, parent_hash, timestamp, transactions_root, uncles_count, version, proposals_count, cell_consumed, miner_hash, reward, total_transaction_fee, ckb_transactions_count, total_cell_capacity, epoch, reward_status, received_tx_fee_status, received_tx_fee, nonce, start_number, length, live_cell_changes, block_size, cycles, difficulty, created_at, updated_at) \
         VALUES ($1, decode('bb00000000000000000000000000000000000000000000000000000000000001','hex'), 900010, decode('0000000000000000000000000000000000000000000000000000000000000000','hex'), 1710000001000, decode('2222222222222222222222222222222222222222222222222222222222222222','hex'), 0, 0, 0, 0, $4, 10000000000, 0, 2, 0, 0, 0, 0, 0, 0, 0, 100, 0, 100, 100, 100, now(), now()), \
                ($2, decode('bb00000000000000000000000000000000000000000000000000000000000002','hex'), 900011, decode('bb00000000000000000000000000000000000000000000000000000000000001','hex'), 1710000002000, decode('2222222222222222222222222222222222222222222222222222222222222222','hex'), 0, 0, 0, 0, $5, 20000000000, 0, 1, 0, 0, 0, 0, 0, 0, 0, 100, 0, 100, 100, 100, now(), now()), \
                ($3, decode('bb00000000000000000000000000000000000000000000000000000000000003','hex'), 900012, decode('bb00000000000000000000000000000000000000000000000000000000000002','hex'), 1710000003000, decode('2222222222222222222222222222222222222222222222222222222222222222','hex'), 0, 0, 0, 0, $4, 30000000000, 0, 3, 0, 0, 0, 0, 0, 0, 0, 100, 0, 100, 100, 100, now(), now())",
    )
    .bind(b1_id)
    .bind(b2_id)
    .bind(b3_id)
    .bind(miner1.as_bytes())
    .bind(miner2.as_bytes())
    .execute(&pool)
    .await
    .unwrap();

    // 3 committed transactions (tx1 in 900010, tx2 in 900011, tx3 in 900012)
    sqlx::query(
        "INSERT INTO ckb_transactions (id, tx_hash, block_id, block_number, block_timestamp, tx_status, version, is_cellbase, transaction_fee, live_cell_changes, capacity_involved, bytes, cycles, tx_index, tags) \
         VALUES ($1, decode('cc00000000000000000000000000000000000000000000000000000000000001','hex'), $4, 900010, 1710000001000, 2, 0, false, 100000, 0, 0, 100, 100, 0, ARRAY['dao']::varchar[]), \
                ($2, decode('cc00000000000000000000000000000000000000000000000000000000000002','hex'), $5, 900011, 1710000002000, 2, 0, false, 200000, 0, 0, 100, 100, 0, ARRAY['dao']::varchar[]), \
                ($3, decode('cc00000000000000000000000000000000000000000000000000000000000003','hex'), $6, 900012, 1710000003000, 2, 0, false, 300000, 0, 0, 100, 100, 0, ARRAY[]::varchar[])",
    )
    .bind(tx1_id)
    .bind(tx2_id)
    .bind(tx3_id)
    .bind(b1_id)
    .bind(b2_id)
    .bind(b3_id)
    .execute(&pool)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO account_books (id, address_id, ckb_transaction_id, income, block_number, tx_index) \
         VALUES (900001, $1, $2, 100, 900010, 0), (900002, $1, $3, 200, 900011, 0), (900003, $1, $4, 300, 900012, 0)",
    )
    .bind(a1_id)
    .bind(tx1_id)
    .bind(tx2_id)
    .bind(tx3_id)
    .execute(&pool)
    .await
    .unwrap();

    // DAO events on tx1 (deposit_to_dao=0) & tx2 (withdraw_from_dao=2)
    sqlx::query(
        "INSERT INTO dao_events (id, block_id, ckb_transaction_id, address_id, contract_id, event_type, value, status, block_timestamp, cell_index, created_at, updated_at) \
         VALUES (900001, $1, $3, $5, 1, 0, 50000000000, 1, 1710000001000, 0, now(), now()), \
                (900002, $2, $4, $5, 1, 2, 30000000000, 1, 1710000002000, 0, now(), now())",
    )
    .bind(b1_id)
    .bind(b2_id)
    .bind(tx1_id)
    .bind(tx2_id)
    .bind(a1_id)
    .execute(&pool)
    .await
    .unwrap();

    // Cell outputs:
    // 900001: live DAO deposit (cell_type=1) in block 900010 (ts=1710000001000) for addr1 = 500 CKB
    // 900002: dead DAO deposit (cell_type=1, status=1) consumed by tx2 for addr2 = 300 CKB
    // 900003: live DAO withdrawing (cell_type=2, status=0) created in tx2 (ts=1710000002000)
    // 900004: live xUDT cell (cell_type=15) in tx1 (ts=1710000001000) for addr1, udt_amount=150_000_000 (1.5)
    // 900005: live xUDT cell (cell_type=15) in tx2 (ts=1710000002000) for addr2, udt_amount=250_000_000 (2.5)
    // 900006: live normal CKB cell in tx2 for addr1 (100 CKB)
    // 900007: live omiga_inscription cell (cell_type=14) in tx2 for addr1, cell_data LE 10000000000
    sqlx::query(
        "INSERT INTO cell_outputs (id, capacity, ckb_transaction_id, consumed_by_id, status, address_id, block_id, tx_hash, cell_index, cell_type, data_size, occupied_capacity, block_timestamp, type_hash, udt_amount, lock_script_id, type_script_id, created_at, updated_at) \
         VALUES (900001, 50000000000, $1, NULL, 0, $4, $7, decode('cc00000000000000000000000000000000000000000000000000000000000001','hex'), 0, 1, 0, 0, 1710000001000, NULL, NULL, 1, NULL, now(), now()), \
                (900002, 30000000000, $1, $2,   1, $5, $7, decode('cc00000000000000000000000000000000000000000000000000000000000001','hex'), 1, 1, 0, 0, 1710000001000, NULL, NULL, 1, NULL, now(), now()), \
                (900003, 30000000000, $2, NULL, 0, $5, $8, decode('cc00000000000000000000000000000000000000000000000000000000000002','hex'), 0, 2, 0, 0, 1710000002000, NULL, NULL, 1, NULL, now(), now()), \
                (900004, 14200000000, $1, NULL, 0, $4, $7, decode('cc00000000000000000000000000000000000000000000000000000000000001','hex'), 2, 15, 0, 0, 1710000001000, $9, 150000000, 1, $10, now(), now()), \
                (900005, 14200000000, $2, NULL, 0, $5, $8, decode('cc00000000000000000000000000000000000000000000000000000000000002','hex'), 1, 15, 0, 0, 1710000002000, $9, 250000000, 1, $10, now(), now()), \
                (900006, 10000000000, $2, NULL, 0, $4, $8, decode('cc00000000000000000000000000000000000000000000000000000000000002','hex'), 2, 0, 0, 0, 1710000002000, NULL, NULL, 1, NULL, now(), now()), \
                (900007, 14200000000, $3, NULL, 0, $4, $6, decode('cc00000000000000000000000000000000000000000000000000000000000003','hex'), 0, 14, 16, 0, 1710000003000, $11, 10000000000, 1, NULL, now(), now())",
    )
    .bind(tx1_id)
    .bind(tx2_id)
    .bind(tx3_id)
    .bind(a1_id)
    .bind(a2_id)
    .bind(b3_id)
    .bind(b1_id)
    .bind(b2_id)
    .bind(x_th)
    .bind(ts_x_id)
    .bind(o_th)
    .execute(&pool)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO cell_data (cell_output_id, data) VALUES (900007, decode('00e40b54020000000000000000000000','hex'))",
    )
    .execute(&pool)
    .await
    .unwrap();

    // UDTs: published xUDT (900001) + Omiga inscription (900002, closed info)
    sqlx::query(
        "INSERT INTO udts (id, code_hash, hash_type, args, type_hash, full_name, symbol, decimal, udt_type, published, total_amount, block_timestamp, created_at, updated_at) \
         VALUES ($1, decode('0202020202020202020202020202020202020202020202020202020202020202','hex'), 'type', decode('a1','hex'), $2, 'CSV XUDT', 'CX', 8, 5, true, 400000000, 1710000001000, now(), now()), \
                ($3, decode('0303030303030303030303030303030303030303030303030303030303030303','hex'), 'type', decode('a2','hex'), $4, 'CSV Omiga', 'CO', 0, 4, true, 10000000000, 1710000003000, now(), now())",
    )
    .bind(udt_x_id)
    .bind(x_th)
    .bind(udt_o_id)
    .bind(o_th)
    .execute(&pool)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO omiga_inscription_infos (id, code_hash, hash_type, args, decimal, name, symbol, udt_hash, mint_status, udt_id, type_hash, created_at, updated_at) \
         VALUES (900001, decode('0303030303030303030303030303030303030303030303030303030303030303','hex'), 'type', decode('a2','hex'), 0, 'CSV Omiga', 'CO', $1, 1, $2, decode($3,'hex'), now(), now())",
    )
    .bind(o_th)
    .bind(udt_o_id)
    .bind(o_info_th_hex)
    .execute(&pool)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO udt_transactions (udt_id, ckb_transaction_id) VALUES ($1, $3), ($1, $4), ($2, $5)",
    )
    .bind(udt_x_id)
    .bind(udt_o_id)
    .bind(tx1_id)
    .bind(tx2_id)
    .bind(tx3_id)
    .execute(&pool)
    .await
    .unwrap();

    // Map BOTH addr1 and addr2 to the same BTC owner to verify merge_with_owner=true
    sqlx::query(
        "INSERT INTO bitcoin_addresses (id, address_hash, created_at, updated_at) VALUES ($1, $2, now(), now())",
    )
    .bind(btc_addr_id)
    .bind(btc_owner.as_bytes())
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO bitcoin_address_mappings (id, bitcoin_address_id, ckb_address_id, created_at, updated_at) \
         VALUES (900001, $1, $2, now(), now()), (900002, $1, $3, now(), now())",
    )
    .bind(btc_addr_id)
    .bind(a1_id)
    .bind(a2_id)
    .execute(&pool)
    .await
    .unwrap();

    // NFT collection + transfers (one mint with NULL from_id in tx1, one transfer in tx2)
    sqlx::query(
        "INSERT INTO token_collections (id, standard, name, description, icon_url, items_count, holders_count, symbol, verified, type_script_id, sn, tags, created_at, updated_at) \
         VALUES ($1, 'm_nft', 'CSV Coll', 'd', '', 1, 1, 'CC', true, $2, 'csv-sn-900', '{}', now(), now())",
    )
    .bind(coll_id)
    .bind(ts_x_id)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO token_items (id, collection_id, token_id, name, icon_url, owner_id, metadata_url, status, type_script_id, created_at, updated_at) \
         VALUES ($1, $2, 42, 'Item 42', '', $3, '', 1, $4, now(), now())",
    )
    .bind(item_id)
    .bind(coll_id)
    .bind(a1_id)
    .bind(ts_x_id)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO token_transfers (id, item_id, from_id, to_id, transaction_id, action, created_at, updated_at) \
         VALUES (900001, $1, NULL, $2, $4, 1, now(), now()), (900002, $1, $2, $3, $5, 0, now(), now())",
    )
    .bind(item_id)
    .bind(a1_id)
    .bind(a2_id)
    .bind(tx1_id)
    .bind(tx2_id)
    .execute(&pool)
    .await
    .unwrap();

    // 1. Blocks CSV: range filter + Miner populated + DESC order
    let (st, body) = text(
        app.clone()
            .oneshot(get_csv_v1(
                "/api/v1/blocks/download_csv?start_number=900010&end_number=900011",
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let lines: Vec<&str> = body.lines().collect();
    assert_eq!(lines.len(), 3, "blocks csv lines: {body}");
    assert!(lines[1].starts_with("900011,1,1710000002000,200.0,"));
    assert!(lines[1].contains(miner2), "missing miner2: {}", lines[1]);
    assert!(lines[2].starts_with("900010,2,1710000001000,100.0,"));
    assert!(lines[2].contains(miner1), "missing miner1: {}", lines[2]);

    // Blocks CSV by start_date / end_date
    let (st, body) = text(
        app.clone()
            .oneshot(get_csv_v1(
                "/api/v1/blocks/download_csv?start_date=1710000002000&end_date=1710000002000",
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body.lines().count(), 2, "date filtered blocks: {body}");
    assert!(body.contains("900011"));

    // 2. Address transactions CSV (collection route ?id=... + range filter + CKB & UDT rows)
    let (st, body) = text(
        app.clone()
            .oneshot(get_csv_v1(&format!(
                "/api/v1/address_transactions/download_csv?id={addr1}&start_number=900010&end_number=900010"
            )))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let lines: Vec<&str> = body.lines().collect();
    // tx1 has 1 DAO deposit (CKB unit = 500 CKB) + 1 xUDT cell (CX unit = 1.5)
    assert_eq!(lines.len(), 3, "addr csv lines: {body}");
    assert!(body.contains(",CKB,PAYMENT RECEIVED,/,500.0,500.0,0.001,"));
    assert!(body.contains(",CX,PAYMENT RECEIVED,/,1.5,1.5,/,"));

    // 3. Contract transactions CSV (range via start_number/end_number + mapped Method)
    let (st, body) = text(
        app.clone()
            .oneshot(get_csv_v1(
                "/api/v1/contract_transactions/download_csv?start_number=900011&end_number=900011",
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let lines: Vec<&str> = body.lines().collect();
    assert_eq!(lines.len(), 2, "contract csv lines: {body}");
    assert!(lines[1].contains(",Withdraw Request,300.0,CKB,0.002,"));

    // 4. DAO depositors CSV (historical cell_outputs_live + withdrawing consumed deposit cell)
    let (st, body) = text(
        app.clone()
            .oneshot(get_csv_v1(
                "/api/v1/dao_depositors/download_csv?start_number=900010&end_number=900011",
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    // addr1 has 500 CKB live deposit (NOT addresses.dao_deposit=999999999999!); addr2 has 300 CKB withdrawing
    assert!(body.contains(&format!("{addr1},500.0")), "dao csv: {body}");
    assert!(body.contains(&format!("{addr2},300.0")), "dao csv: {body}");
    assert!(!body.contains("9999.99999999"), "should not read addresses.dao_deposit: {body}");

    // Narrow range to block 900011 only -> only withdrawing cell (addr2, 300.0)
    let (st, body) = text(
        app.clone()
            .oneshot(get_csv_v1(
                "/api/v1/dao_depositors/download_csv?start_number=900011&end_number=900011",
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(!body.contains(addr1), "narrow dao csv should exclude addr1: {body}");
    assert!(body.contains(&format!("{addr2},300.0")), "narrow dao csv: {body}");

    // 5. xUDT / UDT / fungible_tokens CSV (range filter + Method + symbol + scaled amount)
    let (st, body) = text(
        app.clone()
            .oneshot(get_csv_v1(&format!(
                "/api/v1/xudts/download_csv?id={x_th}&start_number=900011&end_number=900011"
            )))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let lines: Vec<&str> = body.lines().collect();
    assert_eq!(lines.len(), 2, "xudt csv: {body}");
    assert!(
        lines[1].contains(&format!(",PAYMENT RECEIVED,CX,2.5,{addr2},")),
        "xudt row: {}",
        lines[1]
    );

    // 6. Omiga inscription CSV (status=closed + range filter + mint + LE mint_limit)
    let (st, body) = text(
        app.clone()
            .oneshot(get_csv_v1(&format!(
                "/api/v1/omiga_inscriptions/download_csv?id=0x{o_info_th_hex}&status=closed&start_number=900012&end_number=900012"
            )))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let lines: Vec<&str> = body.lines().collect();
    assert_eq!(lines.len(), 2, "omiga csv: {body}");
    assert!(
        lines[1].contains(",mint,CO,10000000000,"),
        "omiga row: {}",
        lines[1]
    );

    // 7. xUDT snapshot CSV: unmerged (2 rows sorted DESC: 2.5 then 1.5) vs merge_with_owner=true (1 merged BTC owner row: 4.0)
    let (st, body) = text(
        app.clone()
            .oneshot(get_csv_v1(&format!(
                "/api/v1/xudts/snapshot?id={x_th}&number=900011"
            )))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let lines: Vec<&str> = body.lines().collect();
    assert_eq!(lines.len(), 3, "snapshot unmerged: {body}");
    assert!(lines[1].contains(&format!(",{addr2},2.5")), "row1: {}", lines[1]);
    assert!(lines[2].contains(&format!(",{addr1},1.5")), "row2: {}", lines[2]);

    let (st, body) = text(
        app.clone()
            .oneshot(get_csv_v1(&format!(
                "/api/v1/xudts/snapshot?id={x_th}&number=900011&merge_with_owner=true"
            )))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let lines: Vec<&str> = body.lines().collect();
    assert_eq!(lines.len(), 2, "snapshot merged: {body}");
    assert!(lines[0].contains(",Owner,Amount"));
    assert!(lines[1].contains(&format!(",{btc_owner},4.0")), "merged row: {}", lines[1]);

    // 8. V2 NFT transfers CSV: collection_id by sn + range filter + "/" for NULL from_id
    let (st, body) = text(
        app.clone()
            .oneshot(get_csv_v2(
                "/api/v2/nft/transfers/download_csv?collection_id=csv-sn-900&start_number=900010&end_number=900010",
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let lines: Vec<&str> = body.lines().collect();
    assert_eq!(lines.len(), 2, "nft csv: {body}");
    assert!(
        lines[1].contains(&format!(",42,Mint,/,{addr1},0.001,")),
        "nft row: {}",
        lines[1]
    );

    // Cleanup all temporary rows
    for q in [
        "DELETE FROM token_transfers WHERE id IN (900001, 900002)",
        "DELETE FROM token_items WHERE id = 900001",
        "DELETE FROM token_collections WHERE id = 900001",
        "DELETE FROM bitcoin_address_mappings WHERE id IN (900001, 900002)",
        "DELETE FROM bitcoin_addresses WHERE id = 900001",
        "DELETE FROM omiga_inscription_infos WHERE id = 900001",
        "DELETE FROM udt_transactions WHERE udt_id IN (900001, 900002)",
        "DELETE FROM udts WHERE id IN (900001, 900002)",
        "DELETE FROM dao_events WHERE id IN (900001, 900002)",
        "DELETE FROM cell_data WHERE cell_output_id IN (900001, 900002, 900003, 900004, 900005, 900006, 900007)",
        "DELETE FROM cell_outputs WHERE id IN (900001, 900002, 900003, 900004, 900005, 900006, 900007)",
        "DELETE FROM account_books WHERE id IN (900001, 900002, 900003)",
        "DELETE FROM ckb_transactions WHERE id IN (900001, 900002, 900003)",
        "DELETE FROM blocks WHERE id IN (900001, 900002, 900003)",
        "DELETE FROM addresses WHERE id IN (900001, 900002)",
        "DELETE FROM type_scripts WHERE id = 900001",
    ] {
        let _ = sqlx::query(q).execute(&pool).await;
    }
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL with seeded PG"]
async fn pg_github_issues_regressions() {
    let _guard = PG_LOCK.lock().await;
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect test pg");
    let app = build_router(AppState::for_tests(Some(pool.clone())));

    async fn raw_body(resp: axum::response::Response) -> (StatusCode, String) {
        let st = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (st, String::from_utf8_lossy(&bytes).to_string())
    }
    let get_v2 = |uri: &str| {
        Request::builder()
            .method("GET")
            .uri(uri)
            .body(Body::empty())
            .unwrap()
    };

    // #35: external/stats/tip_block_number returns unquoted decimal digits
    let (st, txt) = raw_body(
        app.clone()
            .oneshot(get_v2("/api/v1/external/stats/tip_block_number"))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        !txt.is_empty() && txt.chars().all(|c| c.is_ascii_digit()),
        "expected unquoted decimal height, got: {txt}"
    );

    // #9: POST /api/v1/transactions/query honors body page & page_size
    let req = Request::builder()
        .method("POST")
        .uri("/api/v1/transactions/query")
        .header("content-type", "application/vnd.api+json")
        .header("accept", "application/vnd.api+json")
        .body(Body::from(r#"{"page":1,"page_size":3}"#))
        .unwrap();
    let r = app.clone().oneshot(req).await.unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(j(r).await["meta"]["page_size"], 3);

    // Seed isolated rows in 910xxx range for #10, #12, #16, #20, #25, #26, #31, #33, #34
    for q in [
        "DELETE FROM rgbpp_assets_statistics WHERE id IN (910001, 910002, 910003)",
        "DELETE FROM udt_hourly_statistics WHERE id IN (910001, 910002)",
        "DELETE FROM udt_accounts WHERE id IN (910001, 910002)",
        "DELETE FROM bitcoin_address_mappings WHERE id = 910001",
        "DELETE FROM bitcoin_addresses WHERE id = 910001",
        "DELETE FROM token_items WHERE id IN (910001, 910002, 910003)",
        "DELETE FROM token_collections WHERE id = 910001",
        "DELETE FROM omiga_inscription_infos WHERE id IN (910001, 910002)",
        "DELETE FROM udts WHERE id IN (910001, 910002, 910003)",
        "DELETE FROM contracts WHERE id IN (910001, 910002)",
        "DELETE FROM cell_outputs WHERE id IN (910001, 910002, 910003, 910004)",
        "DELETE FROM cell_inputs WHERE id = 910001",
        "DELETE FROM ckb_transactions WHERE id = 910001",
        "DELETE FROM blocks WHERE id IN (910001, 910002, 910003, 910004)",
        "DELETE FROM addresses WHERE id IN (910001, 910002)",
    ] {
        let _ = sqlx::query(q).execute(&pool).await;
    }

    let now_ms = chrono::Utc::now().timestamp_millis();
    // #10 & #34: blocks with out-of-order node versions and distinct miner counts (a_miner=1, z_miner=3)
    let tip_epoch: i64 = sqlx::query_scalar("SELECT COALESCE(MAX(epoch), 100) FROM blocks")
        .fetch_one(&pool)
        .await
        .unwrap();
    for (id, num, ver, miner) in [
        (910001i64, 910001i64, Some("0.211.0"), "ckb1z_top_miner"),
        (910002, 910002, Some("0.209.0"), "ckb1z_top_miner"),
        (910003, 910003, Some("0.210.0"), "ckb1z_top_miner"),
        (910004, 910004, None, "ckb1a_small_miner"),
    ] {
        let bh = hex::decode(format!("{id:064x}")).unwrap();
        sqlx::query(
            "INSERT INTO blocks (id, block_hash, number, parent_hash, timestamp, epoch, ckb_node_version, miner_hash, created_at, updated_at) \
             VALUES ($1, $2, $3, $2, $4, $5, $6, $7, now(), now())",
        )
        .bind(id)
        .bind(&bh)
        .bind(num)
        .bind(now_ms)
        .bind(tip_epoch)
        .bind(ver)
        .bind(miner.as_bytes())
        .execute(&pool)
        .await
        .unwrap();
    }

    // #10 check: named versions ascending, "others" last
    let r = app
        .clone()
        .oneshot(get_v2("/api/v2/blocks/ckb_node_versions"))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    let vers: Vec<&str> = v["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|x| x["version"].as_str())
        .collect();
    assert_eq!(vers.last().copied(), Some("others"), "vers={vers:?}");
    let named: Vec<&str> = vers.iter().copied().filter(|&x| x != "others").collect();
    let mut sorted = named.clone();
    sorted.sort();
    assert_eq!(named, sorted, "named versions not ascending: {named:?}");

    // #34 check: miner_address_distribution7 preserves descending order ("ckb1z_top_miner" before "ckb1a_small_miner", "other" last)
    let (st, raw_dist) = raw_body(
        app.clone()
            .oneshot(v1("/api/v1/distribution_data/miner_address_distribution7"))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let pos_top = raw_dist.find("ckb1z_top_miner").expect("top miner present");
    let pos_small = raw_dist
        .find("ckb1a_small_miner")
        .expect("small miner present");
    let pos_other = raw_dist.find("\"other\":").expect("other present");
    assert!(
        pos_top < pos_small && pos_small < pos_other,
        "miner order not descending: {raw_dist}"
    );

    // #12 & #26: two addresses, one tx with normal + udt cells, and one NFT collection with 1 vs 2 items
    sqlx::query(
        "INSERT INTO addresses (id, address_hash, lock_hash, balance, created_at, updated_at) VALUES \
         (910001, 'ckb1a_holder'::bytea, decode('9100010000000000000000000000000000000000000000000000000000000001','hex'), 0, now(), now()), \
         (910002, 'ckb1z_holder'::bytea, decode('9100010000000000000000000000000000000000000000000000000000000002','hex'), 0, now(), now())",
    )
    .execute(&pool)
    .await
    .unwrap();

    // #12: tx 910001 consumes 1000 normal from addr 910001 and outputs 600 normal to addr 910002 + 400 udt to addr 910002
    let tx_h = format!("0x{:064x}", 910001u64);
    sqlx::query(
        "INSERT INTO ckb_transactions (id, tx_hash, block_id, block_number, block_timestamp, tx_status, is_cellbase, created_at, updated_at) \
         VALUES (910001, decode(lpad(to_hex(910001), 64, '0'), 'hex'), 910001, 910001, $1, 2, false, now(), now())",
    )
    .bind(now_ms)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO cell_outputs (id, capacity, ckb_transaction_id, consumed_by_id, status, cell_type, address_id, block_id, tx_hash, cell_index, block_timestamp, created_at, updated_at) VALUES \
         (910001, 1000, 910001, 910001, 1, 0, 910001, 910001, decode(lpad(to_hex(910001), 64, '0'), 'hex'), 0, $1, now(), now()), \
         (910002, 600,  910001, NULL,   0, 0, 910002, 910001, decode(lpad(to_hex(910001), 64, '0'), 'hex'), 1, $1, now(), now()), \
         (910003, 400,  910001, NULL,   0, 3, 910002, 910001, decode(lpad(to_hex(910001), 64, '0'), 'hex'), 2, $1, now(), now()), \
         (910004, 100,  910001, NULL,   0, 0, 910001, 910001, decode(lpad(to_hex(910001), 64, '0'), 'hex'), 3, $1, now(), now())",
    )
    .bind(now_ms)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO cell_inputs (id, ckb_transaction_id, previous_cell_output_id, from_cell_base, block_id, created_at, updated_at) \
         VALUES (910001, 910001, 910001, false, 910001, now(), now())",
    )
    .execute(&pool)
    .await
    .unwrap();
    let r = app
        .clone()
        .oneshot(get_v2(&format!("/api/v2/transactions/{tx_h}/details")))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    let items = v["data"].as_array().unwrap();
    assert_eq!(items.len(), 2, "details={v}");
    for item in items {
        let trs = item["transfers"].as_array().unwrap();
        assert_eq!(trs.len(), 1);
        assert_eq!(trs[0]["asset"], "CKB");
        assert_eq!(trs[0]["transfer_type"], "simple_transfer");
    }

    // #16: scripts notes filter OR union
    sqlx::query(
        "INSERT INTO contracts (id, name, verified, deprecated, rfc, deployed_cell_output_id, deployed_block_timestamp, created_at, updated_at) VALUES \
         (910001, 'DepOnly', true, true, NULL, 910002, 1000, now(), now()), \
         (910002, 'RfcOnly', true, false, 'https://rfc.test', 910004, 1001, now(), now())",
    )
    .execute(&pool)
    .await
    .unwrap();
    let r = app
        .clone()
        .oneshot(get_v2("/api/v2/scripts?notes=deprecated,rfc&page_size=100"))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let names: Vec<String> = j(r).await["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|x| x["name"].as_str().map(String::from))
        .collect();
    assert!(names.contains(&"DepOnly".to_string()), "names={names:?}");
    assert!(names.contains(&"RfcOnly".to_string()), "names={names:?}");

    // #20: omiga_inscriptions excludes closed pre_udt_hash inscription without varchar=bytea SQL error
    let th_old = format!("0x{:064x}", 910010u64);
    let th_new = format!("0x{:064x}", 910011u64);
    sqlx::query(
        "INSERT INTO udts (id, type_hash, udt_type, published, total_amount, created_at, updated_at) VALUES \
         (910001, $1, 4, true, 100, now(), now()), \
         (910002, $2, 4, true, 100, now(), now())",
    )
    .bind(&th_old)
    .bind(&th_new)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO omiga_inscription_infos (id, udt_id, udt_hash, mint_status, pre_udt_hash, created_at, updated_at) VALUES \
         (910001, 910001, $1, 1, NULL, now(), now()), \
         (910002, 910002, $2, 0, $3, now(), now())",
    )
    .bind(&th_old)
    .bind(&th_new)
    .bind(th_old.as_bytes())
    .execute(&pool)
    .await
    .unwrap();
    let r = app
        .clone()
        .oneshot(v1("/api/v1/omiga_inscriptions"))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    assert_eq!(v["meta"]["page_size"], 25);
    let omiga_hashes: Vec<&str> = v["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|x| x["attributes"]["type_hash"].as_str())
        .collect();
    assert!(omiga_hashes.contains(&th_new.as_str()), "omiga={omiga_hashes:?}");
    assert!(!omiga_hashes.contains(&th_old.as_str()), "rebased closed old should be excluded");

    // #25: udt_hourly_statistics index descending
    sqlx::query(
        "INSERT INTO udt_hourly_statistics (id, udt_id, ckb_transactions_count, holders_count, created_at_unixtimestamp, created_at, updated_at) VALUES \
         (910001, 910001, 5, 2, 1900000100, now(), now()), \
         (910002, 910001, 7, 3, 1900000200, now(), now())",
    )
    .execute(&pool)
    .await
    .unwrap();
    let r = app
        .clone()
        .oneshot(get_v2("/api/v2/udt_hourly_statistics"))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let ts_list: Vec<i64> = j(r).await["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|x| x["created_at_unixtimestamp"].as_str()?.parse().ok())
        .collect();
    assert!(ts_list.windows(2).all(|w| w[0] > w[1]), "not descending: {ts_list:?}");

    // #26: nft holders quantity.asc vs quantity.desc preserves exact JSON key order
    sqlx::query(
        "INSERT INTO token_collections (id, sn, name, standard, created_at, updated_at) \
         VALUES (910001, 'sn-910001', 'OrderTest', 'spore', now(), now())",
    )
    .execute(&pool)
    .await
    .unwrap();
    // ckb1a_holder has 2 items, ckb1z_holder has 1 item (so alphabetical order conflicts with quantity.asc!)
    sqlx::query(
        "INSERT INTO token_items (id, collection_id, token_id, owner_id, status, created_at, updated_at) VALUES \
         (910001, 910001, 1, 910001, 1, now(), now()), \
         (910002, 910001, 2, 910001, 1, now(), now()), \
         (910003, 910001, 3, 910002, 1, now(), now())",
    )
    .execute(&pool)
    .await
    .unwrap();
    let (st, raw_asc) = raw_body(
        app.clone()
            .oneshot(get_v2("/api/v2/nft/collections/910001/holders?sort=quantity.asc"))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        raw_asc.find("ckb1z_holder").unwrap() < raw_asc.find("ckb1a_holder").unwrap(),
        "quantity.asc wrong order: {raw_asc}"
    );
    let (st, raw_desc) = raw_body(
        app.clone()
            .oneshot(get_v2("/api/v2/nft/collections/910001/holders?sort=quantity.desc"))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        raw_desc.find("ckb1a_holder").unwrap() < raw_desc.find("ckb1z_holder").unwrap(),
        "quantity.desc wrong order: {raw_desc}"
    );

    // #31: rgb_assets_statistics enum names and filters
    sqlx::query(
        "INSERT INTO rgbpp_assets_statistics (id, indicator, value, network, created_at_unixtimestamp, created_at, updated_at) VALUES \
         (910001, 0, 11, 2, 1900001000, now(), now()), \
         (910002, 3, 22, 1, 1900001001, now(), now()), \
         (910003, 1, 33, 0, 1900001002, now(), now())",
    )
    .execute(&pool)
    .await
    .unwrap();
    let r = app
        .clone()
        .oneshot(get_v2("/api/v2/rgb_assets_statistics?network=btc&indicators=ft_count,dob_count"))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    let rows = v["data"].as_array().unwrap();
    assert!(rows.iter().any(|x| x["indicator"] == "ft_count" && x["network"] == "btc" && x["value"] == "11"), "rows={rows:?}");
    assert!(rows.iter().all(|x| x["network"] == "btc"), "rows={rows:?}");

    // #33: rgb_top_holders merges BTC + CKB top holders with network + position_ratio
    let xudt_th = format!("0x{:064x}", 910020u64);
    sqlx::query(
        "INSERT INTO udts (id, type_hash, udt_type, published, total_amount, created_at, updated_at) \
         VALUES (910003, $1, 5, true, 1000, now(), now())",
    )
    .bind(&xudt_th)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO bitcoin_addresses (id, address_hash, created_at, updated_at) \
         VALUES (910001, 'bc1q_top_btc'::bytea, now(), now())",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO bitcoin_address_mappings (id, bitcoin_address_id, ckb_address_id, created_at, updated_at) \
         VALUES (910001, 910001, 910001, now(), now())",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO udt_accounts (id, udt_id, address_id, type_hash, amount, udt_type, created_at, updated_at) VALUES \
         (910001, 910003, 910001, $1, 700, 5, now(), now()), \
         (910002, 910003, 910002, $1, 300, 5, now(), now())",
    )
    .bind(&xudt_th)
    .execute(&pool)
    .await
    .unwrap();
    let r = app
        .clone()
        .oneshot(get_v2(&format!("/api/v2/rgb_top_holders/{xudt_th}")))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    let holders = v["data"].as_array().unwrap();
    assert_eq!(holders.len(), 2, "holders={holders:?}");
    assert_eq!(holders[0]["address_hash"], "bc1q_top_btc");
    assert_eq!(holders[0]["network"], "btc");
    assert_eq!(holders[0]["position_ratio"], "0.70000");
    assert_eq!(holders[1]["address_hash"], "ckb1z_holder");
    assert_eq!(holders[1]["network"], "ckb");
    assert_eq!(holders[1]["position_ratio"], "0.30000");

    // Cleanup
    for q in [
        "DELETE FROM rgbpp_assets_statistics WHERE id IN (910001, 910002, 910003)",
        "DELETE FROM udt_hourly_statistics WHERE id IN (910001, 910002)",
        "DELETE FROM udt_accounts WHERE id IN (910001, 910002)",
        "DELETE FROM bitcoin_address_mappings WHERE id = 910001",
        "DELETE FROM bitcoin_addresses WHERE id = 910001",
        "DELETE FROM token_items WHERE id IN (910001, 910002, 910003)",
        "DELETE FROM token_collections WHERE id = 910001",
        "DELETE FROM omiga_inscription_infos WHERE id IN (910001, 910002)",
        "DELETE FROM udts WHERE id IN (910001, 910002, 910003)",
        "DELETE FROM contracts WHERE id IN (910001, 910002)",
        "DELETE FROM cell_outputs WHERE id IN (910001, 910002, 910003, 910004)",
        "DELETE FROM cell_inputs WHERE id = 910001",
        "DELETE FROM ckb_transactions WHERE id = 910001",
        "DELETE FROM blocks WHERE id IN (910001, 910002, 910003, 910004)",
        "DELETE FROM addresses WHERE id IN (910001, 910002)",
    ] {
        let _ = sqlx::query(q).execute(&pool).await;
    }

    // Issue #41 batch 2: SYS-06 (reject_reasons), SYS-07 (lock_info), V1-UDT-P0-2/3 (suggest_queries aggregate), SYS-20 (snapshot.json)
    for q in [
        "DELETE FROM reject_reasons WHERE id = 920001",
        "DELETE FROM ckb_transactions WHERE id = 920001",
        "DELETE FROM addresses WHERE id = 920001",
        "DELETE FROM lock_scripts WHERE id = 920001",
        "DELETE FROM token_collections WHERE id = 920001",
        "DELETE FROM fiber_graph_nodes WHERE id = 920001",
        "DELETE FROM udts WHERE id = 920001",
    ] {
        let _ = sqlx::query(q).execute(&pool).await;
    }

    // SYS-06: rejected tx detailed_message from reject_reasons
    let rej_txh = format!("0x{:064x}", 920001u64);
    sqlx::query(
        "INSERT INTO ckb_transactions (id, tx_hash, tx_status, is_cellbase, created_at, updated_at) \
         VALUES (920001, decode(lpad(to_hex(920001), 64, '0'), 'hex'), 3, false, now(), now())",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO reject_reasons (id, ckb_transaction_id, message) VALUES (920001, 920001, 'PoolRejectedRBF')",
    )
    .execute(&pool)
    .await
    .unwrap();
    let r = app
        .clone()
        .oneshot(v1(&format!("/api/v1/transactions/{rej_txh}")))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    assert_eq!(v["data"]["attributes"]["detailed_message"], "PoolRejectedRBF");

    // SYS-07: multisig timelock Address#lock_info
    // Epoch metric since: flag 0x2000_0000_0000_0000 | (len=1800 << 40) | (idx=900 << 24) | number=50000
    let since_val: u64 = 0x2000_0000_0000_0000 | (1800u64 << 40) | (900u64 << 24) | 50_000u64;
    let mut ms_args = vec![0xaa_u8; 20];
    ms_args.extend_from_slice(&since_val.to_le_bytes());
    let ms_args_hex = format!("0x{}", hex::encode(&ms_args));
    let ms_ch_hex = "5c5069eb0857efc65e1bca0c07df34c31663b3622fd3876c876320fc9634e2a8";
    let ms_lh_hex = format!("{:064x}", 920001u64);
    sqlx::query(
        "INSERT INTO lock_scripts (id, args, code_hash, hash_type, script_hash, created_at, updated_at) \
         VALUES (920001, $1, decode($2, 'hex'), 'type', $3, now(), now())",
    )
    .bind(&ms_args_hex)
    .bind(ms_ch_hex)
    .bind(format!("0x{ms_lh_hex}"))
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO addresses (id, address_hash, lock_hash, lock_script_id, balance, created_at, updated_at) \
         VALUES (920001, 'ckb1multisig920001'::bytea, decode($1, 'hex'), 920001, 0, now(), now())",
    )
    .bind(&ms_lh_hex)
    .execute(&pool)
    .await
    .unwrap();
    let r = app
        .clone()
        .oneshot(v1(&format!("/api/v1/addresses/0x{ms_lh_hex}")))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let li = &j(r).await["data"]["attributes"]["lock_info"];
    assert_eq!(li["epoch_number"], "50000", "lock_info={li}");
    assert_eq!(li["epoch_index"], "900", "lock_info={li}");
    assert!(
        li["status"] == "locked" || li["status"] == "unlocked",
        "lock_info={li}"
    );

    // V1-UDT-P0-2/3: suggest_queries aggregate search (`filter_by=0`) finds UDT, NFT collection & Fiber node
    sqlx::query(
        "INSERT INTO udts (id, type_hash, udt_type, published, full_name, symbol, total_amount, created_at, updated_at) \
         VALUES (920001, $1, 5, true, 'ZetaAggToken', 'ZAGG', 100, now(), now())",
    )
    .bind(format!("0x{:064x}", 920001u64))
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO token_collections (id, sn, name, standard, created_at, updated_at) \
         VALUES (920001, 'sn-zeta-920', 'ZetaAggCollection', 'spore', now(), now())",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO fiber_graph_nodes (id, node_name, node_id, peer_id, created_at, updated_at) \
         VALUES (920001, 'zetaagg', 'node-zeta-920', 'peer-zeta-920', now(), now())",
    )
    .execute(&pool)
    .await
    .unwrap();
    let r = app
        .clone()
        .oneshot(v1("/api/v1/suggest_queries?q=ZetaAgg&filter_by=0"))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    let types: Vec<&str> = v["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|x| x["type"].as_str())
        .collect();
    assert!(types.contains(&"udt"), "types={types:?}");
    assert!(types.contains(&"token_collection"), "types={types:?}");
    assert!(types.contains(&"fiber_graph_node"), "types={types:?}");

    // SYS-20: /api/v1/xudts/snapshot.json route is wired (returns 404 UDT error JSON instead of Axum route miss)
    let r = app
        .clone()
        .oneshot(v1("/api/v1/xudts/snapshot.json?id=0x00&number=1"))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(j(r).await[0]["code"], 1026);

    // Issue #46 regressions:
    // 1) NEW-REGR-01/03/04/05: Fiber channel capacity != 0, update_info.enabled is bool, fiber_statistics.published is bool
    sqlx::query(
        "INSERT INTO fiber_graph_channels \
            (id, channel_outpoint, node1, node2, created_timestamp, capacity, chain_hash, \
             open_transaction_id, cell_output_id, address_id, update_info_of_node1, update_info_of_node2, \
             created_at, updated_at) \
         VALUES (920001, '0xoutpoint920', 'node-zeta-920', 'node-other-920', 1700000000000, 10000000000.00, '0xchain', \
                 1, 1, 1, '{\"enabled\": false, \"fee_rate\": 1000, \"outbound_liquidity\": null}'::jsonb, \
                 '{\"enabled\": true, \"fee_rate\": 500}'::jsonb, now(), now())",
    )
    .execute(&pool)
    .await
    .unwrap();
    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/v2/fiber/graph_nodes/node-zeta-920/graph_channels?page=1&page_size=10")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let fv = j(r).await;
    let ch0 = &fv["data"]["fiber_graph_channels"][0];
    assert_ne!(ch0["open_transaction_info"]["capacity"], serde_json::json!(0), "ch0={ch0}");
    assert!(ch0["open_transaction_info"]["capacity"].is_string(), "ch0={ch0}");
    assert_eq!(ch0["update_info_of_node1"]["enabled"], serde_json::json!(false), "ch0={ch0}");
    assert_eq!(ch0["update_info_of_node1"]["outbound_liquidity"], serde_json::json!(""), "ch0={ch0}");
    assert_eq!(ch0["update_info_of_node2"]["enabled"], serde_json::json!(true), "ch0={ch0}");

    sqlx::query(
        "INSERT INTO fiber_statistics \
            (id, total_nodes, total_channels, total_capacity, mean_value_locked, mean_fee_rate, \
             created_at_unixtimestamp, total_liquidity, created_at, updated_at) \
         VALUES (920001, 2, 1, 10000000000, 10000000000, 1000, 1799999999, \
                 jsonb_build_object($1, '500.0', '', '10000000000.0'), now(), now())",
    )
    .bind(format!("0x{:064x}", 920001u64))
    .execute(&pool)
    .await
    .unwrap();
    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/v2/fiber/statistics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let sv = j(r).await;
    let liq_arr = sv["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["created_at_unixtimestamp"] == "1799999999")
        .unwrap()["total_liquidity"]
        .as_array()
        .unwrap();
    let udt_liq = liq_arr
        .iter()
        .find(|x| x["type_hash"] == format!("0x{:064x}", 920001u64))
        .unwrap();
    assert_eq!(udt_liq["published"], serde_json::json!(true), "udt_liq={udt_liq}");

    // 2) NEW-REGR-08: distribution_data deduplicates repeated indicator keys
    let r = app
        .clone()
        .oneshot(v1("/api/v1/distribution_data/nodes_distribution-nodes_distribution"))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let body_bytes = axum::body::to_bytes(r.into_body(), usize::MAX).await.unwrap();
    let body_str = std::str::from_utf8(&body_bytes).unwrap();
    assert_eq!(
        body_str.matches("\"nodes_distribution\"").count(),
        1,
        "duplicate key in distribution_data body: {body_str}"
    );

    // 3) V1-STAT-P0-3: statistic_info_charts uses block_number and numeric values
    let r = app
        .clone()
        .oneshot(v1("/api/v1/statistic_info_charts"))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let cv = j(r).await;
    if let Some(first_hr) = cv["data"]["attributes"]["hash_rate"].as_array().and_then(|a| a.first()) {
        assert!(first_hr.get("block_number").is_some(), "first_hr={first_hr}");
    }
    if let Some(first_diff) = cv["data"]["attributes"]["difficulty"].as_array().and_then(|a| a.first()) {
        assert!(first_diff.get("block_number").is_some(), "first_diff={first_diff}");
    }

    for q in [
        "DELETE FROM fiber_statistics WHERE id = 920001",
        "DELETE FROM fiber_graph_channels WHERE id = 920001",
        "DELETE FROM reject_reasons WHERE id = 920001",
        "DELETE FROM ckb_transactions WHERE id = 920001",
        "DELETE FROM addresses WHERE id = 920001",
        "DELETE FROM lock_scripts WHERE id = 920001",
        "DELETE FROM token_collections WHERE id = 920001",
        "DELETE FROM fiber_graph_nodes WHERE id = 920001",
        "DELETE FROM udts WHERE id = 920001",
    ] {
        let _ = sqlx::query(q).execute(&pool).await;
    }
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL with seeded PG"]
async fn pg_script_txs_two_step_pagination_and_limit_cap() {
    let _guard = PG_LOCK.lock().await;
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL not set");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect(&url)
        .await
        .unwrap();

    // Clean any leftover fixture rows first.
    for q in [
        "DELETE FROM cell_dependencies WHERE id BETWEEN 930001 AND 930010",
        "DELETE FROM cell_deps_out_points WHERE id BETWEEN 930001 AND 930002",
        "DELETE FROM contracts WHERE id = 930001",
        "DELETE FROM ckb_transactions WHERE id BETWEEN 930001 AND 930006",
    ] {
        let _ = sqlx::query(q).execute(&pool).await;
    }

    let code_hash = "0x9300019300019300019300019300019300019300019300019300019300019300";
    sqlx::query(
        "INSERT INTO contracts (id, hash_type, name, description, verified, deprecated, \
         ckb_transactions_count, referring_cells_count, total_referring_cells_capacity, \
         addresses_count, type_hash, data_hash, deployed_cell_output_id, is_type_script, \
         is_lock_script, deployed_block_timestamp, contract_cell_id, created_at, updated_at) \
         VALUES (930001, 'type', 'Pagination Test', 'test', true, false, 5, 0, 0, 0, \
                 decode('9300019300019300019300019300019300019300019300019300019300019300','hex'), \
                 decode('9300029300029300029300029300029300029300029300029300029300029300','hex'), \
                 930001, true, false, 1700000000000, 930001, now(), now())",
    )
    .execute(&pool)
    .await
    .unwrap();

    // Two distinct contract_cell_ids mapped to the same deployed_cell_output_id.
    sqlx::query(
        "INSERT INTO cell_deps_out_points (id, tx_hash, cell_index, deployed_cell_output_id, contract_cell_id, created_at, updated_at) \
         VALUES (930001, decode('9300019300019300019300019300019300019300019300019300019300019300','hex'), 0, 930001, 930001, now(), now()), \
                (930002, decode('9300019300019300019300019300019300019300019300019300019300019300','hex'), 1, 930001, 930002, now(), now())",
    )
    .execute(&pool)
    .await
    .unwrap();

    // 5 committed transactions (blocks 101..105) + 1 pending (block_number IS NULL)
    for (id, bn, ti, status) in [
        (930001i64, Some(101i64), Some(0i32), 2i16),
        (930002, Some(102), Some(0), 2),
        (930003, Some(103), Some(0), 2),
        (930004, Some(104), Some(0), 2),
        (930005, Some(105), Some(1), 2),
        (930006, None, None, 0),
    ] {
        let h = format!("{id:064x}");
        sqlx::query(
            "INSERT INTO ckb_transactions (id, tx_hash, block_id, block_number, block_timestamp, \
             tx_status, version, is_cellbase, transaction_fee, live_cell_changes, capacity_involved, \
             bytes, cycles, tx_index) \
             VALUES ($1, decode($2,'hex'), 1, $3, 1700000000000, $4, 0, false, 1000, 0, 10000000000, 200, 500, $5)",
        )
        .bind(id)
        .bind(h)
        .bind(bn)
        .bind(status)
        .bind(ti)
        .execute(&pool)
        .await
        .unwrap();
    }

    // Interleave the 5 committed rows across contract_cell_id 930001 & 930002; only 2 have is_used = true.
    for (cd_id, tx_id, cc_id, bn, ti, is_used) in [
        (930001i64, 930001i64, 930001i64, Some(101i64), Some(0i32), false),
        (930002, 930002, 930002, Some(102), Some(0), true),
        (930003, 930003, 930001, Some(103), Some(0), false),
        (930004, 930004, 930002, Some(104), Some(0), true),
        (930005, 930005, 930001, Some(105), Some(1), false),
        (930006, 930006, 930001, None, None, true),
    ] {
        sqlx::query(
            "INSERT INTO cell_dependencies (id, ckb_transaction_id, contract_cell_id, dep_type, block_number, tx_index, is_used) \
             VALUES ($1, $2, $3, 0, $4, $5, $6)",
        )
        .bind(cd_id)
        .bind(tx_id)
        .bind(cc_id)
        .bind(bn)
        .bind(ti)
        .bind(is_used)
        .execute(&pool)
        .await
        .unwrap();
    }

    // Cap query_default_limit = 4 to exercise all three branches (two-step, full-limit, past-limit).
    let mut state_cap4 = AppState::for_tests(Some(pool.clone()));
    state_cap4.cfg.query_default_limit = 4;
    let app_cap4 = build_router(state_cap4);

    // 1) page=1, page_size=2 (offset+per=2 < limit=4, full page -> Index-Only count capped at 4)
    let r = app_cap4
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!(
                    "/api/v2/scripts/ckb_transactions?code_hash={code_hash}&hash_type=type&restrict=false&page=1&page_size=2"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    assert_eq!(v["data"]["meta"]["total"], 4);
    let hashes: Vec<&str> = v["data"]["ckb_transactions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["tx_hash"].as_str().unwrap())
        .collect();
    assert_eq!(
        hashes,
        vec![format!("0x{:064x}", 930005u64), format!("0x{:064x}", 930004u64)]
    );

    // 2) page=2, page_size=2 (offset+per=4 == limit=4 -> single-query branch)
    let r = app_cap4
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!(
                    "/api/v2/scripts/ckb_transactions?code_hash={code_hash}&hash_type=type&restrict=false&page=2&page_size=2"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    assert_eq!(v["data"]["meta"]["total"], 4);
    let hashes: Vec<&str> = v["data"]["ckb_transactions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["tx_hash"].as_str().unwrap())
        .collect();
    assert_eq!(
        hashes,
        vec![format!("0x{:064x}", 930003u64), format!("0x{:064x}", 930002u64)]
    );

    // 3) page=3, page_size=2 (offset=4 >= limit=4 -> count-only Index-Only branch, empty page)
    let r = app_cap4
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!(
                    "/api/v2/scripts/ckb_transactions?code_hash={code_hash}&hash_type=type&restrict=false&page=3&page_size=2"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    assert_eq!(v["data"]["meta"]["total"], 4);
    assert!(v["data"]["ckb_transactions"].as_array().unwrap().is_empty());

    // 4) restrict=true (only 2 committed rows have is_used = true)
    let r = app_cap4
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!(
                    "/api/v2/scripts/ckb_transactions?code_hash={code_hash}&hash_type=type&restrict=true&page=1&page_size=2"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    assert_eq!(v["data"]["meta"]["total"], 2);
    let hashes: Vec<&str> = v["data"]["ckb_transactions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["tx_hash"].as_str().unwrap())
        .collect();
    assert_eq!(
        hashes,
        vec![format!("0x{:064x}", 930004u64), format!("0x{:064x}", 930002u64)]
    );

    // 5) Small result set under higher limit (limit=10, fetch_limit=6 > 5 committed rows -> skips count query)
    let mut state_cap10 = AppState::for_tests(Some(pool.clone()));
    state_cap10.cfg.query_default_limit = 10;
    let app_cap10 = build_router(state_cap10);
    let r = app_cap10
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!(
                    "/api/v2/scripts/ckb_transactions?code_hash={code_hash}&hash_type=type&restrict=false&page=1&page_size=6"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    assert_eq!(v["data"]["meta"]["total"], 5);
    assert_eq!(v["data"]["ckb_transactions"].as_array().unwrap().len(), 5);

    for q in [
        "DELETE FROM cell_dependencies WHERE id BETWEEN 930001 AND 930010",
        "DELETE FROM cell_deps_out_points WHERE id BETWEEN 930001 AND 930002",
        "DELETE FROM contracts WHERE id = 930001",
        "DELETE FROM ckb_transactions WHERE id BETWEEN 930001 AND 930006",
    ] {
        let _ = sqlx::query(q).execute(&pool).await;
    }
}

/// Regression tests for GitHub open issues #53, #34, and #17.
#[tokio::test]
#[ignore]
async fn pg_open_issues_53_34_17_regressions() {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect pg");

    let cleanup = |pool: sqlx::PgPool| async move {
        for q in [
            "DELETE FROM address_udt_transactions WHERE address_id IN (940001, 940002)",
            "DELETE FROM udt_transactions WHERE udt_id IN (940001, 940002, 940003, 940004)",
            "DELETE FROM account_books WHERE address_id IN (940001, 940002)",
            "DELETE FROM fiber_graph_channels WHERE id IN (940001, 940002)",
            "DELETE FROM fiber_graph_nodes WHERE id = 940001",
            "DELETE FROM cell_outputs WHERE id IN (940001, 940002)",
            "DELETE FROM omiga_inscription_infos WHERE id IN (940001, 940002)",
            "DELETE FROM udts WHERE id IN (940001, 940002, 940003, 940004)",
            "DELETE FROM token_items WHERE id IN (940001, 940002, 940003)",
            "DELETE FROM token_collections WHERE id IN (940001, 940002)",
            "DELETE FROM daily_statistics WHERE id = 940001",
            "DELETE FROM epoch_statistics WHERE id IN (940001, 940002)",
            "DELETE FROM ckb_transactions WHERE id BETWEEN 940001 AND 940006",
            "DELETE FROM addresses WHERE id IN (940001, 940002)",
        ] {
            let _ = sqlx::query(q).execute(&pool).await;
        }
    };
    cleanup(pool.clone()).await;

    let make_addr = |tag: u8| -> (String, Vec<u8>) {
        let mut payload: Vec<u8> = vec![0x00];
        payload.extend_from_slice(&[
            0x9b, 0xd7, 0xe0, 0x6f, 0x3e, 0xcf, 0x4b, 0xe0, 0xf2, 0xfc, 0xd2, 0x18, 0x8b, 0x23,
            0xf1, 0xb9, 0xfc, 0xc8, 0x8e, 0x5d, 0x4b, 0x65, 0xa8, 0x63, 0x7b, 0x17, 0x72, 0x3b,
            0xbd, 0xa3, 0xcc, 0xe8,
        ]);
        payload.push(0x01);
        payload.extend_from_slice(&[tag; 20]);
        let addr = ckb_explorer_core::external::bech32_encode("ckb", &payload).unwrap();
        let lh = ckb_explorer_core::external::address_to_lock_hash(&addr);
        let lh_bytes = hex::decode(lh.trim_start_matches("0x")).unwrap();
        (addr, lh_bytes)
    };
    let (addr1, lh1) = make_addr(0x71);
    let (addr2, lh2) = make_addr(0x72);
    for (id, a, lh) in [(940001i64, &addr1, &lh1), (940002i64, &addr2, &lh2)] {
        sqlx::query(
            "INSERT INTO addresses (id, address_hash, lock_hash, balance, created_at, updated_at) \
             VALUES ($1, $2, $3, 0, now(), now())",
        )
        .bind(id)
        .bind(a.as_bytes())
        .bind(lh.as_slice())
        .execute(&pool)
        .await
        .unwrap();
    }

    // Seed committed txs for #53-1 (addr1 has tx 940001, addr2 has tx 940002, same UDT 940001)
    let udt_th = format!("0x{:064x}", 940001u64);
    sqlx::query(
        "INSERT INTO udts (id, code_hash, hash_type, args, type_hash, full_name, symbol, decimal, udt_type, published, block_timestamp, created_at, updated_at) \
         VALUES (940001, decode('0202020202020202020202020202020202020202020202020202020202020202','hex'), 'type', decode('9401','hex'), $1, 'AddrUDT', 'AUDT', 18, 5, true, 1700000000000, now(), now())",
    )
    .bind(&udt_th)
    .execute(&pool)
    .await
    .unwrap();
    for (txid, bts) in [(940001i64, 1700000010000i64), (940002i64, 1700000020000i64)] {
        let th_bytes = hex::decode(format!("{:064x}", txid as u64)).unwrap();
        sqlx::query(
            "INSERT INTO ckb_transactions (id, tx_hash, tx_status, block_id, block_number, block_timestamp, tx_index, created_at, updated_at) \
             VALUES ($1, $2, 2, 1, 940001, $3, 0, now(), now())",
        )
        .bind(txid)
        .bind(&th_bytes)
        .bind(bts)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO udt_transactions (udt_id, ckb_transaction_id) VALUES (940001, $1)")
            .bind(txid)
            .execute(&pool)
            .await
            .unwrap();
    }
    sqlx::query(
        "INSERT INTO address_udt_transactions (address_id, ckb_transaction_id) VALUES (940001, 940001), (940002, 940002)",
    )
    .execute(&pool)
    .await
    .unwrap();

    // Seed pending txs with NULL block_timestamp for #53-5
    for txid in [940003i64, 940004i64, 940005i64] {
        let th_bytes = hex::decode(format!("{:064x}", txid as u64)).unwrap();
        sqlx::query(
            "INSERT INTO ckb_transactions (id, tx_hash, tx_status, block_timestamp, created_at, updated_at) \
             VALUES ($1, $2, 0, NULL, now(), now())",
        )
        .bind(txid)
        .bind(&th_bytes)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO account_books (id, address_id, ckb_transaction_id, income) VALUES ($1, 940001, $1, 100)",
        )
        .bind(txid)
        .execute(&pool)
        .await
        .unwrap();
    }

    // Seed token collections + items for #53-2
    sqlx::query(
        "INSERT INTO token_collections (id, standard, name, sn, created_at, updated_at) VALUES \
         (940001, 'cota', 'CoTA Class A', 'cota-sn-a', now(), now()), \
         (940002, 'cota', 'CoTA Class B', 'cota-sn-b', now(), now())",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO token_items (id, collection_id, token_id, name, status, created_at, updated_at) VALUES \
         (940001, 940001, 1, 'Normal Item', 1, now(), now()), \
         (940002, 940001, 2, 'Burnt Item', 0, now(), now()), \
         (940003, 940002, 1, 'Other Collection Item', 1, now(), now())",
    )
    .execute(&pool)
    .await
    .unwrap();

    // Seed daily_statistics decimal treasury_amount for #53-3
    sqlx::query(
        "INSERT INTO daily_statistics (id, created_at_unixtimestamp, treasury_amount, created_at, updated_at) \
         VALUES (940001, 1799999999, '14076060494389688.0', now(), now())",
    )
    .execute(&pool)
    .await
    .unwrap();

    // Seed Omiga inscriptions for #53-6:
    // 940002 = published Omiga (should return 200)
    // 940003 = unpublished Omiga (should return 404)
    // 940004 = regular published xUDT without omiga_inscription_infos (should return 404)
    let omiga_pub_th = format!("0x{:064x}", 940002u64);
    let omiga_unpub_th = format!("0x{:064x}", 940003u64);
    let non_omiga_th = format!("0x{:064x}", 940004u64);
    sqlx::query(
        "INSERT INTO udts (id, type_hash, full_name, symbol, decimal, udt_type, published, block_timestamp, created_at, updated_at) VALUES \
         (940002, $1, 'OmigaPub', 'OPUB', 8, 4, true, 1700000000000, now(), now()), \
         (940003, $2, 'OmigaUnpub', 'OUNP', 8, 4, false, 1700000000000, now(), now()), \
         (940004, $3, 'PlainXudt', 'PX', 8, 5, true, 1700000000000, now(), now())",
    )
    .bind(&omiga_pub_th)
    .bind(&omiga_unpub_th)
    .bind(&non_omiga_th)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO omiga_inscription_infos (id, udt_id, udt_hash, mint_status, type_hash, created_at, updated_at) VALUES \
         (940001, 940002, $1, 0, decode('9400000000000000000000000000000000000000000000000000000000094002','hex'), now(), now()), \
         (940002, 940003, $2, 0, decode('9400000000000000000000000000000000000000000000000000000000094003','hex'), now(), now())",
    )
    .bind(&omiga_pub_th)
    .bind(&omiga_unpub_th)
    .execute(&pool)
    .await
    .unwrap();

    // Seed Fiber node + channels (with 18-decimal UDT > i64::MAX and .00 numeric capacity) for #53-4 & #53-7
    sqlx::query(
        "INSERT INTO cell_outputs (id, capacity, status, ckb_transaction_id, cell_index, udt_amount, cell_type, created_at, updated_at) VALUES \
         (940001, 10000000000, 0, 940001, 0, 5000000000000000000, 5, now(), now()), \
         (940002, 20000000000, 0, 940002, 0, 25000000000000000000, 5, now(), now())",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO fiber_graph_nodes (id, node_name, node_id, addresses, timestamp, chain_hash, auto_accept_min_ckb_funding_amount, created_at, updated_at) \
         VALUES (940001, 'Node94', '0xnode94', ARRAY[]::text[], 1700000000000, '0x00', 1000, now(), now())",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO fiber_graph_channels (id, channel_outpoint, node1, node2, created_timestamp, capacity, chain_hash, open_transaction_id, cell_output_id, udt_id, created_at, updated_at) VALUES \
         (940001, '0xout94_1', '0xnode94', '0xpeer1', 1700000010000, 10000000000.00, '0x00', 940001, 940001, 940001, now(), now()), \
         (940002, '0xout94_2', '0xnode94', '0xpeer2', 1700000020000, 20000000000.00, '0x00', 940002, 940002, 940001, now(), now())",
    )
    .execute(&pool)
    .await
    .unwrap();

    // Seed epoch_statistics with NULL largest_block_number & difficulty > i64::MAX for #53-9
    sqlx::query(
        "INSERT INTO epoch_statistics (id, epoch_number, epoch_length, largest_block_number, difficulty, hash_rate, uncle_rate, created_at, updated_at) VALUES \
         (940001, 940001, 1000, 5000000, '10000000000000000000', '100', '0.01', now(), now()), \
         (940002, 940002, 1200, NULL, '12000000000000000000', '200', '0.02', now(), now())",
    )
    .execute(&pool)
    .await
    .unwrap();

    let app = build_router(AppState::for_tests(Some(pool.clone())));

    // 1) #53-1: address_udt_transactions returns ONLY addr1's tx (940001), not addr2's (940002)
    let r = app
        .clone()
        .oneshot(v1(&format!(
            "/api/v1/address_udt_transactions/{addr1}?type_hash={udt_th}"
        )))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    assert_eq!(v["meta"]["total"], 1);
    let arr = v["data"].as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(
        arr[0]["attributes"]["transaction_hash"],
        format!("0x{:064x}", 940001u64)
    );

    // 2) #53-2: cota_tokens filters by collection id and maps status 1->"normal", 0->"burnt"
    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/v2/nft/cota/nft_classes/940001/tokens?page=1&page_size=10")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    assert_eq!(v["meta"]["total"], 2);
    let items = v["data"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    // Ordered by id DESC -> 940002 (burnt) then 940001 (normal)
    assert_eq!(items[0]["name"], "Burnt Item");
    assert_eq!(items[0]["status"], "burnt");
    assert_eq!(items[1]["name"], "Normal Item");
    assert_eq!(items[1]["status"], "normal");
    let r_nf = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/v2/nft/cota/nft_classes/999999999/tokens")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_nf.status(), StatusCode::NOT_FOUND);

    // 3) #53-3: daily_statistics burnt parses decimal treasury_amount instead of zeroing it
    let r = app
        .clone()
        .oneshot(v1("/api/v1/daily_statistics/burnt"))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    let found = v["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["attributes"]["created_at_unixtimestamp"] == "1799999999")
        .expect("seeded daily_statistic row");
    assert_eq!(found["attributes"]["burnt"], "854076060494389688");

    // 4) #53-4 & #53-7: Fiber u128 min_token_amount (> i64::MAX) + trimmed .00 capacities
    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!(
                    "/api/v2/fiber/graph_nodes/0xnode94/graph_channels?type_hash={udt_th}&min_token_amount=10000000000000000000"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    assert_eq!(v["meta"]["total"], 1);
    assert_eq!(v["data"]["fiber_graph_channels"][0]["channel_outpoint"], "0xout94_2");

    // #53-7: node total_capacity & graph_channels capacity omit trailing ".00"
    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/v2/fiber/graph_nodes/0xnode94")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    assert_eq!(v["data"]["total_capacity"], "30000000000");

    let r = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/v2/fiber/graph_channels?page=1&page_size=20")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    let ch = v["data"]["fiber_graph_channels"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["channel_outpoint"] == "0xout94_2")
        .expect("seeded fiber channel");
    assert_eq!(ch["capacity"], "20000000000");

    // 5) #53-5: address_pending_transactions deterministic id DESC tie-breaker
    let r = app
        .clone()
        .oneshot(v1(&format!(
            "/api/v1/address_pending_transactions/{addr1}?page=1&page_size=2"
        )))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    assert_eq!(v["meta"]["total"], 3);
    let p_hashes: Vec<&str> = v["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x["attributes"]["transaction_hash"].as_str().unwrap())
        .collect();
    assert_eq!(
        p_hashes,
        vec![format!("0x{:064x}", 940005u64), format!("0x{:064x}", 940004u64)]
    );

    // 6) #53-6: omiga_inscriptions rejects regular non-Omiga UDT & unpublished Omiga UDT
    let r_ok = app
        .clone()
        .oneshot(v1(&format!("/api/v1/omiga_inscriptions/{omiga_pub_th}")))
        .await
        .unwrap();
    assert_eq!(r_ok.status(), StatusCode::OK);
    for bad_th in [&omiga_unpub_th, &non_omiga_th] {
        let r_404 = app
            .clone()
            .oneshot(v1(&format!("/api/v1/omiga_inscriptions/{bad_th}")))
            .await
            .unwrap();
        assert_eq!(r_404.status(), StatusCode::NOT_FOUND, "should reject {bad_th}");
    }

    // 7) #53-8: udt_transactions error responses must NOT carry public Cache-Control
    let r_422 = app
        .clone()
        .oneshot(v1(&format!(
            "/api/v1/udt_transactions/{udt_th}?tx_hash=not_a_hash"
        )))
        .await
        .unwrap();
    assert_eq!(r_422.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        r_422.headers().get("cache-control").and_then(|h| h.to_str().ok()),
        Some("no-cache"),
        "422 udt_transactions should carry no-cache, not public Cache-Control"
    );

    // 8) #53-9: statistic_info_charts u64 difficulty precision + cumulative NULL block_number
    let r = app
        .clone()
        .oneshot(v1("/api/v1/statistic_info_charts"))
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    let diffs = v["data"]["attributes"]["difficulty"].as_array().unwrap();
    let e2 = diffs
        .iter()
        .find(|d| d["epoch_number"] == 940002)
        .expect("seeded epoch 940002");
    assert_eq!(e2["block_number"], 5001200);
    assert_eq!(e2["difficulty"], 12_000_000_000_000_000_000u64);

    // 9) #34 empty-window returns {} (JSON object, not []), and DB failure returns 500 without public Cache-Control
    let r_dist_empty = app
        .clone()
        .oneshot(v1("/api/v1/distribution_data/miner_address_distribution7"))
        .await
        .unwrap();
    assert_eq!(r_dist_empty.status(), StatusCode::OK);
    let v_dist_empty = j(r_dist_empty).await;
    assert_eq!(
        v_dist_empty["data"]["attributes"]["miner_address_distribution"],
        serde_json::json!({})
    );

    let broken_pool = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(std::time::Duration::from_millis(50))
        .connect_lazy("postgres://postgres:postgres@127.0.0.1:1/nonexistent")
        .unwrap();
    let broken_app = build_router(AppState::for_tests(Some(broken_pool)));

    let r_dist_err = broken_app
        .clone()
        .oneshot(v1("/api/v1/distribution_data/miner_address_distribution7"))
        .await
        .unwrap();
    assert_eq!(r_dist_err.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        r_dist_err.headers().get("cache-control").and_then(|h| h.to_str().ok()),
        Some("no-cache")
    );

    let r_dao_err = broken_app
        .oneshot(v1("/api/v1/contract_transactions/nervos_dao"))
        .await
        .unwrap();
    assert_eq!(r_dao_err.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        r_dao_err.headers().get("cache-control").and_then(|h| h.to_str().ok()),
        Some("no-cache")
    );

    // 10) #17: scripts/referring_cells DB failure after find_contracts returns 500 (not 200 [])
    let single_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .expect("connect single pg");
    sqlx::query(
        "CREATE TEMP TABLE contracts AS SELECT * FROM public.contracts WHERE id = 1",
    )
    .execute(&single_pool)
    .await
    .unwrap();
    sqlx::query("SET search_path = pg_temp")
        .execute(&single_pool)
        .await
        .unwrap();
    let partial_app = build_router(AppState::for_tests(Some(single_pool)));
    let r_ref_err = partial_app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/v2/scripts/referring_cells?code_hash=0x1111111111111111111111111111111111111111111111111111111111111111&hash_type=type&page=1&page_size=10")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r_ref_err.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        r_ref_err.headers().get("cache-control").and_then(|h| h.to_str().ok()),
        Some("no-cache")
    );

    cleanup(pool).await;
}

/// Regression test for two-step referring_cells lookup (rare <= limit vs common > limit).
#[tokio::test]
#[ignore]
async fn pg_referring_cells_two_step_cap_and_ordering() {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect pg");

    let cleanup = |pool: sqlx::PgPool| async move {
        for q in [
            "DELETE FROM cell_outputs WHERE id BETWEEN 950001 AND 950005",
            "DELETE FROM lock_scripts WHERE id = 950001",
            "DELETE FROM contracts WHERE id = 950001",
        ] {
            let _ = sqlx::query(q).execute(&pool).await;
        }
    };
    cleanup(pool.clone()).await;

    let code_hash_hex = format!("{:064x}", 950001u64);
    let code_hash = format!("0x{code_hash_hex}");
    let code_hash_bytes = hex::decode(&code_hash_hex).unwrap();

    sqlx::query(
        "INSERT INTO contracts (id, hash_type, name, is_lock_script, is_type_script, type_hash, created_at, updated_at) \
         VALUES (950001, 'type', 'ZeroLockTest', true, false, $1, now(), now())",
    )
    .bind(&code_hash_bytes)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO lock_scripts (id, code_hash, hash_type, args, script_hash, created_at, updated_at) \
         VALUES (950001, $1, 'type', '0x', $2, now(), now())",
    )
    .bind(&code_hash_bytes)
    .bind(&code_hash)
    .execute(&pool)
    .await
    .unwrap();

    // Seed 5 live cells with distinct block_timestamp / cell_index
    for (id, bts, cidx) in [
        (950001i64, 1700000100000i64, 0i32),
        (950002i64, 1700000200000i64, 1i32),
        (950003i64, 1700000200000i64, 3i32),
        (950004i64, 1700000300000i64, 0i32),
        (950005i64, 1700000400000i64, 2i32),
    ] {
        sqlx::query(
            "INSERT INTO cell_outputs (id, capacity, status, ckb_transaction_id, cell_index, block_timestamp, lock_script_id, address_id, created_at, updated_at) \
             VALUES ($1, 10000000000, 0, $1, $2, $3, 950001, 1, now(), now())",
        )
        .bind(id)
        .bind(cidx)
        .bind(bts)
        .execute(&pool)
        .await
        .unwrap();
    }

    // Case A: probe_cnt (5) <= limit (10) -> rare-script suppressed-sort branch
    let mut state_rare = AppState::for_tests(Some(pool.clone()));
    state_rare.cfg.query_default_limit = 10;
    let app_rare = build_router(state_rare);
    let r = app_rare
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!(
                    "/api/v2/scripts/referring_cells?code_hash={code_hash}&hash_type=type&page=1&page_size=3"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    assert_eq!(v["data"]["meta"]["total"], 5);
    let ids: Vec<i64> = v["data"]["referring_cells"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, vec![950005, 950004, 950003]);

    // Case B: probe_cnt (5) > limit (3) -> capped at 3, page 2 returns 1 row, page 3 returns []
    let mut state_cap = AppState::for_tests(Some(pool.clone()));
    state_cap.cfg.query_default_limit = 3;
    let app_cap = build_router(state_cap);
    let r2 = app_cap
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!(
                    "/api/v2/scripts/referring_cells?code_hash={code_hash}&hash_type=type&page=2&page_size=2"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    let v2 = j(r2).await;
    assert_eq!(v2["data"]["meta"]["total"], 3);
    let ids2: Vec<i64> = v2["data"]["referring_cells"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids2, vec![950003]);

    let r3 = app_cap
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!(
                    "/api/v2/scripts/referring_cells?code_hash={code_hash}&hash_type=type&page=3&page_size=2"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r3.status(), StatusCode::OK);
    let v3 = j(r3).await;
    assert_eq!(v3["data"]["meta"]["total"], 3);
    assert!(v3["data"]["referring_cells"].as_array().unwrap().is_empty());

    cleanup(pool).await;
}

/// Regression test for `/api/v1/udt_transactions/:id` index-only count, ordering, and error handling.
#[tokio::test]
#[ignore]
async fn pg_udt_transactions_pagination_and_error_handling() {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect pg");

    let cleanup = |pool: sqlx::PgPool| async move {
        for q in [
            "DELETE FROM udt_transactions WHERE udt_id = 960001",
            "DELETE FROM ckb_transactions WHERE id BETWEEN 960001 AND 960004",
            "DELETE FROM udts WHERE id = 960001",
        ] {
            let _ = sqlx::query(q).execute(&pool).await;
        }
    };
    cleanup(pool.clone()).await;

    let udt_th = format!("0x{:064x}", 960001u64);
    sqlx::query(
        "INSERT INTO udts (id, type_hash, full_name, symbol, decimal, udt_type, published, block_timestamp, created_at, updated_at) \
         VALUES (960001, $1, 'FastUdt', 'FUDT', 8, 5, true, 1700000000000, now(), now())",
    )
    .bind(&udt_th)
    .execute(&pool)
    .await
    .unwrap();

    for (txid, bts, tx_idx) in [
        (960001i64, 1700000100000i64, 0i32),
        (960002i64, 1700000200000i64, 1i32),
        (960003i64, 1700000200000i64, 3i32),
        (960004i64, 1700000300000i64, 0i32),
    ] {
        let th_bytes = hex::decode(format!("{:064x}", txid as u64)).unwrap();
        sqlx::query(
            "INSERT INTO ckb_transactions (id, tx_hash, tx_status, block_id, block_number, block_timestamp, tx_index, created_at, updated_at) \
             VALUES ($1, $2, 2, 1, 960001, $3, $4, now(), now())",
        )
        .bind(txid)
        .bind(&th_bytes)
        .bind(bts)
        .bind(tx_idx)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO udt_transactions (udt_id, ckb_transaction_id) VALUES (960001, $1)")
            .bind(txid)
            .execute(&pool)
            .await
            .unwrap();
    }

    let app = build_router(AppState::for_tests(Some(pool.clone())));

    // Page 1 (2 rows): 960004, 960003
    let r1 = app
        .clone()
        .oneshot(v1(&format!(
            "/api/v1/udt_transactions/{udt_th}?page=1&page_size=2"
        )))
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    let v1_body = j(r1).await;
    assert_eq!(v1_body["meta"]["total"], 4);
    let hashes1: Vec<&str> = v1_body["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x["attributes"]["transaction_hash"].as_str().unwrap())
        .collect();
    assert_eq!(
        hashes1,
        vec![format!("0x{:064x}", 960004u64), format!("0x{:064x}", 960003u64)]
    );

    // Page 3 (offset >= total -> short-circuits cleanly with empty data and total=4)
    let r3 = app
        .clone()
        .oneshot(v1(&format!(
            "/api/v1/udt_transactions/{udt_th}?page=3&page_size=2"
        )))
        .await
        .unwrap();
    assert_eq!(r3.status(), StatusCode::OK);
    let v3_body = j(r3).await;
    assert_eq!(v3_body["meta"]["total"], 4);
    assert!(v3_body["data"].as_array().unwrap().is_empty());

    // Filtered by tx_hash
    let target_tx = format!("0x{:064x}", 960002u64);
    let rf = app
        .oneshot(v1(&format!(
            "/api/v1/udt_transactions/{udt_th}?tx_hash={target_tx}"
        )))
        .await
        .unwrap();
    assert_eq!(rf.status(), StatusCode::OK);
    let vf = j(rf).await;
    assert_eq!(vf["meta"]["total"], 1);
    assert_eq!(vf["data"][0]["attributes"]["transaction_hash"], target_tx);

    // DB error after find_udt returns 500 + no-cache (not 200 with empty data)
    let single_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .expect("connect single pg");
    sqlx::query("CREATE TEMP TABLE udts AS SELECT * FROM public.udts WHERE id = 960001")
        .execute(&single_pool)
        .await
        .unwrap();
    sqlx::query("SET search_path = pg_temp")
        .execute(&single_pool)
        .await
        .unwrap();
    let partial_app = build_router(AppState::for_tests(Some(single_pool)));
    let r_err = partial_app
        .oneshot(v1(&format!(
            "/api/v1/udt_transactions/{udt_th}?page=1&page_size=10"
        )))
        .await
        .unwrap();
    assert_eq!(r_err.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        r_err.headers().get("cache-control").and_then(|h| h.to_str().ok()),
        Some("no-cache")
    );

    cleanup(pool).await;
}

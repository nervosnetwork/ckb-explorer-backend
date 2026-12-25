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

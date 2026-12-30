//! Per-route PG integration test: hits every active V1/V2 route against the seeded
//! PostgreSQL DB with wiremock external services. Run with:
//!   scripts/setup-test-db.sh
//!   TEST_DATABASE_URL='postgres://postgres@127.0.0.1:55432/ckb_explorer_test?host=/tmp' \
//!     cargo test -p ckb-explorer-api --test pg_all_routes -- --ignored
use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use ckb_explorer_api::{build_router, state::AppState};
use ckb_explorer_core::external::{HttpExternal, Mailer};
use serde_json::json;
use std::sync::{Arc, Mutex};
use tower::ServiceExt;
use wiremock::matchers::{body_string_contains, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[derive(Default)]
struct CapturingMailer {
    sent: Mutex<Vec<(String, String, String)>>,
}
#[async_trait::async_trait]
impl Mailer for CapturingMailer {
    async fn send_verification(&self, to: &str, token: &str, locale: &str) -> Result<(), String> {
        self.sent
            .lock()
            .unwrap()
            .push((to.to_string(), token.to_string(), locale.to_string()));
        Ok(())
    }
}
async fn rpc_server(result: serde_json::Value) -> MockServer {
    let s = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"jsonrpc":"2.0","id":1,"result":result})),
        )
        .mount(&s)
        .await;
    s
}
const BLOCK_HASH: &str = "0xabababababababababababababababababababababababababababababababab";
const TX_HASH: &str = "0xcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd";
const TYPE_HASH: &str = "0x1111111111111111111111111111111111111111111111111111111111111111";
const XUDT_TYPE_HASH: &str = "0x2222222222222222222222222222222222222222222222222222222222222222";
const LOCK_HASH: &str = "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
const SEED_ADDR: &str =
    "ckb1qzda0cr08m85hc8jlnfp3zer7xulejywt49kt2rr0vthywaa50xwsqwpjry5z4tur6f5t7rq0s3g72aup40k9qy0h";
const BTC_ADDR: &str = "bc1qseedaddress000000000000000000000000";

fn v1(method: &str, uri: &str, body: Option<&str>) -> Request<Body> {
    let mut b = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/vnd.api+json")
        .header("accept", "application/vnd.api+json");
    let body = match body {
        Some(s) => Body::from(s.to_string()),
        None => Body::empty(),
    };
    if method == "POST" || method == "PUT" || method == "PATCH" {
        b = b.header("content-type", "application/vnd.api+json");
    }
    b.body(body).unwrap()
}
fn v2(method: &str, uri: &str, body: Option<&str>, jwt: Option<&str>) -> Request<Body> {
    let mut b = Request::builder().method(method).uri(uri);
    if body.is_some() {
        b = b.header("content-type", "application/json");
    }
    if let Some(j) = jwt {
        b = b.header("authorization", format!("Bearer {j}"));
    }
    b.body(match body {
        Some(s) => Body::from(s.to_string()),
        None => Body::empty(),
    })
    .unwrap()
}
async fn status_and_text(app: &axum::Router, req: Request<Body>) -> (StatusCode, String) {
    let r = app.clone().oneshot(req).await.unwrap();
    let s = r.status();
    let bytes = axum::body::to_bytes(r.into_body(), usize::MAX)
        .await
        .unwrap_or_default();
    (s, String::from_utf8_lossy(&bytes).to_string())
}

#[tokio::test]
#[ignore = "requires TEST_DATABASE_URL with seeded PG (scripts/setup-test-db.sh)"]
async fn all_routes_against_seeded_pg() {
    let url = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL required");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect(&url)
        .await
        .expect("connect pg");

    let das_server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/reverse/record"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"err_no":0,"data":{"account":"seed.test"}})),
        )
        .mount(&das_server)
        .await;
    let das_addr = {
        let mut payload: Vec<u8> = vec![0x00, 0x02];
        payload.extend_from_slice(&[0x11u8; 32]);
        payload.push(0x05);
        payload.extend_from_slice(&[0x22u8; 20]);
        payload.extend_from_slice(&[0x33u8; 20]);
        ckb_explorer_core::external::bech32_encode("ckb", &payload).expect("das address")
    };
    let btc_server = rpc_server(json!({"txid":"abc123","vin":[]})).await;
    let cota_server = {
        let s = MockServer::start().await;
        let rpc = |result: serde_json::Value| {
            ResponseTemplate::new(200)
                .set_body_json(json!({"jsonrpc":"2.0","id":1,"result":result}))
        };
        Mock::given(method("POST"))
            .and(path("/"))
            .and(body_string_contains("get_issuer_info"))
            .respond_with(rpc(json!({"cota_id":"0x1234","issuer_lock_hash":"0x00"})))
            .mount(&s)
            .await;
        Mock::given(method("POST"))
            .and(path("/"))
            .and(body_string_contains("get_cota_nft_sender"))
            .respond_with(rpc(json!({"sender":"0xabc"})))
            .mount(&s)
            .await;
        Mock::given(method("POST"))
            .and(path("/"))
            .and(body_string_contains("is_claimed"))
            .and(body_string_contains("token_index"))
            .respond_with(rpc(json!(true)))
            .mount(&s)
            .await;
        Mock::given(method("POST"))
            .and(path("/"))
            .and(body_string_contains("is_claimed"))
            .and(body_string_contains("\"page\""))
            .respond_with(rpc(
                json!({"nfts":[{"token_index":"0x01"}],"total":1,"page_size":10}),
            ))
            .mount(&s)
            .await;
        Mock::given(method("POST"))
            .and(path("/"))
            .and(body_string_contains("get_aggregator_info"))
            .respond_with(rpc(json!({"version":"v0.7.2"})))
            .mount(&s)
            .await;
        Mock::given(method("POST"))
            .and(path("/"))
            .and(body_string_contains("get_history_transactions"))
            .respond_with(rpc(json!({"transactions":[],"total":0,"page_size":10})))
            .mount(&s)
            .await;
        s
    };
    let fiber_server = rpc_server(json!({})).await;
    let ssri_server = rpc_server(json!("0x54657374546f6b656e")).await;
    let ckb_server = rpc_server(json!({"version":"0.110.0","node_id":"QmMock","addresses":["127.0.0.1:8115"],"active":true})).await;

    let valid_ckb_addr = {
        let mut payload: Vec<u8> = vec![0x00];
        payload.extend_from_slice(&[0x9b, 0xd7, 0xe0, 0x6f, 0x3e, 0xcf, 0x4b, 0xe0, 0xf2, 0xfc, 0xd2, 0x18, 0x8b, 0x23, 0xf1, 0xb9, 0xfc, 0xc8, 0x8e, 0x5d, 0x4b, 0x65, 0xa8, 0x63, 0x7b, 0x17, 0x72, 0x3b, 0xbd, 0xa3, 0xcc, 0xe8]);
        payload.push(0x01);
        payload.extend_from_slice(&[0x42u8; 20]);
        ckb_explorer_core::external::bech32_encode("ckb", &payload).expect("valid ckb address")
    };
    let valid_ckb_lh = ckb_explorer_core::external::address_to_lock_hash(&valid_ckb_addr);
    let _ = sqlx::query(
        "INSERT INTO addresses (id, address_hash, lock_hash, balance, created_at, updated_at) \
         VALUES (999001, $1, $2, 0, now(), now()) ON CONFLICT (id) DO NOTHING",
    )
    .bind(valid_ckb_addr.as_bytes())
    .bind(hex::decode(valid_ckb_lh.trim_start_matches("0x")).unwrap())
    .execute(&pool)
    .await;

    let _ = sqlx::query(
        "UPDATE udt_verifications SET token = 123456, sent_at = now() - interval '2 minutes' WHERE id = 1",
    )
    .execute(&pool)
    .await;
    let pool_cleanup = pool.clone();
    let mailer = Arc::new(CapturingMailer::default());
    let mut state = AppState::for_tests(Some(pool));
    state.das = Arc::new(HttpExternal::with_url(das_server.uri()));
    state.btc = Arc::new(HttpExternal::with_url(btc_server.uri()));
    state.cota = Arc::new(HttpExternal::with_url(cota_server.uri()));
    state.fiber = Arc::new(HttpExternal::with_url(fiber_server.uri()));
    state.ssri = Arc::new(HttpExternal::with_url(ssri_server.uri()));
    state.ckb_rpc = Arc::new(HttpExternal::with_url(ckb_server.uri()));
    state.mailer = mailer.clone();
    let app = build_router(state);

    let failures: std::cell::RefCell<Vec<String>> = std::cell::RefCell::new(Vec::new());
    let check = |label: &str, got: StatusCode, want: StatusCode, body: &str| {
        if got != want {
            failures
                .borrow_mut()
                .push(format!("{label}: got {got}, want {want}, body={body}"));
        } else if want == StatusCode::OK && body.trim().is_empty() {
            failures
                .borrow_mut()
                .push(format!("{label}: 200 with empty body"));
        }
    };

    // root & static (no V1 headers)
    for (uri, want) in [
        ("/", 200),
        ("/api_doc.html", 200),
        ("/robots.txt", 200),
        ("/maintenance.json", 200),
        ("/definitely-not-here", 404),
    ] {
        let req = Request::builder()
            .method("GET")
            .uri(uri)
            .body(Body::empty())
            .unwrap();
        let (s, body) = status_and_text(&app, req).await;
        check(uri, s, StatusCode::from_u16(want).unwrap(), &body);
    }

    let v1_gets: Vec<String> = vec![
        "/api/v1/blocks?page=1&page_size=10".into(),
        "/api/v1/blocks/1".into(),
        format!("/api/v1/blocks/{BLOCK_HASH}"),
        "/api/v1/blocks/download_csv".into(),
        "/api/v1/transactions?page=1&page_size=10".into(),
        format!("/api/v1/transactions/{TX_HASH}"),
        format!("/api/v1/block_transactions/{BLOCK_HASH}"),
        format!("/api/v1/addresses/{LOCK_HASH}"),
        format!("/api/v1/address_transactions/{LOCK_HASH}"),
        format!("/api/v1/address_transactions/download_csv?id={LOCK_HASH}"),
        format!("/api/v1/address_transactions/{LOCK_HASH}/download_csv"),
        format!("/api/v1/address_dao_transactions/{LOCK_HASH}"),
        format!("/api/v1/address_udt_transactions/{valid_ckb_addr}?type_hash={TYPE_HASH}"),
        format!("/api/v1/address_pending_transactions/{LOCK_HASH}"),
        format!("/api/v1/address_live_cells/{LOCK_HASH}"),
        format!("/api/v1/address_deployed_cells/{LOCK_HASH}"),
        "/api/v1/cell_input_lock_scripts/1".into(),
        "/api/v1/cell_input_type_scripts/1".into(),
        "/api/v1/cell_output_lock_scripts/1".into(),
        "/api/v1/cell_output_type_scripts/1".into(),
        "/api/v1/cell_input_data/1".into(),
        "/api/v1/cell_output_data/1".into(),
        "/api/v1/suggest_queries?q=1".into(),
        format!("/api/v1/udt_queries?q={TYPE_HASH}"),
        "/api/v1/statistics".into(),
        "/api/v1/statistics/tip_block_number".into(),
        "/api/v1/statistic_info_charts".into(),
        "/api/v1/nets".into(),
        "/api/v1/nets/version".into(),
        "/api/v1/contracts/nervos_dao".into(),
        "/api/v1/contract_transactions/download_csv".into(),
        "/api/v1/contract_transactions/nervos_dao".into(),
        "/api/v1/dao_depositors".into(),
        "/api/v1/dao_depositors/download_csv".into(),
        "/api/v1/daily_statistics/avg_hash_rate".into(),
        "/api/v1/epoch_statistics/difficulty".into(),
        "/api/v1/distribution_data/address_balance_distribution-average_block_time-miner_address_distribution".into(),
        "/api/v1/monetary_data/nominal_apc20-nominal_inflation_rate-real_inflation_rate".into(),
        "/api/v1/udts?page=1&page_size=10".into(),
        format!("/api/v1/udts/{TYPE_HASH}"),
        format!("/api/v1/udts/{TYPE_HASH}/holder_allocation"),
        format!("/api/v1/udts/download_csv?id={TYPE_HASH}"),
        "/api/v1/xudts?page=1&page_size=10".into(),
        format!("/api/v1/xudts/{TYPE_HASH}"),
        format!("/api/v1/xudts/download_csv?id={TYPE_HASH}"),
        format!("/api/v1/xudts/snapshot?id={XUDT_TYPE_HASH}&number=1"),
        format!("/api/v1/xudts/snapshot?id={XUDT_TYPE_HASH}&number=1&format=json"),
        "/api/v1/fungible_tokens?page=1&page_size=10".into(),
        format!("/api/v1/fungible_tokens/{TYPE_HASH}"),
        format!("/api/v1/fungible_tokens/download_csv?id={TYPE_HASH}"),
        "/api/v1/omiga_inscriptions?page=1&page_size=10".into(),
        format!("/api/v1/omiga_inscriptions/{TYPE_HASH}"),
        format!("/api/v1/omiga_inscriptions/download_csv?id={TYPE_HASH}"),
        format!("/api/v1/udt_transactions/{TYPE_HASH}"),
    ];
    for uri in &v1_gets {
        let (s, body) = status_and_text(&app, v1("GET", uri, None)).await;
        check(uri, s, StatusCode::OK, &body);
    }
    // V1 skip-header routes
    for uri in [
        "/api/v1/market_data",
        "/api/v1/market_data/total_supply",
        "/api/v1/external/stats/tip_block_number",
    ] {
        let req = Request::builder()
            .method("GET")
            .uri(uri)
            .body(Body::empty())
            .unwrap();
        let (s, body) = status_and_text(&app, req).await;
        check(uri, s, StatusCode::OK, &body);
    }
    // V1 writes
    {
        let (s, body) = status_and_text(
            &app,
            v1(
                "POST",
                "/api/v1/transactions/query",
                Some(&format!(r#"{{"address":"{SEED_ADDR}"}}"#)),
            ),
        )
        .await;
        check("POST tx query", s, StatusCode::OK, &body);
    }
    {
        let (s, body) = status_and_text(
            &app,
            v1(
                "PUT",
                &format!("/api/v1/udts/{TYPE_HASH}"),
                Some(r#"{"token":"123456","description":"updated desc"}"#),
            ),
        )
        .await;
        check("PUT udts", s, StatusCode::OK, &body);

        let oversized = serde_json::json!({
            "token": "123456",
            "icon_file": "a".repeat(128 * 1024 + 1),
        })
        .to_string();
        let (s, body) = status_and_text(
            &app,
            v1("PUT", &format!("/api/v1/udts/{TYPE_HASH}"), Some(&oversized)),
        )
        .await;
        check("PUT udts oversized icon_file", s, StatusCode::BAD_REQUEST, &body);
        if !body.contains("\"code\":1030") || !body.contains("maximum is 128 KB") {
            failures
                .borrow_mut()
                .push(format!("PUT udts oversized icon_file unexpected body: {body}"));
        }
    }
    {
        let (s, body) = status_and_text(
            &app,
            v1(
                "PUT",
                &format!("/api/v1/udt_verifications/{TYPE_HASH}"),
                None,
            ),
        )
        .await;
        check("PUT udt_verifications", s, StatusCode::OK, &body);
        let sent = mailer.sent.lock().unwrap().clone();
        if sent.is_empty() {
            failures
                .borrow_mut()
                .push("mailer: expected a captured verification email".into());
        } else if sent[0].0 != "owner@example.com" {
            failures
                .borrow_mut()
                .push(format!("mailer: unexpected recipient {:?}", sent[0]));
        }
    }

    let v2_gets: Vec<String> = vec![
        "/api/v2/ckb_transactions?page=1&page_size=10".into(),
        format!("/api/v2/ckb_transactions/{TX_HASH}"),
        format!("/api/v2/ckb_transactions/{TX_HASH}/details"),
        format!("/api/v2/ckb_transactions/{TX_HASH}/display_inputs?page=1&page_size=10"),
        format!("/api/v2/ckb_transactions/{TX_HASH}/display_outputs?page=1&page_size=10"),
        format!("/api/v2/ckb_transactions/{TX_HASH}/rgb_digest"),
        format!("/api/v2/transactions/{TX_HASH}/raw"),
        format!("/api/v2/transactions/{TX_HASH}/details"),
        "/api/v2/pending_transactions?page=1&page_size=10".into(),
        "/api/v2/pending_transactions/count".into(),
        "/api/v2/monitors/daily_statistics?page=1&page_size=10".into(),
        "/api/v2/nft/collections?page=1&page_size=10".into(),
        "/api/v2/nft/collections/1".into(),
        "/api/v2/nft/collections/1/holders?page=1&page_size=10".into(),
        "/api/v2/nft/collections/1/items?page=1&page_size=10".into(),
        "/api/v2/nft/collections/1/items/1".into(),
        "/api/v2/nft/collections/1/items/1/transfers?page=1&page_size=10".into(),
        "/api/v2/nft/collections/1/items/1/transfers/1".into(),
        "/api/v2/nft/collections/1/transfers?page=1&page_size=10".into(),
        "/api/v2/nft/items?page=1&page_size=10".into(),
        "/api/v2/nft/items/1".into(),
        "/api/v2/nft/items/1/transfers?page=1&page_size=10".into(),
        "/api/v2/nft/items/1/transfers/1".into(),
        "/api/v2/nft/transfers?page=1&page_size=10".into(),
        "/api/v2/nft/transfers/1".into(),
        "/api/v2/nft/transfers/download_csv".into(),
        "/api/v2/nft/cota/nft_classes?page=1&page_size=10".into(),
        "/api/v2/nft/cota/nft_classes/1/tokens?page=1&page_size=10".into(),
        "/api/v2/nft/cota/nft_classes/1/tokens/1/claimed?lock_script=0x00".into(),
        "/api/v2/nft/cota/nft_classes/1/tokens/1/sender?lock_script=0x00".into(),
        "/api/v2/nft/cota/transactions?page=1&page_size=10".into(),
        format!("/api/v2/nft/cota/issuers/{SEED_ADDR}"),
        format!("/api/v2/nft/cota/issuers/{SEED_ADDR}/minted"),
        format!("/api/v2/dao_events?address={SEED_ADDR}&page=1&page_size=10"),
        "/api/v2/scripts?page=1&page_size=10".into(),
        format!("/api/v2/scripts/general_info?code_hash={TYPE_HASH}&hash_type=type"),
        format!("/api/v2/scripts/ckb_transactions?code_hash={TYPE_HASH}&hash_type=type&page=1&page_size=10"),
        format!("/api/v2/scripts/deployed_cells?code_hash={TYPE_HASH}&hash_type=type&page=1&page_size=10"),
        format!("/api/v2/scripts/referring_cells?code_hash={TYPE_HASH}&hash_type=type&page=1&page_size=10"),
        "/api/v2/blocks/ckb_node_versions".into(),
        "/api/v2/blocks/by_epoch?epoch=0".into(),
        "/api/v2/statistics/transaction_fees".into(),
        "/api/v2/quantum_stats/history?range=30d".into(),
        "/api/v2/quantum_stats/address/ckb1qyqy6mtud5sgctjwgg6gydd0ea05mr339lnslczzrc".into(),
        "/api/v2/statistics/contract_resource_distributed".into(),
        "/api/v2/rgb_transactions?page=1&page_size=10".into(),
        "/api/v2/bitcoin_statistics?page=1&page_size=10".into(),
        format!("/api/v2/bitcoin_addresses/{BTC_ADDR}"),
        format!("/api/v2/bitcoin_addresses/{BTC_ADDR}/rgb_cells?page=1&page_size=10"),
        format!("/api/v2/bitcoin_addresses/{BTC_ADDR}/udt_accounts"),
        "/api/v2/rgb_live_cells?page=1&page_size=10".into(),
        "/api/v2/udt_hourly_statistics?page=1&page_size=10".into(),
        "/api/v2/udt_hourly_statistics/1".into(),
        "/api/v2/rgb_assets_statistics?page=1&page_size=10".into(),
        format!("/api/v2/rgb_top_holders/{XUDT_TYPE_HASH}"),
        "/api/v2/fiber/graph_nodes?page=1&page_size=10".into(),
        "/api/v2/fiber/graph_nodes/node-seed-1".into(),
        "/api/v2/fiber/graph_nodes/addresses".into(),
        "/api/v2/fiber/graph_nodes/node-seed-1/graph_channels?page=1&page_size=10".into(),
        "/api/v2/fiber/graph_nodes/node-seed-1/transactions?page=1&page_size=10".into(),
        "/api/v2/fiber/graph_channels?page=1&page_size=10".into(),
        "/api/v2/fiber/statistics".into(),
        "/api/v2/fiber/statistics/total_nodes".into(),
    ];
    for uri in &v2_gets {
        let (s, body) = status_and_text(&app, v2("GET", uri, None, None)).await;
        check(uri, s, StatusCode::OK, &body);
    }
    // This router has a NoopCache, even though PostgreSQL has a valid tip.
    let uri = "/api/v2/quantum_stats";
    let (s, body) = status_and_text(&app, v2("GET", uri, None, None)).await;
    check(uri, s, StatusCode::SERVICE_UNAVAILABLE, &body);
    // V2 external POSTs (mocked)
    {
        let (s, body) = status_and_text(
            &app,
            v2(
                "POST",
                "/api/v2/das_accounts",
                Some(&format!(r#"{{"addresses":["{das_addr}"]}}"#)),
                None,
            ),
        )
        .await;
        check("POST das_accounts", s, StatusCode::OK, &body);
        if !body.contains("seed.test") {
            failures
                .borrow_mut()
                .push(format!("das_accounts body missing mock account: {body}"));
        }
    }
    {
        let (s, body) = status_and_text(
            &app,
            v2(
                "POST",
                "/api/v2/bitcoin_transactions",
                Some(r#"{"txids":["abc123"]}"#),
                None,
            ),
        )
        .await;
        check("POST bitcoin_transactions", s, StatusCode::OK, &body);
        if !body.contains("abc123") {
            failures.borrow_mut().push(format!(
                "bitcoin_transactions body missing mock txid: {body}"
            ));
        }
    }
    {
        let (s, body) = status_and_text(
            &app,
            v2(
                "POST",
                "/api/v2/fiber/peers",
                Some(&format!(
                    r#"{{"peer_id":"new-peer","rpc_listening_addr":"{}"}}"#,
                    fiber_server.uri()
                )),
                None,
            ),
        )
        .await;
        check("POST fiber peers removed", s, StatusCode::NOT_FOUND, &body);
    }
    // Portfolio routes are removed (return 404)
    for (method, uri) in [
        ("POST", "/api/v2/portfolio/sessions"),
        ("PUT", "/api/v2/portfolio/user"),
        ("POST", "/api/v2/portfolio/addresses"),
        ("GET", "/api/v2/portfolio/statistics"),
        ("GET", "/api/v2/portfolio/udt_accounts"),
        ("GET", "/api/v2/portfolio/ckb_transactions?page=1&page_size=10"),
        ("GET", "/api/v2/portfolio/ckb_transactions/download_csv"),
    ] {
        let (s, body) = status_and_text(&app, v2(method, uri, None, None)).await;
        check(&format!("{method} {uri} removed"), s, StatusCode::NOT_FOUND, &body);
    }

    // --- body/shape assertions (not just status) ---
    {
        let (_s, body) =
            status_and_text(&app, v1("GET", "/api/v1/blocks?page=1&page_size=10", None)).await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap_or(serde_json::Value::Null);
        if v["data"][0]["attributes"]["number"] != serde_json::json!("1") {
            failures
                .borrow_mut()
                .push(format!("blocks list number not stringified 1: {body}"));
        }
    }
    {
        let (_s, body) = status_and_text(&app, v1("GET", "/api/v1/blocks/1", None)).await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap_or(serde_json::Value::Null);
        if v["data"]["attributes"]["miner_reward"] != serde_json::json!("100001000") {
            failures
                .borrow_mut()
                .push(format!("block miner_reward mismatch: {body}"));
        }
    }
    {
        // tx detail: witnesses + display outputs + Cache-Control header
        let resp = app
            .clone()
            .oneshot(v1("GET", &format!("/api/v1/transactions/{TX_HASH}"), None))
            .await
            .unwrap();
        let cc = resp
            .headers()
            .get("cache-control")
            .and_then(|x| x.to_str().ok())
            .unwrap_or("")
            .to_string();
        if !cc.contains("max-age=10") {
            failures
                .borrow_mut()
                .push(format!("tx cache-control missing max-age=10: {cc}"));
        }
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap_or_default();
        let v: serde_json::Value =
            serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
        if v["data"]["attributes"]["witnesses"]
            .as_array()
            .map(|a| a.is_empty())
            .unwrap_or(true)
        {
            failures.borrow_mut().push(format!(
                "tx witnesses empty: {body2}",
                body2 = String::from_utf8_lossy(&bytes)
            ));
        }
        if v["data"]["attributes"]["display_outputs"][0]["generated_tx_hash"]
            != serde_json::json!(TX_HASH)
        {
            failures
                .borrow_mut()
                .push("tx display_outputs generated_tx_hash mismatch".into());
        }
        if v["data"]["attributes"]["tx_status"] != serde_json::json!("committed") {
            failures
                .borrow_mut()
                .push("tx tx_status enum mismatch".into());
        }
        if !v["data"]["attributes"]["cell_deps"][0]["out_point"]["index"].is_number() {
            failures
                .borrow_mut()
                .push("tx cell_deps out_point.index not integer".into());
        }
        if v["data"]["attributes"]["cell_deps"][0]["out_point"]["tx_hash"]
            != serde_json::json!(TX_HASH)
        {
            failures
                .borrow_mut()
                .push("tx cell_deps out_point mismatch".into());
        }
        if v["data"]["attributes"]["is_rgb_transaction"] != serde_json::json!(true) {
            failures.borrow_mut().push(format!(
                "tx is_rgb_transaction mismatch: {body2}",
                body2 = String::from_utf8_lossy(&bytes)
            ));
        }
        if v["data"]["attributes"]["is_btc_time_lock"] != serde_json::json!(true) {
            failures
                .borrow_mut()
                .push("tx is_btc_time_lock mismatch (tags btc_time)".into());
        }
        if v["data"]["attributes"]["rgb_txid"]
            .as_str()
            .map(|x| !x.starts_with("seedtxid"))
            .unwrap_or(true)
        {
            failures.borrow_mut().push("tx rgb_txid mismatch".into());
        }
    }
    {
        let (_s, body) = status_and_text(
            &app,
            v1("GET", &format!("/api/v1/addresses/{LOCK_HASH}"), None),
        )
        .await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap_or(serde_json::Value::Null);
        let attrs = &v["data"]["attributes"];
        if attrs["lock_script"]["code_hash"]
            .as_str()
            .map(|x| !x.starts_with("0x01010101"))
            .unwrap_or(true)
        {
            failures
                .borrow_mut()
                .push(format!("address lock_script missing/wrong: {body}"));
        }
        if attrs["is_special"] != serde_json::json!("false") {
            failures
                .borrow_mut()
                .push(format!("address is_special mismatch: {body}"));
        }
        if attrs.get("special_address").is_some() {
            failures
                .borrow_mut()
                .push("address special_address should be absent for non-special".into());
        }
        if attrs.get("udt_accounts").is_some() {
            failures
                .borrow_mut()
                .push(format!("lock_hash should omit udt_accounts (LockHashSerializer): {body}"));
        }
        let (_s2, body2) = status_and_text(
            &app,
            v1("GET", &format!("/api/v1/addresses/{SEED_ADDR}"), None),
        )
        .await;
        let v2: serde_json::Value = serde_json::from_str(&body2).unwrap_or(serde_json::Value::Null);
        let attrs2 = &v2["data"][0]["attributes"];
        if attrs2["udt_accounts"]
            .as_array()
            .map(|a| a.is_empty())
            .unwrap_or(true)
        {
            failures
                .borrow_mut()
                .push(format!("address udt_accounts empty: {body2}"));
        }
    }
    {
        let (_s, body) = status_and_text(
            &app,
            v1(
                "GET",
                "/api/v1/monetary_data/nominal_apc20",
                None,
            ),
        )
        .await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap_or(serde_json::Value::Null);
        let arr = v["data"]["attributes"]["nominal_apc"].as_array();
        if arr.map(|a| a.len()).unwrap_or(0) != 240 {
            failures
                .borrow_mut()
                .push(format!("monetary nominal_apc len != 240: {body}"));
        }
        if arr
            .and_then(|a| a.first())
            .map(|x| !x.is_string())
            .unwrap_or(true)
        {
            failures
                .borrow_mut()
                .push("monetary nominal_apc[0] not string".into());
        }
    }
    {
        let (_s, body) = status_and_text(
            &app,
            v2(
                "GET",
                &format!("/api/v2/scripts/general_info?code_hash={TYPE_HASH}&hash_type=type"),
                None,
                None,
            ),
        )
        .await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap_or(serde_json::Value::Null);
        let item = &v["data"][0];
        if item["capacity_of_deployed_cells"]
            .as_str()
            .map(|x| x == "0")
            .unwrap_or(true)
        {
            failures
                .borrow_mut()
                .push(format!("scripts capacity_of_deployed_cells stub: {body}"));
        }
        if item["script_out_point"]
            .as_str()
            .map(|x| !x.contains('-'))
            .unwrap_or(true)
        {
            failures
                .borrow_mut()
                .push(format!("scripts script_out_point stub: {body}"));
        }
    }
    {
        let (_s, body) = status_and_text(&app, v1("GET", "/api/v1/nets/version", None)).await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap_or(serde_json::Value::Null);
        if v["data"]["attributes"]["version"] != serde_json::json!("0.110.0") {
            failures
                .borrow_mut()
                .push(format!("nets version mismatch (mock CKB RPC): {body}"));
        }
    }
    {
        let (_s, body) = status_and_text(
            &app,
            v2(
                "GET",
                "/api/v2/fiber/graph_nodes?page=1&page_size=10",
                None,
                None,
            ),
        )
        .await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap_or(serde_json::Value::Null);
        let items = v["data"]["fiber_graph_nodes"].as_array();
        let first = items.and_then(|a| a.first());
        if first
            .and_then(|n| n["connected_node_ids"].as_array())
            .map(|a| !a.iter().any(|x| x == &serde_json::json!("node-seed-2")))
            .unwrap_or(true)
        {
            failures.borrow_mut().push(format!(
                "fiber connected_node_ids missing node-seed-2: {body}"
            ));
        }
        if first
            .and_then(|n| n["udt_cfg_infos"].as_array())
            .map(|a| a.is_empty())
            .unwrap_or(true)
        {
            failures
                .borrow_mut()
                .push(format!("fiber udt_cfg_infos empty: {body}"));
        }
    }
    {
        let (_s, body) = status_and_text(
            &app,
            v2("GET", "/api/v2/fiber/graph_nodes/addresses", None, None),
        )
        .await;
        if !body.contains("node-seed-2") {
            failures.borrow_mut().push(format!(
                "fiber addresses connections missing node-seed-2: {body}"
            ));
        }
    }
    {
        let (_s, body) = status_and_text(
            &app,
            v2(
                "GET",
                &format!("/api/v2/ckb_transactions/{TX_HASH}/rgb_digest"),
                None,
                None,
            ),
        )
        .await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap_or(serde_json::Value::Null);
        if v["data"]["txid"]
            .as_str()
            .map(|x| !x.starts_with("seedtxid"))
            .unwrap_or(true)
        {
            failures
                .borrow_mut()
                .push(format!("rgb_digest txid mismatch: {body}"));
        }
    }
    {
        let (_s, body) =
            status_and_text(&app, v1("GET", "/api/v1/blocks/download_csv", None)).await;
        if !body.starts_with("Blockno,Transactions,UnixTimestamp,Reward(CKB),Miner,date(UTC)") {
            failures
                .borrow_mut()
                .push(format!("blocks csv header mismatch: {body}"));
        }
    }
    {
        let (_s, body) = status_and_text(
            &app,
            v1(
                "GET",
                &format!("/api/v1/xudts/snapshot?id={XUDT_TYPE_HASH}&number=1"),
                None,
            ),
        )
        .await;
        if !body.starts_with("Token Symbol,Block Height") {
            failures
                .borrow_mut()
                .push(format!("snapshot csv header mismatch: {body}"));
        }
    }
    {
        let (_s, body) = status_and_text(
            &app,
            v1("GET", "/api/v1/contract_transactions/download_csv", None),
        )
        .await;
        if !body.starts_with("Txn hash,Address,Blockno") {
            failures
                .borrow_mut()
                .push(format!("contract csv header mismatch: {body}"));
        }
    }

    {
        let (_s, body) = status_and_text(
            &app,
            v2(
                "GET",
                "/api/v2/statistics/contract_resource_distributed",
                None,
                None,
            ),
        )
        .await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap_or(serde_json::Value::Null);
        let item = v.as_array().and_then(|a| {
            a.iter()
                .find(|x| x["name"] == serde_json::json!("Test Contract"))
        });
        match item {
            Some(it) => {
                if it["ckb_amount"] != serde_json::json!(70) {
                    failures.borrow_mut().push(format!(
                        "contract_resource_distributed ckb_amount != 70: {body}"
                    ));
                }
                if it["hash_type"] != serde_json::json!("type") {
                    failures.borrow_mut().push(format!(
                        "contract_resource_distributed hash_type mismatch: {body}"
                    ));
                }
            }
            None => failures.borrow_mut().push(format!(
                "contract_resource_distributed missing Test Contract: {body}"
            )),
        }
    }

    {
        let (_s, body) = status_and_text(
            &app,
            v2(
                "GET",
                &format!("/api/v2/nft/cota/issuers/{SEED_ADDR}"),
                None,
                None,
            ),
        )
        .await;
        if !body.contains("0x1234") {
            failures
                .borrow_mut()
                .push(format!("cota issuer show not aggregator verbatim: {body}"));
        }
    }
    {
        let (_s, body) = status_and_text(
            &app,
            v2(
                "GET",
                &format!("/api/v2/nft/cota/issuers/{SEED_ADDR}/minted?page=1&page_size=10"),
                None,
                None,
            ),
        )
        .await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap_or(serde_json::Value::Null);
        if v["data"][0]["token_index"] != serde_json::json!("0x01")
            || v["pagination"]["total"] != serde_json::json!(1)
        {
            failures
                .borrow_mut()
                .push(format!("cota minted shape mismatch: {body}"));
        }
    }
    {
        // CkbTransactionListSerializer emits only the 5 list fields (no RGB flags).
        let (_s, body) = status_and_text(
            &app,
            v1("GET", "/api/v1/transactions?page=1&page_size=10", None),
        )
        .await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap_or(serde_json::Value::Null);
        if v["data"][0]["attributes"].get("is_rgb_transaction").is_some() {
            failures.borrow_mut().push(format!(
                "v1 tx list should not include is_rgb_transaction: {body}"
            ));
        }
        // CkbTransactionsSerializer (block_transactions) includes is_rgb_transaction & is_btc_time_lock.
        let (_s, body) = status_and_text(
            &app,
            v1(
                "GET",
                &format!("/api/v1/block_transactions/{BLOCK_HASH}?page=1&page_size=10"),
                None,
            ),
        )
        .await;
        let v: serde_json::Value = serde_json::from_str(&body).unwrap_or(serde_json::Value::Null);
        let any_rgb = v["data"]
            .as_array()
            .map(|a| {
                a.iter()
                    .any(|x| x["attributes"]["is_rgb_transaction"] == serde_json::json!(true))
            })
            .unwrap_or(false);
        if !any_rgb {
            failures.borrow_mut().push(format!(
                "v1 block_transactions missing is_rgb_transaction=true item: {body}"
            ));
        }
        let any_btc = v["data"]
            .as_array()
            .map(|a| {
                a.iter()
                    .any(|x| x["attributes"]["is_btc_time_lock"] == serde_json::json!(true))
            })
            .unwrap_or(false);
        if !any_btc {
            failures.borrow_mut().push(format!(
                "v1 block_transactions missing is_btc_time_lock=true item: {body}"
            ));
        }
    }

    let _ = sqlx::query("DELETE FROM addresses WHERE id = 999001")
        .execute(&pool_cleanup)
        .await;
    let failures = failures.borrow();
    assert!(
        failures.is_empty(),
        "{} route failures:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

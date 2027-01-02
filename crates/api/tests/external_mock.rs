//! Wiremock-backed external service tests (no DB): DAS, Bitcoin RPC, CoTA RPC,
//! Fiber RPC, SSRI RPC, CKB RPC (nets), and SMTP capturing mailer.
use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use ckb_explorer_api::{build_router, state::AppState};
use ckb_explorer_core::external::{HttpExternal, Mailer};
use serde_json::json;
use std::sync::{Arc, Mutex};
use tower::ServiceExt;
use wiremock::matchers::{method, path};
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
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"jsonrpc":"2.0","id":1,"result":result})),
        )
        .mount(&server)
        .await;
    server
}

#[tokio::test]
async fn external_clients_via_mock_servers() {
    // DAS reverse/record over HTTP POST (legacy DasIndexerService)
    let das_server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/reverse/record"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"err_no":0,"data":{"account":"seed.test"}})),
        )
        .mount(&das_server)
        .await;
    // Crafted DAS address: CKB2021 full-format payload [0x00][code_hash 32][hash_type 1][args],
    // args = [0x05] ++ manager(20) ++ owner(20); manager = last 20 bytes
    let das_addr = {
        let mut payload: Vec<u8> = vec![0x00];
        payload.extend_from_slice(&[0x11u8; 32]);
        payload.push(0x01);
        payload.push(0x05);
        payload.extend_from_slice(&[0x22u8; 20]);
        payload.extend_from_slice(&[0x33u8; 20]);
        ckb_explorer_core::external::bech32_encode("ckb", &payload).expect("das address")
    };
    let btc_server = rpc_server(json!({"txid":"abc123","vin":[]})).await;
    let cota_server = rpc_server(json!(true)).await;
    let fiber_server = rpc_server(json!({})).await;
    let ssri_server = rpc_server(json!("0x54657374546f6b656e")).await;
    let ckb_server =
        rpc_server(json!({"version":"0.110.0","node_id":"QmMock","addresses":[],"active":true}))
            .await;

    let mailer = Arc::new(CapturingMailer::default());
    let mut state = AppState::for_tests(None);
    state.das = Arc::new(HttpExternal::with_url(das_server.uri()));
    state.btc = Arc::new(HttpExternal::with_url(btc_server.uri()));
    state.cota = Arc::new(HttpExternal::with_url(cota_server.uri()));
    state.fiber = Arc::new(HttpExternal::with_url(fiber_server.uri()));
    state.ssri = Arc::new(HttpExternal::with_url(ssri_server.uri()));
    state.ckb_rpc = Arc::new(HttpExternal::with_url(ckb_server.uri()));
    state.mailer = mailer.clone();
    let state = state.clone();
    let app = build_router(state.clone());

    async fn j(resp: axum::response::Response) -> serde_json::Value {
        let b = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        serde_json::from_slice(&b).unwrap_or(serde_json::Value::Null)
    }

    // DAS query
    let req = Request::builder()
        .method("POST")
        .uri("/api/v2/das_accounts")
        .header("content-type", "application/json")
        .body(Body::from(format!(r#"{{"addresses":["{das_addr}"]}}"#)))
        .unwrap();
    let r = app.clone().oneshot(req).await.unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    let key = v.as_object().unwrap().keys().next().cloned().unwrap();
    assert_eq!(v[&key], "seed.test");

    // Bitcoin raw tx query via RPC mock (also verifies `"error": null` JSON-RPC 1.0/2.0 envelope)
    let btc_null_err = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"result":{"txid":"abc123","vin":[]},"error":null,"id":1})),
        )
        .mount(&btc_null_err)
        .await;
    let mut state_btc = state.clone();
    state_btc.btc = Arc::new(HttpExternal::with_url(btc_null_err.uri()));
    let app_btc = build_router(state_btc);
    let req = Request::builder()
        .method("POST")
        .uri("/api/v2/bitcoin_transactions")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"txids":["abc123","abc123"]}"#))
        .unwrap();
    let r = app_btc.clone().oneshot(req).await.unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    assert_eq!(v.as_object().unwrap().len(), 1);
    assert_eq!(v["abc123"]["result"]["txid"], "abc123");
    assert_eq!(v["abc123"]["error"], serde_json::Value::Null);
    assert_eq!(v["abc123"]["id"], 1);

    // #29: missing or non-array txids -> 404 {}
    for bad in [r#"{}"#, r#"{"txids":"not-an-array"}"#, r#"{"txids":null}"#] {
        let req = Request::builder()
            .method("POST")
            .uri("/api/v2/bitcoin_transactions")
            .header("content-type", "application/json")
            .body(Body::from(bad))
            .unwrap();
        let r = app_btc.clone().oneshot(req).await.unwrap();
        assert_eq!(r.status(), StatusCode::NOT_FOUND, "body={bad}");
        assert_eq!(j(r).await, json!({}));
    }

    // #29: all-error batch -> 200 {} (and testnet Signet-first fallback to btc)
    let err_rpc = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/"))
        .respond_with(
            ResponseTemplate::new(500).set_body_json(
                json!({"result":null,"error":{"code":-5,"message":"No such mempool or blockchain transaction"},"id":1}),
            ),
        )
        .mount(&err_rpc)
        .await;
    let mut state_err = state.clone();
    state_err.btc = Arc::new(HttpExternal::with_url(err_rpc.uri()));
    let app_err = build_router(state_err);
    let req = Request::builder()
        .method("POST")
        .uri("/api/v2/bitcoin_transactions")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"txids":["unknown-txid","not-a-txid"]}"#))
        .unwrap();
    let r = app_err.oneshot(req).await.unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(j(r).await, json!({}));

    // NEW-REGR-02: Full Bitcoin RPC transport outage (e.g. HTTP 502 HTML) must return 404 {}
    let down_rpc = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(502).set_body_string("Bad Gateway"))
        .mount(&down_rpc)
        .await;
    let mut state_down = state.clone();
    state_down.btc = Arc::new(HttpExternal::with_url(down_rpc.uri()));
    let app_down = build_router(state_down);
    let req = Request::builder()
        .method("POST")
        .uri("/api/v2/bitcoin_transactions")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"txids":["unreachable-txid"]}"#))
        .unwrap();
    let r = app_down.oneshot(req).await.unwrap();
    assert_eq!(r.status(), StatusCode::NOT_FOUND);
    assert_eq!(j(r).await, json!({}));

    let mut state_testnet = state.clone();
    state_testnet.cfg.net_mode = "testnet".into();
    state_testnet.btc_signet = Some(Arc::new(HttpExternal::with_url(err_rpc.uri())));
    state_testnet.btc = Arc::new(HttpExternal::with_url(btc_null_err.uri()));
    let app_testnet = build_router(state_testnet);
    let req = Request::builder()
        .method("POST")
        .uri("/api/v2/bitcoin_transactions")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"txids":["abc123"]}"#))
        .unwrap();
    let r = app_testnet.oneshot(req).await.unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(j(r).await["abc123"]["result"]["txid"], "abc123");

    // CoTA is_claimed via JSON-RPC mock
    let req = Request::builder()
        .method("GET")
        .uri("/api/v2/nft/cota/nft_classes/1/tokens/2/claimed?lock_script=0x00")
        .body(Body::empty())
        .unwrap();
    let r = app.clone().oneshot(req).await.unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    assert_eq!(j(r).await, serde_json::json!(true));

    // Legacy Fiber peer create endpoint is removed (returns 404)
    let req = Request::builder()
        .method("POST")
        .uri("/api/v2/fiber/peers")
        .header("content-type", "application/json")
        .body(Body::from(format!(
            r#"{{"peer_id":"p1","rpc_listening_addr":"{}"}}"#,
            fiber_server.uri()
        )))
        .unwrap();
    let r = app.clone().oneshot(req).await.unwrap();
    assert_eq!(r.status(), StatusCode::NOT_FOUND);

    // SSRI client direct (mock returns hex "TestToken" for every field call)
    let fields = state
        .ssri
        .fetch_udt_fields(
            "0xabc",
            1,
            json!({"args":"0x00","code_hash":"0x11","hash_type":"type"}),
        )
        .await
        .unwrap();
    assert_eq!(fields["name"], "TestToken");
    assert_eq!(fields["symbol"], "TestToken");

    // CKB local_node_info via nets endpoint (V1 headers required)
    let req = Request::builder()
        .method("GET")
        .uri("/api/v1/nets/version")
        .header("content-type", "application/vnd.api+json")
        .header("accept", "application/vnd.api+json")
        .body(Body::empty())
        .unwrap();
    let r = app.clone().oneshot(req).await.unwrap();
    assert_eq!(r.status(), StatusCode::OK);
    let v = j(r).await;
    assert_eq!(v["data"]["attributes"]["version"], "0.110.0");

    // SMTP capturing mailer receives verification mail
    state
        .mailer
        .send_verification("owner@example.com", "tok123", "en")
        .await
        .unwrap();
    let sent = mailer.sent.lock().unwrap().clone();
    assert_eq!(
        sent,
        vec![(
            "owner@example.com".to_string(),
            "tok123".to_string(),
            "en".to_string()
        )]
    );

    // #53-8: POST /api/v2/das_accounts must NOT negative-cache transient DAS upstream failures
    let das_flaky = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/reverse/record"))
        .respond_with(ResponseTemplate::new(500).set_body_string("upstream error"))
        .up_to_n_times(1)
        .mount(&das_flaky)
        .await;
    Mock::given(method("POST"))
        .and(path("/reverse/record"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"err_no": 0, "data": {"account": "recovered.bit"}})),
        )
        .mount(&das_flaky)
        .await;
    let mut flaky_state = AppState::for_tests(None);
    flaky_state.das = Arc::new(HttpExternal::with_url(das_flaky.uri()));
    let flaky_app = build_router(flaky_state);
    let flaky_addr = {
        let mut payload: Vec<u8> = vec![0x00, 0x02];
        payload.extend_from_slice(&[0x44u8; 32]);
        payload.push(0x05);
        payload.extend_from_slice(&[0x55u8; 20]);
        payload.extend_from_slice(&[0x66u8; 20]);
        ckb_explorer_core::external::bech32_encode("ckb", &payload).unwrap()
    };
    let r1 = flaky_app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v2/das_accounts")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"addresses": [flaky_addr.clone()]}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    assert_eq!(j(r1).await[&flaky_addr], serde_json::Value::Null);
    let r2 = flaky_app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v2/das_accounts")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"addresses": [flaky_addr.clone()]}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    assert_eq!(j(r2).await[&flaky_addr], "recovered.bit");
}

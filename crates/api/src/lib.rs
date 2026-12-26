pub mod csv_export;
pub mod dbq;
pub mod http;
pub mod shaping;
pub mod state;
pub mod v1;
pub mod v2;

use axum::{
    body::Body,
    http::{header, HeaderMap, HeaderValue, Method, Request, StatusCode, Uri},
    middleware::{self, Next},
    response::Response,
    routing::get,
    Router,
};
use regex::Regex;
use sha2::{Digest as _, Sha256};
use state::AppState;
use std::sync::Arc;
use std::time::Instant;
use tower_http::cors::{AllowOrigin, Any, CorsLayer};
use tracing_subscriber::EnvFilter;

async fn v1_header_check(req: Request<Body>, next: Next) -> Response {
    let headers: &HeaderMap = req.headers();
    let ct_ok = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        == Some("application/vnd.api+json");
    if !ct_ok {
        return http::err(ckb_explorer_core::error::ApiError::invalid_content_type());
    }
    let acc_ok = headers.get(header::ACCEPT).and_then(|v| v.to_str().ok())
        == Some("application/vnd.api+json");
    if !acc_ok {
        return http::err(ckb_explorer_core::error::ApiError::invalid_accept());
    }
    next.run(req).await
}

/// Apply Rails-compatible default `Cache-Control` headers when a handler did not
/// explicitly set one (`max-age=0, private, must-revalidate` for 2xx/304; `no-cache` for 4xx/5xx).
async fn default_cache_control(req: Request<Body>, next: Next) -> Response {
    let mut resp = next.run(req).await;
    if !resp.headers().contains_key(header::CACHE_CONTROL) {
        let status = resp.status();
        if (status.is_success() && status != StatusCode::NO_CONTENT)
            || status == StatusCode::NOT_MODIFIED
        {
            resp.headers_mut().insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static("max-age=0, private, must-revalidate"),
            );
        } else if status.is_client_error() || status.is_server_error() {
            resp.headers_mut()
                .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        }
    }
    resp
}

fn weak_etag_matches(if_none_match: &str, etag: &str) -> bool {
    fn normalize(s: &str) -> &str {
        let t = s.trim();
        t.strip_prefix("W/")
            .or_else(|| t.strip_prefix("w/"))
            .unwrap_or(t)
    }
    let target = normalize(etag);
    if_none_match.split(',').any(|cand| {
        let c = cand.trim();
        c == "*" || normalize(c) == target
    })
}

/// Rack::ETag (Rack 2.2.20) + Rack::ConditionalGet equivalent:
/// - Computes `W/"<sha256(body)[0..32]>"` on GET/HEAD 200 responses that do not already carry an ETag
///   (matching Rails' `Rack::ETag` byte-for-byte).
/// - Returns `304 Not Modified` (empty body) when `If-None-Match` matches the response ETag.
async fn etag_and_conditional_get(req: Request<Body>, next: Next) -> Response {
    let is_get_or_head = matches!(*req.method(), Method::GET | Method::HEAD);
    let if_none_match = if is_get_or_head {
        req.headers()
            .get(header::IF_NONE_MATCH)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string())
    } else {
        None
    };

    let resp = next.run(req).await;
    if !is_get_or_head || resp.status() != StatusCode::OK {
        return resp;
    }

    const MAX_ETAG_BYTES: usize = 16 * 1024 * 1024;
    let (mut parts, body) = resp.into_parts();
    // Skip ETag buffering for responses larger than 16 MiB so large downloads/snapshots
    // are never truncated to an empty 200 OK body.
    let declared_len = parts
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<usize>().ok());
    if declared_len.is_some_and(|n| n > MAX_ETAG_BYTES)
        || axum::body::HttpBody::size_hint(&body).lower() > MAX_ETAG_BYTES as u64
    {
        return Response::from_parts(parts, body);
    }
    let Ok(bytes) = axum::body::to_bytes(body, usize::MAX).await else {
        return Response::from_parts(parts, Body::empty());
    };
    if bytes.len() > MAX_ETAG_BYTES {
        return Response::from_parts(parts, Body::from(bytes));
    }

    let etag_val = if let Some(existing) = parts
        .headers
        .get(header::ETAG)
        .and_then(|v| v.to_str().ok())
    {
        existing.to_string()
    } else if !bytes.is_empty() {
        let digest = hex::encode(Sha256::digest(&bytes));
        let tag = format!("W/\"{}\"", &digest[..32]);
        if let Ok(hv) = HeaderValue::from_str(&tag) {
            parts.headers.insert(header::ETAG, hv);
        }
        tag
    } else {
        String::new()
    };

    if !etag_val.is_empty() {
        if let Some(inm) = if_none_match.as_deref() {
            if weak_etag_matches(inm, &etag_val) {
                parts.status = StatusCode::NOT_MODIFIED;
                parts.headers.remove(header::CONTENT_LENGTH);
                parts.headers.remove(header::CONTENT_TYPE);
                return Response::from_parts(parts, Body::empty());
            }
        }
    }

    Response::from_parts(parts, Body::from(bytes))
}

/// Normalize request paths before Axum route matching, matching Rack/Rails routing:
/// - Collapse duplicate slashes (`/api/v1//nets/version` -> `/api/v1/nets/version`).
/// - Strip trailing slashes on non-root paths (`/api/v1/market_data/` -> `/api/v1/market_data`).
fn collapse_duplicate_slashes(mut req: Request<Body>) -> Request<Body> {
    let uri = req.uri();
    let path = uri.path();
    let needs_collapse = path.contains("//");
    let needs_trim = path.len() > 1 && path.ends_with('/');
    if needs_collapse || needs_trim {
        let mut normalized = String::with_capacity(path.len());
        let mut prev_slash = false;
        for ch in path.chars() {
            if ch == '/' {
                if !prev_slash {
                    normalized.push(ch);
                }
                prev_slash = true;
            } else {
                normalized.push(ch);
                prev_slash = false;
            }
        }
        while normalized.len() > 1 && normalized.ends_with('/') {
            normalized.pop();
        }
        let new_paq = match uri.query() {
            Some(q) => format!("{normalized}?{q}"),
            None => normalized,
        };
        if let Ok(new_uri) = new_paq.parse::<Uri>() {
            *req.uri_mut() = new_uri;
        }
    }
    req
}

/// Structured HTTP access log middleware recording method, path, status, and latency_ms.
async fn access_log(req: Request<Body>, next: Next) -> Response {
    let method = req.method().clone();
    let path = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| req.uri().path().to_string());
    let start = Instant::now();
    let resp = next.run(req).await;
    let status = resp.status().as_u16();
    let latency_ms = start.elapsed().as_millis() as u64;
    if status >= 500 {
        tracing::error!(
            target: "http_access",
            method = %method,
            path = %path,
            status,
            latency_ms,
            "http request"
        );
    } else {
        tracing::info!(
            target: "http_access",
            method = %method,
            path = %path,
            status,
            latency_ms,
            "http request"
        );
    }
    resp
}

async fn homepage() -> Response {
    http::json(serde_json::json!({"message": "Please read more API info at https://github.com/nervosnetwork/ckb-explorer/"}))
}
async fn routing_error() -> Response {
    http::json_status(
        StatusCode::NOT_FOUND,
        serde_json::json!({"message": "Not Found"}),
    )
}
fn static_text(body: &'static str, ct: &str) -> Response {
    let mut resp = Response::new(Body::new(body.to_string()));
    resp.headers_mut()
        .insert(header::CONTENT_TYPE, ct.parse().unwrap());
    resp
}

#[derive(Debug, Clone)]
struct CorsOrigins {
    exact: Vec<String>,
    regexes: Vec<Regex>,
}

impl CorsOrigins {
    fn new(net_mode: &str, partner_domains: Option<&str>) -> Self {
        let mut exact = vec![
            "https://explorer.nervos.org".to_string(),
            "https://pudge.explorer.nervos.org".to_string(),
            "http://localhost:3000".to_string(),
        ];
        let mut regexes = vec![Regex::new(
            r"\Ahttps://ckb-explorer-.*\.magickbase\.vercel\.app\z",
        )
        .expect("static vercel preview regex is valid")];

        if net_mode == "testnet" {
            // Vercel shortens long branch aliases to "rep-git-<hash>" to fit a 63-byte DNS label.
            regexes.push(
                Regex::new(concat!(
                    r"\Ahttps://ckb-explorer-frontend-in-nervosnetwork-",
                    r"(?:repo-[a-z0-9]{9}|repo-git-[a-z0-9-]{1,5}|rep-git-[0-9a-f]{6})",
                    r"-ckba-team\.vercel\.app\z",
                ))
                .expect("valid Explorer testnet preview origin"),
            );
        }

        if let Some(raw) = partner_domains {
            for entry in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                if entry.len() >= 2 && entry.starts_with('/') && entry.ends_with('/') {
                    let pattern = &entry[1..entry.len() - 1];
                    match Regex::new(pattern) {
                        Ok(re) => regexes.push(re),
                        Err(err) => {
                            tracing::warn!(
                                pattern = %entry,
                                error = %err,
                                "ignoring invalid regex in PARTNER_DOMAINS"
                            );
                        }
                    }
                } else {
                    exact.push(entry.to_string());
                }
            }
        }

        Self { exact, regexes }
    }

    fn is_allowed(&self, origin: &str) -> bool {
        self.exact.iter().any(|e| e == origin) || self.regexes.iter().any(|re| re.is_match(origin))
    }
}

fn build_cors_layer(net_mode: &str, partner_domains: Option<&str>) -> CorsLayer {
    let origins = Arc::new(CorsOrigins::new(net_mode, partner_domains));
    CorsLayer::new()
        .allow_origin(AllowOrigin::predicate(
            move |origin: &HeaderValue, _req_parts| {
                origin.to_str().map(|s| origins.is_allowed(s)).unwrap_or(false)
            },
        ))
        .allow_methods(Any)
        .allow_headers(Any)
}

pub fn build_router(state: AppState) -> Router {
    let partner_domains = std::env::var("PARTNER_DOMAINS").ok();
    build_router_with_partner_domains(state, partner_domains.as_deref())
}

fn build_router_with_partner_domains(state: AppState, partner_domains: Option<&str>) -> Router {
    let cors = build_cors_layer(&state.cfg.net_mode, partner_domains);
    let inner = Router::new()
        .route("/", get(homepage))
        .route("/api_doc.html", get(|| async { static_text("<meta http-equiv=\"refresh\" content=\"0; url=https://onnhbgvkmy.apifox.cn/\">\n", "text/html; charset=utf-8") }))
        .route("/robots.txt", get(|| async { static_text("# See http://www.robotstxt.org/robotstxt.html for documentation on how to use the robots.txt file\n", "text/plain; charset=utf-8") }))
        .route("/maintenance.json", get(|| async { static_text("{\"error\":\"Service Unavailable\",\"message\":{{ reason }}}", "application/json") }))
        .nest("/api/v1", v1::v1_router().layer(middleware::from_fn(v1_header_check)).merge(v1::v1_skip_router()))
        .nest("/api/v2", v2::v2_router())
        .fallback(routing_error)
        .layer(middleware::from_fn(etag_and_conditional_get))
        .layer(middleware::from_fn(default_cache_control))
        .layer(middleware::from_fn(access_log))
        .layer(cors)
        .with_state(state);

    // Normalize duplicate slashes before Axum route matching.
    let normalized = tower::ServiceBuilder::new()
        .map_request(collapse_duplicate_slashes)
        .service(inner);
    Router::new().fallback_service(normalized)
}

/// Redact credentials from a connection URL for safe startup logging.
fn redact_url(url: &str) -> String {
    let Some(scheme_end) = url.find("://") else {
        return url.to_string();
    };
    let rest = &url[scheme_end + 3..];
    if let Some(at) = rest.rfind('@') {
        format!("{}://***@{}", &url[..scheme_end], &rest[at + 1..])
    } else {
        url.to_string()
    }
}

/// Initialize structured tracing: defaults to JSON format with ANSI colors disabled
/// (ideal for OpenObserve / log collectors). Set `LOG_FORMAT=text` for plain text logs
/// and `LOG_ANSI=true` to re-enable ANSI colors in text mode.
fn init_tracing() {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,sqlx::query=warn"));
    let format = std::env::var("LOG_FORMAT").unwrap_or_else(|_| "json".to_string());
    let ansi = std::env::var("LOG_ANSI")
        .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false);

    if format.eq_ignore_ascii_case("text") {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_ansi(ansi)
            .try_init();
    } else {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_ansi(false)
            .json()
            .with_current_span(false)
            .try_init();
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(err) = tokio::signal::ctrl_c().await {
            tracing::error!(error = %err, "failed to install Ctrl+C handler");
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(err) => {
                tracing::error!(error = %err, "failed to install SIGTERM handler");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => tracing::info!("received SIGINT, starting graceful shutdown"),
        _ = terminate => tracing::info!("received SIGTERM, starting graceful shutdown"),
    }
}

pub async fn serve() -> anyhow::Result<()> {
    init_tracing();
    let cfg = ckb_explorer_core::Config::default();
    let port = cfg.port;
    let net_mode = cfg.net_mode.clone();
    let settings_files = cfg.loaded_settings_files.clone();
    let db_configured = cfg.database_url.is_some();
    let db_target = cfg
        .database_url
        .as_deref()
        .map(redact_url)
        .unwrap_or_else(|| "none".to_string());
    let redis_target = cfg
        .redis_url
        .as_deref()
        .map(redact_url)
        .unwrap_or_else(|| "none".to_string());
    let db_max_connections = cfg.db_max_connections;
    let db_statement_timeout_ms = cfg.db_statement_timeout_ms;

    tracing::info!(
        net_mode = %net_mode,
        settings_files = ?settings_files,
        settings_loaded = !settings_files.is_empty(),
        db_target = %db_target,
        db_max_connections,
        db_statement_timeout_ms,
        redis_target = %redis_target,
        "starting ckb-explorer-rust api"
    );
    if settings_files.is_empty() {
        tracing::warn!(
            net_mode = %net_mode,
            "no legacy settings YAML files were found; using built-in defaults"
        );
    }

    let state = match AppState::from_config(cfg).await {
        Ok(s) => s,
        Err(e) => {
            tracing::error!(
                error = %e,
                redis_target = %redis_target,
                "startup failed while initializing application state"
            );
            return Err(e);
        }
    };

    let db_status = if state.pool.is_some() {
        "connected"
    } else if db_configured {
        "failed"
    } else {
        "not_configured"
    };
    tracing::info!(
        db_status,
        redis_status = "connected",
        "dependencies initialized"
    );

    let app = build_router(state);
    let listen_addr = format!("0.0.0.0:{port}");
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await?;
    tracing::info!(
        net_mode = %net_mode,
        listen_addr = %listen_addr,
        db_status,
        redis_status = "connected",
        "ckb-explorer-rust api listening"
    );
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    tracing::info!("ckb-explorer-rust api shut down cleanly");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{build_router_with_partner_domains, state::AppState, CorsOrigins};
    use axum::{
        body::Body,
        http::{header, Request, StatusCode},
    };
    use tower::ServiceExt;

    #[test]
    fn cors_origins_match_rails_defaults_vercel_and_partner_domains() {
        let origins = CorsOrigins::new(
            "mainnet",
            Some("https://partner.example.com, /localhost:\\d*/, /[invalid-regex/"),
        );

        assert!(origins.is_allowed("https://explorer.nervos.org"));
        assert!(origins.is_allowed("https://pudge.explorer.nervos.org"));
        assert!(origins.is_allowed("http://localhost:3000"));
        assert!(origins.is_allowed("https://ckb-explorer-git-feat.magickbase.vercel.app"));
        assert!(origins.is_allowed("https://partner.example.com"));
        assert!(origins.is_allowed("http://localhost:4173"));

        assert!(!origins.is_allowed("https://evil.example.com"));
        assert!(!origins.is_allowed("https://ckb-explorer-git-featXmagickbase.vercel.app"));
    }

    const DEPLOYMENT: &str =
        "https://ckb-explorer-frontend-in-nervosnetwork-repo-l3ll70ee3-ckba-team.vercel.app";
    const BRANCH: &str =
        "https://ckb-explorer-frontend-in-nervosnetwork-rep-git-75e990-ckba-team.vercel.app";

    #[test]
    fn cors_limits_new_previews_to_the_testnet_explorer_project() {
        let mainnet = CorsOrigins::new("mainnet", None);
        let testnet = CorsOrigins::new("testnet", Some("https://partner.example.com"));
        for origin in [
            DEPLOYMENT,
            BRANCH,
            "https://ckb-explorer-frontend-in-nervosnetwork-repo-git-main-ckba-team.vercel.app",
        ] {
            assert!(testnet.is_allowed(origin));
            assert!(!mainnet.is_allowed(origin));
        }
        assert!(testnet.is_allowed("https://partner.example.com"));
        for origin in [
            DEPLOYMENT.replace("https://", "http://"),
            DEPLOYMENT.replace("ckba-team", "another-team"),
            BRANCH.replace("ckb-explorer-frontend", "other-project"),
            format!("{BRANCH}.example.org"),
            format!("{DEPLOYMENT}:8443"),
        ] {
            assert!(!testnet.is_allowed(&origin), "{origin}");
        }
    }

    #[tokio::test]
    async fn cors_allows_testnet_explorer_preflights_and_statistics_reads() {
        let mut state = AppState::for_tests(None);
        state.cfg.net_mode = "testnet".into();
        let app = build_router_with_partner_domains(state, None);

        for (origin, path) in [
            (DEPLOYMENT, "/api/v1/statistics"),
            (BRANCH, "/api/v1/statistics/blockchain_info"),
            (BRANCH, "/api/v1/statistics/tip_block_number"),
        ] {
            let preflight = Request::builder()
                .method("OPTIONS")
                .uri(path)
                .header(header::ORIGIN, origin)
                .header(header::ACCESS_CONTROL_REQUEST_METHOD, "GET")
                .header(header::ACCESS_CONTROL_REQUEST_HEADERS, "content-type")
                .body(Body::empty())
                .unwrap();
            let get = Request::builder()
                .uri(path)
                .header(header::ORIGIN, origin)
                .header(header::CONTENT_TYPE, "application/vnd.api+json")
                .header(header::ACCEPT, "application/vnd.api+json")
                .body(Body::empty())
                .unwrap();

            for request in [preflight, get] {
                let response = app.clone().oneshot(request).await.unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(
                    response
                        .headers()
                        .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                        .and_then(|value| value.to_str().ok()),
                    Some(origin),
                    "{path} from {origin}"
                );
            }
        }
    }

    #[tokio::test]
    async fn cors_middleware_echoes_allowed_origins_and_blocks_unknown() {
        let app = build_router_with_partner_domains(
            AppState::for_tests(None),
            Some("https://partner.example.com,/https:\\/\\/staging\\.example\\.org/"),
        );

        for allowed in [
            "https://explorer.nervos.org",
            "https://ckb-explorer-preview.magickbase.vercel.app",
            "https://partner.example.com",
            "https://staging.example.org",
        ] {
            let req = Request::builder()
                .uri("/")
                .header(header::ORIGIN, allowed)
                .body(Body::empty())
                .unwrap();
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            assert_eq!(
                resp.headers()
                    .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                    .and_then(|v| v.to_str().ok()),
                Some(allowed)
            );
        }

        let req = Request::builder()
            .uri("/")
            .header(header::ORIGIN, "https://untrusted.example.com")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(resp
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .is_none());
    }
}

use ckb_explorer_core::cache::{Cache, CacheStore, NoopCache};
use ckb_explorer_core::{config::Config, db, external::*};
use sqlx::postgres::PgPool;
use std::sync::Arc;

#[derive(Clone)]
pub struct AppState {
    pub cfg: Config,
    pub pool: Option<PgPool>,
    pub cache: Arc<dyn CacheStore>,
    pub cota: Arc<dyn CotaClient>,
    pub das: Arc<dyn DasClient>,
    pub btc: Arc<dyn RpcClient>,
    pub btc_signet: Option<Arc<dyn RpcClient>>,
    pub fiber: Arc<dyn RpcClient>,
    pub ssri: Arc<dyn SsriClient>,
    pub ckb_rpc: Arc<dyn RpcClient>,
    pub mailer: Arc<dyn Mailer>,
}

struct FakeExt;
#[async_trait::async_trait]
impl CotaClient for FakeExt {
    async fn call(&self, _m: &str, _p: serde_json::Value) -> Result<serde_json::Value, String> {
        Ok(serde_json::json!({}))
    }
}
#[async_trait::async_trait]
impl SsriClient for FakeExt {
    async fn fetch_udt_fields(
        &self,
        _t: &str,
        _i: i64,
        _s: serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        Ok(serde_json::json!({"name": "", "symbol": "", "decimal": 0, "icon": ""}))
    }
}
#[async_trait::async_trait]
impl DasClient for FakeExt {
    async fn query_account(&self, _a: &str) -> Result<serde_json::Value, String> {
        Ok(serde_json::json!({}))
    }
}
#[async_trait::async_trait]
impl RpcClient for FakeExt {
    async fn call(&self, _m: &str, _p: serde_json::Value) -> Result<serde_json::Value, String> {
        Ok(serde_json::json!({}))
    }
}

impl AppState {
    pub async fn from_config(cfg: Config) -> anyhow::Result<Self> {
        let pool = db::connect_with_options(
            &cfg.database_url,
            cfg.db_max_connections,
            cfg.db_statement_timeout_ms,
        )
        .await;
        let cache: Arc<dyn CacheStore> = Arc::new(Cache::connect(&cfg.redis_url).await?);
        let btc_signet: Option<Arc<dyn RpcClient>> = cfg
            .bitcoin_signet_node_url
            .as_deref()
            .map(str::trim)
            .filter(|u| !u.is_empty())
            .map(|u| {
                Arc::new(HttpExternal::with_basic_auth(
                    Some(u.to_string()),
                    cfg.bitcoin_signet_user.clone(),
                    cfg.bitcoin_signet_pass.clone(),
                )) as Arc<dyn RpcClient>
            });
        Ok(Self {
            cota: Arc::new(HttpExternal::new(cfg.cota_aggregator_url.clone())),
            das: Arc::new(HttpExternal::new(Some(cfg.das_indexer_url.clone()))),
            btc: Arc::new(HttpExternal::new(cfg.bitcoin_node_url.clone())),
            btc_signet,
            fiber: Arc::new(HttpExternal::new(cfg.fiber_node_url.clone())),
            ssri: Arc::new(HttpExternal::new(cfg.ssri_url.clone())),
            ckb_rpc: Arc::new(HttpExternal::new(Some(cfg.ckb_node_url.clone()))),
            mailer: Arc::new(SmtpMailer::from_env()),
            cfg,
            pool,
            cache,
        })
    }
    pub fn for_tests(pool: Option<PgPool>) -> Self {
        let fake: Arc<FakeExt> = Arc::new(FakeExt);
        Self {
            cfg: Config::default(),
            pool,
            cache: Arc::new(NoopCache),
            cota: fake.clone(),
            das: fake.clone(),
            btc: fake.clone(),
            btc_signet: None,
            fiber: fake.clone(),
            ssri: fake.clone(),
            ckb_rpc: fake.clone(),
            mailer: Arc::new(NullMailer),
        }
    }
    pub async fn cache_get(&self, key: &str) -> Option<String> {
        self.cache.get(key).await
    }
    pub async fn cache_put(&self, key: &str, value: &str, ttl_secs: u64) {
        self.cache.set(key, value, ttl_secs).await;
    }
    pub fn with_clients(
        mut self,
        cota: Arc<dyn CotaClient>,
        das: Arc<dyn DasClient>,
        btc: Arc<dyn RpcClient>,
        fiber: Arc<dyn RpcClient>,
        mailer: Arc<dyn Mailer>,
    ) -> Self {
        self.cota = cota;
        self.das = das;
        self.btc = btc;
        self.fiber = fiber;
        self.mailer = mailer;
        self
    }
}

use crate::watermarks::{decode_hex_bytea, get_watermark, set_watermark};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use bigdecimal::BigDecimal;
use ckb_explorer_core::Config;
use ckb_explorer_syncer::advisory_lock::{with_advisory_lock, CKB_SYNCER_LOCK_NAME};
use ckb_explorer_syncer::codecs::sanitize_bytes;
use serde_json::{json, Value};
use sqlx::{PgPool, Row};
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

const WATERMARK_SSRI_PROBE: &str = "ssri_contract_probe";

/// Process-local exponential backoff cooldown for contract IDs whose SSRI probe failed with 5xx/timeout,
/// so failing contracts can never monopolize the `LIMIT batch_limit` probe window and starve newer contracts.
static FAILED_PROBE_COOLDOWN: OnceLock<Mutex<HashMap<i64, (u32, Instant)>>> = OnceLock::new();

/// Process-local cooldown for `type_scripts.script_hash` values whose `fetch_udt_fields` RPC
/// returned an error:
/// - Transient transport/HTTP errors back off exponentially (`60s -> 120s -> ... -> 3600s`).
/// - Deterministic VM execution errors (e.g. `code: 1004 Failed to run program`) back off for 24h
///   (still allowing re-check in case a `hash_type = "type"` contract is upgraded on-chain).
static FAILED_UDT_BACKFILL_COOLDOWN: OnceLock<Mutex<HashMap<String, (u32, Instant)>>> =
    OnceLock::new();

const SSRI_DETERMINISTIC_VM_BACKOFF_SECS: u64 = 86_400;
const COOLDOWN_MAP_MAX_ENTRIES: usize = 10_000;

fn cooldown_map() -> &'static Mutex<HashMap<i64, (u32, Instant)>> {
    FAILED_PROBE_COOLDOWN.get_or_init(|| Mutex::new(HashMap::new()))
}

fn udt_backfill_cooldown_map() -> &'static Mutex<HashMap<String, (u32, Instant)>> {
    FAILED_UDT_BACKFILL_COOLDOWN.get_or_init(|| Mutex::new(HashMap::new()))
}

fn is_deterministic_vm_error(err_msg: &str) -> bool {
    err_msg.contains("SSRI batch RPC error")
        || err_msg.contains("Failed to run program")
        || err_msg.contains("\"code\":1004")
}

fn is_udt_backfill_cooled_down(script_hash: &str) -> bool {
    let now = Instant::now();
    let map = udt_backfill_cooldown_map()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    // Do NOT delete expired entries here: preserving `attempts` lets exponential backoff advance
    // across retries instead of resetting back to attempt 1 on every expiry.
    map.get(script_hash).is_some_and(|(_, until)| *until > now)
}

fn record_udt_backfill_failure(script_hash: &str, deterministic_vm_err: bool) -> (u32, u64) {
    let now = Instant::now();
    let mut map = udt_backfill_cooldown_map()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if map.len() >= COOLDOWN_MAP_MAX_ENTRIES && !map.contains_key(script_hash) {
        map.retain(|_, (_, until)| *until > now);
    }
    let attempts = map.get(script_hash).map(|(n, _)| n.saturating_add(1)).unwrap_or(1);
    let backoff_secs = if deterministic_vm_err {
        SSRI_DETERMINISTIC_VM_BACKOFF_SECS
    } else {
        (60u64 << attempts.saturating_sub(1).min(6)).min(3600)
    };
    map.insert(
        script_hash.to_string(),
        (attempts, now + Duration::from_secs(backoff_secs)),
    );
    (attempts, backoff_secs)
}

fn clear_udt_backfill_failure(script_hash: &str) {
    let mut map = udt_backfill_cooldown_map()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    map.remove(script_hash);
}

fn active_cooldown_ids() -> Vec<i64> {
    let now = Instant::now();
    let map = cooldown_map().lock().unwrap_or_else(|e| e.into_inner());
    // Keep expired entries so `attempts` persists across retries (cleared on success).
    map.iter()
        .filter(|(_, (_, until))| *until > now)
        .map(|(&id, _)| id)
        .collect()
}

fn record_probe_failure(contract_id: i64) -> (u32, u64) {
    let now = Instant::now();
    let mut map = cooldown_map().lock().unwrap_or_else(|e| e.into_inner());
    if map.len() >= COOLDOWN_MAP_MAX_ENTRIES && !map.contains_key(&contract_id) {
        map.retain(|_, (_, until)| *until > now);
    }
    let attempts = map.get(&contract_id).map(|(n, _)| n.saturating_add(1)).unwrap_or(1);
    let backoff_secs = (60u64 << attempts.saturating_sub(1).min(6)).min(3600);
    map.insert(
        contract_id,
        (attempts, now + Duration::from_secs(backoff_secs)),
    );
    (attempts, backoff_secs)
}

fn clear_probe_failure(contract_id: i64) {
    let mut map = cooldown_map().lock().unwrap_or_else(|e| e.into_inner());
    map.remove(&contract_id);
}

const GET_METHODS_HEX: &str = "0x58f02409de9de7b1";
const UDT_NAME_HEX: &str = "0xc78a67cec2fcc54f";
const UDT_SYMBOL_HEX: &str = "0x35fa711c8c918aad";
const UDT_DECIMAL_HEX: &str = "0x2f87f08056af234d";
const UDT_ICON_HEX: &str = "0xa306f89e40893737";
const NAME_METHOD_NO_PREFIX: &str = "c78a67cec2fcc54f";
const SYMBOL_METHOD_NO_PREFIX: &str = "35fa711c8c918aad";
const DECIMAL_METHOD_NO_PREFIX: &str = "2f87f08056af234d";
const ICON_METHOD_NO_PREFIX: &str = "a306f89e40893737";

#[derive(Debug, Clone, Default)]
pub struct SsriUdtInfo {
    pub name: String,
    pub symbol: String,
    pub decimal: i32,
    pub icon: String,
}

/// Mockable SSRI Indexer JSON-RPC client.
#[async_trait]
pub trait SsriProbeClient: Send + Sync {
    async fn fetch_methods(&self, tx_hash: &str, cell_index: i32) -> Result<Vec<String>>;
    async fn fetch_udt_fields(
        &self,
        tx_hash: &str,
        cell_index: i32,
        code_hash: &str,
        hash_type: &str,
        args: &str,
        declared_methods: &[String],
    ) -> Result<SsriUdtInfo>;
}

pub struct HttpSsriProbeClient {
    url: String,
    client: reqwest::Client,
}

impl HttpSsriProbeClient {
    pub fn from_config(cfg: &Config) -> Option<Self> {
        let url = cfg.ssri_url.as_ref()?.trim();
        if url.is_empty() {
            return None;
        }
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Some(Self {
            url: url.to_string(),
            client,
        })
    }
}

#[async_trait]
impl SsriProbeClient for HttpSsriProbeClient {
    async fn fetch_methods(&self, tx_hash: &str, cell_index: i32) -> Result<Vec<String>> {
        let body = json!({
            "id": 1,
            "jsonrpc": "2.0",
            "method": "run_script_level_code",
            "params": [
                tx_hash,
                cell_index,
                [GET_METHODS_HEX, "0x0000000000000000", "0x0000000000000000"]
            ]
        });
        let resp = self
            .client
            .post(&self.url)
            .json(&body)
            .send()
            .await
            .context("SSRI run_script_level_code HTTP request failed")?;
        if !resp.status().is_success() {
            return Err(anyhow!(
                "SSRI run_script_level_code returned HTTP {}",
                resp.status()
            ));
        }
        let val: Value = resp
            .json()
            .await
            .context("SSRI run_script_level_code invalid JSON response")?;
        // A JSON-RPC `error` object means the contract does not implement SSRI GET_METHODS (not a transport outage).
        if val.get("error").is_some_and(|e| !e.is_null()) {
            return Ok(Vec::new());
        }
        let Some(content) = val
            .pointer("/result/content")
            .and_then(|v| v.as_str())
        else {
            return Ok(Vec::new());
        };
        Ok(parse_ssri_methods_content(content))
    }

    async fn fetch_udt_fields(
        &self,
        tx_hash: &str,
        cell_index: i32,
        code_hash: &str,
        hash_type: &str,
        args: &str,
        declared_methods: &[String],
    ) -> Result<SsriUdtInfo> {
        let script = json!({
            "code_hash": code_hash,
            "hash_type": hash_type,
            "args": args,
        });
        let has_declared = |method_no_prefix: &str| -> bool {
            declared_methods.is_empty()
                || declared_methods.iter().any(|m| {
                    m.trim_start_matches("0x")
                        .eq_ignore_ascii_case(method_no_prefix)
                })
        };

        let mut batch: Vec<Value> = Vec::with_capacity(4);
        let mut expected_mask = 0u8;
        if has_declared(NAME_METHOD_NO_PREFIX) {
            batch.push(json!({"id": 1, "jsonrpc": "2.0", "method": "run_script_level_script", "params": [tx_hash, cell_index, [UDT_NAME_HEX], script]}));
            expected_mask |= 1;
        }
        if has_declared(SYMBOL_METHOD_NO_PREFIX) {
            batch.push(json!({"id": 2, "jsonrpc": "2.0", "method": "run_script_level_script", "params": [tx_hash, cell_index, [UDT_SYMBOL_HEX], script]}));
            expected_mask |= 2;
        }
        // UDT.decimals is always required for `is_udt = true` contracts.
        batch.push(json!({"id": 3, "jsonrpc": "2.0", "method": "run_script_level_script", "params": [tx_hash, cell_index, [UDT_DECIMAL_HEX], script]}));
        expected_mask |= 4;
        if has_declared(ICON_METHOD_NO_PREFIX) {
            batch.push(json!({"id": 4, "jsonrpc": "2.0", "method": "run_script_level_script", "params": [tx_hash, cell_index, [UDT_ICON_HEX], script]}));
            expected_mask |= 8;
        }

        let resp = self
            .client
            .post(&self.url)
            .json(&batch)
            .send()
            .await
            .context("SSRI batch run_script_level_script failed")?;
        if !resp.status().is_success() {
            return Err(anyhow!(
                "SSRI batch run_script_level_script returned HTTP {}",
                resp.status()
            ));
        }
        let arr: Vec<Value> = resp
            .json()
            .await
            .context("SSRI batch run_script_level_script invalid JSON array")?;
        let mut info = SsriUdtInfo::default();
        let mut seen_mask = 0u8;
        for item in arr {
            let id = item.get("id").and_then(|v| v.as_i64()).unwrap_or(0);
            if let Some(err) = item.get("error").filter(|v| !v.is_null()) {
                return Err(anyhow!("SSRI batch RPC error (id {id}): {err}"));
            }
            let Some(content) = item.pointer("/result/content").and_then(|v| v.as_str()) else {
                return Err(anyhow!("SSRI batch RPC missing result.content (id {id})"));
            };
            let raw_hex = content.strip_prefix("0x").unwrap_or(content);
            match id {
                1 => {
                    let b = hex::decode(raw_hex)
                        .with_context(|| format!("invalid SSRI name hex: {content}"))?;
                    info.name = sanitize_bytes(&b);
                    seen_mask |= 1;
                }
                2 => {
                    let b = hex::decode(raw_hex)
                        .with_context(|| format!("invalid SSRI symbol hex: {content}"))?;
                    info.symbol = sanitize_bytes(&b);
                    seen_mask |= 2;
                }
                3 => {
                    info.decimal = i32::from_str_radix(raw_hex, 16).unwrap_or(0);
                    seen_mask |= 4;
                }
                4 => {
                    let b = hex::decode(raw_hex)
                        .with_context(|| format!("invalid SSRI icon hex: {content}"))?;
                    info.icon = sanitize_bytes(&b);
                    seen_mask |= 8;
                }
                _ => {}
            }
        }
        if seen_mask != expected_mask {
            return Err(anyhow!(
                "SSRI batch run_script_level_script incomplete response (seen={seen_mask:#b}, expected={expected_mask:#b})"
            ));
        }
        Ok(info)
    }
}

/// Parse SSRI `GET_METHODS` hex content: first 4 bytes LE `u32` count, followed by `count * 8`-byte method hashes.
pub fn parse_ssri_methods_content(content: &str) -> Vec<String> {
    let raw = content.strip_prefix("0x").unwrap_or(content);
    if raw.len() < 8 {
        return Vec::new();
    }
    let Ok(len_bytes) = hex::decode(&raw[0..8]) else {
        return Vec::new();
    };
    let count = u32::from_le_bytes(len_bytes.try_into().unwrap_or([0; 4])) as usize;
    let mut out = Vec::with_capacity(count.min(64));
    for i in 0..count {
        let start = 8 + i * 16;
        if start + 16 > raw.len() {
            break;
        }
        out.push(raw[start..start + 16].to_lowercase());
    }
    out
}

/// Poll up to `batch_limit` contracts past the forward watermark not yet recorded in `ssri_contracts`,
/// probe SSRI RPC, insert `ssri_contracts`, and retroactively backfill UDT/cells if `is_udt`.
///
/// On first run (e.g. Mainnet cutover from Ruby), initializes the forward watermark from
/// `COALESCE((SELECT MAX(contract_id) FROM ssri_contracts), 0)` so thousands of legacy pre-SSRI
/// contracts never head-of-line starve newly deployed SSRI contracts, while still starting at 0
/// on fresh/test databases.
pub async fn run_ssri_probe_step<C: SsriProbeClient>(
    pool: &PgPool,
    client: &C,
    batch_limit: i64,
) -> Result<usize> {
    let min_contract_id = match get_watermark(pool, WATERMARK_SSRI_PROBE).await? {
        Some(n) => n,
        None => {
            let init: i64 = sqlx::query_scalar(
                "SELECT COALESCE((SELECT MAX(contract_id) FROM ssri_contracts), 0)",
            )
            .fetch_one(pool)
            .await?;
            set_watermark(pool, WATERMARK_SSRI_PROBE, init).await?;
            init
        }
    };

    let skip_ids = active_cooldown_ids();
    let rows = sqlx::query(
        "SELECT c.id AS contract_id, c.type_hash, c.data_hash, c.hash_type, \
                co.tx_hash, co.cell_index \
         FROM contracts c \
         LEFT JOIN ssri_contracts sc ON sc.contract_id = c.id \
         JOIN cell_outputs co ON co.id = c.deployed_cell_output_id AND co.status IN (0, 1) \
         WHERE c.id > $2 \
           AND sc.id IS NULL \
           AND (c.type_hash IS NOT NULL OR c.data_hash IS NOT NULL) \
           AND NOT (c.id = ANY($3)) \
         ORDER BY c.id ASC \
         LIMIT $1",
    )
    .bind(batch_limit)
    .bind(min_contract_id)
    .bind(&skip_ids)
    .fetch_all(pool)
    .await?;

    let mut probed = 0usize;
    let mut probe_failures = 0usize;
    let mut last_probe_err: Option<anyhow::Error> = None;
    let mut contiguous_watermark = min_contract_id;
    let mut had_gap_in_batch = !skip_ids.is_empty();

    for r in &rows {
        let contract_id: i64 = r.try_get("contract_id")?;
        let type_hash: Option<Vec<u8>> = r.try_get("type_hash")?;
        let data_hash: Option<Vec<u8>> = r.try_get("data_hash")?;
        let hash_type_col: Option<String> = r.try_get("hash_type")?;
        let tx_hash_raw: Vec<u8> = r.try_get("tx_hash")?;
        let cell_index: i32 = r.try_get("cell_index")?;
        let tx_hash_hex = format!("0x{}", hex::encode(&tx_hash_raw));

        // Contract#code_hash_hash_type: type_hash -> (type_hash, "type"), else (data_hash, hash_type)
        let (code_hash_hex, hash_type) = if let Some(th) = type_hash {
            (decode_hex_bytea(&th), "type".to_string())
        } else if let Some(dh) = data_hash {
            (
                decode_hex_bytea(&dh),
                hash_type_col.unwrap_or_else(|| "data".to_string()),
            )
        } else {
            continue;
        };

        // Do not insert `is_udt = false` on transport/5xx errors, AND put failing contracts into
        // exponential cooldown so bad ELFs never head-of-line starve newer contracts or backfill.
        let methods = match client.fetch_methods(&tx_hash_hex, cell_index).await {
            Ok(m) => {
                clear_probe_failure(contract_id);
                m
            }
            Err(err) => {
                let (attempts, backoff_secs) = record_probe_failure(contract_id);
                tracing::warn!(
                    contract_id,
                    tx_hash = %tx_hash_hex,
                    cell_index,
                    attempts,
                    backoff_secs,
                    error = %err,
                    "SSRI fetch_methods failed for contract; putting in cooldown and continuing"
                );
                probe_failures += 1;
                had_gap_in_batch = true;
                last_probe_err = Some(err);
                continue;
            }
        };
        let is_udt = methods.iter().any(|m| m == DECIMAL_METHOD_NO_PREFIX);

        // Rails SsriContract stores code_hash as ASCII "0x..." bytes.
        sqlx::query(
            "INSERT INTO ssri_contracts \
                (contract_id, methods, is_udt, code_hash, hash_type, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, NOW(), NOW()) \
             ON CONFLICT (contract_id) DO NOTHING",
        )
        .bind(contract_id)
        .bind(&methods)
        .bind(is_udt)
        .bind(code_hash_hex.as_bytes())
        .bind(&hash_type)
        .execute(pool)
        .await?;

        probed += 1;
        if !had_gap_in_batch {
            contiguous_watermark = contract_id;
        }
    }

    if contiguous_watermark > min_contract_id {
        set_watermark(pool, WATERMARK_SSRI_PROBE, contiguous_watermark).await?;
    }

    // Backfill ALL `is_udt = true` SSRI contracts (both newly probed and previously probed)
    // for any `type_scripts` not yet recorded in `udts`. Deduplicate by `(code_hash, hash_type)`
    // (preferring newest `sc.id DESC`) so multiple deployments of the same code_hash don't double-probe.
    let known_udt_contracts = sqlx::query(
        "SELECT sc.code_hash, sc.hash_type, COALESCE(sc.methods, '{}') AS methods, \
                co.tx_hash, co.cell_index \
         FROM ssri_contracts sc \
         JOIN contracts c ON c.id = sc.contract_id \
         JOIN cell_outputs co ON co.id = c.deployed_cell_output_id AND co.status IN (0, 1) \
         WHERE sc.is_udt = true AND sc.code_hash IS NOT NULL AND sc.hash_type IS NOT NULL \
         ORDER BY sc.id DESC",
    )
    .fetch_all(pool)
    .await?;

    let mut seen_code_hashes: std::collections::HashSet<(String, String)> =
        std::collections::HashSet::new();
    for r in known_udt_contracts {
        let ch_bytes: Vec<u8> = r.try_get("code_hash")?;
        let hash_type: String = r.try_get("hash_type")?;
        let declared_methods: Vec<String> = r.try_get("methods")?;
        let tx_hash_raw: Vec<u8> = r.try_get("tx_hash")?;
        let cell_index: i32 = r.try_get("cell_index")?;
        let code_hash_hex = decode_hex_bytea(&ch_bytes);
        if !seen_code_hashes.insert((code_hash_hex.clone(), hash_type.clone())) {
            continue;
        }
        let tx_hash_hex = format!("0x{}", hex::encode(&tx_hash_raw));
        if let Err(err) = backfill_ssri_udt(
            pool,
            client,
            &tx_hash_hex,
            cell_index,
            &code_hash_hex,
            &hash_type,
            &declared_methods,
        )
        .await
        {
            tracing::warn!(
                code_hash = %code_hash_hex,
                hash_type = %hash_type,
                error = %format!("{err:#}"),
                "SSRI backfill failed for contract; continuing with remaining contracts"
            );
        }
    }

    if probed == 0 && probe_failures > 0 {
        if let Some(err) = last_probe_err {
            return Err(err);
        }
    }

    Ok(probed)
}

#[allow(clippy::too_many_arguments)]
async fn backfill_ssri_udt<C: SsriProbeClient>(
    pool: &PgPool,
    client: &C,
    deploy_tx_hash: &str,
    deploy_cell_index: i32,
    code_hash_hex: &str,
    hash_type: &str,
    declared_methods: &[String],
) -> Result<()> {
    let Ok(code_hash_raw) = hex::decode(code_hash_hex.trim_start_matches("0x")) else {
        return Ok(());
    };
    // Push anti-join & live-cell existence directly into SQL so already-backfilled or burned
    // SSRI tokens never cause every-30s N+1 round trips in Rust.
    let scripts = sqlx::query(
        "SELECT ts.id, ts.args, ts.script_hash \
         FROM type_scripts ts \
         LEFT JOIN udts u ON u.type_hash = ts.script_hash \
         WHERE ts.code_hash = $1 AND ts.hash_type = $2 \
           AND ts.script_hash IS NOT NULL \
           AND u.id IS NULL \
           AND EXISTS ( \
               SELECT 1 FROM cell_outputs co \
               WHERE co.status = 0 AND co.type_script_id = ts.id \
           )",
    )
    .bind(&code_hash_raw)
    .bind(hash_type)
    .fetch_all(pool)
    .await?;

    for s in scripts {
        let ts_id: i64 = s.try_get("id")?;
        let args: String = s.try_get::<Option<String>, _>("args")?.unwrap_or_else(|| "0x".into());
        let script_hash: String = s.try_get("script_hash")?;

        if is_udt_backfill_cooled_down(&script_hash) {
            continue;
        }

        let first_live = sqlx::query(
            "SELECT co.ckb_transaction_id, COALESCE(co.block_timestamp, 0)::bigint AS bts, a.address_hash \
             FROM cell_outputs co \
             JOIN addresses a ON a.id = co.address_id::bigint \
             WHERE co.status = 0 AND co.type_script_id = $1 \
             ORDER BY co.block_timestamp ASC NULLS LAST LIMIT 1",
        )
        .bind(ts_id)
        .fetch_optional(pool)
        .await?;
        let Some(first_row) = first_live else {
            continue;
        };

        let first_tx_id: i64 = first_row.try_get("ckb_transaction_id")?;
        let first_bts: i64 = first_row.try_get("bts")?;
        let issuer_addr_bytes: Vec<u8> = first_row.try_get("address_hash")?;

        let udt_info = match client
            .fetch_udt_fields(
                deploy_tx_hash,
                deploy_cell_index,
                code_hash_hex,
                hash_type,
                &args,
                declared_methods,
            )
            .await
        {
            Ok(info) => {
                clear_udt_backfill_failure(&script_hash);
                info
            }
            Err(err) => {
                let err_str = format!("{err:#}");
                let deterministic = is_deterministic_vm_error(&err_str);
                let (attempts, backoff_secs) =
                    record_udt_backfill_failure(&script_hash, deterministic);
                if deterministic && attempts > 1 {
                    tracing::debug!(
                        script_hash = %script_hash,
                        attempts,
                        backoff_secs,
                        error = %err_str,
                        "SSRI fetch_udt_fields deterministic VM failure persists; extending 24h cooldown"
                    );
                } else {
                    tracing::warn!(
                        script_hash = %script_hash,
                        attempts,
                        backoff_secs,
                        deterministic_vm_err = deterministic,
                        error = %err_str,
                        "SSRI fetch_udt_fields failed; backing off script so other scripts are not starved"
                    );
                }
                continue;
            }
        };

        // Acquire the global `"CkbSyncer"` advisory lock ONLY for the short DB-only backfill
        // transaction (zero HTTP inside the lock!) so `cell_outputs` / `udt_accounts` / `udts`
        // reclassification can NEVER deadlock or race with `blocksyncer` under READ COMMITTED.
        let code_hash_raw_c = code_hash_raw.clone();
        let hash_type_c = hash_type.to_string();
        let args_c = args.clone();
        let script_hash_c = script_hash.clone();
        let issuer_addr_c = issuer_addr_bytes.clone();
        with_advisory_lock(pool, CKB_SYNCER_LOCK_NAME, |mut conn| async move {
            let outcome: Result<()> = async {
                let mut db_tx = sqlx::Connection::begin(&mut *conn).await?;

                // Re-check inside `"CkbSyncer"` lock in case another pass already inserted it.
                let already: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM udts WHERE type_hash = $1)",
                )
                .bind(&script_hash_c)
                .fetch_one(&mut *db_tx)
                .await?;
                if already {
                    return Ok(());
                }

                // Tag first tx with "ssri"
                sqlx::query(
                    "UPDATE ckb_transactions \
                     SET tags = CASE WHEN 'ssri' = ANY(tags) THEN tags ELSE array_append(tags, 'ssri') END, \
                         updated_at = NOW() \
                     WHERE id = $1 AND tx_status = 2",
                )
                .bind(first_tx_id)
                .execute(&mut *db_tx)
                .await?;

                let udt_id: i64 = sqlx::query_scalar(
                    "INSERT INTO udts \
                        (type_hash, udt_type, published, code_hash, hash_type, args, full_name, symbol, \
                         decimal, icon_file, block_timestamp, issuer_address, created_at, updated_at) \
                     VALUES ($1, 8, true, $2, $3, $4, $5, $6, $7, $8, $9, $10, NOW(), NOW()) \
                     ON CONFLICT (type_hash) DO UPDATE SET updated_at = NOW() \
                     RETURNING id",
                )
                .bind(&script_hash_c)
                .bind(&code_hash_raw_c)
                .bind(&hash_type_c)
                .bind(&args_c)
                .bind(&udt_info.name)
                .bind(&udt_info.symbol)
                .bind(udt_info.decimal)
                .bind(&udt_info.icon)
                .bind(first_bts)
                .bind(&issuer_addr_c)
                .fetch_one(&mut *db_tx)
                .await?;

                // Retroactively reclassify live cells in bounded keyset chunks (1000 rows/chunk),
                // selecting ONLY the first 16 bytes of `cell_data.data` and issuing bulk UNNEST
                // writes so large SSRI tokens never OOM the 512Mi pod or stall `"CkbSyncer"`.
                let mut addr_totals: HashMap<i64, BigDecimal> = HashMap::new();
                let mut last_cell_id: i64 = 0;
                loop {
                    let live_cells = sqlx::query(
                        "SELECT co.id, co.ckb_transaction_id, co.address_id::bigint AS addr_id, \
                                substring(cd.data FROM 1 FOR 16) AS data \
                         FROM cell_outputs co \
                         LEFT JOIN cell_data cd ON cd.cell_output_id = co.id \
                         WHERE co.status = 0 AND co.type_script_id = $1 AND co.id > $2 \
                         ORDER BY co.id ASC \
                         LIMIT 1000",
                    )
                    .bind(ts_id)
                    .bind(last_cell_id)
                    .fetch_all(&mut *db_tx)
                    .await?;

                    if live_cells.is_empty() {
                        break;
                    }

                    let mut cell_ids: Vec<i64> = Vec::with_capacity(live_cells.len());
                    let mut cell_amounts: Vec<BigDecimal> = Vec::with_capacity(live_cells.len());
                    let mut tx_ids: Vec<i64> = Vec::with_capacity(live_cells.len());

                    for c in &live_cells {
                        let cid: i64 = c.try_get("id")?;
                        let tx_id: i64 = c.try_get("ckb_transaction_id")?;
                        let addr_id: i64 = c.try_get("addr_id")?;
                        let data: Option<Vec<u8>> = c.try_get("data")?;
                        let amount: u128 = data
                            .as_deref()
                            .filter(|b| b.len() >= 16)
                            .map(|b| u128::from_le_bytes(b[0..16].try_into().unwrap()))
                            .unwrap_or(0);
                        let amount_bd = BigDecimal::from(amount);
                        *addr_totals
                            .entry(addr_id)
                            .or_insert_with(|| BigDecimal::from(0u8)) += &amount_bd;
                        last_cell_id = cid;
                        cell_ids.push(cid);
                        cell_amounts.push(amount_bd);
                        tx_ids.push(tx_id);
                    }

                    sqlx::query(
                        "UPDATE cell_outputs co \
                         SET cell_type = 20, udt_amount = v.amt, updated_at = NOW() \
                         FROM UNNEST($1::bigint[], $2::numeric[]) AS v(id, amt) \
                         WHERE co.id = v.id AND co.status = 0",
                    )
                    .bind(&cell_ids)
                    .bind(&cell_amounts)
                    .execute(&mut *db_tx)
                    .await?;

                    tx_ids.sort_unstable();
                    tx_ids.dedup();
                    sqlx::query(
                        "INSERT INTO udt_transactions (udt_id, ckb_transaction_id) \
                         SELECT $1, tx_id FROM UNNEST($2::bigint[]) AS tx_id \
                         ON CONFLICT (udt_id, ckb_transaction_id) DO NOTHING",
                    )
                    .bind(udt_id)
                    .bind(&tx_ids)
                    .execute(&mut *db_tx)
                    .await?;

                    if live_cells.len() < 1000 {
                        break;
                    }
                }

                let mut sorted_addrs: Vec<(i64, BigDecimal)> = addr_totals.into_iter().collect();
                sorted_addrs.sort_by_key(|(aid, _)| *aid);

                for chunk in sorted_addrs.chunks(500) {
                    let a_ids: Vec<i64> = chunk.iter().map(|(id, _)| *id).collect();
                    let a_amts: Vec<BigDecimal> = chunk.iter().map(|(_, amt)| amt.clone()).collect();
                    sqlx::query(
                        "INSERT INTO udt_accounts \
                            (address_id, udt_type, full_name, symbol, decimal, published, code_hash, \
                             type_hash, amount, udt_id, created_at, updated_at) \
                         SELECT v.addr_id, 8, $3, $4, $5, true, $6, $7, v.amt, $8, NOW(), NOW() \
                         FROM UNNEST($1::bigint[], $2::numeric[]) AS v(addr_id, amt) \
                         ON CONFLICT (type_hash, address_id) DO UPDATE SET \
                            udt_type = EXCLUDED.udt_type, \
                            full_name = EXCLUDED.full_name, \
                            symbol = EXCLUDED.symbol, \
                            decimal = EXCLUDED.decimal, \
                            published = EXCLUDED.published, \
                            code_hash = EXCLUDED.code_hash, \
                            udt_id = EXCLUDED.udt_id, \
                            amount = EXCLUDED.amount, \
                            updated_at = NOW()",
                    )
                    .bind(&a_ids)
                    .bind(&a_amts)
                    .bind(&udt_info.name)
                    .bind(&udt_info.symbol)
                    .bind(udt_info.decimal)
                    .bind(&code_hash_raw_c)
                    .bind(&script_hash_c)
                    .bind(udt_id)
                    .execute(&mut *db_tx)
                    .await?;
                }

                // Refresh udt totals
                sqlx::query(
                    "UPDATE udts u SET \
                        total_amount = COALESCE((SELECT SUM(amount) FROM udt_accounts WHERE type_hash = u.type_hash), 0), \
                        addresses_count = (SELECT COUNT(*)::bigint FROM udt_accounts WHERE type_hash = u.type_hash), \
                        ckb_transactions_count = (SELECT COUNT(*)::bigint FROM udt_transactions WHERE udt_id = u.id), \
                        updated_at = NOW() \
                     WHERE u.id = $1",
                )
                .bind(udt_id)
                .execute(&mut *db_tx)
                .await?;

                db_tx.commit().await?;
                Ok(())
            }
            .await;
            (conn, outcome)
        })
        .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_ssri_get_methods_response() {
        // 2 methods: 02000000 + 2f87f08056af234d + c78a67cec2fcc54f
        let content = "0x020000002f87f08056af234dc78a67cec2fcc54f";
        let methods = parse_ssri_methods_content(content);
        assert_eq!(methods, vec!["2f87f08056af234d", "c78a67cec2fcc54f"]);
    }

    #[test]
    fn classifies_deterministic_vm_errors_and_preserves_backoff_attempts() {
        assert!(is_deterministic_vm_error(
            r#"SSRI batch RPC error (id 1): {"code":1004,"message":"Failed to run program: unexpected error"}"#
        ));
        assert!(!is_deterministic_vm_error(
            "SSRI batch run_script_level_script returned HTTP 502 Bad Gateway"
        ));

        let key = "0xtest_transient_backoff_key";
        clear_udt_backfill_failure(key);
        let (a1, b1) = record_udt_backfill_failure(key, false);
        assert_eq!((a1, b1), (1, 60));
        assert!(is_udt_backfill_cooled_down(key));

        // Simulate cooldown expiry without clearing the entry; checking cooldown must NOT reset `attempts`.
        {
            let mut map = udt_backfill_cooldown_map().lock().unwrap();
            map.insert(
                key.to_string(),
                (1, Instant::now() - Duration::from_secs(1)),
            );
        }
        assert!(!is_udt_backfill_cooled_down(key));
        let (a2, b2) = record_udt_backfill_failure(key, false);
        assert_eq!((a2, b2), (2, 120));
        clear_udt_backfill_failure(key);

        let vm_key = "0xtest_vm_error_backoff_key";
        clear_udt_backfill_failure(vm_key);
        let (va1, vb1) = record_udt_backfill_failure(vm_key, true);
        assert_eq!((va1, vb1), (1, 86_400));
        assert!(is_udt_backfill_cooled_down(vm_key));
        clear_udt_backfill_failure(vm_key);
    }
}

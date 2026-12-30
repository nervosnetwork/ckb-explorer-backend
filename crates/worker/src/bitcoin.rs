use crate::watermarks::{get_watermark, set_watermark, set_watermark_in_tx};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use bigdecimal::BigDecimal;
use ckb_explorer_core::Config;
use serde_json::{json, Value};
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const WATERMARK_BITCOIN_DETECT: &str = "bitcoin_transaction_detect";
const WATERMARK_VOUT_SPENT_CURSOR: &str = "bitcoin_vout_spent_cursor";
const BITCOIN_RPC_BATCH_SIZE: usize = 200;

/// Mockable Bitcoin JSON-RPC 1.0 + Unisat spent-status interface.
#[async_trait]
pub trait BitcoinClient: Send + Sync {
    async fn batch_get_raw_transactions(&self, txids: &[String]) -> Result<HashMap<String, Value>>;
    async fn get_tx_outs_spent_status(&self, txid: &str) -> Result<Option<Vec<Value>>>;
}

/// Production HTTP client supporting Mainnet Bitcoin RPC, Testnet/Signet fallback, and Unisat REST API.
pub struct HttpBitcoinClient {
    client: reqwest::Client,
    is_mainnet: bool,
    bitcoin_url: Option<String>,
    signet_url: Option<String>,
    signet_auth: Option<(String, String)>,
    unisat_endpoints: Vec<(String, String)>,
    unisat_host_cooldowns: Mutex<HashMap<String, Instant>>,
}

impl HttpBitcoinClient {
    pub fn from_config(cfg: &Config) -> Option<Self> {
        let bitcoin_url = cfg
            .bitcoin_node_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let signet_url = cfg
            .bitcoin_signet_node_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        if bitcoin_url.is_none() && signet_url.is_none() {
            return None;
        }
        let is_mainnet = cfg.net_mode == "mainnet";
        let signet_auth = cfg
            .bitcoin_signet_user
            .as_ref()
            .filter(|u| !u.is_empty())
            .map(|u| (u.clone(), cfg.bitcoin_signet_pass.clone().unwrap_or_default()));

        let mut unisat_endpoints = Vec::new();
        if is_mainnet {
            if let (Ok(host), Ok(token)) = (
                std::env::var("UNISAT_MAINNET_HOST"),
                std::env::var("UNISAT_MAINNET_TOKEN"),
            ) {
                if !host.trim().is_empty() && !token.trim().is_empty() {
                    unisat_endpoints.push((host.trim().to_string(), token.trim().to_string()));
                }
            }
        } else {
            for (hk, tk) in [
                ("UNISAT_TESTNET_HOST", "UNISAT_TESTNET_TOKEN"),
                ("UNISAT_SIGNET_HOST", "UNISAT_SIGNET_TOKEN"),
            ] {
                if let (Ok(host), Ok(token)) = (std::env::var(hk), std::env::var(tk)) {
                    if !host.trim().is_empty() && !token.trim().is_empty() {
                        unisat_endpoints.push((host.trim().to_string(), token.trim().to_string()));
                    }
                }
            }
        }

        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(60))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());

        Some(Self {
            client,
            is_mainnet,
            bitcoin_url,
            signet_url,
            signet_auth,
            unisat_endpoints,
            unisat_host_cooldowns: Mutex::new(HashMap::new()),
        })
    }

    async fn call_batch_rpc(
        &self,
        url: &str,
        basic_auth: Option<&(String, String)>,
        txids: &[String],
    ) -> Result<HashMap<String, Value>> {
        if txids.is_empty() {
            return Ok(HashMap::new());
        }
        let payload: Vec<Value> = txids
            .iter()
            .enumerate()
            .map(|(i, txid)| {
                json!({
                    "jsonrpc": "1.0",
                    "id": format!("rgbpp-{i}"),
                    "method": "getrawtransaction",
                    "params": [txid, 2]
                })
            })
            .collect();

        let mut req = self.client.post(url).json(&payload);
        if let Some((u, p)) = basic_auth {
            req = req.basic_auth(u, Some(p));
        }
        let resp = req
            .send()
            .await
            .with_context(|| format!("Bitcoin RPC batch request to {url} failed"))?;
        let text = resp.text().await?;
        let parsed: Value = serde_json::from_str(&text)
            .with_context(|| format!("invalid Bitcoin RPC JSON response: {text}"))?;

        let arr = parsed
            .as_array()
            .ok_or_else(|| anyhow!("Bitcoin RPC batch response was not a JSON array: {text}"))?;

        let mut out = HashMap::new();
        for item in arr {
            if let Some(err) = item.get("error").filter(|v| !v.is_null()) {
                // -5 ("No such mempool or blockchain transaction") may be retried on fallback endpoint;
                // other RPC errors (e.g. -28 loading block index, -32603 internal error) are transient faults.
                let code = err.get("code").and_then(|c| c.as_i64()).unwrap_or(0);
                if code != -5 {
                    return Err(anyhow!("Bitcoin RPC batch item error ({url}): {err}"));
                }
                continue;
            }
            if let Some(res) = item.get("result").filter(|v| v.is_object()) {
                if let Some(txid) = res.get("txid").and_then(|v| v.as_str()) {
                    out.insert(txid.to_string(), res.clone());
                } else if let Some(id_str) = item.get("id").and_then(|v| v.as_str()) {
                    if let Some(idx) = id_str
                        .strip_prefix("rgbpp-")
                        .and_then(|s| s.parse::<usize>().ok())
                    {
                        if let Some(txid) = txids.get(idx) {
                            out.insert(txid.clone(), res.clone());
                        }
                    }
                }
            }
        }
        Ok(out)
    }
}

#[async_trait]
impl BitcoinClient for HttpBitcoinClient {
    async fn batch_get_raw_transactions(&self, txids: &[String]) -> Result<HashMap<String, Value>> {
        let mut results = HashMap::new();
        if txids.is_empty() {
            return Ok(results);
        }
        for chunk in txids.chunks(BITCOIN_RPC_BATCH_SIZE) {
            let mut signet_err: Option<anyhow::Error> = None;
            if !self.is_mainnet {
                if let Some(surl) = &self.signet_url {
                    match self
                        .call_batch_rpc(surl, self.signet_auth.as_ref(), chunk)
                        .await
                    {
                        Ok(found) => results.extend(found),
                        Err(e) => {
                            if self.bitcoin_url.is_none() {
                                return Err(e);
                            }
                            tracing::warn!(error = %e, "Bitcoin signet RPC failed; falling back to primary URL");
                            signet_err = Some(e);
                        }
                    }
                }
            }
            let remaining: Vec<String> = chunk
                .iter()
                .filter(|t| !results.contains_key(*t))
                .cloned()
                .collect();
            if !remaining.is_empty() {
                if let Some(burl) = &self.bitcoin_url {
                    let found = self.call_batch_rpc(burl, None, &remaining).await?;
                    results.extend(found);
                }
                // If Signet RPC failed AND any txid in this chunk is still unfound after querying
                // the primary URL (e.g. Testnet3 returned -5 for a Signet txid), propagate the
                // Signet error so aged Signet RGB++ txs are NEVER silently skipped!
                if let Some(err) = signet_err {
                    if chunk.iter().any(|t| !results.contains_key(t)) {
                        return Err(err);
                    }
                }
            }
        }
        Ok(results)
    }

    async fn get_tx_outs_spent_status(&self, txid: &str) -> Result<Option<Vec<Value>>> {
        if self.unisat_endpoints.is_empty() {
            return Ok(None);
        }
        let sleep_ms = if self.is_mainnet { 400 } else { 200 };
        let mut attempted_any = false;
        for (host, token) in &self.unisat_endpoints {
            {
                let now = Instant::now();
                let mut map = self
                    .unisat_host_cooldowns
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                map.retain(|_, until| *until > now);
                if map.contains_key(host) {
                    continue;
                }
            }
            attempted_any = true;
            let mut all_outs = Vec::new();
            let mut cursor = 0usize;
            loop {
                let url = format!(
                    "{}/v1/indexer/tx/{txid}/outs?cursor={cursor}&size=1000",
                    host.trim_end_matches('/')
                );
                let resp = match self
                    .client
                    .get(&url)
                    .header("Authorization", format!("Bearer {token}"))
                    .send()
                    .await
                {
                    Ok(r) => r,
                    Err(err) => {
                        tracing::warn!(host = %host, txid = %txid, error = %err, "Unisat HTTP request failed");
                        break;
                    }
                };
                let status = resp.status();
                if !status.is_success() {
                    if status == reqwest::StatusCode::UNAUTHORIZED
                        || status == reqwest::StatusCode::FORBIDDEN
                    {
                        let mut map = self
                            .unisat_host_cooldowns
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        map.insert(host.clone(), Instant::now() + Duration::from_secs(3600));
                        tracing::warn!(
                            host = %host,
                            txid = %txid,
                            status = %status,
                            "Unisat returned auth/forbidden HTTP status; cooling down host for 1h"
                        );
                    } else if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                        let mut map = self
                            .unisat_host_cooldowns
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        map.insert(host.clone(), Instant::now() + Duration::from_secs(600));
                        tracing::warn!(
                            host = %host,
                            txid = %txid,
                            status = %status,
                            "Unisat rate-limited (429); cooling down host for 10m"
                        );
                    } else {
                        tracing::warn!(
                            host = %host,
                            txid = %txid,
                            status = %status,
                            "Unisat returned non-2xx HTTP status"
                        );
                    }
                    break;
                }
                let val = match resp.json::<Value>().await {
                    Ok(v) => v,
                    Err(err) => {
                        tracing::warn!(host = %host, txid = %txid, error = %err, "Unisat JSON decode failed");
                        break;
                    }
                };
                let code = val.get("code").and_then(|v| v.as_i64());
                if code != Some(0) {
                    if code == Some(-1) && !self.is_mainnet {
                        // On Testnet/Signet multi-endpoint fallback, `-1 ("get txo failed")` is expected
                        // when querying a Testnet3 txid on Signet (or vice versa); avoid WARN log spam.
                        tracing::debug!(
                            host = %host,
                            txid = %txid,
                            code = ?code,
                            msg = ?val.get("msg"),
                            "Unisat txo not found on fallback network"
                        );
                    } else {
                        tracing::warn!(
                            host = %host,
                            txid = %txid,
                            code = ?code,
                            msg = ?val.get("msg"),
                            "Unisat returned non-zero code"
                        );
                    }
                    break;
                }
                let Some(arr) = val.get("data").and_then(|v| v.as_array()) else {
                    tracing::warn!(host = %host, txid = %txid, "Unisat response missing data array");
                    break;
                };
                let page_len = arr.len();
                all_outs.extend(arr.iter().cloned());
                tokio::time::sleep(Duration::from_millis(sleep_ms)).await;
                if page_len < 1000 {
                    // On testnet, an empty `data: []` from the first host should fall through
                    // to the next endpoint (e.g. Signet) rather than short-circuiting.
                    if !all_outs.is_empty() {
                        return Ok(Some(all_outs));
                    }
                    break;
                }
                cursor += 1000;
            }
        }
        if !attempted_any {
            return Err(anyhow!(
                "all configured Unisat endpoints are currently in auth/rate-limit cooldown"
            ));
        }
        Ok(None)
    }
}

/// Parse RGB++ lock script args: `u16 LE out_index` (first 2 bytes of 4-byte field) + 32-byte reversed txid.
/// Matches `CkbUtils.parse_rgbpp_args`.
pub fn parse_rgbpp_args(args_hex: &str) -> Option<(i32, String)> {
    let raw = args_hex.strip_prefix("0x").unwrap_or(args_hex);
    if raw.len() < 72 {
        return None;
    }
    let bytes = hex::decode(raw).ok()?;
    if bytes.len() < 36 {
        return None;
    }
    let out_index = u16::from_le_bytes([bytes[0], bytes[1]]) as i32;
    let txid_bytes: Vec<u8> = bytes[4..36].iter().rev().copied().collect();
    Some((out_index, hex::encode(txid_bytes)))
}

/// Parse BTC time lock script args (Molecule table: `lock_script`, `after: u32 LE`, `txid: Byte32`).
/// Matches `CkbUtils.parse_btc_time_lock_cell`.
pub fn parse_btc_time_lock_args(args_hex: &str) -> Option<(u32, String)> {
    let raw = args_hex.strip_prefix("0x").unwrap_or(args_hex);
    let bytes = hex::decode(raw).ok()?;
    if bytes.len() < 16 {
        return None;
    }
    let after_off = u32::from_le_bytes(bytes[8..12].try_into().ok()?) as usize;
    let txid_off = u32::from_le_bytes(bytes[12..16].try_into().ok()?) as usize;
    if after_off + 4 > txid_off || txid_off + 32 > bytes.len() {
        return None;
    }
    let after = u32::from_le_bytes(bytes[after_off..after_off + 4].try_into().ok()?);
    let txid_bytes: Vec<u8> = bytes[txid_off..txid_off + 32].iter().rev().copied().collect();
    Some((after, hex::encode(txid_bytes)))
}

/// Advance the Bitcoin/RGB++ detection watermark by up to `max_blocks` committed blocks.
/// Returns the number of blocks scanned.
pub async fn run_bitcoin_detect_step<C: BitcoinClient>(
    pool: &PgPool,
    cfg: &Config,
    client: &C,
    max_blocks: i64,
) -> Result<usize> {
    let tip_num: Option<i64> =
        sqlx::query_scalar("SELECT number FROM blocks ORDER BY number DESC LIMIT 1")
            .fetch_optional(pool)
            .await?;
    let Some(tip) = tip_num else {
        return Ok(0);
    };

    let last_block = match get_watermark(pool, WATERMARK_BITCOIN_DETECT).await? {
        Some(n) => n,
        None => {
            // First run: start from latest already-imported bitcoin_transfer block (or current tip)
            // so cutover from Ruby never re-scans millions of historical blocks.
            let init: i64 = sqlx::query_scalar(
                "SELECT COALESCE( \
                    (SELECT MAX(ct.block_number) FROM bitcoin_transfers bt \
                     JOIN ckb_transactions ct ON ct.id = bt.ckb_transaction_id AND ct.tx_status = 2), \
                    $1 \
                 )",
            )
            .bind(tip)
            .fetch_one(pool)
            .await?;
            set_watermark(pool, WATERMARK_BITCOIN_DETECT, init).await?;
            init
        }
    };

    if last_block >= tip {
        return Ok(0);
    }

    let end_block = (last_block + max_blocks).min(tip);
    let mut processed = 0usize;

    for block_num in (last_block + 1)..=end_block {
        let committed = detect_bitcoin_in_block_inner(pool, cfg, client, block_num, true).await?;
        if !committed {
            // Block was reverted/replaced by a concurrent reorg mid-flight; stop this batch
            // so the next tick picks up the rewound watermark cleanly.
            break;
        }
        processed += 1;
    }

    Ok(processed)
}

#[derive(Debug, Clone)]
struct CandidateLockCell {
    cell_output_id: i64,
    ckb_transaction_id: i64,
    consumed_by_id: Option<i64>,
    address_id: i64,
    block_timestamp: i64,
    is_dead: bool,
    lock_type: i32, // 0 = rgbpp, 1 = btc_time
    out_index: i32,
    txid: String,
}

/// Detect and import RGB++ and BTC time lock cells for a single committed block.
pub async fn detect_bitcoin_in_block<C: BitcoinClient>(
    pool: &PgPool,
    cfg: &Config,
    client: &C,
    block_number: i64,
) -> Result<usize> {
    let (_, imported) =
        detect_bitcoin_in_block_with_count(pool, cfg, client, block_number, false).await?;
    Ok(imported)
}

async fn detect_bitcoin_in_block_inner<C: BitcoinClient>(
    pool: &PgPool,
    cfg: &Config,
    client: &C,
    block_number: i64,
    advance_watermark: bool,
) -> Result<bool> {
    let (committed, _) =
        detect_bitcoin_in_block_with_count(pool, cfg, client, block_number, advance_watermark)
            .await?;
    Ok(committed)
}

async fn detect_bitcoin_in_block_with_count<C: BitcoinClient>(
    pool: &PgPool,
    cfg: &Config,
    client: &C,
    block_number: i64,
    advance_watermark: bool,
) -> Result<(bool, usize)> {
    // Capture `(block_id, block_hash)` BEFORE external RPCs so our final commit transaction can
    // lock the exact block row `FOR SHARE` and abort cleanly if a concurrent reorg reverted it.
    let block_meta: Option<(i64, Vec<u8>)> = sqlx::query_as(
        "SELECT id, block_hash FROM blocks WHERE number = $1 LIMIT 1",
    )
    .bind(block_number)
    .fetch_optional(pool)
    .await?;
    let Some((block_id, block_hash)) = block_meta else {
        return Ok((false, 0));
    };

    let rgbpp_bins: Vec<Vec<u8>> = cfg
        .rgbpp_code_hash
        .iter()
        .filter_map(|h| hex::decode(h.trim_start_matches("0x")).ok())
        .collect();
    let btc_time_bins: Vec<Vec<u8>> = cfg
        .btc_time_code_hash
        .iter()
        .filter_map(|h| hex::decode(h.trim_start_matches("0x")).ok())
        .collect();

    let tx_ids: Vec<i64> = if rgbpp_bins.is_empty() && btc_time_bins.is_empty() {
        Vec::new()
    } else {
        sqlx::query_scalar(
            "SELECT id FROM ckb_transactions WHERE block_number = $1 AND tx_status = 2",
        )
        .bind(block_number)
        .fetch_all(pool)
        .await?
    };

    let mut new_candidates: Vec<CandidateLockCell> = Vec::new();
    let mut already_imported: Vec<CandidateLockCell> = Vec::new();
    let mut txids_to_fetch: HashSet<String> = HashSet::new();

    if !tx_ids.is_empty() {
        let all_bins: Vec<Vec<u8>> = rgbpp_bins
            .iter()
            .chain(btc_time_bins.iter())
            .cloned()
            .collect();
        // Load both created outputs and consumed input cells for this block's txs matching RGB++ or
        // BTC time lock scripts using two partition-pruned UNION branches (avoids OR scan on cell_outputs_dead).
        let tx_ids_bd: Vec<BigDecimal> = tx_ids.iter().map(|&id| BigDecimal::from(id)).collect();
        let rows = sqlx::query(
            "SELECT co.id, co.ckb_transaction_id, co.consumed_by_id::bigint AS consumed_by_id, \
                    co.address_id::bigint AS address_id, COALESCE(co.block_timestamp, 0)::bigint AS block_ts, \
                    co.status, ls.code_hash, ls.args \
             FROM cell_outputs co \
             JOIN lock_scripts ls ON ls.id = co.lock_script_id \
             WHERE co.status IN (0, 1) AND co.ckb_transaction_id = ANY($2) \
               AND ls.hash_type = 'type' AND ls.code_hash = ANY($1) \
             UNION \
             SELECT co.id, co.ckb_transaction_id, co.consumed_by_id::bigint AS consumed_by_id, \
                    co.address_id::bigint AS address_id, COALESCE(co.block_timestamp, 0)::bigint AS block_ts, \
                    co.status, ls.code_hash, ls.args \
             FROM cell_outputs co \
             JOIN lock_scripts ls ON ls.id = co.lock_script_id \
             WHERE co.status = 1 AND co.consumed_by_id = ANY($3) \
               AND ls.hash_type = 'type' AND ls.code_hash = ANY($1)",
        )
        .bind(&all_bins)
        .bind(&tx_ids)
        .bind(&tx_ids_bd)
        .fetch_all(pool)
        .await?;

        for r in rows {
            let cell_output_id: i64 = r.try_get("id")?;
            let code_hash: Vec<u8> = r.try_get("code_hash")?;
            let Some(args) = r.try_get::<Option<String>, _>("args")? else {
                continue;
            };
            let status: i16 = r.try_get("status")?;

            let (lock_type, out_index, txid) = if rgbpp_bins.contains(&code_hash) {
                let Some((oi, t)) = parse_rgbpp_args(&args) else {
                    continue;
                };
                (0i32, oi, t)
            } else if btc_time_bins.contains(&code_hash) {
                let Some((_after, t)) = parse_btc_time_lock_args(&args) else {
                    continue;
                };
                (1i32, 0i32, t)
            } else {
                continue;
            };

            let cand = CandidateLockCell {
                cell_output_id,
                ckb_transaction_id: r.try_get("ckb_transaction_id")?,
                consumed_by_id: r.try_get("consumed_by_id")?,
                address_id: r.try_get("address_id")?,
                block_timestamp: r.try_get("block_ts")?,
                is_dead: status == 1,
                lock_type,
                out_index,
                txid: txid.clone(),
            };

            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS( \
                    SELECT 1 FROM bitcoin_transfers bt \
                    JOIN bitcoin_transactions btx ON btx.id = bt.bitcoin_transaction_id \
                    WHERE bt.cell_output_id = $1 AND bt.lock_type = $2 AND btx.txid = $3 \
                 )",
            )
            .bind(cell_output_id)
            .bind(lock_type)
            .bind(txid.as_bytes())
            .fetch_one(pool)
            .await?;

            if exists {
                // Cell was already imported in an earlier block (e.g. cross-block RGB++ spend or btc_time unlock).
                // Still need to link bitcoin_vins / spending btc_account_books / binding->normal / bitcoin_annotations!
                already_imported.push(cand);
            } else {
                txids_to_fetch.insert(txid);
                new_candidates.push(cand);
            }
        }
    }

    if new_candidates.is_empty() && already_imported.is_empty() {
        if advance_watermark {
            let mut db_tx = pool.begin().await?;
            let still_canonical: Option<i64> = sqlx::query_scalar(
                "SELECT id FROM blocks WHERE id = $1 AND number = $2 AND block_hash = $3 FOR KEY SHARE",
            )
            .bind(block_id)
            .bind(block_number)
            .bind(&block_hash)
            .fetch_optional(&mut *db_tx)
            .await?;
            if still_canonical.is_none() {
                return Ok((false, 0));
            }
            set_watermark_in_tx(&mut db_tx, WATERMARK_BITCOIN_DETECT, block_number).await?;
            db_tx.commit().await?;
        }
        return Ok((true, 0));
    }

    let raw_txs = if txids_to_fetch.is_empty() {
        HashMap::new()
    } else {
        let txid_list: Vec<String> = txids_to_fetch.into_iter().collect();
        client.batch_get_raw_transactions(&txid_list).await?
    };

    // Grace window (30 minutes) for Bitcoin mempool/block propagation delay on recent CKB blocks.
    // Once a CKB block is older than this window, a definitive Bitcoin RPC `-5` ("No such mempool
    // or blockchain transaction") indicates an unbroadcast/RBF-dropped/bogus txid in an output lock
    // arg and MUST be skipped so it never permanently deadlocks the sequential watermark.
    const BTC_MISSING_TX_GRACE_MS: i64 = 30 * 60 * 1000;
    let now_ms = chrono::Utc::now().timestamp_millis();

    let mut db_tx = pool.begin().await?;
    let still_canonical: Option<i64> = sqlx::query_scalar(
        "SELECT id FROM blocks WHERE id = $1 AND number = $2 AND block_hash = $3 FOR KEY SHARE",
    )
    .bind(block_id)
    .bind(block_number)
    .bind(&block_hash)
    .fetch_optional(&mut *db_tx)
    .await?;
    if still_canonical.is_none() {
        tracing::warn!(
            block_number,
            "block reverted while bitcoin_detect RPC was in flight; aborting commit cleanly"
        );
        return Ok((false, 0));
    }

    let mut imported = 0usize;

    for cand in &new_candidates {
        let Some(raw_tx) = raw_txs.get(&cand.txid) else {
            let age_ms = now_ms.saturating_sub(cand.block_timestamp);
            if cand.block_timestamp > 0 && age_ms < BTC_MISSING_TX_GRACE_MS {
                return Err(anyhow!(
                    "Bitcoin RPC returned no raw transaction (-5) for {} in recent block {block_number} (age {}s < 1800s); will retry before advancing watermark",
                    cand.txid,
                    age_ms / 1000
                ));
            }
            tracing::warn!(
                txid = %cand.txid,
                cell_output_id = cand.cell_output_id,
                block_number,
                age_secs = age_ms / 1000,
                "Bitcoin RPC returned -5 for aged CKB block; skipping unresolvable candidate to prevent watermark deadlock"
            );
            continue;
        };
        let btc_tx_id = upsert_bitcoin_transaction(&mut db_tx, raw_tx, cand.block_timestamp).await?;

        if cand.lock_type == 0 {
            import_rgbpp_cell(&mut db_tx, cand, btc_tx_id, raw_tx).await?;
        } else {
            sqlx::query(
                "INSERT INTO bitcoin_transfers \
                    (bitcoin_transaction_id, ckb_transaction_id, cell_output_id, lock_type, created_at, updated_at) \
                 VALUES ($1, $2, $3, 1, NOW(), NOW()) \
                 ON CONFLICT (cell_output_id) DO UPDATE SET \
                    bitcoin_transaction_id = EXCLUDED.bitcoin_transaction_id, \
                    lock_type = EXCLUDED.lock_type, \
                    updated_at = NOW()",
            )
            .bind(btc_tx_id)
            .bind(cand.ckb_transaction_id)
            .bind(cand.cell_output_id)
            .execute(&mut *db_tx)
            .await?;
        }
        imported += 1;
    }

    // Reconcile both cross-block AND same-block spends of RGB++ cells (`bitcoin_vins`, spending `btc_account_books`,
    // and `binding -> normal` ONLY when the distinct spending BTC transaction is known).
    for cand in already_imported.iter().chain(new_candidates.iter()) {
        if cand.lock_type == 0 && cand.is_dead {
            reconcile_spent_rgbpp_cell(&mut db_tx, cand).await?;
        }
    }

    // Build `bitcoin_annotations` for every tx in this block that has RGB++ / BTC time inputs or outputs.
    build_bitcoin_annotations(&mut db_tx, &tx_ids).await?;

    if advance_watermark {
        set_watermark_in_tx(&mut db_tx, WATERMARK_BITCOIN_DETECT, block_number).await?;
    }

    db_tx.commit().await?;
    Ok((true, imported))
}

async fn reconcile_spent_rgbpp_cell(
    db_tx: &mut Transaction<'_, Postgres>,
    cand: &CandidateLockCell,
) -> Result<()> {
    let Some(committed_spend_tx_id) = cand.consumed_by_id else {
        return Ok(());
    };
    let Some(vout_row) = sqlx::query(
        "SELECT id, bitcoin_transaction_id, bitcoin_address_id \
         FROM bitcoin_vouts \
         WHERE cell_output_id = $1 AND op_return = false \
         ORDER BY id ASC LIMIT 1",
    )
    .bind(cand.cell_output_id)
    .fetch_optional(&mut **db_tx)
    .await?
    else {
        return Ok(());
    };
    let vout_id: i64 = vout_row.try_get("id")?;
    let creating_btc_tx_id: i64 = vout_row.try_get("bitcoin_transaction_id")?;
    let btc_addr_id: Option<i64> = vout_row.try_get("bitcoin_address_id")?;

    if let Some(addr_id) = btc_addr_id {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS( \
                SELECT 1 FROM btc_account_books \
                WHERE ckb_transaction_id = $1 AND bitcoin_address_id = $2 \
             )",
        )
        .bind(committed_spend_tx_id)
        .bind(addr_id)
        .fetch_one(&mut **db_tx)
        .await?;
        if !exists {
            sqlx::query(
                "INSERT INTO btc_account_books (ckb_transaction_id, bitcoin_address_id) \
                 VALUES ($1, $2)",
            )
            .bind(committed_spend_tx_id)
            .bind(addr_id)
            .execute(&mut **db_tx)
            .await?;
        }
    }

    if let Some(cell_input_id) = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM cell_inputs \
         WHERE previous_cell_output_id = $1 AND ckb_transaction_id = $2 \
         ORDER BY id ASC LIMIT 1",
    )
    .bind(cand.cell_output_id)
    .bind(committed_spend_tx_id)
    .fetch_optional(&mut **db_tx)
    .await?
    {
        // Only transition `binding (2) -> normal (3)` if the spending CKB tx introduced a distinct
        // spending Bitcoin transaction; otherwise leave `status = 2, consumed_by_id = NULL` so
        // `run_bitcoin_vout_spent_checker` resolves the true `spent_txid` via Unisat (never self-reference!).
        let spending_btc_tx_id: Option<i64> = sqlx::query_scalar(
            "SELECT bitcoin_transaction_id FROM bitcoin_transfers \
             WHERE ckb_transaction_id = $1 AND bitcoin_transaction_id != $2 \
             ORDER BY id ASC LIMIT 1",
        )
        .bind(committed_spend_tx_id)
        .bind(creating_btc_tx_id)
        .fetch_optional(&mut **db_tx)
        .await?;
        if let Some(spent_btc_id) = spending_btc_tx_id {
            sqlx::query(
                "UPDATE bitcoin_vouts \
                 SET status = 3, consumed_by_id = COALESCE(consumed_by_id, $2), updated_at = NOW() \
                 WHERE id = $1 AND status = 2",
            )
            .bind(vout_id)
            .bind(spent_btc_id)
            .execute(&mut **db_tx)
            .await?;
        }

        sqlx::query(
            "INSERT INTO bitcoin_vins \
                (previous_bitcoin_vout_id, ckb_transaction_id, cell_input_id, created_at, updated_at) \
             VALUES ($1, $2, $3, NOW(), NOW()) \
             ON CONFLICT (ckb_transaction_id, cell_input_id) DO NOTHING",
        )
        .bind(vout_id)
        .bind(committed_spend_tx_id)
        .bind(cell_input_id)
        .execute(&mut **db_tx)
        .await?;
    }
    Ok(())
}

async fn upsert_bitcoin_transaction(
    db_tx: &mut Transaction<'_, Postgres>,
    raw_tx: &Value,
    cell_block_ts_ms: i64,
) -> Result<i64> {
    let txid = raw_tx
        .get("txid")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow!("missing txid in raw_tx"))?;
    let tx_hash = raw_tx
        .get("hash")
        .and_then(|v| v.as_str())
        .unwrap_or(txid);
    let time: Option<i64> = raw_tx.get("time").and_then(|v| v.as_i64());
    let block_hash = raw_tx.get("blockhash").and_then(|v| v.as_str());
    let created_secs = (cell_block_ts_ms / 1000).max(0);

    // Rails BitcoinTransaction stores txid/tx_hash/block_hash as 64-byte ASCII hex (no 0x).
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO bitcoin_transactions \
            (txid, tx_hash, time, block_hash, block_height, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, 0, (to_timestamp($5) AT TIME ZONE 'UTC'), NOW()) \
         ON CONFLICT (txid) DO UPDATE SET \
            tx_hash = EXCLUDED.tx_hash, \
            time = COALESCE(EXCLUDED.time, bitcoin_transactions.time), \
            block_hash = COALESCE(EXCLUDED.block_hash, bitcoin_transactions.block_hash), \
            updated_at = NOW() \
         RETURNING id",
    )
    .bind(txid.as_bytes())
    .bind(tx_hash.as_bytes())
    .bind(time)
    .bind(block_hash.map(|s| s.as_bytes()))
    .bind(created_secs as f64)
    .fetch_one(&mut **db_tx)
    .await
    .context("failed to upsert bitcoin_transaction")?;

    Ok(id)
}

async fn import_rgbpp_cell(
    db_tx: &mut Transaction<'_, Postgres>,
    cand: &CandidateLockCell,
    btc_tx_id: i64,
    raw_tx: &Value,
) -> Result<()> {
    let vouts = raw_tx
        .get("vout")
        .and_then(|v| v.as_array())
        .ok_or_else(|| anyhow!("missing vout array in raw_tx {}", cand.txid))?;

    // 1. OP_RETURN vouts (`scriptPubKey.hex` starts with "6a")
    for v in vouts {
        let spk = v.get("scriptPubKey");
        let hex_str = spk.and_then(|s| s.get("hex")).and_then(|x| x.as_str()).unwrap_or("");
        if !hex_str.starts_with("6a") {
            continue;
        }
        let n = v.get("n").and_then(|x| x.as_i64()).unwrap_or(0) as i32;
        let asm = spk.and_then(|s| s.get("asm")).and_then(|x| x.as_str()).unwrap_or("");
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS( \
                SELECT 1 FROM bitcoin_vouts \
                WHERE bitcoin_transaction_id = $1 AND index = $2 AND ckb_transaction_id = $3 AND op_return = true \
             )",
        )
        .bind(btc_tx_id)
        .bind(n)
        .bind(cand.ckb_transaction_id)
        .fetch_one(&mut **db_tx)
        .await?;
        if !exists {
            sqlx::query(
                "INSERT INTO bitcoin_vouts \
                    (bitcoin_transaction_id, data, index, asm, op_return, ckb_transaction_id, \
                     status, created_at, updated_at) \
                 VALUES ($1, $2, $3, $4, true, $5, 0, NOW(), NOW())",
            )
            .bind(btc_tx_id)
            .bind(hex_str.as_bytes())
            .bind(n)
            .bind(asm)
            .bind(cand.ckb_transaction_id)
            .execute(&mut **db_tx)
            .await?;
        }
    }

    // 2. Target vout matching `cand.out_index`
    if let Some(target_vout) = vouts
        .iter()
        .find(|v| v.get("n").and_then(|x| x.as_i64()) == Some(cand.out_index as i64))
    {
        let spk = target_vout.get("scriptPubKey");
        let hex_str = spk.and_then(|s| s.get("hex")).and_then(|x| x.as_str()).unwrap_or("");
        let asm = spk.and_then(|s| s.get("asm")).and_then(|x| x.as_str()).unwrap_or("");
        if let Some(btc_addr) = spk.and_then(|s| s.get("address")).and_then(|x| x.as_str()) {
            let btc_addr_id = find_or_create_btc_address(db_tx, btc_addr, cand.block_timestamp).await?;

            // bitcoin_address_mappings
            sqlx::query(
                "INSERT INTO bitcoin_address_mappings \
                    (bitcoin_address_id, ckb_address_id, created_at, updated_at) \
                 VALUES ($1, $2, NOW(), NOW()) \
                 ON CONFLICT (bitcoin_address_id, ckb_address_id) DO NOTHING",
            )
            .bind(btc_addr_id)
            .bind(cand.address_id)
            .execute(&mut **db_tx)
            .await?;

            // btc_account_books for creation tx and (if consumed) spending tx
            for tx_id in [Some(cand.ckb_transaction_id), cand.consumed_by_id]
                .into_iter()
                .flatten()
            {
                let exists: bool = sqlx::query_scalar(
                    "SELECT EXISTS( \
                        SELECT 1 FROM btc_account_books \
                        WHERE ckb_transaction_id = $1 AND bitcoin_address_id = $2 \
                     )",
                )
                .bind(tx_id)
                .bind(btc_addr_id)
                .fetch_one(&mut **db_tx)
                .await?;
                if !exists {
                    sqlx::query(
                        "INSERT INTO btc_account_books (ckb_transaction_id, bitcoin_address_id) \
                         VALUES ($1, $2)",
                    )
                    .bind(tx_id)
                    .bind(btc_addr_id)
                    .execute(&mut **db_tx)
                    .await?;
                }
            }

            // Upsert regular bitcoin_vout (bitcoin_vins & binding->normal reconciliation runs in
            // `reconcile_spent_rgbpp_cell` once all block `bitcoin_transfers` are inserted).
            sqlx::query(
                "INSERT INTO bitcoin_vouts \
                    (bitcoin_transaction_id, bitcoin_address_id, data, index, asm, op_return, \
                     ckb_transaction_id, cell_output_id, address_id, status, created_at, updated_at) \
                 VALUES ($1, $2, $3, $4, $5, false, $6, $7, $8, 0, NOW(), NOW()) \
                 ON CONFLICT (bitcoin_transaction_id, index, cell_output_id) DO UPDATE SET \
                    bitcoin_address_id = EXCLUDED.bitcoin_address_id, \
                    data = EXCLUDED.data, \
                    asm = EXCLUDED.asm, \
                    updated_at = NOW()",
            )
            .bind(btc_tx_id)
            .bind(btc_addr_id)
            .bind(hex_str.as_bytes())
            .bind(cand.out_index)
            .bind(asm)
            .bind(cand.ckb_transaction_id)
            .bind(cand.cell_output_id)
            .bind(cand.address_id)
            .execute(&mut **db_tx)
            .await?;
        }
    }

    // 3. Upsert bitcoin_transfers (`lock_type = 0` rgbpp)
    sqlx::query(
        "INSERT INTO bitcoin_transfers \
            (bitcoin_transaction_id, ckb_transaction_id, cell_output_id, lock_type, created_at, updated_at) \
         VALUES ($1, $2, $3, 0, NOW(), NOW()) \
         ON CONFLICT (cell_output_id) DO UPDATE SET \
            bitcoin_transaction_id = EXCLUDED.bitcoin_transaction_id, \
            lock_type = 0, \
            updated_at = NOW()",
    )
    .bind(btc_tx_id)
    .bind(cand.ckb_transaction_id)
    .bind(cand.cell_output_id)
    .execute(&mut **db_tx)
    .await?;

    Ok(())
}

async fn find_or_create_btc_address(
    db_tx: &mut Transaction<'_, Postgres>,
    address_hash: &str,
    cell_block_ts_ms: i64,
) -> Result<i64> {
    if let Some(id) = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM bitcoin_addresses WHERE address_hash = $1 LIMIT 1",
    )
    .bind(address_hash.as_bytes())
    .fetch_optional(&mut **db_tx)
    .await?
    {
        return Ok(id);
    }
    let created_secs = (cell_block_ts_ms / 1000).max(0);
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO bitcoin_addresses (address_hash, created_at, updated_at) \
         VALUES ($1, (to_timestamp($2) AT TIME ZONE 'UTC'), NOW()) \
         RETURNING id",
    )
    .bind(address_hash.as_bytes())
    .bind(created_secs as f64)
    .fetch_one(&mut **db_tx)
    .await?;
    Ok(id)
}

/// Compute `bitcoin_annotations` (`leap_direction`, `transfer_step`, `tags`) matching
/// `BitcoinTransactionDetectWorker#build_bitcoin_annotations!`.
async fn build_bitcoin_annotations(
    db_tx: &mut Transaction<'_, Postgres>,
    tx_ids: &[i64],
) -> Result<()> {
    for &tx_id in tx_ids {
        // Gather lock_types across inputs and outputs of this tx
        let in_rows = sqlx::query(
            "SELECT co.type_script_id IS NOT NULL AS has_type, bt.lock_type \
             FROM cell_inputs ci \
             JOIN cell_outputs co ON co.id = ci.previous_cell_output_id AND co.status = 1 \
             LEFT JOIN bitcoin_transfers bt ON bt.cell_output_id = co.id \
             WHERE ci.ckb_transaction_id = $1 AND ci.previous_cell_output_id IS NOT NULL",
        )
        .bind(tx_id)
        .fetch_all(&mut **db_tx)
        .await?;

        let out_rows = sqlx::query(
            "SELECT co.type_script_id IS NOT NULL AS has_type, bt.lock_type \
             FROM cell_outputs co \
             LEFT JOIN bitcoin_transfers bt ON bt.cell_output_id = co.id \
             WHERE co.ckb_transaction_id = $1 AND co.status IN (0, 1)",
        )
        .bind(tx_id)
        .fetch_all(&mut **db_tx)
        .await?;

        let mut tags: Vec<String> = Vec::new();
        let mut in_typed: Vec<Option<&'static str>> = Vec::new();
        let mut out_typed: Vec<Option<&'static str>> = Vec::new();

        for r in &in_rows {
            let has_type: bool = r.try_get("has_type")?;
            let lt: Option<i32> = r.try_get("lock_type")?;
            let name = lt.and_then(lock_type_name);
            if let Some(n) = name {
                if !tags.iter().any(|t| t == n) {
                    tags.push(n.to_string());
                }
            }
            if has_type && !in_typed.contains(&name) {
                in_typed.push(name);
            }
        }
        for r in &out_rows {
            let has_type: bool = r.try_get("has_type")?;
            let lt: Option<i32> = r.try_get("lock_type")?;
            let name = lt.and_then(lock_type_name);
            if let Some(n) = name {
                if !tags.iter().any(|t| t == n) {
                    tags.push(n.to_string());
                }
            }
            if has_type && !out_typed.contains(&name) {
                out_typed.push(name);
            }
        }

        if tags.is_empty() {
            continue;
        }
        tags.sort();
        in_typed.sort_by_key(|o| o.unwrap_or("zzz"));
        out_typed.sort_by_key(|o| o.unwrap_or("zzz"));

        let (leap_direction, transfer_step): (Option<i32>, Option<i32>) =
            if in_typed == [Some("rgbpp")] && out_typed == [Some("rgbpp")] {
                (Some(1), Some(0)) // withinBTC, isomorphic
            } else if in_typed == [Some("rgbpp")]
                && (out_typed == [Some("btc_time"), Some("rgbpp")]
                    || out_typed == [Some("btc_time")])
            {
                (Some(0), Some(0)) // in, isomorphic
            } else if in_typed == [Some("btc_time")] {
                (Some(0), Some(1)) // in, unlock
            } else if !in_typed.contains(&Some("rgbpp")) && out_typed.contains(&Some("rgbpp")) {
                (Some(2), Some(0)) // leapoutBTC, isomorphic
            } else {
                (None, None)
            };

        sqlx::query(
            "INSERT INTO bitcoin_annotations \
                (ckb_transaction_id, leap_direction, transfer_step, tags, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, NOW(), NOW()) \
             ON CONFLICT (ckb_transaction_id) DO UPDATE SET \
                leap_direction = EXCLUDED.leap_direction, \
                transfer_step = EXCLUDED.transfer_step, \
                tags = EXCLUDED.tags, \
                updated_at = NOW()",
        )
        .bind(tx_id)
        .bind(leap_direction)
        .bind(transfer_step)
        .bind(&tags)
        .execute(&mut **db_tx)
        .await?;
    }
    Ok(())
}

fn lock_type_name(lt: i32) -> Option<&'static str> {
    match lt {
        0 => Some("rgbpp"),
        1 => Some("btc_time"),
        _ => None,
    }
}

/// Periodic `BitcoinVoutSpentCheckerWorker` replacement (every 2h).
/// Uses durable PG cursor (`sync_watermarks`) instead of Redis `btc:vout:last_request_id`.
pub async fn run_bitcoin_vout_spent_checker<C: BitcoinClient>(
    pool: &PgPool,
    cfg: &Config,
    client: &C,
) -> Result<usize> {
    let desired_limit: i64 = if cfg.net_mode == "mainnet" { 166 } else { 2000 };
    let min_id = cfg.bitcoin_vout_spent_min_id.max(0);
    let stored_cursor = get_watermark(pool, WATERMARK_VOUT_SPENT_CURSOR)
        .await?
        .unwrap_or(min_id);
    let last_id = stored_cursor.max(min_id);

    let rows = sqlx::query(
        "SELECT bv.id, bv.index, btx.txid \
         FROM bitcoin_vouts bv \
         JOIN bitcoin_transactions btx ON btx.id = bv.bitcoin_transaction_id \
         WHERE bv.op_return = false AND bv.consumed_by_id IS NULL AND bv.id > $1 \
         ORDER BY bv.id ASC \
         LIMIT $2",
    )
    .bind(last_id)
    .bind(desired_limit * 2)
    .fetch_all(pool)
    .await?;

    if rows.is_empty() {
        if stored_cursor != min_id {
            set_watermark(pool, WATERMARK_VOUT_SPENT_CURSOR, min_id).await?;
        }
        return Ok(0);
    }

    let mut max_seen_id = last_id;
    let mut unique_pairs: Vec<(String, i32)> = Vec::new();
    let mut seen: HashSet<(String, i32)> = HashSet::new();
    for r in &rows {
        let id: i64 = r.try_get("id")?;
        max_seen_id = max_seen_id.max(id);
        let idx: i32 = r.try_get("index")?;
        let txid_bytes: Vec<u8> = r.try_get("txid")?;
        let Ok(txid) = String::from_utf8(txid_bytes) else {
            continue;
        };
        if seen.insert((txid.clone(), idx)) {
            unique_pairs.push((txid, idx));
            if unique_pairs.len() >= desired_limit as usize {
                break;
            }
        }
    }

    let mut updated_count = 0usize;
    let mut tx_outs_cache: HashMap<String, Vec<Value>> = HashMap::new();

    for (txid, vout_index) in &unique_pairs {
        let outs = if let Some(cached) = tx_outs_cache.get(txid) {
            cached.clone()
        } else {
            match client.get_tx_outs_spent_status(txid).await? {
                Some(v) => {
                    tx_outs_cache.insert(txid.clone(), v.clone());
                    v
                }
                None => continue,
            }
        };

        let Some(matched) = outs
            .iter()
            .find(|o| o.get("vout").and_then(|v| v.as_i64()) == Some(*vout_index as i64))
        else {
            continue;
        };
        let Some(spent_txid) = matched
            .get("txidSpent")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty() && *s != "0000000000000000000000000000000000000000000000000000000000000000")
        else {
            continue;
        };

        // Ensure spent bitcoin_transaction exists
        let consumed_by_btc_id = match sqlx::query_scalar::<_, i64>(
            "SELECT id FROM bitcoin_transactions WHERE txid = $1 LIMIT 1",
        )
        .bind(spent_txid.as_bytes())
        .fetch_optional(pool)
        .await?
        {
            Some(id) => id,
            None => {
                let fetched = client
                    .batch_get_raw_transactions(&[spent_txid.to_string()])
                    .await?;
                let Some(raw) = fetched.get(spent_txid) else {
                    continue;
                };
                let mut tx = pool.begin().await?;
                let id = upsert_bitcoin_transaction(&mut tx, raw, chrono::Utc::now().timestamp_millis()).await?;
                tx.commit().await?;
                id
            }
        };

        // Reconcile binding status for all matching vouts
        let vout_rows = sqlx::query(
            "SELECT bv.id, COALESCE(bv.status, 0) AS vout_status, co.status AS cell_status \
             FROM bitcoin_vouts bv \
             JOIN bitcoin_transactions btx ON btx.id = bv.bitcoin_transaction_id \
             LEFT JOIN cell_outputs co ON co.id = bv.cell_output_id AND co.status IN (0, 1) \
             WHERE btx.txid = $1 AND bv.index = $2 AND bv.op_return = false",
        )
        .bind(txid.as_bytes())
        .bind(*vout_index)
        .fetch_all(pool)
        .await?;

        let statuses: Vec<i16> = vout_rows
            .iter()
            .filter_map(|r| r.try_get::<Option<i16>, _>("cell_status").ok().flatten())
            .collect();
        let all_live = !statuses.is_empty() && statuses.iter().all(|&s| s == 0);

        if all_live {
            let ids: Vec<i64> = vout_rows
                .iter()
                .filter_map(|r| r.try_get("id").ok())
                .collect();
            sqlx::query("UPDATE bitcoin_vouts SET status = 2, updated_at = NOW() WHERE id = ANY($1)")
                .bind(&ids)
                .execute(pool)
                .await?;
            updated_count += ids.len();
        } else {
            for r in &vout_rows {
                let vid: i64 = r.try_get("id")?;
                let vstatus: i32 = r.try_get("vout_status")?;
                let Some(cell_status) = r.try_get::<Option<i16>, _>("cell_status")? else {
                    continue;
                };
                if vstatus == 3 || vstatus == 1 {
                    continue;
                }
                let new_status = if cell_status == 1 { 3i32 } else { 1i32 };
                sqlx::query(
                    "UPDATE bitcoin_vouts SET consumed_by_id = $2, status = $3, updated_at = NOW() WHERE id = $1",
                )
                .bind(vid)
                .bind(consumed_by_btc_id)
                .bind(new_status)
                .execute(pool)
                .await?;
                updated_count += 1;
            }
        }
    }

    set_watermark(pool, WATERMARK_VOUT_SPENT_CURSOR, max_seen_id).await?;
    Ok(updated_count)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_rgbpp_and_btc_time_lock_args() {
        // out_index = 2 (0x02000000), txid LE bytes [0x01, 0x02, ..., 0x20]
        let mut raw = vec![0x02, 0x00, 0x00, 0x00];
        for b in 1u8..=32u8 {
            raw.push(b);
        }
        let hex_args = format!("0x{}", hex::encode(&raw));
        let (oi, txid) = parse_rgbpp_args(&hex_args).unwrap();
        assert_eq!(oi, 2);
        assert_eq!(
            txid,
            "201f1e1d1c1b1a191817161514131211100f0e0d0c0b0a090807060504030201"
        );

        // BTC time lock Molecule table: header 16 bytes, script 4 bytes, after 4 bytes, txid 32 bytes
        let mut mol = Vec::new();
        let total = 16u32 + 4 + 4 + 32;
        mol.extend_from_slice(&total.to_le_bytes());
        mol.extend_from_slice(&16u32.to_le_bytes()); // script_offset
        mol.extend_from_slice(&20u32.to_le_bytes()); // after_offset
        mol.extend_from_slice(&24u32.to_le_bytes()); // txid_offset
        mol.extend_from_slice(&[0u8; 4]); // dummy script
        mol.extend_from_slice(&6u32.to_le_bytes()); // after = 6 confirmations
        for b in 1u8..=32u8 {
            mol.push(b);
        }
        let (after, btxid) = parse_btc_time_lock_args(&format!("0x{}", hex::encode(&mol))).unwrap();
        assert_eq!(after, 6);
        assert_eq!(btxid, txid);
    }
}

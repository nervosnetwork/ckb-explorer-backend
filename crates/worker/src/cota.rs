use crate::watermarks::{get_watermark, set_watermark, set_watermark_in_tx};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use ckb_explorer_core::external::{address_to_lock_hash, bech32_decode, ckb2021_address, payload_script_for_hrp};
use ckb_explorer_core::Config;
use ckb_explorer_syncer::codecs::{compute_token_collection_tags, hex_to_bigdecimal, sanitize_string};
use serde_json::{json, Value};
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::collections::HashSet;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

const WATERMARK_COTA_DETECT: &str = "cota_fetch";
static COTA_CONSECUTIVE_LAG_TICKS: AtomicU32 = AtomicU32::new(0);

fn should_warn_cota_lag(
    idx_n: Option<u64>,
    node_n: Option<u64>,
    sync_n: Option<u64>,
    consecutive_lag: u32,
) -> bool {
    match (idx_n, node_n, sync_n) {
        (Some(a), Some(b), Some(c)) => {
            let spread = a.max(b).max(c) - a.min(b).min(c);
            spread > 2 || consecutive_lag >= 5
        }
        _ => true,
    }
}

/// Mockable CoTA Aggregator JSON-RPC 2.0 client.
#[async_trait]
pub trait CotaRpcClient: Send + Sync {
    async fn call(&self, method: &str, params: Value) -> Result<Value>;
}

pub struct HttpCotaClient {
    url: String,
    client: reqwest::Client,
}

impl HttpCotaClient {
    pub fn from_config(cfg: &Config) -> Option<Self> {
        let url = cfg.cota_aggregator_url.as_ref()?.trim();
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
impl CotaRpcClient for HttpCotaClient {
    async fn call(&self, method: &str, params: Value) -> Result<Value> {
        let body = json!({
            "id": 1,
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        });
        let resp = self
            .client
            .post(&self.url)
            .json(&body)
            .send()
            .await
            .with_context(|| format!("CoTA RPC {method} failed"))?;
        if !resp.status().is_success() {
            return Err(anyhow!(
                "CoTA RPC {method} returned HTTP {}",
                resp.status()
            ));
        }
        let val: Value = resp.json().await?;
        if let Some(err) = val.get("error").filter(|v| !v.is_null()) {
            return Err(anyhow!("CoTA RPC {method} error: {err}"));
        }
        val.get("result")
            .filter(|v| !v.is_null())
            .cloned()
            .ok_or_else(|| anyhow!("CoTA RPC {method} response missing non-null 'result'"))
    }
}

/// Outcome of a single CoTA block-cursor poll step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CotaStepOutcome {
    Idle,
    Processed(usize),
    AggregatorLagging,
}

/// Advance CoTA block cursor by up to `max_blocks` blocks.
/// Stops immediately (without advancing watermark) if CoTA Aggregator has not synced up to the block yet.
pub async fn run_cota_step<C: CotaRpcClient>(
    pool: &PgPool,
    cfg: &Config,
    client: &C,
    max_blocks: i64,
) -> Result<CotaStepOutcome> {
    let tip_num: Option<i64> =
        sqlx::query_scalar("SELECT number FROM blocks ORDER BY number DESC LIMIT 1")
            .fetch_optional(pool)
            .await?;
    let Some(tip) = tip_num else {
        return Ok(CotaStepOutcome::Idle);
    };

    let last_block = match get_watermark(pool, WATERMARK_COTA_DETECT).await? {
        Some(n) => n,
        None => {
            let init = if let Ok(v) = std::env::var("COTA_START_BLOCK") {
                v.trim().parse::<i64>().unwrap_or(tip).min(tip)
            } else {
                // Clamp first-run cutover lookback to at most 10,000 blocks behind tip so an idle
                // CoTA history never triggers an unindexed full 4-table scan or a multi-hour catch-up.
                let min_lookback = tip.saturating_sub(10_000);
                let recent_max: Option<i64> = sqlx::query_scalar(
                    "SELECT MAX(ct.block_number) \
                     FROM ckb_transactions ct \
                     JOIN token_transfers tt ON tt.transaction_id = ct.id \
                     JOIN token_items ti ON ti.id = tt.item_id \
                     JOIN token_collections tc ON tc.id = ti.collection_id \
                     WHERE ct.tx_status = 2 AND ct.block_number >= $1 AND tc.standard = 'cota'",
                )
                .bind(min_lookback)
                .fetch_one(pool)
                .await?;
                recent_max.unwrap_or(tip)
            };
            set_watermark(pool, WATERMARK_COTA_DETECT, init).await?;
            init
        }
    };

    if last_block >= tip {
        return Ok(CotaStepOutcome::Idle);
    }

    // Verify aggregator health (`get_aggregator_info`) before fetching blocks.
    // CoTA Aggregator returns JSON integers (or numeric strings); fail closed if any field is missing
    // or out of sync!
    let info = client.call("get_aggregator_info", json!([])).await?;
    let parse_blk = |k: &str| -> Option<u64> {
        info.get(k)
            .and_then(|v| v.as_u64().or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok())))
    };
    let idx_n = parse_blk("indexer_block_number");
    let node_n = parse_blk("node_block_number");
    let sync_n = parse_blk("syncer_block_number");
    match (idx_n, node_n, sync_n) {
        (Some(a), Some(b), Some(c)) if a == b && b == c => {
            COTA_CONSECUTIVE_LAG_TICKS.store(0, Ordering::Relaxed);
        }
        _ => {
            let consecutive_lag = COTA_CONSECUTIVE_LAG_TICKS
                .fetch_add(1, Ordering::Relaxed)
                .saturating_add(1);
            if should_warn_cota_lag(idx_n, node_n, sync_n, consecutive_lag) {
                tracing::warn!(
                    indexer = ?idx_n,
                    node = ?node_n,
                    syncer = ?sync_n,
                    consecutive_lag,
                    "CoTA aggregator syncers out of sync or missing block numbers; backing off"
                );
            } else {
                tracing::debug!(
                    indexer = ?idx_n,
                    node = ?node_n,
                    syncer = ?sync_n,
                    consecutive_lag,
                    "CoTA aggregator trailing by 1-2 blocks; deferring fetch"
                );
            }
            return Ok(CotaStepOutcome::AggregatorLagging);
        }
    }

    let end_block = (last_block + max_blocks).min(tip);
    let mut processed = 0usize;

    for block_num in (last_block + 1)..=end_block {
        let block_meta: Option<(i64, Vec<u8>)> = sqlx::query_as(
            "SELECT id, block_hash FROM blocks WHERE number = $1 LIMIT 1",
        )
        .bind(block_num)
        .fetch_optional(pool)
        .await?;
        let Some((block_id, block_hash)) = block_meta else {
            break;
        };

        // Quick DB check: query CoTA Aggregator if this block contains cota_registry (9) or cota_regular (10)
        // cells in EITHER outputs OR inputs.
        // Fetch this block's tx_ids FIRST via `ckb_transactions_committed_block_number_idx` so PG can
        // never reverse-plan an EXISTS join into a full `cell_inputs`/`cell_outputs` table scan.
        let tx_ids: Vec<i64> = sqlx::query_scalar(
            "SELECT id FROM ckb_transactions WHERE block_number = $1 AND tx_status = 2",
        )
        .bind(block_num)
        .fetch_all(pool)
        .await?;

        let has_cota: bool = if tx_ids.is_empty() {
            false
        } else {
            let has_out: bool = sqlx::query_scalar(
                "SELECT EXISTS( \
                    SELECT 1 FROM cell_outputs \
                    WHERE status IN (0, 1) AND ckb_transaction_id = ANY($1) AND cell_type IN (9, 10) \
                 )",
            )
            .bind(&tx_ids)
            .fetch_one(pool)
            .await?;
            if has_out {
                true
            } else {
                sqlx::query_scalar(
                    "SELECT EXISTS( \
                        SELECT 1 FROM cell_inputs \
                        WHERE ckb_transaction_id = ANY($1) AND cell_type IN (9, 10) \
                     )",
                )
                .bind(&tx_ids)
                .fetch_one(pool)
                .await?
            }
        };

        if !has_cota {
            let mut db_tx = pool.begin().await?;
            let still_canonical: Option<i64> = sqlx::query_scalar(
                "SELECT id FROM blocks WHERE id = $1 AND number = $2 AND block_hash = $3 FOR KEY SHARE",
            )
            .bind(block_id)
            .bind(block_num)
            .bind(&block_hash)
            .fetch_optional(&mut *db_tx)
            .await?;
            if still_canonical.is_none() {
                break;
            }
            set_watermark_in_tx(&mut db_tx, WATERMARK_COTA_DETECT, block_num).await?;
            db_tx.commit().await?;
            processed += 1;
            continue;
        }

        let res = client
            .call(
                "get_transactions_by_block_number",
                json!({ "block_number": block_num.to_string() }),
            )
            .await?;

        let agg_block = res
            .get("block_number")
            .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
            .unwrap_or(0);
        if agg_block < block_num {
            return Ok(CotaStepOutcome::AggregatorLagging);
        }

        let txs_slice = res
            .get("transactions")
            .and_then(|v| v.as_array())
            .map(|v| v.as_slice())
            .unwrap_or(&[]);
        let committed = import_cota_transactions(
            pool,
            cfg,
            client,
            block_id,
            block_num,
            &block_hash,
            txs_slice,
        )
        .await?;
        if !committed {
            break;
        }
        processed += 1;
    }

    Ok(CotaStepOutcome::Processed(processed))
}

struct PrefetchedCotaCollection {
    name: Option<String>,
    symbol: Option<String>,
    description: Option<String>,
    icon_url: Option<String>,
    issuer_lock_hash: Option<String>,
    mint_tx_hash: Option<String>,
}

async fn prefetch_unknown_cota_collections<C: CotaRpcClient>(
    pool: &PgPool,
    client: &C,
    txs: &[Value],
) -> Result<std::collections::HashMap<String, PrefetchedCotaCollection>> {
    let mut cota_ids: Vec<String> = txs
        .iter()
        .filter_map(|t| t.get("cota_id").and_then(|v| v.as_str()).map(str::to_string))
        .collect();
    cota_ids.sort();
    cota_ids.dedup();
    if cota_ids.is_empty() {
        return Ok(std::collections::HashMap::new());
    }

    let existing: HashSet<String> = sqlx::query_scalar::<_, String>(
        "SELECT sn FROM token_collections WHERE standard = 'cota' AND sn = ANY($1)",
    )
    .bind(&cota_ids)
    .fetch_all(pool)
    .await?
    .into_iter()
    .collect();

    let mut out = std::collections::HashMap::new();
    for cota_id in cota_ids {
        if existing.contains(&cota_id) {
            continue;
        }
        let define_info = client
            .call("get_define_info", json!({ "cota_id": &cota_id }))
            .await
            .with_context(|| format!("CoTA get_define_info({cota_id}) failed"))?;
        let issuer_info = client
            .call("get_issuer_info_by_cota_id", json!({ "cota_id": &cota_id }))
            .await
            .with_context(|| format!("CoTA get_issuer_info_by_cota_id({cota_id}) failed"))?;

        let name = define_info
            .get("name")
            .and_then(|v| v.as_str())
            .map(sanitize_string);
        let symbol = define_info
            .get("symbol")
            .and_then(|v| v.as_str())
            .map(sanitize_string);
        let description = define_info
            .get("description")
            .and_then(|v| v.as_str())
            .map(sanitize_string);
        let icon_url = define_info
            .get("image")
            .and_then(|v| v.as_str())
            .map(sanitize_string);
        let issuer_lock_hash = issuer_info
            .get("lock_hash")
            .and_then(|v| v.as_str())
            .map(str::to_string);

        // Best-effort mint tx lookup BEFORE opening a PG write transaction.
        let mut mint_tx_hash: Option<String> = None;
        for page in 0..100 {
            let Ok(hist) = client
                .call(
                    "get_history_transactions",
                    json!({
                        "cota_id": &cota_id,
                        "token_index": "0x00000000",
                        "page": page,
                        "page_size": 20
                    }),
                )
                .await
            else {
                break;
            };
            let Some(arr) = hist.get("transactions").and_then(|v| v.as_array()) else {
                break;
            };
            if arr.is_empty() {
                break;
            }
            if let Some(mint) = arr.iter().find(|x| {
                x.get("type")
                    .or_else(|| x.get("tx_type"))
                    .and_then(|v| v.as_str())
                    == Some("mint")
            }) {
                mint_tx_hash = mint
                    .get("tx_hash")
                    .and_then(|v| v.as_str())
                    .map(str::to_string);
                break;
            }
            if arr.len() < 20 {
                break;
            }
        }

        out.insert(
            cota_id,
            PrefetchedCotaCollection {
                name,
                symbol,
                description,
                icon_url,
                issuer_lock_hash,
                mint_tx_hash,
            },
        );
    }

    Ok(out)
}

async fn import_cota_transactions<C: CotaRpcClient>(
    pool: &PgPool,
    cfg: &Config,
    client: &C,
    block_id: i64,
    block_num: i64,
    block_hash: &[u8],
    txs: &[Value],
) -> Result<bool> {
    // Pre-fetch all unknown CoTA collection metadata over HTTP BEFORE opening the PG write tx.
    let prefetched = if txs.is_empty() {
        std::collections::HashMap::new()
    } else {
        prefetch_unknown_cota_collections(pool, client, txs).await?
    };

    let mut db_tx = pool.begin().await?;
    let still_canonical: Option<i64> = sqlx::query_scalar(
        "SELECT id FROM blocks WHERE id = $1 AND number = $2 AND block_hash = $3 FOR KEY SHARE",
    )
    .bind(block_id)
    .bind(block_num)
    .bind(block_hash)
    .fetch_optional(&mut *db_tx)
    .await?;
    if still_canonical.is_none() {
        tracing::warn!(
            block_number = block_num,
            "block reverted while cota_fetch RPC was in flight; aborting commit cleanly"
        );
        return Ok(false);
    }

    let mut touched_collections: HashSet<i64> = HashSet::new();

    for t in txs {
        let Some(cota_id) = t.get("cota_id").and_then(|v| v.as_str()) else {
            continue;
        };
        let Some(token_index_hex) = t.get("token_index").and_then(|v| v.as_str()) else {
            continue;
        };
        let Some(tx_hash_hex) = t.get("tx_hash").and_then(|v| v.as_str()) else {
            continue;
        };
        let tx_type = t
            .get("type")
            .or_else(|| t.get("tx_type"))
            .and_then(|v| v.as_str())
            .unwrap_or("transfer");
        let from_addr_str = t.get("from").and_then(|v| v.as_str());
        let to_addr_str = t.get("to").and_then(|v| v.as_str());

        let Ok(tx_hash_bytes) = hex::decode(tx_hash_hex.trim_start_matches("0x")) else {
            continue;
        };
        let ckb_tx_id: Option<i64> = sqlx::query_scalar(
            "SELECT id FROM ckb_transactions WHERE tx_hash = $1 AND tx_status = 2 LIMIT 1",
        )
        .bind(&tx_hash_bytes)
        .fetch_optional(&mut *db_tx)
        .await?;
        let Some(ckb_tx_id) = ckb_tx_id else {
            continue;
        };

        let Some(token_id_bd) = hex_to_bigdecimal(token_index_hex) else {
            continue;
        };
        let to_id = if let Some(a) = to_addr_str.filter(|s| !s.is_empty()) {
            find_or_create_address_by_hash(&mut db_tx, a, cfg.net_mode == "mainnet").await?
        } else {
            None
        };
        let from_id = if let Some(a) = from_addr_str.filter(|s| !s.is_empty()) {
            find_or_create_address_by_hash(&mut db_tx, a, cfg.net_mode == "mainnet").await?
        } else {
            None
        };

        let coll_id =
            find_or_create_cota_collection(&mut db_tx, cfg, cota_id, prefetched.get(cota_id))
                .await?;
        touched_collections.insert(coll_id);

        let coll_id_i32 = i32::try_from(coll_id).context("token_collections.id overflows i32")?;
        let ckb_tx_id_i32 = i32::try_from(ckb_tx_id).context("ckb_transactions.id overflows i32")?;
        let to_id_i32 = to_id
            .map(|id| i32::try_from(id).context("addresses.id overflows i32"))
            .transpose()?;
        let from_id_i32 = from_id
            .map(|id| i32::try_from(id).context("addresses.id overflows i32"))
            .transpose()?;

        let item_id: i64 = sqlx::query_scalar(
            "INSERT INTO token_items (collection_id, token_id, owner_id, status, created_at, updated_at) \
             VALUES ($1, $2, $3, 1, NOW(), NOW()) \
             ON CONFLICT (collection_id, token_id) DO UPDATE SET \
                owner_id = COALESCE(EXCLUDED.owner_id, token_items.owner_id), \
                status = 1, \
                updated_at = NOW() \
             RETURNING id",
        )
        .bind(coll_id_i32)
        .bind(&token_id_bd)
        .bind(to_id_i32)
        .fetch_one(&mut *db_tx)
        .await?;

        let item_id_i32 = i32::try_from(item_id).context("token_items.id overflows i32")?;
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM token_transfers WHERE item_id = $1 AND transaction_id = $2)",
        )
        .bind(item_id_i32)
        .bind(ckb_tx_id_i32)
        .fetch_one(&mut *db_tx)
        .await?;

        if !exists {
            let action = if tx_type == "mint" { 1i32 } else { 0i32 };
            sqlx::query(
                "INSERT INTO token_transfers (item_id, from_id, to_id, transaction_id, action, created_at, updated_at) \
                 VALUES ($1, $2, $3, $4, $5, NOW(), NOW())",
            )
            .bind(item_id_i32)
            .bind(from_id_i32)
            .bind(to_id_i32)
            .bind(ckb_tx_id_i32)
            .bind(action)
            .execute(&mut *db_tx)
            .await?;
        }
    }

    for cid in touched_collections {
        sqlx::query(
            "UPDATE token_collections SET \
                items_count = (SELECT COUNT(*)::integer FROM token_items WHERE collection_id = $1 AND status = 1), \
                holders_count = (SELECT COUNT(DISTINCT owner_id)::integer FROM token_items WHERE collection_id = $1 AND status = 1), \
                updated_at = NOW() \
             WHERE id = $1",
        )
        .bind(cid)
        .execute(&mut *db_tx)
        .await?;
    }

    set_watermark_in_tx(&mut db_tx, WATERMARK_COTA_DETECT, block_num).await?;
    db_tx.commit().await?;
    Ok(true)
}

async fn find_or_create_cota_collection(
    db_tx: &mut Transaction<'_, Postgres>,
    cfg: &Config,
    cota_id: &str,
    meta: Option<&PrefetchedCotaCollection>,
) -> Result<i64> {
    if let Some(id) = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM token_collections WHERE standard = 'cota' AND sn = $1 LIMIT 1",
    )
    .bind(cota_id)
    .fetch_optional(&mut **db_tx)
    .await?
    {
        return Ok(id);
    }

    let name = meta.and_then(|m| m.name.as_deref());
    let symbol = meta.and_then(|m| m.symbol.as_deref());
    let description = meta.and_then(|m| m.description.as_deref());
    let icon_url = meta.and_then(|m| m.icon_url.as_deref());

    let (creator_id, creator_addr): (Option<i32>, Option<String>) =
        if let Some(lh) = meta.and_then(|m| m.issuer_lock_hash.as_deref()) {
            let row = sqlx::query(
                "SELECT id, address_hash FROM addresses WHERE lock_hash = $1 LIMIT 1",
            )
            .bind(lh.as_bytes())
            .fetch_optional(&mut **db_tx)
            .await?;
            if let Some(r) = row {
                let raw_id: i64 = r.try_get("id")?;
                let cid = i32::try_from(raw_id)
                    .map_err(|_| {
                        tracing::warn!(address_id = raw_id, "cota creator_id overflows i32");
                    })
                    .ok();
                let addr = r
                    .try_get::<Option<Vec<u8>>, _>("address_hash")?
                    .and_then(|b| String::from_utf8(b).ok());
                (cid, addr)
            } else {
                (None, None)
            }
        } else {
            (None, None)
        };

    let tags: Vec<String> = if let Some(n) = name.filter(|s| !s.is_empty()) {
        compute_token_collection_tags(n, creator_addr.as_deref(), cfg)
    } else {
        Vec::new()
    };

    let mut cell_id: Option<i32> = None;
    let mut type_script_id: Option<i32> = None;
    if let Some(th) = meta.and_then(|m| m.mint_tx_hash.as_deref()) {
        if let Ok(raw) = hex::decode(th.trim_start_matches("0x")) {
            if let Some(row) = sqlx::query(
                "SELECT id, type_script_id FROM cell_outputs \
                 WHERE tx_hash = $1 AND status IN (0, 1) \
                 ORDER BY id ASC LIMIT 1",
            )
            .bind(&raw)
            .fetch_optional(&mut **db_tx)
            .await?
            {
                let raw_cid: i64 = row.try_get("id")?;
                cell_id = i32::try_from(raw_cid)
                    .map_err(|_| {
                        tracing::warn!(cell_id = raw_cid, "cota cell_id overflows i32");
                    })
                    .ok();
                type_script_id = row
                    .try_get::<Option<i64>, _>("type_script_id")?
                    .and_then(|v| {
                        i32::try_from(v)
                            .map_err(|_| {
                                tracing::warn!(ts_id = v, "cota type_script_id overflows i32");
                            })
                            .ok()
                    });
            }
        }
    }

    let id: i64 = sqlx::query_scalar(
        "INSERT INTO token_collections \
            (standard, sn, name, symbol, description, icon_url, creator_id, cell_id, type_script_id, \
             items_count, holders_count, tags, created_at, updated_at) \
         VALUES ('cota', $1, $2, $3, $4, $5, $6, $7, $8, 0, 0, $9, NOW(), NOW()) \
         ON CONFLICT (sn) DO UPDATE SET \
            name = COALESCE(EXCLUDED.name, token_collections.name), \
            symbol = COALESCE(EXCLUDED.symbol, token_collections.symbol), \
            description = COALESCE(EXCLUDED.description, token_collections.description), \
            icon_url = COALESCE(EXCLUDED.icon_url, token_collections.icon_url), \
            tags = CASE WHEN COALESCE(cardinality(token_collections.tags), 0) = 0 AND cardinality(EXCLUDED.tags) > 0 \
                        THEN EXCLUDED.tags ELSE token_collections.tags END, \
            updated_at = NOW() \
         RETURNING id",
    )
    .bind(cota_id)
    .bind(name)
    .bind(symbol)
    .bind(description)
    .bind(icon_url)
    .bind(creator_id)
    .bind(cell_id)
    .bind(type_script_id)
    .bind(&tags)
    .fetch_one(&mut **db_tx)
    .await?;

    Ok(id)
}

async fn find_or_create_address_by_hash(
    db_tx: &mut Transaction<'_, Postgres>,
    addr: &str,
    is_mainnet: bool,
) -> Result<Option<i64>> {
    let lock_hash = address_to_lock_hash(addr);
    if !lock_hash.starts_with("0x") || lock_hash.len() != 66 {
        return Ok(None);
    }
    if let Some(id) = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM addresses WHERE lock_hash = $1 LIMIT 1",
    )
    .bind(lock_hash.as_bytes())
    .fetch_optional(&mut **db_tx)
    .await?
    {
        return Ok(Some(id));
    }

    let hrp = addr
        .split_once('1')
        .map(|(h, _)| h)
        .unwrap_or(if is_mainnet { "ckb" } else { "ckt" });
    let decoded_script = bech32_decode(addr).and_then(|p| payload_script_for_hrp(hrp, &p));

    let (ckb2021, lock_script_id) = if let Some((ch, ht, args)) = decoded_script {
        let arr: [u8; 32] = ch.as_slice().try_into().unwrap_or([0u8; 32]);
        let full_addr = ckb2021_address(&arr, ht, &args, is_mainnet);
        let ht_str = match ht {
            0 => "data",
            1 => "type",
            2 => "data1",
            4 => "data2",
            _ => "type",
        };
        let args_hex = format!("0x{}", hex::encode(&args));
        let ls_id: i64 = if let Some(existing_ls) = sqlx::query_scalar::<_, i64>(
            "SELECT id FROM lock_scripts WHERE script_hash = $1 LIMIT 1",
        )
        .bind(&lock_hash)
        .fetch_optional(&mut **db_tx)
        .await?
        {
            existing_ls
        } else {
            let inserted: Option<i64> = sqlx::query_scalar(
                "INSERT INTO lock_scripts (args, code_hash, hash_type, script_hash, created_at, updated_at) \
                 VALUES ($1, $2, $3, $4, NOW(), NOW()) \
                 ON CONFLICT (script_hash) DO NOTHING \
                 RETURNING id",
            )
            .bind(&args_hex)
            .bind(&ch)
            .bind(ht_str)
            .bind(&lock_hash)
            .fetch_optional(&mut **db_tx)
            .await?;
            match inserted {
                Some(id) => id,
                None => sqlx::query_scalar(
                    "SELECT id FROM lock_scripts WHERE script_hash = $1 LIMIT 1",
                )
                .bind(&lock_hash)
                .fetch_one(&mut **db_tx)
                .await?,
            }
        };
        (full_addr, Some(ls_id))
    } else {
        (addr.to_string(), None)
    };

    let id: i64 = sqlx::query_scalar(
        "INSERT INTO addresses (address_hash, lock_hash, lock_script_id, block_timestamp, created_at, updated_at) \
         VALUES ($1, $2, $3, 0, NOW(), NOW()) \
         ON CONFLICT (lock_hash) DO UPDATE SET \
            lock_script_id = COALESCE(addresses.lock_script_id, EXCLUDED.lock_script_id), \
            updated_at = NOW() \
         RETURNING id",
    )
    .bind(ckb2021.as_bytes())
    .bind(lock_hash.as_bytes())
    .bind(lock_script_id)
    .fetch_one(&mut **db_tx)
    .await?;
    Ok(Some(id))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cota_lag_warns_only_on_missing_large_or_persistent_lag() {
        assert!(!should_warn_cota_lag(Some(100), Some(100), Some(99), 1));
        assert!(!should_warn_cota_lag(Some(100), Some(100), Some(98), 4));
        assert!(should_warn_cota_lag(Some(100), Some(100), Some(99), 5));
        assert!(should_warn_cota_lag(Some(100), Some(100), Some(97), 1));
        assert!(should_warn_cota_lag(Some(100), None, Some(100), 1));
    }
}

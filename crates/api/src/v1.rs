use crate::csv_export::*;
use crate::dbq::*;
use crate::http::*;
use crate::shaping::*;
use crate::state::AppState;
use axum::{
    extract::{Path, Query, State},
    http::HeaderMap,
    response::{IntoResponse, Response},
    routing::{get, post, put},
    Router,
};
use serde_json::{Map, Value};

fn e(code: i64, title: &str, detail: &str, status: u16) -> Response {
    err(ckb_explorer_core::error::ApiError::new(
        title, detail, code, status,
    ))
}
fn block_err() -> Response {
    e(
        1004,
        "Block Not Found",
        "No block records found by given block hash or number",
        404,
    )
}
fn tx_err() -> Response {
    e(
        1006,
        "Transaction Not Found",
        "No transaction records found by given transaction hash",
        404,
    )
}
fn addr_err() -> Response {
    e(
        1010,
        "Address Not Found",
        "No address found by given address hash or lock hash",
        404,
    )
}
fn udt_err() -> Response {
    e(
        1026,
        "UDT Not Found",
        "No UDT records found by given type hash",
        404,
    )
}

async fn find_block(s: &AppState, id: &str) -> Result<Map<String, Value>, Response> {
    if let Ok(n) = id.parse::<i64>() {
        if let Some(r) = one(s, "blocks", "number", &n.to_string()).await {
            return Ok(r);
        }
        return Err(block_err());
    }
    if id.starts_with("0x") && id.len() == 66 {
        let Some(raw) = hex_bytes(id) else {
            return Err(block_err());
        };
        if let Some(r) = one_bound(
            s,
            "SELECT * FROM blocks WHERE block_hash = $1 LIMIT 1",
            &[bytes(raw)],
        )
        .await
        {
            return Ok(r);
        }
        return Err(block_err());
    }
    Err(e(
        1003,
        "URI parameters is invalid",
        "URI parameters should be a block hash or a block height",
        422,
    ))
}
async fn global_epoch_max_stats(s: &AppState) -> (Value, Value, Value, Value) {
    if let Some(cached) = s.cache_get("epoch_statistics:global_max").await {
        if let Ok(v) = serde_json::from_str::<Value>(&cached) {
            return (
                v.get("largest_block_size").cloned().unwrap_or(Value::Null),
                v.get("max_block_cycles").cloned().unwrap_or(Value::Null),
                v.get("largest_tx_bytes").cloned().unwrap_or(Value::Null),
                v.get("max_tx_cycles").cloned().unwrap_or(Value::Null),
            );
        }
    }
    let row = one_sql(
        s,
        "SELECT MAX(largest_block_size) AS largest_block_size, MAX(max_block_cycles) AS max_block_cycles, MAX(largest_tx_bytes) AS largest_tx_bytes, MAX(max_tx_cycles) AS max_tx_cycles FROM epoch_statistics",
    )
    .await
    .unwrap_or_default();
    let lb = row.get("largest_block_size").cloned().unwrap_or(Value::Null);
    let mbc = row.get("max_block_cycles").cloned().unwrap_or(Value::Null);
    let ltb = row.get("largest_tx_bytes").cloned().unwrap_or(Value::Null);
    let mtc = row.get("max_tx_cycles").cloned().unwrap_or(Value::Null);
    let payload = serde_json::json!({
        "largest_block_size": lb,
        "max_block_cycles": mbc,
        "largest_tx_bytes": ltb,
        "max_tx_cycles": mtc,
    });
    s.cache_put("epoch_statistics:global_max", &payload.to_string(), 600)
        .await;
    (lb, mbc, ltb, mtc)
}

pub(crate) async fn coinbase_extras(s: &AppState, row: &Map<String, Value>) -> (Value, Value, Value, Value) {
    let epoch = get_str(row, "epoch").parse::<i64>().unwrap_or(-1);
    let p = [int(epoch)];
    let (es_opt, (glb, gmc, _, _)) = tokio::join!(
        one_bound(
            s,
            "SELECT largest_block_size, max_block_cycles FROM epoch_statistics WHERE epoch_number = $1 LIMIT 1",
            &p,
        ),
        global_epoch_max_stats(s),
    );
    let lb_epoch = es_opt
        .as_ref()
        .and_then(|es| es.get("largest_block_size").cloned())
        .unwrap_or(Value::Null);
    let mc_epoch = es_opt
        .as_ref()
        .and_then(|es| es.get("max_block_cycles").cloned())
        .unwrap_or(Value::Null);
    (lb_epoch, glb, mc_epoch, gmc)
}

async fn tx_epoch_extras(s: &AppState, tx: &Map<String, Value>) -> (Value, Value, Value, Value) {
    let block_id = get_str(tx, "block_id").parse::<i64>().unwrap_or(-1);
    let p = [int(block_id)];
    let (es_opt, (_, _, glt, gmt)) = tokio::join!(
        one_bound(
            s,
            "SELECT es.largest_tx_bytes, es.max_tx_cycles FROM blocks b JOIN epoch_statistics es ON es.epoch_number = b.epoch WHERE b.id = $1 LIMIT 1",
            &p,
        ),
        global_epoch_max_stats(s),
    );
    let lt_epoch = es_opt
        .as_ref()
        .and_then(|es| es.get("largest_tx_bytes").cloned())
        .unwrap_or(Value::Null);
    let mt_epoch = es_opt
        .as_ref()
        .and_then(|es| es.get("max_tx_cycles").cloned())
        .unwrap_or(Value::Null);
    (lt_epoch, glt, mt_epoch, gmt)
}
async fn find_tx(s: &AppState, hash: &str) -> Result<Map<String, Value>, Response> {
    if !(hash.starts_with("0x") && hash.len() == 66) {
        return Err(e(
            1005,
            "URI parameters is invalid",
            "URI parameters should be a transaction hash",
            422,
        ));
    }
    let Some(raw) = hex_bytes(hash) else {
        return Err(tx_err());
    };
    match one_bound(
        s,
        "SELECT * FROM ckb_transactions WHERE tx_hash = $1 LIMIT 1",
        &[bytes(raw)],
    )
    .await
    {
        Some(r) => Ok(r),
        None => Err(tx_err()),
    }
}
/// Resolve a CKB address (CKB2019 short/full or CKB2021 bech32m), 0x lock_hash,
/// or Bitcoin address to one or more `addresses` rows, matching `Addresses::Explore`.
pub(crate) async fn find_addresses(
    s: &AppState,
    key: &str,
) -> Result<Vec<Map<String, Value>>, Response> {
    if key.starts_with("0x") && key.len() == 66 {
        if let Some(r) = one_bound(
            s,
            "SELECT * FROM addresses WHERE lock_hash = ANY($1) LIMIT 1",
            &[bytes_list(hash_bytea_variants(key))],
        )
        .await
        {
            return Ok(vec![r]);
        }
        return Err(addr_err());
    }
    if key.starts_with("ckb1") || key.starts_with("ckt1") {
        let lock_hash = ckb_explorer_core::external::address_to_lock_hash(key);
        if lock_hash.starts_with("0x") && lock_hash.len() == 66 {
            if let Some(r) = one_bound(
                s,
                "SELECT * FROM addresses WHERE lock_hash = ANY($1) LIMIT 1",
                &[bytes_list(hash_bytea_variants(&lock_hash))],
            )
            .await
            {
                return Ok(vec![r]);
            }
        }
        if let Some(r) = one_bound(
            s,
            "SELECT * FROM addresses WHERE address_hash = $1 LIMIT 1",
            &[bytes(key.as_bytes().to_vec())],
        )
        .await
        {
            return Ok(vec![r]);
        }
        return Err(addr_err());
    }
    // Bitcoin address mapping (e.g. bc1..., tb1..., 1..., 3...)
    let btc_rows = all_bound(
        s,
        "SELECT a.* FROM addresses a JOIN bitcoin_address_mappings m ON m.ckb_address_id = a.id JOIN bitcoin_addresses ba ON ba.id = m.bitcoin_address_id WHERE ba.address_hash = $1 LIMIT 100",
        &[bytes(key.as_bytes().to_vec())],
    )
    .await;
    if !btc_rows.is_empty() {
        return Ok(btc_rows);
    }
    if let Some(r) = one_bound(
        s,
        "SELECT * FROM addresses WHERE address_hash = $1 LIMIT 1",
        &[bytes(key.as_bytes().to_vec())],
    )
    .await
    {
        return Ok(vec![r]);
    }
    Err(addr_err())
}

pub(crate) async fn find_address(s: &AppState, key: &str) -> Result<Map<String, Value>, Response> {
    find_addresses(s, key)
        .await?
        .into_iter()
        .next()
        .ok_or_else(addr_err)
}
const MEGA_ADDRESS_TX_THRESHOLD: i64 = 100_000;

/// Fast address transaction count shared by `/api/v1/addresses/:id` and
/// `/api/v1/address_transactions/:id`:
/// - For mega-addresses (`addresses.ckb_transactions_count >= 100_000`), returns the
///   worker-maintained counter directly (0ms, no RDS scan on millions of `account_books` rows).
/// - Otherwise uses Index-Only Scan (`WHERE address_id = $1`, matching Rails
///   `Address#current_ckb_transactions_count`) cached 15s in Redis, falling back to the
///   stored counter on DB error/timeout instead of `0`.
async fn count_address_txs(s: &AppState, addr: &Map<String, Value>) -> i64 {
    let aid: i64 = get_str(addr, "id").parse().unwrap_or(-1);
    let stored = get_i64(addr, "ckb_transactions_count");
    if aid < 0 || stored >= MEGA_ADDRESS_TX_THRESHOLD {
        return stored;
    }
    let updated_ts = epoch_secs(addr, "updated_at");
    let cache_key = format!("address_tx_count:{aid}:{updated_ts}");
    if let Some(cached) = s.cache_get(&cache_key).await {
        if let Ok(c) = cached.parse::<i64>() {
            return c;
        }
    }
    match count_bound_opt(
        s,
        "SELECT count(*) AS c FROM account_books WHERE address_id = $1",
        &[int(aid)],
    )
    .await
    {
        Some(c) => {
            s.cache_put(&cache_key, &c.to_string(), 15).await;
            c
        }
        None => stored,
    }
}

async fn address_txs(
    s: &AppState,
    addr: &Map<String, Value>,
    page: i64,
    per: i64,
    sort_dir: &str,
) -> (Vec<Map<String, Value>>, i64) {
    let aid: i64 = get_str(addr, "id").parse().unwrap_or(-1);
    let list_sql = format!(
        "SELECT t.*, ab.income AS ab_income FROM ckb_transactions t JOIN account_books ab ON ab.ckb_transaction_id = t.id WHERE ab.address_id = $1 AND ab.block_number IS NOT NULL ORDER BY ab.ckb_transaction_id {sort_dir} LIMIT {} OFFSET {}",
        per,
        (page - 1).max(0) * per
    );
    let p = [int(aid)];
    let (rows, total) = tokio::join!(
        all_bound(s, &list_sql, &p),
        count_address_txs(s, addr),
    );
    (rows, total)
}
fn meta_v1_with_limit(page: i64, per: i64, total: i64, max_limit: i64) -> Value {
    let capped = total.min(max_limit);
    let total_pages = if per > 0 {
        (capped + per - 1) / per
    } else {
        0
    };
    let _ = page;
    serde_json::json!({
        "total": total,
        "page_size": per,
        "total_pages": total_pages,
    })
}
fn txs_json_typed(rows: Vec<Map<String, Value>>, typ: &str, meta: Option<Value>) -> Response {
    let items: Vec<(Value, Value)> = rows
        .iter()
        .map(|r| (row_id(r), tx_list_attrs(r)))
        .collect();
    match meta {
        Some(m) => json(v1_list(items, typ, m)),
        None => json(v1_list_no_meta(items, typ)),
    }
}
async fn txs_preview_json(
    s: &AppState,
    rows: Vec<Map<String, Value>>,
    page: i64,
    per: i64,
    total: i64,
    with_income: bool,
) -> Response {
    txs_preview_json_opts(s, rows, meta_v1(page, per, total), with_income, None).await
}
async fn txs_preview_json_opts(
    s: &AppState,
    rows: Vec<Map<String, Value>>,
    meta: Value,
    with_income: bool,
    address_replace: Option<(&str, &str)>,
) -> Response {
    let mut items = Vec::new();
    for r in &rows {
        let txid: i64 = get_str(r, "id").parse().unwrap_or(-1);
        let is_cellbase = r
            .get("is_cellbase")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let ((is_rgb, is_btc, rgb_txid, rgb_step), (ins_preview, ins_count), (outs_preview, outs_count)) = tokio::join!(
            tx_rgb_flags_pub(s, txid),
            display_cells_paged(s, r, true, Some((10, 0))),
            display_cells_paged(s, r, false, if is_cellbase { None } else { Some((10, 0)) }),
        );
        let ins_count = if is_cellbase { 1 } else { ins_count };
        let income = if with_income {
            r.get("ab_income")
                .and_then(|v| match v {
                    Value::Number(n) => Some(Value::Number(n.clone())),
                    Value::String(st) => st.parse::<i64>().ok().map(|n| Value::Number(n.into())),
                    _ => None,
                })
                .unwrap_or(Value::Null)
        } else {
            Value::Null
        };
        items.push((
            row_id(r),
            tx_preview_attrs(
                r,
                ins_preview,
                outs_preview,
                ins_count,
                outs_count,
                income,
                is_rgb,
                is_btc,
                rgb_txid,
                rgb_step,
            ),
        ));
    }
    let body_val = v1_list(items, "ckb_transactions", meta);
    if let Some((from_addr, to_addr)) = address_replace {
        if !from_addr.is_empty() && from_addr != to_addr {
            if let Ok(mut raw) = serde_json::to_string(&body_val) {
                raw = raw.replace(from_addr, to_addr);
                let mut resp = (axum::http::StatusCode::OK, raw).into_response();
                resp.headers_mut().insert(
                    axum::http::header::CONTENT_TYPE,
                    axum::http::HeaderValue::from_static(JSON_API_CONTENT_TYPE),
                );
                return resp;
            }
        }
    }
    json(body_val)
}
async fn txs_json(
    s: &AppState,
    rows: Vec<Map<String, Value>>,
    page: i64,
    per: i64,
    total: i64,
) -> Response {
    txs_preview_json(s, rows, page, per, total, false).await
}

fn decimal_capacity_str(m: &Map<String, Value>, k: &str) -> Value {
    let raw = get_str(m, k);
    if raw.is_empty() {
        return Value::String("0".into());
    }
    Value::String(trim_decimal_str(&raw))
}

fn i64_or_zero(m: &Map<String, Value>, k: &str) -> i64 {
    get_str(m, k).parse().unwrap_or(0)
}

struct CellEnrichment {
    lock_scripts: std::collections::HashMap<String, Map<String, Value>>,
    type_scripts: std::collections::HashMap<String, Map<String, Value>>,
    deployed_ids: std::collections::HashSet<String>,
    bitcoin_vouts: std::collections::HashMap<String, Map<String, Value>>,
    udts_by_type_hash: std::collections::HashMap<String, Map<String, Value>>,
    collections_by_sn: std::collections::HashMap<String, Map<String, Value>>,
    token_items_by_ts: std::collections::HashMap<String, Map<String, Value>>,
    cell_data: std::collections::HashMap<String, String>,
    omiga_infos: std::collections::HashMap<(String, String, String), Map<String, Value>>,
    /// For `m_nft_token`: maps class_args (`type_script.args[0..50]`) -> (class_name, total, class_script_hash).
    m_nft_classes: std::collections::HashMap<String, (String, u32, String)>,
    /// For `nrc_721_token`: maps `type_hash` -> pre-built `nrc_721_nft_info` JSON.
    nrc_721_tokens: std::collections::HashMap<String, Value>,
    /// For `nrc_721_factory`: maps `(code_hash, hash_type, args)` -> factory `symbol`.
    nrc_721_factories: std::collections::HashMap<(String, String, String), Value>,
    /// For Fiber funding cells: maps `cell_output_id` -> `(node1, node2)` from `fiber_graph_channels` (with_deleted).
    fiber_channels: std::collections::HashMap<String, (String, String)>,
}

fn script_to_node(r: &Map<String, Value>) -> Value {
    serde_json::json!({
        "args": r.get("args").cloned().unwrap_or(Value::Null),
        "code_hash": r.get("code_hash").cloned().unwrap_or(Value::Null),
        "hash_type": r.get("hash_type").cloned().unwrap_or(Value::Null),
    })
}

fn cell_type_str(co: &Map<String, Value>) -> String {
    co.get("cell_type")
        .and_then(|v| enum_name("cell_type", v).or_else(|| Some(v.clone())))
        .and_then(|v| v.as_str().map(String::from))
        .unwrap_or_else(|| "normal".to_string())
}

fn compute_cell_tags(
    cfg: &ckb_explorer_core::Config,
    lock_script: Option<&Map<String, Value>>,
    is_deployed: bool,
) -> Value {
    let mut tags: Vec<Value> = Vec::new();
    let (code_hash, hash_type, args) = if let Some(ls) = lock_script {
        (
            get_str(ls, "code_hash"),
            get_str(ls, "hash_type"),
            get_str(ls, "args"),
        )
    } else {
        (String::new(), String::new(), String::new())
    };
    if let Some(fh) = cfg.fiber_funding_code_hash.as_deref() {
        if !fh.is_empty() && code_hash == fh {
            tags.push(Value::String("fiber".into()));
        }
    }
    if is_deployed {
        tags.push(Value::String("deployment".into()));
    }
    let is_multisig = (cfg.multisig_code_hash.as_deref() == Some(code_hash.as_str())
        && hash_type == "data1")
        || (cfg.secp_multisig_cell_type_hash.as_deref() == Some(code_hash.as_str())
            && hash_type == "type");
    if is_multisig {
        tags.push(Value::String("multisig".into()));
        if args.len() == (28 * 2) + 2 {
            tags.push(Value::String("multisig_time_lock".into()));
        }
    }
    if hash_type == "type" && cfg.btc_time_code_hash.iter().any(|h| h == &code_hash) {
        tags.push(Value::String("btc_time_lock".into()));
    }
    Value::Array(tags)
}

async fn fetch_cell_enrichment(
    s: &AppState,
    cells: &[&Map<String, Value>],
    always_load_cell_data: bool,
) -> CellEnrichment {
    let mut cell_ids = Vec::new();
    let mut ls_ids = Vec::new();
    let mut ts_ids = Vec::new();
    let mut udt_type_hashes = Vec::new();
    let mut spore_cluster_sns = Vec::new();
    let mut spore_item_ts_ids = Vec::new();
    let mut data_cell_ids = Vec::new();
    let mut want_omiga_info = false;
    let mut want_m_nft_token_ts_ids = Vec::new();
    let mut want_nrc_721_token_ths = Vec::new();
    let mut want_nrc_721_factory = false;

    for co in cells {
        let cid = get_str(co, "id");
        if !cid.is_empty() {
            cell_ids.push(cid.clone());
        }
        let lsid = get_str(co, "lock_script_id");
        if !lsid.is_empty() {
            ls_ids.push(lsid);
        }
        let tsid = get_str(co, "type_script_id");
        if !tsid.is_empty() {
            ts_ids.push(tsid.clone());
        }
        let ct = cell_type_str(co);
        match ct.as_str() {
            "udt" | "xudt" | "xudt_compatible" | "ssri" | "omiga_inscription" => {
                let th = get_str(co, "type_hash");
                if !th.is_empty() {
                    udt_type_hashes.push(th);
                }
            }
            "spore_cluster" => {
                let th = get_str(co, "type_hash");
                if !th.is_empty() {
                    spore_cluster_sns.push(th);
                }
            }
            "spore_cell" | "did_cell" => {
                if !tsid.is_empty() {
                    spore_item_ts_ids.push(tsid);
                }
                if !cid.is_empty() {
                    data_cell_ids.push(cid.clone());
                }
            }
            "omiga_inscription_info" => {
                want_omiga_info = true;
            }
            "m_nft_issuer" | "m_nft_class" if !cid.is_empty() => {
                data_cell_ids.push(cid.clone());
            }
            "m_nft_token" if !tsid.is_empty() => {
                want_m_nft_token_ts_ids.push(tsid);
            }
            "nrc_721_token" => {
                let th = get_str(co, "type_hash");
                if !th.is_empty() {
                    want_nrc_721_token_ths.push(th);
                }
            }
            "nrc_721_factory" => {
                want_nrc_721_factory = true;
            }
            _ => {}
        }
        if always_load_cell_data && !cid.is_empty() {
            data_cell_ids.push(cid);
        }
    }

    let ls_fut = async {
        if ls_ids.is_empty() {
            return std::collections::HashMap::new();
        }
        all_bound(
            s,
            "SELECT id, args, code_hash, hash_type FROM lock_scripts WHERE id = ANY($1)",
            &[int_list(&ls_ids)],
        )
        .await
        .into_iter()
        .map(|r| (get_str(&r, "id"), r))
        .collect()
    };
    let ts_fut = async {
        if ts_ids.is_empty() {
            return std::collections::HashMap::new();
        }
        all_bound(
            s,
            "SELECT id, args, code_hash, hash_type FROM type_scripts WHERE id = ANY($1)",
            &[int_list(&ts_ids)],
        )
        .await
        .into_iter()
        .map(|r| (get_str(&r, "id"), r))
        .collect()
    };
    let deployed_fut = async {
        if cell_ids.is_empty() {
            return std::collections::HashSet::new();
        }
        all_bound(
            s,
            "SELECT deployed_cell_output_id FROM contracts WHERE deployed_cell_output_id = ANY($1)",
            &[int_list(&cell_ids)],
        )
        .await
        .into_iter()
        .map(|r| get_str(&r, "deployed_cell_output_id"))
        .collect()
    };
    let vouts_fut = async {
        if cell_ids.is_empty() {
            return std::collections::HashMap::new();
        }
        all_bound(
            s,
            "SELECT bv.cell_output_id, bv.index, bv.status, bt.txid, ba.address_hash, cbt.txid AS consumed_txid FROM bitcoin_vouts bv JOIN bitcoin_transactions bt ON bt.id = bv.bitcoin_transaction_id LEFT JOIN bitcoin_addresses ba ON ba.id = bv.bitcoin_address_id LEFT JOIN bitcoin_transactions cbt ON cbt.id = bv.consumed_by_id WHERE bv.cell_output_id = ANY($1)",
            &[int_list(&cell_ids)],
        )
        .await
        .into_iter()
        .map(|r| (get_str(&r, "cell_output_id"), r))
        .collect()
    };
    let udts_fut = async {
        if udt_type_hashes.is_empty() {
            return std::collections::HashMap::new();
        }
        all_bound(
            s,
            "SELECT type_hash, symbol, full_name, decimal, published FROM udts WHERE type_hash = ANY($1) AND (published = true OR udt_type = 4)",
            &[text_list(&udt_type_hashes)],
        )
        .await
        .into_iter()
        .map(|r| (get_str(&r, "type_hash"), r))
        .collect()
    };
    let colls_fut = async {
        if spore_cluster_sns.is_empty() {
            return std::collections::HashMap::new();
        }
        all_bound(
            s,
            "SELECT sn, name FROM token_collections WHERE sn = ANY($1)",
            &[text_list(&spore_cluster_sns)],
        )
        .await
        .into_iter()
        .map(|r| (get_str(&r, "sn"), r))
        .collect()
    };
    let items_fut = async {
        if spore_item_ts_ids.is_empty() {
            return std::collections::HashMap::new();
        }
        all_bound(
            s,
            "SELECT ti.type_script_id, ti.token_id, tc.name AS cluster_name, tc.sn AS collection_sn FROM token_items ti LEFT JOIN token_collections tc ON tc.id = ti.collection_id WHERE ti.type_script_id = ANY($1)",
            &[int_list(&spore_item_ts_ids)],
        )
        .await
        .into_iter()
        .map(|r| (get_str(&r, "type_script_id"), r))
        .collect()
    };
    let data_fut = async {
        if data_cell_ids.is_empty() {
            return std::collections::HashMap::new();
        }
        all_bound(
            s,
            "SELECT cell_output_id, data FROM cell_data WHERE cell_output_id = ANY($1)",
            &[int_list(&data_cell_ids)],
        )
        .await
        .into_iter()
        .map(|r| {
            let cid = get_str(&r, "cell_output_id");
            let d = get_str(&r, "data");
            (cid, if d.is_empty() { "0x".to_string() } else { d })
        })
        .collect()
    };

    let (
        lock_scripts,
        type_scripts,
        deployed_ids,
        bitcoin_vouts,
        udts_by_type_hash,
        collections_by_sn,
        token_items_by_ts,
        cell_data,
    ) = tokio::join!(
        ls_fut,
        ts_fut,
        deployed_fut,
        vouts_fut,
        udts_fut,
        colls_fut,
        items_fut,
        data_fut
    );

    let mut omiga_infos = std::collections::HashMap::new();
    if want_omiga_info {
        let rows = all(
            s,
            "SELECT code_hash, hash_type, args, symbol, name, decimal FROM omiga_inscription_infos LIMIT 5000",
        )
        .await;
        for r in rows {
            let k = (
                get_str(&r, "code_hash"),
                get_str(&r, "hash_type"),
                get_str(&r, "args"),
            );
            omiga_infos.insert(k, r);
        }
    }

    let mut m_nft_classes = std::collections::HashMap::new();
    if !want_m_nft_token_ts_ids.is_empty() {
        let mut class_args_set = Vec::new();
        for tsid in &want_m_nft_token_ts_ids {
            if let Some(ts) = type_scripts.get(tsid) {
                let args = get_str(ts, "args");
                if args.len() >= 50 {
                    let prefix = args[..50].to_string();
                    if !class_args_set.contains(&prefix) {
                        class_args_set.push(prefix);
                    }
                }
            }
        }
        if !class_args_set.is_empty() {
            if let Some(ch_bytes) = hex_bytes(&s.cfg.token_class_script_code_hash) {
                let cls_ts_rows = all_bound(
                    s,
                    "SELECT id, args, script_hash FROM type_scripts WHERE code_hash = $1 AND args = ANY($2)",
                    &[bytes(ch_bytes), text_list(&class_args_set)],
                )
                .await;
                for cts in &cls_ts_rows {
                    let cts_id: i64 = get_str(cts, "id").parse().unwrap_or(-1);
                    let cls_cell = one_bound(
                        s,
                        "SELECT cd.data FROM cell_outputs co JOIN cell_data cd ON cd.cell_output_id = co.id WHERE co.type_script_id = $1 AND co.status IN (0, 2) ORDER BY co.id DESC LIMIT 1",
                        &[int(cts_id)],
                    )
                    .await;
                    let cls_cell = match cls_cell {
                        Some(r) => Some(r),
                        None => {
                            one_bound(
                                s,
                                "SELECT cd.data FROM cell_outputs_dead co JOIN cell_data cd ON cd.cell_output_id = co.id WHERE co.type_script_id = $1 ORDER BY co.id DESC LIMIT 1",
                                &[int(cts_id)],
                            )
                            .await
                        }
                    };
                    if let Some(cd) = cls_cell {
                        let (name, total) = parse_m_nft_class_data(&get_str(&cd, "data"));
                        m_nft_classes.insert(
                            get_str(cts, "args"),
                            (name, total, get_str(cts, "script_hash")),
                        );
                    }
                }
            }
        }
    }

    let mut nrc_721_tokens = std::collections::HashMap::new();
    if !want_nrc_721_token_ths.is_empty() {
        let rows = all_bound(
            s,
            "SELECT u.type_hash, nfc.symbol AS factory_symbol, nfc.code_hash, nfc.hash_type AS nfc_hash_type, nfc.args AS nfc_args, ua.nft_token_id, ua.decimal AS ua_decimal \
             FROM udts u \
             LEFT JOIN nrc_factory_cells nfc ON nfc.id = u.nrc_factory_cell_id \
             LEFT JOIN LATERAL (SELECT nft_token_id, decimal FROM udt_accounts WHERE udt_id = u.id LIMIT 1) ua ON true \
             WHERE u.type_hash = ANY($1)",
            &[text_list(&want_nrc_721_token_ths)],
        )
        .await;
        // `nrc_factory_cells.code_hash` stores ASCII "0x..." bytes while `type_scripts.code_hash`
        // uses `:ckb_hash` (32 raw bytes); keep column named `code_hash` so `db::decode_bytea_col`
        // decodes ASCII "0x..." properly, then match via `hash_bytea_variants`.
        let mut factory_script_hashes: std::collections::HashMap<(String, String, String), Value> =
            std::collections::HashMap::new();
        for r in &rows {
            let ch = get_str(r, "code_hash");
            let ht = get_str(r, "nfc_hash_type");
            let args = get_str(r, "nfc_args");
            if ch.is_empty() {
                continue;
            }
            let key = (ch.clone(), ht.clone(), args.clone());
            if factory_script_hashes.contains_key(&key) {
                continue;
            }
            let sh = one_bound(
                s,
                "SELECT script_hash FROM type_scripts WHERE code_hash = ANY($1) AND hash_type = $2 AND args = $3 LIMIT 1",
                &[bytes_list(hash_bytea_variants(&ch)), txt(&ht), txt(&args)],
            )
            .await
            .and_then(|x| x.get("script_hash").cloned())
            .unwrap_or(Value::Null);
            factory_script_hashes.insert(key, sh);
        }
        for r in rows {
            let th = get_str(&r, "type_hash");
            let coll_th = factory_script_hashes
                .get(&(
                    get_str(&r, "code_hash"),
                    get_str(&r, "nfc_hash_type"),
                    get_str(&r, "nfc_args"),
                ))
                .cloned()
                .unwrap_or(Value::Null);
            let info = hash_value_to_s(serde_json::json!({
                "symbol": r.get("factory_symbol").cloned().unwrap_or(Value::Null),
                "amount": r.get("nft_token_id").cloned().unwrap_or(Value::Null),
                "decimal": r.get("ua_decimal").cloned().unwrap_or(Value::Null),
                "type_hash": th,
                "published": true,
                "collection": {
                    "type_hash": coll_th,
                },
            }));
            nrc_721_tokens.insert(th, info);
        }
    }

    let mut nrc_721_factories = std::collections::HashMap::new();
    if want_nrc_721_factory {
        let rows = all(
            s,
            "SELECT code_hash, hash_type, args, symbol FROM nrc_factory_cells LIMIT 2000",
        )
        .await;
        for r in rows {
            let k = (
                get_str(&r, "code_hash"),
                get_str(&r, "hash_type"),
                get_str(&r, "args"),
            );
            nrc_721_factories.insert(k, r.get("symbol").cloned().unwrap_or(Value::Null));
        }
    }

    let mut fiber_channels = std::collections::HashMap::new();
    if let Some(fch) = s.cfg.fiber_funding_code_hash.as_deref() {
        let fiber_cell_ids: Vec<String> = cells
            .iter()
            .filter_map(|co| {
                let lsid = get_str(co, "lock_script_id");
                let ls = lock_scripts.get(&lsid)?;
                if get_str(ls, "code_hash").eq_ignore_ascii_case(fch) {
                    let cid = get_str(co, "id");
                    if !cid.is_empty() {
                        return Some(cid);
                    }
                }
                None
            })
            .collect();
        if !fiber_cell_ids.is_empty() {
            let frows = all_bound(
                s,
                "SELECT cell_output_id, node1, node2 FROM fiber_graph_channels WHERE cell_output_id = ANY($1)",
                &[int_list(&fiber_cell_ids)],
            )
            .await;
            for fr in frows {
                let cid = get_str(&fr, "cell_output_id");
                if !cid.is_empty() {
                    fiber_channels.insert(cid, (get_str(&fr, "node1"), get_str(&fr, "node2")));
                }
            }
        }
    }

    CellEnrichment {
        lock_scripts,
        type_scripts,
        deployed_ids,
        bitcoin_vouts,
        udts_by_type_hash,
        collections_by_sn,
        token_items_by_ts,
        cell_data,
        omiga_infos,
        m_nft_classes,
        nrc_721_tokens,
        nrc_721_factories,
        fiber_channels,
    }
}

fn udt_amount_str(co: &Map<String, Value>) -> String {
    let raw = get_str(co, "udt_amount");
    if raw.is_empty() {
        String::new()
    } else {
        trim_decimal_str(&raw)
    }
}

fn build_udt_info_val(co: &Map<String, Value>, enr: &CellEnrichment) -> Value {
    let th = get_str(co, "type_hash");
    let udt = enr.udts_by_type_hash.get(&th);
    hash_value_to_s(serde_json::json!({
        "symbol": udt.and_then(|u| u.get("symbol")).cloned().unwrap_or(Value::Null),
        "amount": udt_amount_str(co),
        "decimal": udt.and_then(|u| u.get("decimal")).cloned().unwrap_or(Value::Null),
        "type_hash": co.get("type_hash").cloned().unwrap_or(Value::Null),
        "published": udt.and_then(|u| u.get("published")).and_then(|v| v.as_bool()).unwrap_or(false),
    }))
}

fn build_cota_info_val(co: &Map<String, Value>, code_hash: &str) -> Value {
    hash_value_to_s(serde_json::json!({
        "symbol": "",
        "amount": udt_amount_str(co),
        "decimal": "",
        "type_hash": co.get("type_hash").cloned().unwrap_or(Value::Null),
        "published": "true",
        "code_hash": code_hash,
    }))
}

fn build_dob_info_val(co: &Map<String, Value>, ct: &str, enr: &CellEnrichment, include_data: bool) -> Value {
    let mut info = if ct == "spore_cluster" {
        let th = get_str(co, "type_hash");
        let tc = enr.collections_by_sn.get(&th);
        hash_value_to_s(serde_json::json!({
            "cluster_name": tc.and_then(|c| c.get("name")).cloned().unwrap_or(Value::Null),
            "published": tc.is_some(),
            "type_hash": co.get("type_hash").cloned().unwrap_or(Value::Null),
        }))
    } else {
        let tsid = get_str(co, "type_script_id");
        if let Some(ti) = enr.token_items_by_ts.get(&tsid) {
            hash_value_to_s(serde_json::json!({
                "cluster_name": ti.get("cluster_name").cloned().unwrap_or(Value::Null),
                "token_id": ti.get("token_id").cloned().unwrap_or(Value::Null),
                "collection": {
                    "type_hash": ti.get("collection_sn").cloned().unwrap_or(Value::Null),
                },
                "published": true,
            }))
        } else {
            serde_json::json!({})
        }
    };
    if include_data && matches!(ct, "did_cell" | "spore_cell") {
        let cid = get_str(co, "id");
        let d = enr
            .cell_data
            .get(&cid)
            .cloned()
            .unwrap_or_else(|| "0x".to_string());
        if let Value::Object(ref mut m) = info {
            m.insert("data".into(), Value::String(d));
        }
    }
    info
}

fn build_omiga_info_val(co: &Map<String, Value>, ct: &str, enr: &CellEnrichment) -> Value {
    if ct == "omiga_inscription_info" {
        let tsid = get_str(co, "type_script_id");
        let info = enr.type_scripts.get(&tsid).and_then(|ts| {
            let k = (
                get_str(ts, "code_hash"),
                get_str(ts, "hash_type"),
                get_str(ts, "args"),
            );
            enr.omiga_infos.get(&k)
        });
        let dec_val = info
            .and_then(|i| i.get("decimal"))
            .and_then(|v| match v {
                Value::String(s) if !s.is_empty() => Some(Value::String(trim_decimal_str(s))),
                Value::Number(n) => Some(Value::String(n.to_string())),
                _ => None,
            })
            .unwrap_or(Value::Null);
        hash_value_to_s(serde_json::json!({
            "symbol": info.and_then(|i| i.get("symbol")).cloned().unwrap_or(Value::Null),
            "name": info.and_then(|i| i.get("name")).cloned().unwrap_or(Value::Null),
            "decimal": dec_val,
            "amount": 0,
        }))
    } else {
        let th = get_str(co, "type_hash");
        let udt = enr.udts_by_type_hash.get(&th);
        hash_value_to_s(serde_json::json!({
            "symbol": udt.and_then(|u| u.get("symbol")).cloned().unwrap_or(Value::Null),
            "name": udt.and_then(|u| u.get("full_name")).cloned().unwrap_or(Value::Null),
            "decimal": udt.and_then(|u| u.get("decimal")).cloned().unwrap_or(Value::Null),
            "amount": udt_amount_str(co),
            "type_hash": co.get("type_hash").cloned().unwrap_or(Value::Null),
        }))
    }
}

pub(crate) fn parse_m_nft_issuer_name(data_hex: &str) -> String {
    let raw = hex::decode(data_hex.strip_prefix("0x").unwrap_or(data_hex)).unwrap_or_default();
    if raw.len() <= 11 {
        return String::new();
    }
    let s = String::from_utf8_lossy(&raw[11..]).replace('\0', "");
    serde_json::from_str::<Value>(&s)
        .ok()
        .and_then(|v| v.get("name").and_then(|n| n.as_str()).map(String::from))
        .unwrap_or_default()
}

pub(crate) fn parse_m_nft_class_data(data_hex: &str) -> (String, u32) {
    let raw = hex::decode(data_hex.strip_prefix("0x").unwrap_or(data_hex)).unwrap_or_default();
    if raw.len() < 12 {
        return (String::new(), 0);
    }
    let total = u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]);
    let name_len = u16::from_be_bytes([raw[10], raw[11]]) as usize;
    let name = if raw.len() >= 12 + name_len {
        String::from_utf8_lossy(&raw[12..12 + name_len]).replace('\0', "")
    } else {
        String::new()
    };
    (name, total)
}

fn build_m_nft_info_val(co: &Map<String, Value>, ct: &str, enr: &CellEnrichment) -> Value {
    match ct {
        "m_nft_issuer" => {
            let cid = get_str(co, "id");
            let data = enr.cell_data.get(&cid).map(|s| s.as_str()).unwrap_or("");
            hash_value_to_s(serde_json::json!({
                "issuer_name": parse_m_nft_issuer_name(data),
            }))
        }
        "m_nft_class" => {
            let cid = get_str(co, "id");
            let data = enr.cell_data.get(&cid).map(|s| s.as_str()).unwrap_or("");
            let (name, total) = parse_m_nft_class_data(data);
            hash_value_to_s(serde_json::json!({
                "class_name": name,
                "total": total,
                "type_hash": co.get("type_hash").cloned().unwrap_or(Value::Null),
            }))
        }
        "m_nft_token" => {
            let tsid = get_str(co, "type_script_id");
            if let Some(ts) = enr.type_scripts.get(&tsid) {
                let args = get_str(ts, "args");
                if args.len() >= 50 {
                    let prefix = &args[..50];
                    if let Some((cls_name, total, cls_th)) = enr.m_nft_classes.get(prefix) {
                        return hash_value_to_s(serde_json::json!({
                            "class_name": cls_name,
                            "token_id": &args[50..],
                            "total": total,
                            "collection": { "type_hash": cls_th },
                        }));
                    }
                }
            }
            hash_value_to_s(serde_json::json!({
                "class_name": "",
                "token_id": Value::Null,
                "total": "",
            }))
        }
        _ => serde_json::json!({}),
    }
}

fn build_nrc_721_info_val(co: &Map<String, Value>, ct: &str, enr: &CellEnrichment) -> Value {
    let th = get_str(co, "type_hash");
    if ct == "nrc_721_factory" {
        let tsid = get_str(co, "type_script_id");
        let sym = enr
            .type_scripts
            .get(&tsid)
            .and_then(|ts| {
                let k = (
                    get_str(ts, "code_hash"),
                    get_str(ts, "hash_type"),
                    get_str(ts, "args"),
                );
                enr.nrc_721_factories.get(&k).cloned()
            })
            .unwrap_or(Value::Null);
        hash_value_to_s(serde_json::json!({
            "symbol": sym,
            "amount": udt_amount_str(co),
            "decimal": "",
            "type_hash": th,
            "published": true,
        }))
    } else if let Some(info) = enr.nrc_721_tokens.get(&th) {
        info.clone()
    } else {
        hash_value_to_s(serde_json::json!({
            "symbol": Value::Null,
            "amount": Value::Null,
            "decimal": Value::Null,
            "type_hash": th,
            "published": true,
            "collection": { "type_hash": Value::Null },
        }))
    }
}

fn merge_display_cell_extras(
    obj: &mut Map<String, Value>,
    co: &Map<String, Value>,
    enr: &CellEnrichment,
    cfg: &ckb_explorer_core::Config,
    is_output: bool,
) {
    let ct = cell_type_str(co);
    match ct.as_str() {
        "udt" => {
            let info = build_udt_info_val(co, enr);
            obj.insert("udt_info".into(), info.clone());
            obj.insert("extra_info".into(), info);
        }
        "xudt" => {
            let info = build_udt_info_val(co, enr);
            obj.insert("xudt_info".into(), info.clone());
            obj.insert("extra_info".into(), info);
        }
        "xudt_compatible" => {
            let info = build_udt_info_val(co, enr);
            obj.insert("xudt_compatible_info".into(), info.clone());
            obj.insert("extra_info".into(), info);
        }
        "ssri" => {
            let info = build_udt_info_val(co, enr);
            obj.insert("ssri_info".into(), info.clone());
            obj.insert("extra_info".into(), info);
        }
        "cota_registry" if is_output => {
            let info = build_cota_info_val(co, &cfg.cota_registry_code_hash);
            obj.insert("cota_registry_info".into(), info.clone());
            obj.insert("extra_info".into(), info);
        }
        "cota_regular" if is_output => {
            let info = build_cota_info_val(co, &cfg.cota_regular_code_hash);
            obj.insert("cota_regular_info".into(), info.clone());
            obj.insert("extra_info".into(), info);
        }
        "spore_cluster" | "spore_cell" | "did_cell" => {
            let info = build_dob_info_val(co, &ct, enr, true);
            obj.insert("dob_info".into(), info.clone());
            obj.insert("extra_info".into(), info);
        }
        "omiga_inscription_info" | "omiga_inscription" => {
            let info = build_omiga_info_val(co, &ct, enr);
            obj.insert("omiga_inscription_info".into(), info.clone());
            obj.insert("extra_info".into(), info);
        }
        "m_nft_issuer" | "m_nft_class" | "m_nft_token" => {
            let info = build_m_nft_info_val(co, &ct, enr);
            obj.insert("m_nft_info".into(), info.clone());
            obj.insert("extra_info".into(), info);
        }
        "nrc_721_token" | "nrc_721_factory" => {
            let info = build_nrc_721_info_val(co, &ct, enr);
            obj.insert("nrc_721_token_info".into(), info.clone());
            obj.insert("extra_info".into(), info);
        }
        _ => {}
    }
    let cid = get_str(co, "id");
    if let Some(bv) = enr.bitcoin_vouts.get(&cid) {
        let status_val = bv
            .get("status")
            .and_then(|v| enum_name("bitcoin_vout_status", v).or_else(|| Some(v.clone())))
            .unwrap_or(Value::String("bound".into()));
        obj.insert(
            "rgb_info".into(),
            hash_value_to_s(serde_json::json!({
                "txid": bv.get("txid").cloned().unwrap_or(Value::Null),
                "index": bv.get("index").cloned().unwrap_or(Value::Null),
                "address": bv.get("address_hash").cloned().unwrap_or(Value::Null),
                "status": status_val,
                "consumed_txid": bv.get("consumed_txid").cloned().unwrap_or(Value::Null),
            })),
        );
    }
    if let Some(fch) = cfg.fiber_funding_code_hash.as_deref() {
        let lsid = get_str(co, "lock_script_id");
        if enr
            .lock_scripts
            .get(&lsid)
            .is_some_and(|ls| get_str(ls, "code_hash").eq_ignore_ascii_case(fch))
        {
            let info = enr
                .fiber_channels
                .get(&cid)
                .map(|(n1, n2)| serde_json::json!({ "node1": n1, "node2": n2 }))
                .unwrap_or(Value::Null);
            obj.insert("fiber_graph_channel_info".into(), info);
        }
    }
}

fn cell_output_serializer_attrs(
    co: &Map<String, Value>,
    enr: &CellEnrichment,
    block_numbers: &std::collections::HashMap<String, String>,
    cfg: &ckb_explorer_core::Config,
) -> Value {
    let cid = get_str(co, "id");
    let ct = cell_type_str(co);
    let lsid = get_str(co, "lock_script_id");
    let tsid = get_str(co, "type_script_id");
    let bid = get_str(co, "block_id");
    let ls_row = enr.lock_scripts.get(&lsid);
    let lock_script = ls_row.map(script_to_node).unwrap_or(Value::Null);
    let type_script = enr
        .type_scripts
        .get(&tsid)
        .map(script_to_node)
        .unwrap_or(Value::Null);
    let tags = compute_cell_tags(cfg, ls_row, enr.deployed_ids.contains(&cid));
    let cap_str = decimal_capacity_str(co, "capacity");
    let data = enr
        .cell_data
        .get(&cid)
        .cloned()
        .unwrap_or_else(|| "0x".to_string());
    let block_number = block_numbers.get(&bid).cloned().unwrap_or_default();

    let with_type = |mut v: Value, typ: &str| -> Value {
        if let Value::Object(ref mut m) = v {
            m.insert("type".into(), Value::String(typ.to_string()));
        }
        v
    };
    let extra_info = match ct.as_str() {
        "normal" => serde_json::json!({ "type": "ckb", "capacity": cap_str }),
        "udt" => with_type(build_udt_info_val(co, enr), "udt"),
        "xudt" => with_type(build_udt_info_val(co, enr), "xudt"),
        "xudt_compatible" => with_type(build_udt_info_val(co, enr), "xudt_compatible"),
        "cota_registry" => with_type(build_cota_info_val(co, &cfg.cota_registry_code_hash), "cota"),
        "cota_regular" => with_type(build_cota_info_val(co, &cfg.cota_regular_code_hash), "cota"),
        "spore_cluster" | "spore_cell" | "did_cell" => {
            with_type(build_dob_info_val(co, &ct, enr, false), "dob")
        }
        "omiga_inscription_info" | "omiga_inscription" => {
            with_type(build_omiga_info_val(co, &ct, enr), "omiga_inscription")
        }
        "m_nft_issuer" | "m_nft_class" | "m_nft_token" => {
            with_type(build_m_nft_info_val(co, &ct, enr), "m_nft")
        }
        "nrc_721_token" | "nrc_721_factory" => {
            with_type(build_nrc_721_info_val(co, &ct, enr), "nrc_721")
        }
        "stablepp_pool" => serde_json::json!({ "type": "stablepp_pool", "capacity": cap_str }),
        _ => Value::Null,
    };

    serde_json::json!({
        "cell_type": ct,
        "tx_hash": co.get("tx_hash").cloned().unwrap_or(Value::Null),
        "cell_index": i64_or_zero(co, "cell_index"),
        "type_hash": co.get("type_hash").cloned().unwrap_or(Value::Null),
        "data": data,
        "tags": tags,
        "block_number": block_number,
        "capacity": cap_str,
        "occupied_capacity": trim_decimal_str(&get_str(co, "occupied_capacity")),
        "block_timestamp": trim_decimal_str(&get_str(co, "block_timestamp")),
        "type_script": type_script,
        "lock_script": lock_script,
        "extra_info": extra_info,
    })
}

/// Batch-serialize `cell_outputs` rows with full `CellOutputSerializer` enrichment
/// (reused by both V1 `address_live_cells` and V2 `bitcoin_addresses/:id/rgb_cells`).
pub(crate) async fn serialize_cell_outputs_v1_items(
    s: &AppState,
    rows: &[Map<String, Value>],
) -> Vec<(Value, Value)> {
    if rows.is_empty() {
        return Vec::new();
    }
    let row_refs: Vec<&Map<String, Value>> = rows.iter().collect();
    let block_ids: Vec<String> = rows
        .iter()
        .map(|r| get_str(r, "block_id"))
        .filter(|x| !x.is_empty())
        .collect();
    let (enr, block_numbers) = tokio::join!(
        fetch_cell_enrichment(s, &row_refs, true),
        async {
            if block_ids.is_empty() {
                std::collections::HashMap::new()
            } else {
                all_bound(
                    s,
                    "SELECT id, number FROM blocks WHERE id = ANY($1)",
                    &[int_list(&block_ids)],
                )
                .await
                .into_iter()
                .map(|r| (get_str(&r, "id"), get_str(&r, "number")))
                .collect()
            }
        }
    );
    rows.iter()
        .map(|r| {
            (
                row_id(r),
                cell_output_serializer_attrs(r, &enr, &block_numbers, &s.cfg),
            )
        })
        .collect()
}

/// Fast indexed display_inputs / display_outputs loader (matches Rails `DisplayCells` shape).
/// Supports optional SQL-level pagination (`LIMIT / OFFSET`) so giant 1,000+ cell txs only load
/// the requested page while still returning the accurate total cell count.
pub(crate) async fn display_cells(
    s: &AppState,
    tx: &Map<String, Value>,
    want_inputs: bool,
) -> Value {
    display_cells_paged(s, tx, want_inputs, None).await.0
}

pub(crate) async fn display_cells_paged(
    s: &AppState,
    tx: &Map<String, Value>,
    want_inputs: bool,
    limit_offset: Option<(i64, i64)>,
) -> (Value, i64) {
    let txid: i64 = get_str(tx, "id").parse().unwrap_or(-1);
    let is_cellbase = tx
        .get("is_cellbase")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let block_num: i64 = get_str(tx, "block_number").parse().unwrap_or(0);

    // Cellbase inputs: Rails `CkbTransactions::DisplayCells#cellbase_display_inputs`
    if is_cellbase && want_inputs {
        let target_num = if block_num >= 11 { block_num - 11 } else { 0 };
        let item = hash_value_to_s(serde_json::json!({
            "id": Value::Null,
            "from_cellbase": true,
            "capacity": Value::Null,
            "occupied_capacity": Value::Null,
            "address_hash": Value::Null,
            "target_block_number": target_num,
            "generated_tx_hash": tx.get("tx_hash").cloned().unwrap_or(Value::Null),
        }));
        let arr = match limit_offset {
            Some((per, off)) if off > 0 || per <= 0 => vec![],
            _ => vec![item],
        };
        return (Value::Array(arr), 1);
    }

fn parse_dao_ar(dao_hex: &str) -> Option<u128> {
    let raw = hex::decode(dao_hex.strip_prefix("0x").unwrap_or(dao_hex)).ok()?;
    if raw.len() < 16 {
        return None;
    }
    let ar = u64::from_le_bytes(raw[8..16].try_into().ok()?);
    Some(ar as u128)
}

fn parse_le_u64_hex(data_hex: &str) -> Option<i64> {
    let raw = hex::decode(data_hex.strip_prefix("0x").unwrap_or(data_hex)).ok()?;
    if raw.len() < 8 {
        return None;
    }
    Some(u64::from_le_bytes(raw[0..8].try_into().ok()?) as i64)
}

fn calc_dao_interest(capacity: i128, occupied: i128, withdraw_dao: &str, deposit_dao: &str) -> i128 {
    let comp = capacity - occupied;
    let (Some(w_ar), Some(d_ar)) = (parse_dao_ar(withdraw_dao), parse_dao_ar(deposit_dao)) else {
        return 0;
    };
    if d_ar == 0 || comp <= 0 {
        return 0;
    }
    ((comp as u128) * w_ar / d_ar) as i128 - comp
}

fn cap_to_i128(co: &Map<String, Value>, k: &str) -> i128 {
    let s = trim_decimal_str(&get_str(co, k));
    s.split('.').next().unwrap_or("0").parse().unwrap_or(0)
}

    if want_inputs {
        let (cis, total) = if let Some((per, offset)) = limit_offset {
            let sql = format!(
                "SELECT ci.id, ci.\"index\", ci.previous_cell_output_id, ci.previous_tx_hash, ci.previous_index, ci.from_cell_base, ci.since, ci.block_id FROM cell_inputs ci WHERE ci.ckb_transaction_id = $1 ORDER BY ci.\"index\" ASC LIMIT {per} OFFSET {offset}"
            );
            let p1 = [int(txid)];
            let p2 = [int(txid)];
            let (rows, cnt) = tokio::join!(
                all_bound(s, &sql, &p1),
                count_bound(
                    s,
                    "SELECT count(*) AS c FROM cell_inputs WHERE ckb_transaction_id = $1",
                    &p2,
                ),
            );
            (rows, cnt)
        } else {
            let rows = all_bound(
                s,
                "SELECT ci.id, ci.\"index\", ci.previous_cell_output_id, ci.previous_tx_hash, ci.previous_index, ci.from_cell_base, ci.since, ci.block_id FROM cell_inputs ci WHERE ci.ckb_transaction_id = $1 ORDER BY ci.\"index\" ASC",
                &[int(txid)],
            )
            .await;
            let cnt = rows.len() as i64;
            (rows, cnt)
        };
        let prev_ids: Vec<String> = cis
            .iter()
            .map(|r| get_str(r, "previous_cell_output_id"))
            .filter(|x| !x.is_empty())
            .collect();
        let prev_map: std::collections::HashMap<String, Map<String, Value>> = if prev_ids.is_empty()
        {
            std::collections::HashMap::new()
        } else {
            let pcos = all_bound(
                s,
                "SELECT co.id, co.capacity, co.occupied_capacity, co.cell_type, co.status, co.tx_hash, co.cell_index, co.block_id, co.dao, co.lock_script_id, co.type_script_id, co.type_hash, co.udt_amount, a.address_hash FROM cell_outputs co LEFT JOIN addresses a ON a.id = co.address_id::bigint WHERE co.id = ANY($1)",
                &[int_list(&prev_ids)],
            )
            .await;
            pcos.into_iter().map(|r| (get_str(&r, "id"), r)).collect()
        };
        let block_ids: Vec<String> = cis
            .iter()
            .map(|r| get_str(r, "block_id"))
            .filter(|x| !x.is_empty())
            .collect();
        let pco_refs: Vec<&Map<String, Value>> = prev_map.values().collect();
        let has_dao_withdrawing = pco_refs
            .iter()
            .any(|p| cell_type_str(p) == "nervos_dao_withdrawing");
        let has_dao_deposit = pco_refs
            .iter()
            .any(|p| cell_type_str(p) == "nervos_dao_deposit");
        let (median_ts_map, enr) = tokio::join!(
            async {
                if block_ids.is_empty() {
                    std::collections::HashMap::new()
                } else {
                    all_bound(
                        s,
                        "SELECT id, median_timestamp FROM blocks WHERE id = ANY($1)",
                        &[int_list(&block_ids)],
                    )
                    .await
                    .into_iter()
                    .map(|r| (get_str(&r, "id"), i64_or_zero(&r, "median_timestamp")))
                    .collect()
                }
            },
            fetch_cell_enrichment(s, &pco_refs, has_dao_withdrawing),
        );
        // Compute DAO input compensation/interest attributes only when DAO inputs are present.
        let mut dao_attrs_by_ci_id: std::collections::HashMap<String, Map<String, Value>> =
            std::collections::HashMap::new();
        if has_dao_withdrawing || has_dao_deposit {
            let tx_outs_by_idx: std::collections::HashMap<i64, Map<String, Value>> =
                if has_dao_deposit {
                    all_bound(
                        s,
                        "SELECT id, cell_index, capacity, occupied_capacity, block_id, dao FROM cell_outputs WHERE ckb_transaction_id = $1 ORDER BY cell_index ASC",
                        &[int(txid)],
                    )
                    .await
                    .into_iter()
                    .map(|r| (i64_or_zero(&r, "cell_index"), r))
                    .collect()
                } else {
                    std::collections::HashMap::new()
                };
            for ci in &cis {
                let prev_id = get_str(ci, "previous_cell_output_id");
                let Some(pco) = prev_map.get(&prev_id) else {
                    continue;
                };
                let ct = cell_type_str(pco);
                if ct == "nervos_dao_withdrawing" {
                    let cid = get_str(pco, "id");
                    let Some(data_hex) = enr.cell_data.get(&cid) else {
                        continue;
                    };
                    let Some(start_num) = parse_le_u64_hex(data_hex) else {
                        continue;
                    };
                    let end_bid: i64 = get_str(pco, "block_id").parse().unwrap_or(-1);
                    let p_start = [int(start_num)];
                    let p_end = [int(end_bid)];
                    let (start_blk, end_blk) = tokio::join!(
                        one_bound(
                            s,
                            "SELECT number, timestamp, dao FROM blocks WHERE number = $1 LIMIT 1",
                            &p_start,
                        ),
                        one_bound(
                            s,
                            "SELECT number, timestamp, dao FROM blocks WHERE id = $1 LIMIT 1",
                            &p_end,
                        ),
                    );
                    if let (Some(sb), Some(eb)) = (start_blk, end_blk) {
                        let w_dao = {
                            let d = get_str(pco, "dao");
                            if d.is_empty() {
                                get_str(&eb, "dao")
                            } else {
                                d
                            }
                        };
                        let interest = calc_dao_interest(
                            cap_to_i128(pco, "capacity"),
                            cap_to_i128(pco, "occupied_capacity"),
                            &w_dao,
                            &get_str(&sb, "dao"),
                        );
                        let mut m = Map::new();
                        m.insert(
                            "compensation_started_block_number".into(),
                            Value::String(get_str(&sb, "number")),
                        );
                        m.insert(
                            "compensation_started_timestamp".into(),
                            Value::String(get_str(&sb, "timestamp")),
                        );
                        m.insert(
                            "compensation_ended_block_number".into(),
                            Value::String(get_str(&eb, "number")),
                        );
                        m.insert(
                            "compensation_ended_timestamp".into(),
                            Value::String(get_str(&eb, "timestamp")),
                        );
                        m.insert("interest".into(), Value::String(interest.to_string()));
                        m.insert(
                            "locked_until_block_number".into(),
                            Value::String(get_str(tx, "block_number")),
                        );
                        m.insert(
                            "locked_until_block_timestamp".into(),
                            Value::String(get_str(tx, "block_timestamp")),
                        );
                        dao_attrs_by_ci_id.insert(get_str(ci, "id"), m);
                    }
                } else if ct == "nervos_dao_deposit" {
                    let ci_idx = i64_or_zero(ci, "index");
                    let Some(w_cell) = tx_outs_by_idx.get(&ci_idx) else {
                        continue;
                    };
                    let start_bid: i64 = {
                        let b = get_str(ci, "block_id");
                        if b.is_empty() {
                            get_str(pco, "block_id").parse().unwrap_or(-1)
                        } else {
                            b.parse().unwrap_or(-1)
                        }
                    };
                    let end_bid: i64 = get_str(w_cell, "block_id").parse().unwrap_or(-1);
                    let p_start = [int(start_bid)];
                    let p_end = [int(end_bid)];
                    let (start_blk, end_blk) = tokio::join!(
                        one_bound(
                            s,
                            "SELECT number, timestamp, dao FROM blocks WHERE id = $1 LIMIT 1",
                            &p_start,
                        ),
                        one_bound(
                            s,
                            "SELECT number, timestamp, dao FROM blocks WHERE id = $1 LIMIT 1",
                            &p_end,
                        ),
                    );
                    if let (Some(sb), Some(eb)) = (start_blk, end_blk) {
                        let w_dao = {
                            let d = get_str(w_cell, "dao");
                            if d.is_empty() {
                                get_str(&eb, "dao")
                            } else {
                                d
                            }
                        };
                        let interest = calc_dao_interest(
                            cap_to_i128(w_cell, "capacity"),
                            cap_to_i128(w_cell, "occupied_capacity"),
                            &w_dao,
                            &get_str(&sb, "dao"),
                        );
                        let mut m = Map::new();
                        m.insert(
                            "compensation_started_block_number".into(),
                            Value::String(get_str(&sb, "number")),
                        );
                        m.insert(
                            "compensation_started_timestamp".into(),
                            Value::String(get_str(&sb, "timestamp")),
                        );
                        m.insert(
                            "compensation_ended_block_number".into(),
                            Value::String(get_str(&eb, "number")),
                        );
                        m.insert(
                            "compensation_ended_timestamp".into(),
                            Value::String(get_str(&eb, "timestamp")),
                        );
                        m.insert("interest".into(), Value::String(interest.to_string()));
                        dao_attrs_by_ci_id.insert(get_str(ci, "id"), m);
                    }
                }
            }
        }
        let out: Vec<Value> = cis
            .iter()
            .map(|ci| {
                let from_cb = ci
                    .get("from_cell_base")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                let since_raw = format!("0x{:016x}", get_str(ci, "since").parse::<u64>().unwrap_or(0));
                let bid = get_str(ci, "block_id");
                let median_ts = median_ts_map.get(&bid).copied().unwrap_or(0);
                let since_obj = serde_json::json!({
                    "raw": since_raw,
                    "median_timestamp": median_ts,
                });
                let prev_id = get_str(ci, "previous_cell_output_id");
                let mut raw_val = if let Some(pco) = prev_map.get(&prev_id) {
                    let tsid = get_str(pco, "type_script_id");
                    let lsid = get_str(pco, "lock_script_id");
                    let cid = get_str(pco, "id");
                    let ts_val = enr
                        .type_scripts
                        .get(&tsid)
                        .map(script_to_node)
                        .unwrap_or(Value::Null);
                    let tags = compute_cell_tags(
                        &s.cfg,
                        enr.lock_scripts.get(&lsid),
                        enr.deployed_ids.contains(&cid),
                    );
                    let cell_type = cell_type_str(pco);
                    let mut v = serde_json::json!({
                        "id": i64_or_zero(pco, "id"),
                        "from_cellbase": from_cb,
                        "capacity": decimal_capacity_str(pco, "capacity"),
                        "occupied_capacity": i64_or_zero(pco, "occupied_capacity"),
                        "address_hash": pco.get("address_hash").cloned().unwrap_or(Value::Null),
                        "generated_tx_hash": pco.get("tx_hash").cloned().unwrap_or(Value::Null),
                        "cell_index": i64_or_zero(pco, "cell_index"),
                        "cell_type": cell_type,
                        "since": since_obj,
                        "tags": tags,
                        "type_script": ts_val,
                    });
                    if let Value::Object(ref mut m) = v {
                        merge_display_cell_extras(m, pco, &enr, &s.cfg, false);
                        if let Some(dao_m) = dao_attrs_by_ci_id.get(&get_str(ci, "id")) {
                            for (dk, dv) in dao_m {
                                m.insert(dk.clone(), dv.clone());
                            }
                        }
                    }
                    v
                } else {
                    serde_json::json!({
                        "from_cellbase": from_cb,
                        "capacity": "",
                        "occupied_capacity": "",
                        "address_hash": "",
                        "generated_tx_hash": ci.get("previous_tx_hash").cloned().unwrap_or(Value::Null),
                        "cell_index": i64_or_zero(ci, "previous_index"),
                        "since": since_obj,
                    })
                };
                if let Value::Object(m) = raw_val {
                    raw_val = Value::Object(m);
                }
                hash_value_to_s(raw_val)
            })
            .collect();
        return (Value::Array(out), total);
    }

    // Outputs (cellbase or normal)
    let (cos, total) = if let Some((per, offset)) = limit_offset {
        let sql = format!(
            "SELECT co.id, co.capacity, co.occupied_capacity, co.cell_type, co.status, co.tx_hash, co.cell_index, co.consumed_by_id, co.lock_script_id, co.type_script_id, co.type_hash, co.udt_amount, a.address_hash FROM cell_outputs co LEFT JOIN addresses a ON a.id = co.address_id::bigint WHERE co.ckb_transaction_id = $1 ORDER BY co.cell_index ASC LIMIT {per} OFFSET {offset}"
        );
        let p1 = [int(txid)];
        let p2 = [int(txid)];
        let (rows, cnt) = tokio::join!(
            all_bound(s, &sql, &p1),
            count_bound(
                s,
                "SELECT count(*) AS c FROM cell_outputs WHERE ckb_transaction_id = $1",
                &p2,
            ),
        );
        (rows, cnt)
    } else {
        let rows = all_bound(
            s,
            "SELECT co.id, co.capacity, co.occupied_capacity, co.cell_type, co.status, co.tx_hash, co.cell_index, co.consumed_by_id, co.lock_script_id, co.type_script_id, co.type_hash, co.udt_amount, a.address_hash FROM cell_outputs co LEFT JOIN addresses a ON a.id = co.address_id::bigint WHERE co.ckb_transaction_id = $1 ORDER BY co.cell_index ASC",
            &[int(txid)],
        )
        .await;
        let cnt = rows.len() as i64;
        (rows, cnt)
    };
    let consumed_ids: Vec<String> = cos
        .iter()
        .map(|r| get_str(r, "consumed_by_id"))
        .filter(|x| !x.is_empty())
        .collect();
    let consumed_fut = async {
        if consumed_ids.is_empty() {
            std::collections::HashMap::new()
        } else {
            all_bound(
                s,
                "SELECT id, tx_hash FROM ckb_transactions WHERE id = ANY($1)",
                &[int_list(&consumed_ids)],
            )
            .await
            .into_iter()
            .map(|r| {
                (
                    get_str(&r, "id"),
                    r.get("tx_hash").cloned().unwrap_or(Value::Null),
                )
            })
            .collect()
        }
    };

    if is_cellbase {
        let target_num = if block_num >= 11 { block_num - 11 } else { 0 };
        let target_blk_fut = async {
            if block_num == 0 {
                None
            } else {
                one_bound(
                    s,
                    "SELECT primary_reward, secondary_reward, proposal_reward, commit_reward FROM blocks WHERE number = $1 LIMIT 1",
                    &[int(target_num)],
                )
                .await
            }
        };
        let (consumed_map, target_blk) = tokio::join!(consumed_fut, target_blk_fut);
        let reward_field = |k: &str| -> Value {
            if block_num == 0 {
                return Value::Null;
            }
            match target_blk.as_ref() {
                Some(b) => {
                    let raw = get_str(b, k);
                    if raw.is_empty() {
                        Value::String("0".into())
                    } else {
                        Value::String(trim_decimal_str(&raw))
                    }
                }
                None => Value::String("0".into()),
            }
        };
        let out: Vec<Value> = cos
            .iter()
            .map(|co| {
                let status_str = co
                    .get("status")
                    .and_then(|v| enum_name("status", v))
                    .and_then(|v| v.as_str().map(String::from))
                    .unwrap_or_else(|| "live".to_string());
                let consumed_tx_hash = if status_str == "live" {
                    Value::Null
                } else {
                    let cid = get_str(co, "consumed_by_id");
                    consumed_map.get(&cid).cloned().unwrap_or(Value::Null)
                };
                hash_value_to_s(serde_json::json!({
                    "id": i64_or_zero(co, "id"),
                    "capacity": decimal_capacity_str(co, "capacity"),
                    "occupied_capacity": i64_or_zero(co, "occupied_capacity"),
                    "address_hash": co.get("address_hash").cloned().unwrap_or(Value::Null),
                    "target_block_number": target_num,
                    "base_reward": reward_field("primary_reward"),
                    "commit_reward": reward_field("commit_reward"),
                    "proposal_reward": reward_field("proposal_reward"),
                    "secondary_reward": reward_field("secondary_reward"),
                    "status": status_str,
                    "consumed_tx_hash": consumed_tx_hash,
                    "generated_tx_hash": co.get("tx_hash").cloned().unwrap_or(Value::Null),
                    "cell_index": i64_or_zero(co, "cell_index"),
                    "tags": Value::Array(vec![]),
                }))
            })
            .collect();
        return (Value::Array(out), total);
    }

    let co_refs: Vec<&Map<String, Value>> = cos.iter().collect();
    let (consumed_map, enr) = tokio::join!(consumed_fut, fetch_cell_enrichment(s, &co_refs, false));

    let out: Vec<Value> = cos
        .iter()
        .map(|co| {
            let status_str = co
                .get("status")
                .and_then(|v| enum_name("status", v))
                .and_then(|v| v.as_str().map(String::from))
                .unwrap_or_else(|| "live".to_string());
            let consumed_tx_hash = if status_str == "live" {
                Value::Null
            } else {
                let cid = get_str(co, "consumed_by_id");
                consumed_map.get(&cid).cloned().unwrap_or(Value::Null)
            };
            let cell_type = cell_type_str(co);
            let tsid = get_str(co, "type_script_id");
            let lsid = get_str(co, "lock_script_id");
            let cid = get_str(co, "id");
            let ts_val = enr
                .type_scripts
                .get(&tsid)
                .map(script_to_node)
                .unwrap_or(Value::Null);
            let tags = compute_cell_tags(
                &s.cfg,
                enr.lock_scripts.get(&lsid),
                enr.deployed_ids.contains(&cid),
            );
            let mut v = serde_json::json!({
                "id": i64_or_zero(co, "id"),
                "capacity": decimal_capacity_str(co, "capacity"),
                "occupied_capacity": i64_or_zero(co, "occupied_capacity"),
                "address_hash": co.get("address_hash").cloned().unwrap_or(Value::Null),
                "status": status_str,
                "consumed_tx_hash": consumed_tx_hash,
                "cell_type": cell_type,
                "generated_tx_hash": co.get("tx_hash").cloned().unwrap_or(Value::Null),
                "cell_index": i64_or_zero(co, "cell_index"),
                "tags": tags,
                "type_script": ts_val,
            });
            if let Value::Object(ref mut m) = v {
                merge_display_cell_extras(m, co, &enr, &s.cfg, true);
            }
            hash_value_to_s(v)
        })
        .collect();
    (Value::Array(out), total)
}

// ---------- handlers ----------
fn is_homepage_query(q: &Q) -> bool {
    let blank = |k: &str| q.get(k).map(|s| s.trim().is_empty()).unwrap_or(true);
    blank("page") || blank("page_size")
}

async fn blocks_index(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    const COLS: &str =
        "id, miner_hash, number, timestamp, reward, ckb_transactions_count, live_cell_changes, updated_at";
    let sort = q
        .get("sort")
        .cloned()
        .unwrap_or_else(|| "number.desc".into());
    let (col, asc) = match ckb_explorer_core::helpers::parse_sort(
        &sort,
        &["number", "reward", "timestamp", "ckb_transactions_count"],
    ) {
        Some(v) => v,
        None => return err_empty_404(),
    };
    if is_homepage_query(&q) && !q.contains_key("sort") {
        let limit = s.cfg.homepage_block_records_count.max(1);
        return match page_rows_no_count(&s, "blocks", COLS, "number DESC", 1, limit, "").await {
            Ok(rows) => {
                let items = rows
                    .iter()
                    .map(|r| (row_id(r), block_list_attrs(r)))
                    .collect();
                json(v1_list_no_meta(items, "block_list"))
            }
            Err(_) => err_empty_404(),
        };
    }
    let (page, per) = match pagination(&q) {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    let dir = if asc { "ASC" } else { "DESC" };
    let order_expr = if col == "number" {
        format!("number {dir}")
    } else {
        format!("{col} {dir}, number DESC")
    };
    let (rows_res, total) = tokio::join!(
        page_rows_no_count(&s, "blocks", COLS, &order_expr, page, per, ""),
        table_record_count(&s, "blocks"),
    );
    match rows_res {
        Ok(rows) => {
            let items = rows
                .iter()
                .map(|r| (row_id(r), block_list_attrs(r)))
                .collect();
            json(v1_list(items, "block_list", meta_v1(page, per, total)))
        }
        Err(_) => err_empty_404(),
    }
}
async fn blocks_show(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    match find_block(&s, &id).await {
        Ok(r) => {
            let (lb_ep, lb_gl, mc_ep, mc_gl) = coinbase_extras(&s, &r).await;
            json(v1_data(
                &row_id(&r),
                "block",
                block_attrs(&r, lb_ep, lb_gl, mc_ep, mc_gl),
            ))
        }
        Err(resp) => resp,
    }
}
async fn blocks_csv(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    let range = CsvRange::from_query(&q);
    let mut conds: Vec<String> = Vec::new();
    let mut params: Vec<ckb_explorer_core::db::Bound> = Vec::new();
    let mut idx = 1usize;
    if let Some(v) = range.start_date {
        conds.push(format!("timestamp >= ${idx}"));
        params.push(int(v));
        idx += 1;
    }
    if let Some(v) = range.end_date {
        conds.push(format!("timestamp <= ${idx}"));
        params.push(int(v));
        idx += 1;
    }
    if let Some(v) = range.start_number {
        conds.push(format!("number >= ${idx}"));
        params.push(int(v));
        idx += 1;
    }
    if let Some(v) = range.end_number {
        conds.push(format!("number <= ${idx}"));
        params.push(int(v));
        idx += 1;
    }
    let where_sql = if conds.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", conds.join(" AND "))
    };
    let limit = s.cfg.query_default_limit.max(1);
    params.push(int(limit));
    // Match Rails `blocks.order(number: :desc).last(Settings.query_default_limit)`:
    // ActiveRecord reverses ORDER BY (`number ASC LIMIT $limit`) and reverses the slice back to DESC.
    let sql = format!(
        "SELECT number, miner_hash, timestamp, reward, ckb_transactions_count FROM blocks{where_sql} ORDER BY number ASC LIMIT ${idx}"
    );
    let mut rows = all_bound(&s, &sql, &params).await;
    rows.reverse();
    csv_response(
        "blocks.csv",
        &[
            "Blockno",
            "Transactions",
            "UnixTimestamp",
            "Reward(CKB)",
            "Miner",
            "date(UTC)",
        ],
        rows.iter()
            .map(|r| {
                vec![
                    get_str(r, "number"),
                    get_str(r, "ckb_transactions_count"),
                    get_str(r, "timestamp"),
                    shannon_to_ckb(&get_str(r, "reward")),
                    get_str(r, "miner_hash"),
                    date_utc_ms(get_str(r, "timestamp").parse().unwrap_or(0)),
                ]
            })
            .collect(),
    )
}

pub(crate) async fn display_cells_pub(
    s: &AppState,
    tx: &Map<String, Value>,
    inputs: bool,
) -> Value {
    display_cells(s, tx, inputs).await
}
pub(crate) async fn display_cells_pub_paged(
    s: &AppState,
    tx: &Map<String, Value>,
    inputs: bool,
    page: i64,
    per: i64,
) -> (Value, i64) {
    let offset = (page - 1).max(0) * per;
    display_cells_paged(s, tx, inputs, Some((per, offset))).await
}
async fn tx_index(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    const COLS: &str = "t.id, t.tx_hash, t.block_number, t.block_timestamp, t.live_cell_changes, t.capacity_involved, t.updated_at, t.created_at, t.tags";
    const WHERE: &str = "tx_status = 2 AND is_cellbase = false";
    if is_homepage_query(&q) && !q.contains_key("sort") {
        let limit = s.cfg.homepage_transactions_records_count.max(1);
        return match page_rows_no_count(
            &s,
            "ckb_transactions",
            "id, tx_hash, block_number, block_timestamp, live_cell_changes, capacity_involved, updated_at, created_at, tags",
            "id DESC",
            1,
            limit,
            WHERE,
        )
        .await
        {
            Ok(rows) => txs_json_typed(rows, "ckb_transaction_list", None),
            Err(_) => err_empty_404(),
        };
    }
    let (page, per) = match pagination(&q) {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    if page > 5000 {
        return json_status(
            axum::http::StatusCode::NOT_FOUND,
            serde_json::json!({"error": "exceed max page"}),
        );
    }
    let sort = q.get("sort").cloned().unwrap_or_else(|| "id.desc".into());
    let mut it = sort.splitn(2, '.');
    let raw_col = it.next().unwrap_or("id");
    let col = match raw_col {
        "height" => "block_number",
        "capacity" => "capacity_involved",
        other => other,
    };
    if ![
        "id",
        "block_number",
        "block_timestamp",
        "transaction_fee",
        "capacity_involved",
    ]
    .contains(&col)
    {
        return err_empty_404();
    }
    let asc = matches!(it.next(), None | Some("asc"));
    let (rows_res, total) = tokio::join!(
        fast_page_rows(&s, "ckb_transactions", COLS, col, asc, page, per, WHERE),
        table_record_count(&s, "ckb_transactions"),
    );
    match rows_res {
        Ok(rows) => txs_json_typed(rows, "ckb_transaction_list", Some(meta_v1(page, per, total))),
        Err(_) => err_empty_404(),
    }
}
async fn tx_query(
    State(s): State<AppState>,
    Query(q): Query<Q>,
    body_bytes: axum::body::Bytes,
) -> Response {
    let body: Value = serde_json::from_slice(&body_bytes).unwrap_or(Value::Null);
    let mut merged_q = q.clone();
    for key in ["page", "page_size", "per_page"] {
        if let Some(v) = body.get(key) {
            if let Some(sv) = v.as_str() {
                merged_q.insert(key.into(), sv.to_string());
            } else if let Some(n) = v.as_i64() {
                merged_q.insert(key.into(), n.to_string());
            } else if !v.is_null() {
                merged_q.insert(key.into(), v.to_string());
            }
        }
    }
    let (page, per) = match pagination(&merged_q) {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    let addr_key = body
        .get("address")
        .and_then(|v| v.as_str())
        .map(|x| x.to_string())
        .or_else(|| q.get("address").cloned());
    if let Some(key) = addr_key {
        match find_address(&s, &key).await {
            Ok(a) => {
                let (rows, total) = address_txs(&s, &a, page, per, "DESC").await;
                return txs_preview_json(&s, rows, page, per, total, true).await;
            }
            Err(_) => return txs_json(&s, vec![], page, per, 0).await,
        }
    }
    const COLS: &str = "t.id, t.tx_hash, t.block_id, t.tags, t.block_number, t.block_timestamp, t.is_cellbase, t.live_cell_changes, t.capacity_involved, t.updated_at, t.created_at";
    const WHERE: &str = "tx_status = 2 AND is_cellbase = false";
    let (rows_res, total) = tokio::join!(
        fast_page_rows(&s, "ckb_transactions", COLS, "id", false, page, per, WHERE),
        table_record_count(&s, "ckb_transactions"),
    );
    match rows_res {
        Ok(rows) => txs_json(&s, rows, page, per, total).await,
        Err(_) => err_empty_404(),
    }
}
pub(crate) async fn tx_detail_parts(
    s: &AppState,
    tx: &Map<String, Value>,
) -> (Value, Value, Value) {
    let txid: i64 = get_str(tx, "id").parse().unwrap_or(-1);
    let wrows = all_bound(s, "SELECT encode(data,'hex') AS d FROM witnesses WHERE ckb_transaction_id = $1 ORDER BY \"index\" ASC", &[int(txid)]).await;
    let witnesses = Value::Array(
        wrows
            .iter()
            .map(|r| Value::String(format!("0x{}", get_str(r, "d"))))
            .collect(),
    );
    let hrows = all_bound(s, "SELECT encode(header_hash,'hex') AS h FROM header_dependencies WHERE ckb_transaction_id = $1 ORDER BY \"index\" ASC", &[int(txid)]).await;
    let header_deps = Value::Array(
        hrows
            .iter()
            .map(|r| Value::String(format!("0x{}", get_str(r, "h"))))
            .collect(),
    );
    let crows = all_bound(
        s,
        "SELECT DISTINCT ON (cd.id) co.tx_hash, co.cell_index, cd.dep_type, ct.name, ct.is_lock_script, ct.is_type_script, ct.hash_type, ct.data_hash, ct.type_hash FROM cell_dependencies cd JOIN cell_outputs co ON co.id = cd.contract_cell_id LEFT JOIN contracts ct ON ct.contract_cell_id = cd.contract_cell_id AND ct.is_primary = true WHERE cd.ckb_transaction_id = $1 ORDER BY cd.id ASC, ct.id ASC",
        &[int(txid)],
    )
    .await;
    let cell_deps = Value::Array(
        crows
            .iter()
            .map(|r| {
                let dep = match get_i64(r, "dep_type") {
                    1 => "dep_group",
                    _ => "code",
                };
                let has_contract = r.get("name").map(|v| !v.is_null()).unwrap_or(false)
                    || r.get("type_hash").map(|v| !v.is_null()).unwrap_or(false)
                    || r.get("data_hash").map(|v| !v.is_null()).unwrap_or(false);
                let script = if has_contract {
                    let (code_hash, hash_type) = match r.get("type_hash") {
                        Some(v) if !v.is_null() => (v.clone(), Value::String("type".into())),
                        _ => (
                            r.get("data_hash").cloned().unwrap_or(Value::Null),
                            r.get("hash_type").cloned().unwrap_or(Value::Null),
                        ),
                    };
                    serde_json::json!({
                        "name": r.get("name").cloned().unwrap_or(Value::Null),
                        "code_hash": code_hash,
                        "hash_type": hash_type,
                        "is_lock_script": r.get("is_lock_script").cloned().unwrap_or(Value::Bool(false)),
                        "is_type_script": r.get("is_type_script").cloned().unwrap_or(Value::Bool(false)),
                    })
                } else {
                    serde_json::json!({
                        "name": Value::Null,
                        "code_hash": Value::Null,
                        "hash_type": Value::Null,
                        "is_lock_script": false,
                    })
                };
                serde_json::json!({
                    "out_point": {
                        "tx_hash": r.get("tx_hash").cloned().unwrap_or(Value::Null),
                        "index": get_i64(r, "cell_index"),
                    },
                    "dep_type": dep,
                    "script": script,
                })
            })
            .collect(),
    );
    (witnesses, cell_deps, header_deps)
}

pub(crate) async fn lock_script_json(s: &AppState, a: &Map<String, Value>) -> Value {
    let ls_id: i64 = get_str(a, "lock_script_id").parse().unwrap_or(-1);
    if ls_id < 0 {
        return Value::Null;
    }
    let Some(ls) = one_bound(
        s,
        "SELECT * FROM lock_scripts WHERE id = $1 LIMIT 1",
        &[int(ls_id)],
    )
    .await
    else {
        return Value::Null;
    };
    let code_hash = get_str(&ls, "code_hash");
    let hash_type = get_str(&ls, "hash_type");
    let variants = hash_bytea_variants(&code_hash);
    let verified_name = if hash_type == "type" {
        one_bound(
            s,
            "SELECT c.name FROM contracts c JOIN cell_outputs_live co ON co.id = c.deployed_cell_output_id WHERE c.verified = true AND c.type_hash = ANY($1) LIMIT 1",
            &[bytes_list(variants)],
        )
        .await
    } else {
        one_bound(
            s,
            "SELECT c.name FROM contracts c JOIN cell_outputs_live co ON co.id = c.deployed_cell_output_id WHERE c.verified = true AND c.data_hash = ANY($1) LIMIT 1",
            &[bytes_list(variants)],
        )
        .await
    }
    .map(|c| c.get("name").cloned().unwrap_or(Value::Null))
    .unwrap_or(Value::Null);
    let mut tags: Vec<Value> = Vec::new();
    let multisig = (s.cfg.multisig_code_hash.as_deref() == Some(code_hash.as_str())
        && hash_type == "data1")
        || (s.cfg.secp_multisig_cell_type_hash.as_deref() == Some(code_hash.as_str())
            && hash_type == "type");
    if multisig {
        tags.push(Value::String("multisig".into()));
    }
    if multisig && get_str(&ls, "args").len() == 58 {
        tags.push(Value::String("multisig_time_lock".into()));
    }
    if hash_type == "type" && s.cfg.btc_time_code_hash.iter().any(|x| x == &code_hash) {
        tags.push(Value::String("btc_time_lock".into()));
    }
    if hash_type == "type" && s.cfg.rgbpp_code_hash.iter().any(|x| x == &code_hash) {
        tags.push(Value::String("rgb++".into()));
    }
    serde_json::json!({
        "args": ls.get("args").cloned().unwrap_or(Value::Null),
        "code_hash": ls.get("code_hash").cloned().unwrap_or(Value::Null),
        "hash_type": ls.get("hash_type").cloned().unwrap_or(Value::Null),
        "verified_script_name": verified_name,
        "tags": tags,
    })
}

pub(crate) async fn tx_rgb_flags_pub(s: &AppState, txid: i64) -> (bool, bool, Value, Value) {
    let ann = one_bound(
        s,
        "SELECT tags, transfer_step FROM bitcoin_annotations WHERE ckb_transaction_id = $1 LIMIT 1",
        &[int(txid)],
    )
    .await;
    let tags: Vec<String> = ann
        .as_ref()
        .and_then(|a| a.get("tags").cloned())
        .map(|v| match v {
            Value::Array(arr) => arr
                .iter()
                .filter_map(|x| x.as_str().map(|y| y.to_string()))
                .collect(),
            Value::String(st) => vec![st],
            _ => vec![],
        })
        .unwrap_or_default();
    let is_rgb = tags.iter().any(|x| x == "rgbpp");
    let is_btc_time = tags.iter().any(|x| x == "btc_time");
    let step = ann
        .as_ref()
        .and_then(|a| a.get("transfer_step"))
        .map(|v| enum_name("transfer_step", v).unwrap_or_else(|| v.clone()))
        .unwrap_or(Value::Null);
    if !is_rgb && !is_btc_time {
        return (false, false, Value::Null, step);
    }
    let transfer = one_bound(s, "SELECT bt.txid FROM bitcoin_transfers btr JOIN bitcoin_transactions bt ON bt.id = btr.bitcoin_transaction_id WHERE btr.ckb_transaction_id = $1 ORDER BY btr.lock_type ASC LIMIT 1", &[int(txid)]).await;
    let rgb_txid = transfer
        .and_then(|x| x.get("txid").cloned())
        .unwrap_or(Value::Null);
    (is_rgb, is_btc_time, rgb_txid, step)
}
pub(crate) async fn tx_rgb_flags(
    s: &AppState,
    tx: &Map<String, Value>,
) -> (bool, bool, Value, Value) {
    let txid: i64 = get_str(tx, "id").parse().unwrap_or(-1);
    tx_rgb_flags_pub(s, txid).await
}

pub(crate) async fn address_extras(
    s: &AppState,
    a: &Map<String, Value>,
) -> (Value, bool, Option<Value>, Value, Value) {
    let aid: i64 = get_str(a, "id").parse().unwrap_or(-1);
    let rows = all_bound(s, "SELECT ua.symbol, ua.full_name, ua.nft_token_id, ua.decimal, ua.amount, ua.udt_type AS ua_udt_type, COALESCE(ua.type_hash, u.type_hash) AS u_type_hash, u.icon_file, u.udt_type AS u_type, u.total_amount, u.published, u.code_hash, u.args, u.hash_type, u.id AS udt_id, u.symbol AS u_symbol, u.nrc_factory_cell_id FROM udt_accounts ua LEFT JOIN udts u ON u.id = ua.udt_id WHERE ua.address_id = $1 AND ua.published = true", &[int(aid)]).await;
    let mut accounts = Vec::new();
    for r in &rows {
        let type_name = enum_name(
            "udt_type",
            r.get("ua_udt_type")
                .filter(|v| !v.is_null())
                .or_else(|| r.get("u_type"))
                .unwrap_or(&Value::Null),
        )
        .map(|v| v.as_str().unwrap_or("").to_string())
        .unwrap_or_default();
        if type_name == "ssri" {
            accounts.push(Value::Null);
            continue;
        }
        let ts = if r.get("published") == Some(&Value::Bool(true)) {
            serde_json::json!({"args": r.get("args").cloned().unwrap_or(Value::Null), "code_hash": r.get("code_hash").cloned().unwrap_or(Value::Null), "hash_type": r.get("hash_type").cloned().unwrap_or(Value::Null)})
        } else {
            Value::Null
        };
        let icon_val = rewrite_udt_icon_file(r.get("icon_file"));
        if type_name == "nrc_721_token" {
            let fid: i64 = get_str(r, "nrc_factory_cell_id").parse().unwrap_or(-1);
            let factory = if fid >= 0 {
                one_bound(
                    s,
                    "SELECT symbol, base_token_uri, code_hash, hash_type, args FROM nrc_factory_cells WHERE id = $1 LIMIT 1",
                    &[int(fid)],
                )
                .await
            } else {
                None
            };
            let sym = factory
                .as_ref()
                .and_then(|f| f.get("symbol"))
                .filter(|v| !v.is_null())
                .cloned()
                .or_else(|| r.get("u_symbol").cloned())
                .unwrap_or(Value::Null);
            let coll_th = if let Some(f) = factory.as_ref() {
                let ch = get_str(f, "code_hash");
                if !ch.is_empty() {
                    one_bound(
                        s,
                        "SELECT script_hash FROM type_scripts WHERE code_hash = ANY($1) AND hash_type = $2 AND args = $3 LIMIT 1",
                        &[
                            bytes_list(hash_bytea_variants(&ch)),
                            txt(&get_str(f, "hash_type")),
                            txt(&get_str(f, "args")),
                        ],
                    )
                    .await
                    .and_then(|x| x.get("script_hash").cloned())
                    .unwrap_or(Value::Null)
                } else {
                    Value::Null
                }
            } else {
                Value::Null
            };
            let base_uri = factory
                .as_ref()
                .map(|f| get_str(f, "base_token_uri"))
                .unwrap_or_default();
            let nft_tid = get_str(r, "nft_token_id");
            accounts.push(serde_json::json!({
                "symbol": sym,
                "amount": nft_tid,
                "type_hash": r.get("u_type_hash").cloned().unwrap_or(Value::Null),
                "collection": { "type_hash": coll_th },
                "udt_icon_file": format!("{base_uri}/{nft_tid}"),
                "udt_type": type_name,
                "udt_type_script": ts,
            }));
            continue;
        }
        if type_name == "m_nft_token" {
            let th = get_str(r, "u_type_hash");
            let coll_th = one_bound(
                s,
                "SELECT cts.script_hash FROM type_scripts ts JOIN token_items ti ON ti.type_script_id = ts.id JOIN token_collections tc ON tc.id = ti.collection_id LEFT JOIN type_scripts cts ON cts.id = tc.type_script_id WHERE ts.script_hash = $1 LIMIT 1",
                &[txt(&th)],
            )
            .await
            .and_then(|x| x.get("script_hash").cloned())
            .unwrap_or(Value::Null);
            accounts.push(serde_json::json!({
                "symbol": r.get("full_name").cloned().unwrap_or(Value::Null),
                "decimal": get_str(r, "decimal"),
                "amount": get_str(r, "amount"),
                "type_hash": r.get("u_type_hash").cloned().unwrap_or(Value::Null),
                "collection": { "type_hash": coll_th },
                "udt_icon_file": icon_val,
                "udt_type": type_name,
                "udt_type_script": ts,
            }));
            continue;
        }
        if matches!(type_name.as_str(), "spore_cell" | "did_cell") {
            let th = get_str(r, "u_type_hash");
            let coll_th = one_bound(
                s,
                "SELECT cts.script_hash FROM type_scripts ts JOIN token_items ti ON ti.type_script_id = ts.id JOIN token_collections tc ON tc.id = ti.collection_id LEFT JOIN type_scripts cts ON cts.id = tc.type_script_id WHERE ts.script_hash = $1 LIMIT 1",
                &[txt(&th)],
            )
            .await
            .and_then(|x| x.get("script_hash").cloned())
            .unwrap_or(Value::Null);
            let cell_data = one_bound(
                s,
                "SELECT cd.data FROM type_scripts ts JOIN cell_outputs co ON co.type_script_id = ts.id LEFT JOIN cell_data cd ON cd.cell_output_id = co.id WHERE ts.script_hash = $1 ORDER BY CASE WHEN co.status IN (0, 2) THEN 0 ELSE 1 END, co.id DESC LIMIT 1",
                &[txt(&th)],
            )
            .await
            .map(|x| {
                let d = get_str(&x, "data");
                Value::String(if d.is_empty() { "0x".into() } else { d })
            })
            .unwrap_or(Value::Null);
            accounts.push(serde_json::json!({
                "symbol": r.get("full_name").cloned().unwrap_or(Value::Null),
                "amount": get_str(r, "nft_token_id"),
                "type_hash": r.get("u_type_hash").cloned().unwrap_or(Value::Null),
                "collection": { "type_hash": coll_th },
                "udt_icon_file": cell_data,
                "udt_type": type_name,
                "udt_type_script": ts,
            }));
            continue;
        }
        let mut entry = serde_json::json!({
            "symbol": r.get("symbol").cloned().unwrap_or(Value::Null),
            "decimal": get_str(r, "decimal"), "amount": get_str(r, "amount"),
            "type_hash": r.get("u_type_hash").cloned().unwrap_or(Value::Null),
            "udt_icon_file": icon_val,
            "udt_type": type_name, "udt_type_script": ts,
        });
        if type_name == "omiga_inscription" {
            if let Some(o) = entry.as_object_mut() {
                o.remove("udt_icon_file");
            }
            let uid: i64 = get_str(r, "udt_id").parse().unwrap_or(-1);
            if let Some(info) = one_bound(
                s,
                "SELECT * FROM omiga_inscription_infos WHERE udt_id = $1 LIMIT 1",
                &[int(uid)],
            )
            .await
            {
                if let Some(o) = entry.as_object_mut() {
                    o.insert(
                        "udt_amount".into(),
                        Value::String(get_str(r, "total_amount")),
                    );
                    o.insert(
                        "expected_supply".into(),
                        decimal_capacity_str(&info, "expected_supply"),
                    );
                    o.insert(
                        "mint_status".into(),
                        enum_name(
                            "mint_status",
                            info.get("mint_status").unwrap_or(&Value::Null),
                        )
                        .unwrap_or(Value::Null),
                    );
                }
            }
        }
        accounts.push(entry);
    }
    let addr_hash = get_str(a, "address_hash");
    let special_value = s
        .cfg
        .special_addresses
        .get(&addr_hash)
        .map(|v| Value::String(v.clone()));
    let is_special = special_value.is_some();
    let btc = one_bound(s, "SELECT ba.address_hash FROM bitcoin_address_mappings m JOIN bitcoin_addresses ba ON ba.id = m.bitcoin_address_id WHERE m.ckb_address_id = $1 LIMIT 1", &[int(aid)]).await
        .map(|r| r.get("address_hash").cloned().unwrap_or(Value::Null)).unwrap_or(Value::Null);
    let lock_script = lock_script_json(s, a).await;
    (
        Value::Array(accounts),
        is_special,
        special_value,
        btc,
        lock_script,
    )
}

/// Mirror `LockScript#lock_info` + `SinceParser` + `CkbUtils.parse_epoch`:
/// computes multisig timelock status, epoch_number, epoch_index, and estimated_unlock_time
/// when `code_hash == secp_multisig_cell_type_hash` and `args` is 28 bytes (20-byte hash + 8-byte LE since).
async fn compute_lock_info(s: &AppState, lock_script: &Value) -> Value {
    let Some(expected_ch) = s.cfg.secp_multisig_cell_type_hash.as_deref() else {
        return Value::Null;
    };
    let Some(code_hash) = lock_script.get("code_hash").and_then(|v| v.as_str()) else {
        return Value::Null;
    };
    if !code_hash.eq_ignore_ascii_case(expected_ch) {
        return Value::Null;
    }
    let Some(args) = lock_script.get("args").and_then(|v| v.as_str()) else {
        return Value::Null;
    };
    let Some(bin_args) = hex_bytes(args).filter(|b| b.len() == 28) else {
        return Value::Null;
    };
    let since_bytes: [u8; 8] = match bin_args[20..28].try_into() {
        Ok(b) => b,
        Err(_) => return Value::Null,
    };
    let since_int = u64::from_le_bytes(since_bytes);
    const METRIC_TYPE_FLAG_MASK: u64 = 0x6000_0000_0000_0000;
    const VALUE_MASK: u64 = 0x00ff_ffff_ffff_ffff;
    const REMAIN_FLAGS_BITS: u64 = 0x1f00_0000_0000_0000;
    if (since_int & REMAIN_FLAGS_BITS) != 0
        || (since_int & METRIC_TYPE_FLAG_MASK) == METRIC_TYPE_FLAG_MASK
    {
        return Value::Null;
    }
    if (since_int & METRIC_TYPE_FLAG_MASK) != 0x2000_0000_0000_0000 {
        return Value::Null;
    }
    let raw_epoch = since_int & VALUE_MASK;
    let sv_length = ((raw_epoch >> 40) & 0xFFFF) as i64;
    let sv_index = ((raw_epoch >> 24) & 0xFFFF) as i64;
    let sv_number = (raw_epoch & 0xFFFFFF) as i64;
    if sv_length <= 0 {
        return Value::Null;
    }
    let Some(tip) = one_sql(
        s,
        "SELECT number, epoch, start_number, length, timestamp FROM blocks ORDER BY number DESC LIMIT 1",
    )
    .await
    else {
        return Value::Null;
    };
    let tip_num = get_i64(&tip, "number");
    let tip_epoch_num = get_i64(&tip, "epoch");
    let tip_start = get_i64(&tip, "start_number");
    let tip_len = get_i64(&tip, "length").max(1);
    let tip_ts = get_i64(&tip, "timestamp");
    let tip_epoch_idx = (tip_num - tip_start).max(0);

    let (epoch_number, since_value_index) = if sv_index > sv_length {
        (sv_number + 1, 0)
    } else {
        (sv_number, sv_index)
    };
    let block_interval = ((epoch_number * 1800) + (since_value_index * 1800 / sv_length))
        - ((tip_epoch_num * 1800) + (tip_epoch_idx * 1800 / tip_len));

    let estimated_unlock_ms: i64 = if block_interval < 0 {
        if let Some(ep_blk) = one_bound(
            s,
            "SELECT start_number, length FROM blocks WHERE epoch = $1 ORDER BY number DESC LIMIT 1",
            &[int(sv_number)],
        )
        .await
        {
            let b_start = get_i64(&ep_blk, "start_number");
            let b_len = get_i64(&ep_blk, "length").max(1);
            let new_idx = if since_value_index < b_len {
                since_value_index
            } else {
                since_value_index * b_len / sv_length
            };
            one_bound(
                s,
                "SELECT timestamp FROM blocks WHERE number = $1 LIMIT 1",
                &[int(b_start + new_idx)],
            )
            .await
            .map(|r| get_i64(&r, "timestamp"))
            .unwrap_or(tip_ts)
        } else {
            tip_ts
        }
    } else {
        tip_ts + block_interval * 8_000
    };

    let unlocked = tip_epoch_num > sv_number
        || (tip_epoch_num == sv_number && tip_epoch_idx * sv_length > sv_index * tip_len);
    serde_json::json!({
        "status": if unlocked { "unlocked" } else { "locked" },
        "epoch_number": epoch_number.to_string(),
        "epoch_index": since_value_index.to_string(),
        "estimated_unlock_time": estimated_unlock_ms.to_string(),
    })
}

async fn attach_reject_reason(s: &AppState, tx: &mut Map<String, Value>) {
    let is_rejected = matches!(tx.get("tx_status"), Some(Value::Number(n)) if n.as_i64() == Some(3))
        || matches!(tx.get("tx_status"), Some(Value::String(st)) if st == "rejected" || st == "3");
    if !is_rejected {
        return;
    }
    let txid: i64 = get_str(tx, "id").parse().unwrap_or(-1);
    if txid < 0 {
        return;
    }
    if let Some(rr) = one_bound(
        s,
        "SELECT message FROM reject_reasons WHERE ckb_transaction_id = $1 LIMIT 1",
        &[int(txid)],
    )
    .await
    {
        if let Some(msg) = rr.get("message").cloned() {
            tx.insert("detailed_message".into(), msg);
        }
    }
}

async fn tx_show(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    match find_tx(&s, &id).await {
        Ok(mut r) => {
            let want = q.get("display_cells").map(|x| x != "false").unwrap_or(true);
            let (ins, outs) = if want {
                (
                    display_cells(&s, &r, true).await,
                    display_cells(&s, &r, false).await,
                )
            } else {
                (Value::Array(vec![]), Value::Array(vec![]))
            };
            let ((wits, deps, hdeps), (is_rgb, is_btc, rgb_txid, rgb_step), (lt_ep, lt_gl, mt_ep, mt_gl)) = tokio::join!(
                tx_detail_parts(&s, &r),
                tx_rgb_flags(&s, &r),
                tx_epoch_extras(&s, &r),
            );
            attach_reject_reason(&s, &mut r).await;
            let attrs = tx_attrs(
                &r, true, ins, outs, wits, deps, hdeps, is_rgb, is_btc, rgb_txid, rgb_step, lt_ep,
                lt_gl, mt_ep, mt_gl,
            );
            let resp = json(v1_data(&row_id(&r), "ckb_transaction", attrs));
            with_cache_control(resp, "max-age=10, public, must-revalidate")
        }
        Err(resp) => resp,
    }
}
async fn block_txs(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    let (page, per) = match pagination(&q) {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    const CC: &str = "max-age=10, public, must-revalidate, stale-while-revalidate=5";
    let valid_block_hash =
        id.starts_with("0x") && id.len() == 66 && id[2..].bytes().all(|b| b.is_ascii_hexdigit());
    if !valid_block_hash {
        return e(
            1011,
            "Block Hash Invalid",
            "Block hash is invalid",
            422,
        );
    }
    let Some(b) = one_bound(
        &s,
        "SELECT id, ckb_transactions_count FROM blocks WHERE block_hash = ANY($1) LIMIT 1",
        &[bytes_list(hash_bytea_variants(&id))],
    )
    .await
    else {
        return e(
            1012,
            "Block Transactions Not Found",
            "No transaction records found by given block hash",
            404,
        );
    };
    let bid = get_str(&b, "id").parse::<i64>().unwrap_or(-1);
    let tx_hash_q = q.get("tx_hash").filter(|v| !v.is_empty());
    let addr_hash_q = q.get("address_hash").filter(|v| !v.is_empty());
    if tx_hash_q.is_none() && addr_hash_q.is_none() {
        let total = get_i64(&b, "ckb_transactions_count");
        return match page_rows_no_count(
            &s,
            "ckb_transactions",
            "*",
            "tx_index ASC",
            page,
            per,
            &format!("block_id = {bid}"),
        )
        .await
        {
            Ok(rows) => {
                let actual_total = if total > 0 || rows.is_empty() {
                    total
                } else {
                    rows.len() as i64
                };
                with_cache_control(txs_json(&s, rows, page, per, actual_total).await, CC)
            }
            Err(_) => err_empty_404(),
        };
    }
    let mut conds = vec![format!("t.block_id = {bid}")];
    let mut params: Vec<ckb_explorer_core::db::Bound> = Vec::new();
    let mut extra_join = String::new();
    let mut idx = 1usize;
    if let Some(txh) = tx_hash_q {
        if !(txh.starts_with("0x") && txh.len() == 66 && txh[2..].bytes().all(|b| b.is_ascii_hexdigit())) {
            return e(
                1005,
                "URI parameters is invalid",
                "URI parameters should be a transaction hash",
                422,
            );
        }
        conds.push(format!("t.tx_hash = ANY(${idx})"));
        params.push(bytes_list(hash_bytea_variants(txh)));
        idx += 1;
    }
    if let Some(ah) = addr_hash_q {
        let a = match find_address(&s, ah).await {
            Ok(a) => a,
            Err(r) => return r,
        };
        let aid: i64 = get_str(&a, "id").parse().unwrap_or(-1);
        extra_join = " JOIN account_books ab ON ab.ckb_transaction_id = t.id".to_string();
        conds.push(format!("ab.address_id = ${idx}"));
        params.push(int(aid));
    }
    let where_sql = conds.join(" AND ");
    let offset = (page - 1).max(0) * per;
    let list_sql = format!(
        "SELECT t.* FROM ckb_transactions t{extra_join} WHERE {where_sql} ORDER BY t.tx_index ASC LIMIT {per} OFFSET {offset}"
    );
    let cnt_sql = format!(
        "SELECT count(*) AS c FROM ckb_transactions t{extra_join} WHERE {where_sql}"
    );
    let (rows, total) = tokio::join!(
        all_bound(&s, &list_sql, &params),
        count_bound(&s, &cnt_sql, &params),
    );
    with_cache_control(txs_json(&s, rows, page, per, total).await, CC)
}
/// Single-pass live cell stats + cached account_books tx count for `/api/v1/addresses/:id`
/// (mirrors Ruby PR #2966 `Address#live_cell_stats` + `Address#current_ckb_transactions_count`).
async fn enrich_address_live_stats(s: &AppState, r: &Map<String, Value>) -> Map<String, Value> {
    let mut out = r.clone();
    let aid: i64 = get_str(r, "id").parse().unwrap_or(-1);
    if aid < 0 {
        return out;
    }
    let updated_ts = epoch_secs(r, "updated_at");
    let cell_key = format!("address_live_cell_stats:{aid}:{updated_ts}");

    let (live_stats, tx_cnt) = tokio::join!(
        async {
            if let Some(raw) = s.cache_get(&cell_key).await {
                serde_json::from_str::<(i64, String, String)>(&raw)
                    .unwrap_or((0, "0".into(), "0".into()))
            } else if let Some(row) = one_bound(
                s,
                "SELECT COUNT(*) AS cnt, COALESCE(SUM(capacity), 0)::bigint::text AS bal, COALESCE(SUM(CASE WHEN type_hash IS NOT NULL OR data_hash IS NOT NULL THEN capacity ELSE 0 END), 0)::bigint::text AS occ FROM cell_outputs_live WHERE address_id = $1",
                &[int(aid)],
            )
            .await
            {
                let vals = (
                    i64_or_zero(&row, "cnt"),
                    get_str(&row, "bal"),
                    get_str(&row, "occ"),
                );
                if let Ok(ser) = serde_json::to_string(&vals) {
                    s.cache_put(&cell_key, &ser, 10).await;
                }
                vals
            } else {
                (
                    i64_or_zero(r, "live_cells_count"),
                    get_str(r, "balance"),
                    get_str(r, "balance_occupied"),
                )
            }
        },
        count_address_txs(s, r),
    );
    let (live_cnt, balance, occupied) = live_stats;

    out.insert("live_cells_count".into(), Value::String(live_cnt.to_string()));
    out.insert("balance".into(), Value::String(balance));
    out.insert("balance_occupied".into(), Value::String(occupied));
    out.insert(
        "ckb_transactions_count".into(),
        Value::String(tx_cnt.to_string()),
    );
    out
}

async fn address_show(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    const CC: &str = "max-age=10, public, must-revalidate, stale-while-revalidate=10";
    let is_lock_hash = id.starts_with("0x") && id.len() == 66;
    let is_ckb_addr = id.starts_with("ckb1") || id.starts_with("ckt1");
    let page: i64 = q
        .get("page")
        .and_then(|v| v.parse().ok())
        .filter(|&n| (1..=MAX_PAGE).contains(&n))
        .unwrap_or(1);
    let per: i64 = q
        .get("page_size")
        .and_then(|v| v.parse().ok())
        .filter(|&n| n >= 1)
        .map(|n: i64| n.min(100))
        .unwrap_or(100);
    match find_addresses(&s, &id).await {
        Ok(rows) => {
            if is_lock_hash {
                let r = &rows[0];
                let (_, is_special, special_address, _, lock_script) = address_extras(&s, r).await;
                let lock_info = compute_lock_info(&s, &lock_script).await;
                let node_lock_script = lock_script
                    .as_object()
                    .map(|o| {
                        serde_json::json!({
                            "args": o.get("args").cloned().unwrap_or(Value::Null),
                            "code_hash": o.get("code_hash").cloned().unwrap_or(Value::Null),
                            "hash_type": o.get("hash_type").cloned().unwrap_or(Value::Null),
                        })
                    })
                    .unwrap_or(Value::Null);
                let mut attrs = serde_json::json!({
                    "lock_info": lock_info,
                    "address_hash": r.get("address_hash").cloned().unwrap_or(Value::Null),
                    "lock_hash": r.get("lock_hash").cloned().unwrap_or(Value::Null),
                    "balance": get_str(r, "balance"),
                    "transactions_count": get_str(r, "ckb_transactions_count"),
                    "dao_deposit": get_str(r, "dao_deposit"),
                    "interest": get_str(r, "interest"),
                    "is_special": is_special.to_string(),
                    "live_cells_count": get_str(r, "live_cells_count"),
                    "mined_blocks_count": get_str(r, "mined_blocks_count"),
                    "lock_script": node_lock_script,
                    "balance_occupied": get_str(r, "balance_occupied"),
                });
                if is_special {
                    if let Value::Object(ref mut m) = attrs {
                        m.insert(
                            "special_address".into(),
                            special_address.unwrap_or(Value::Null),
                        );
                    }
                }
                return with_cache_control(json(v1_data(&row_id(r), "lock_hash", attrs)), CC);
            }
            let mut items = Vec::with_capacity(rows.len());
            for r in &rows {
                let (mut enriched, (udt_accounts, is_special, special_address, btc_hash, lock_script)) =
                    tokio::join!(enrich_address_live_stats(&s, r), address_extras(&s, r));
                let lock_info = compute_lock_info(&s, &lock_script).await;
                enriched.insert("lock_info".into(), lock_info);
                let query_addr = if is_ckb_addr { Some(id.as_str()) } else { None };
                let attrs = address_attrs(
                    &enriched,
                    query_addr,
                    udt_accounts,
                    is_special,
                    special_address,
                    btc_hash,
                    lock_script,
                );
                items.push((row_id(r), attrs));
            }
            let total = items.len() as i64;
            with_cache_control(
                json(v1_list(items, "address", meta_v1(page, per, total))),
                CC,
            )
        }
        Err(r) => with_cache_control(r, CC),
    }
}
async fn address_tx_list(s: AppState, id: String, q: Q, kind: &str) -> Response {
    if kind == "udt" {
        // Mirror Validations::AddressUdtTransaction (runs before validate_pagination_params).
        let th_opt = q.get("type_hash").map(|v| v.as_str()).unwrap_or("");
        let valid_th = th_opt.starts_with("0x")
            && th_opt.len() == 66
            && th_opt[2..].bytes().all(|b| b.is_ascii_hexdigit());
        let valid_addr = ckb_explorer_core::external::is_valid_ckb_address(&id);
        let mut errs = Vec::new();
        if !valid_th {
            errs.push(ckb_explorer_core::error::ApiError::new(
                "URI parameters is invalid",
                "URI parameters should be a type hash",
                1025,
                422,
            ));
        }
        if !valid_addr {
            errs.push(ckb_explorer_core::error::ApiError::new(
                "URI parameters is invalid",
                "URI parameters should be a address hash",
                1009,
                422,
            ));
        }
        if !errs.is_empty() {
            return err(errs);
        }
    }
    let (page, per) = match pagination(&q) {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    let offset = (page - 1).max(0) * per;
    if kind != "dao" && kind != "udt" && kind != "pending" {
        const CC: &str = "max-age=10, public, must-revalidate, stale-while-revalidate=5";
        let sort_raw = q.get("sort").map(|x| x.as_str()).unwrap_or("time.desc");
        let sort_dir = match sort_raw.split_once('.').map(|(_, o)| o) {
            Some(o) if o.eq_ignore_ascii_case("desc") => "DESC",
            _ => "ASC",
        };
        let is_ckb_or_hex =
            id.starts_with("ckb1") || id.starts_with("ckt1") || (id.starts_with("0x") && id.len() == 66);
        if !is_ckb_or_hex {
            if let Some(ba) = one_bound(
                &s,
                "SELECT id FROM bitcoin_addresses WHERE address_hash = $1 LIMIT 1",
                &[bytes(id.as_bytes().to_vec())],
            )
            .await
            {
                let ba_id = get_str(&ba, "id").parse::<i64>().unwrap_or(-1);
                let rows_sql = format!(
                    "SELECT t.* FROM ckb_transactions t JOIN btc_account_books bab ON bab.ckb_transaction_id = t.id WHERE bab.bitcoin_address_id = $1 ORDER BY bab.ckb_transaction_id {sort_dir} LIMIT {per} OFFSET {offset}"
                );
                let p1 = [int(ba_id)];
                let p2 = [int(ba_id)];
                let (rows, total) = tokio::join!(
                    all_bound(&s, &rows_sql, &p1),
                    count_bound(
                        &s,
                        "SELECT count(*) AS c FROM btc_account_books WHERE bitcoin_address_id = $1",
                        &p2,
                    ),
                );
                let meta = meta_v1_with_limit(page, per, total, s.cfg.query_default_limit);
                return with_cache_control(
                    txs_preview_json_opts(&s, rows, meta, false, None).await,
                    CC,
                );
            }
        }
        let a = match find_address(&s, &id).await {
            Ok(a) => a,
            Err(r) => return with_cache_control(r, CC),
        };
        let (rows, total) = address_txs(&s, &a, page, per, sort_dir).await;
        let db_addr = get_str(&a, "address_hash");
        let replace = if (id.starts_with("ckb1") || id.starts_with("ckt1"))
            && !db_addr.is_empty()
            && db_addr != id
        {
            Some((db_addr.as_str(), id.as_str()))
        } else {
            None
        };
        let meta = meta_v1_with_limit(page, per, total, s.cfg.query_default_limit);
        return with_cache_control(
            txs_preview_json_opts(&s, rows, meta, true, replace).await,
            CC,
        );
    }
    match kind {
        "dao" => {
            let a = match find_address(&s, &id).await {
                Ok(a) => a,
                Err(r) => return r,
            };
            let aid = get_str(&a, "id").parse::<i64>().unwrap_or(-1);
            let rows = all_bound(
                &s,
                &format!("SELECT DISTINCT t.* FROM ckb_transactions t JOIN dao_events de ON de.ckb_transaction_id = t.id WHERE de.address_id = $1 ORDER BY t.block_timestamp DESC NULLS LAST, t.tx_index DESC LIMIT {per} OFFSET {offset}"),
                &[int(aid)],
            )
            .await;
            let total = count_bound(
                &s,
                "SELECT count(DISTINCT ckb_transaction_id) AS c FROM dao_events WHERE address_id = $1",
                &[int(aid)],
            )
            .await;
            txs_preview_json(&s, rows, page, per, total, false).await
        }
        "udt" => {
            let a = match find_address(&s, &id).await {
                Ok(a) => a,
                Err(r) => return r,
            };
            let aid: i64 = get_str(&a, "id").parse().unwrap_or(-1);
            let th = q.get("type_hash").map(|v| v.as_str()).unwrap_or("");
            let Some(u) = find_udt(&s, th).await else {
                return udt_err();
            };
            let uid: i64 = get_str(&u, "id").parse().unwrap_or(-1);
            let rows = all_bound(
                &s,
                &format!("SELECT t.* FROM ckb_transactions t JOIN address_udt_transactions aut ON aut.ckb_transaction_id = t.id JOIN udt_transactions ut ON ut.ckb_transaction_id = t.id WHERE aut.address_id = $1 AND ut.udt_id = $2 AND t.tx_status = 2 ORDER BY t.block_timestamp DESC NULLS LAST, t.tx_index DESC LIMIT {per} OFFSET {offset}"),
                &[int(aid), int(uid)],
            )
            .await;
            let total = count_bound(
                &s,
                "SELECT count(*) AS c FROM address_udt_transactions aut JOIN udt_transactions ut ON ut.ckb_transaction_id = aut.ckb_transaction_id WHERE aut.address_id = $1 AND ut.udt_id = $2",
                &[int(aid), int(uid)],
            )
            .await;
            txs_preview_json(&s, rows, page, per, total, false).await
        }
        _ => {
            const PCC: &str = "max-age=10, public, must-revalidate, stale-while-revalidate=10";
            let addrs = match find_addresses(&s, &id).await {
                Ok(v) => v,
                Err(r) => return with_cache_control(r, PCC),
            };
            let aids: Vec<String> = addrs.iter().map(|a| get_str(a, "id")).collect();
            let sort_raw = q.get("sort").map(|x| x.as_str()).unwrap_or("time.desc");
            let (sort_col, sort_dir) = {
                let mut it = sort_raw.splitn(2, '.');
                let c = match it.next().unwrap_or("time") {
                    "time" => "t.block_timestamp",
                    _ => "t.id",
                };
                let d = match it.next() {
                    Some(o) if o.eq_ignore_ascii_case("desc") => "DESC",
                    _ => "ASC",
                };
                (c, d)
            };
            let order_sql = if sort_col == "t.id" {
                format!("t.id {sort_dir}")
            } else {
                format!("{sort_col} {sort_dir} NULLS LAST, t.id {sort_dir}")
            };
            let rows = all_bound(
                &s,
                &format!("SELECT t.*, ab.income AS ab_income FROM ckb_transactions_pending t JOIN account_books ab ON ab.ckb_transaction_id = t.id WHERE ab.address_id = ANY($1) ORDER BY {order_sql} LIMIT {per} OFFSET {offset}"),
                &[int_list(&aids)],
            )
            .await;
            let total = count_bound(
                &s,
                "SELECT count(*) AS c FROM ckb_transactions_pending t JOIN account_books ab ON ab.ckb_transaction_id = t.id WHERE ab.address_id = ANY($1)",
                &[int_list(&aids)],
            )
            .await;
            let db_addr = addrs
                .first()
                .map(|a| get_str(a, "address_hash"))
                .unwrap_or_default();
            let replace = if (id.starts_with("ckb1") || id.starts_with("ckt1"))
                && !db_addr.is_empty()
                && db_addr != id
            {
                Some((db_addr.as_str(), id.as_str()))
            } else {
                None
            };
            with_cache_control(
                txs_preview_json_opts(&s, rows, meta_v1(page, per, total), true, replace).await,
                PCC,
            )
        }
    }
}
async fn address_cells(s: AppState, id: String, q: Q, live: bool) -> Response {
    const CC: &str = "max-age=60, public, must-revalidate, stale-while-revalidate=10";
    let (page, per) = match pagination(&q) {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    let addrs = match find_addresses(&s, &id).await {
        Ok(v) => v,
        Err(r) => return with_cache_control(r, CC),
    };
    let aids: Vec<String> = addrs.iter().map(|a| get_str(a, "id")).collect();
    let table = if live {
        "cell_outputs_live"
    } else {
        "cell_outputs"
    };
    let offset = (page - 1).max(0) * per;
    let sort_raw = q
        .get("sort")
        .map(|x| x.as_str())
        .unwrap_or("block_timestamp.desc");
    let (sort_col, sort_dir) = {
        let mut it = sort_raw.splitn(2, '.');
        let c = match it.next().unwrap_or("block_timestamp") {
            "capacity" => "co.capacity",
            "id" => "co.id",
            _ => "co.block_timestamp",
        };
        let d = match it.next() {
            Some(s) if s.eq_ignore_ascii_case("desc") => "DESC",
            _ => "ASC",
        };
        (c, d)
    };

    const MEGA_ADDRESS_LIVE_CELLS_THRESHOLD: i64 = 50_000;
    const DEPLOYMENT_DRIVE_FROM_CONTRACTS_THRESHOLD: i64 = 5_000;

    let stored_live_cells: i64 = addrs.iter().map(|a| get_i64(a, "live_cells_count")).sum();
    let stored_txs: i64 = addrs
        .iter()
        .map(|a| get_i64(a, "ckb_transactions_count"))
        .sum();
    let all_have_lock_script = addrs
        .iter()
        .all(|a| !get_str(a, "lock_script_id").is_empty());
    let effective_sort_col = if live
        && sort_col == "co.block_timestamp"
        && stored_live_cells < DEPLOYMENT_DRIVE_FROM_CONTRACTS_THRESHOLD
    {
        "(co.block_timestamp + 0)"
    } else {
        sort_col
    };

    let (rows, total) = if !live {
        // Deployed cells: Contract.joins(:deployed_cell_output).where(cell_outputs: { address_id: aids })
        // For mega-addresses, drive from the small `contracts` table (~few thousand rows) via
        // `cell_outputs` PK lookup instead of scanning hundreds of thousands of address cells.
        if stored_live_cells >= DEPLOYMENT_DRIVE_FROM_CONTRACTS_THRESHOLD
            || stored_txs >= DEPLOYMENT_DRIVE_FROM_CONTRACTS_THRESHOLD
        {
            let dep_rows = all(
                &s,
                "SELECT deployed_cell_output_id FROM contracts WHERE deployed_cell_output_id IS NOT NULL",
            )
            .await;
            let dep_ids: Vec<String> = dep_rows
                .iter()
                .map(|r| get_str(r, "deployed_cell_output_id"))
                .filter(|v| !v.is_empty())
                .collect();
            if dep_ids.is_empty() {
                (vec![], 0)
            } else {
                let matched_rows = all_bound(
                    &s,
                    "SELECT co.id FROM cell_outputs co \
                     WHERE co.id = ANY($1) AND co.status IN (0, 1) AND (co.address_id + 0) = ANY($2)",
                    &[int_list(&dep_ids), int_list(&aids)],
                )
                .await;
                let matched_ids: Vec<String> = matched_rows
                    .iter()
                    .map(|r| get_str(r, "id"))
                    .filter(|v| !v.is_empty())
                    .collect();
                if matched_ids.is_empty() {
                    (vec![], 0)
                } else {
                    let tot = matched_ids.len() as i64;
                    let list_sql = format!(
                        "SELECT co.* FROM cell_outputs co \
                         WHERE co.id = ANY($1) AND co.status IN (0, 1) \
                         ORDER BY {sort_col} {sort_dir} LIMIT {per} OFFSET {offset}"
                    );
                    let rows = all_bound(&s, &list_sql, &[int_list(&matched_ids)]).await;
                    (rows, tot)
                }
            }
        } else {
            let list_sql = format!(
                "SELECT co.* FROM cell_outputs co JOIN contracts ct ON ct.deployed_cell_output_id = co.id WHERE co.address_id = ANY($1) ORDER BY {sort_col} {sort_dir} LIMIT {per} OFFSET {offset}"
            );
            let cnt_sql = "SELECT count(*) AS c FROM cell_outputs co JOIN contracts ct ON ct.deployed_cell_output_id = co.id WHERE co.address_id = ANY($1)";
            let p1 = [int_list(&aids)];
            let p2 = [int_list(&aids)];
            tokio::join!(all_bound(&s, &list_sql, &p1), count_bound(&s, cnt_sql, &p2))
        }
    } else {
        let bound_status = q.get("bound_status").filter(|x| !x.is_empty());
        let tag = q.get("tag").filter(|x| !x.is_empty()).map(|x| x.as_str());

        if bound_status.is_none()
            && tag == Some("deployment")
            && stored_live_cells >= DEPLOYMENT_DRIVE_FROM_CONTRACTS_THRESHOLD
        {
            // Drive from the small `contracts` table via `cell_outputs_live_pkey (id, status)`
            // so mega-addresses with 100k+ live cells do not scan all their live cells twice.
            let dep_rows = all(
                &s,
                "SELECT deployed_cell_output_id FROM contracts WHERE deployed_cell_output_id IS NOT NULL",
            )
            .await;
            let dep_ids: Vec<String> = dep_rows
                .iter()
                .map(|r| get_str(r, "deployed_cell_output_id"))
                .filter(|v| !v.is_empty())
                .collect();
            if dep_ids.is_empty() {
                (vec![], 0)
            } else {
                let matched_rows = all_bound(
                    &s,
                    "SELECT co.id FROM cell_outputs_live co \
                     WHERE co.id = ANY($1) AND co.status = 0 AND (co.address_id + 0) = ANY($2)",
                    &[int_list(&dep_ids), int_list(&aids)],
                )
                .await;
                let matched_ids: Vec<String> = matched_rows
                    .iter()
                    .map(|r| get_str(r, "id"))
                    .filter(|v| !v.is_empty())
                    .collect();
                if matched_ids.is_empty() {
                    (vec![], 0)
                } else {
                    let tot = matched_ids.len() as i64;
                    let list_sql = format!(
                        "SELECT co.* FROM cell_outputs_live co \
                         WHERE co.id = ANY($1) AND co.status = 0 \
                         ORDER BY {sort_col} {sort_dir} LIMIT {per} OFFSET {offset}"
                    );
                    let rows = all_bound(&s, &list_sql, &[int_list(&matched_ids)]).await;
                    (rows, tot)
                }
            }
        } else {
            let mut effective_aids = aids.clone();
            let mut tag_resolved_by_address = false;
            let mut empty_short_circuit = false;

            // Every CKB address has a single `lock_script_id`. Pre-filter `addresses` against
            // `lock_scripts` (~0.1ms PK lookup) for `fiber` / `multisig` tags when `bound_status`
            // is absent: non-matching addresses short-circuit immediately instead of scanning
            // `cell_outputs_live_block_timestamp_idx` to a 15s statement timeout.
            if bound_status.is_none() && all_have_lock_script {
                match tag {
                    Some("fiber") => {
                        if let Some(ch) =
                            s.cfg.fiber_funding_code_hash.as_deref().and_then(hex_bytes)
                        {
                            let matched = all_bound(
                                &s,
                                "SELECT a.id FROM addresses a \
                                 JOIN lock_scripts ls ON ls.id = a.lock_script_id \
                                 WHERE a.id = ANY($1) AND ls.code_hash = $2",
                                &[int_list(&aids), bytes(ch)],
                            )
                            .await;
                            effective_aids = matched
                                .iter()
                                .map(|r| get_str(r, "id"))
                                .filter(|v| !v.is_empty())
                                .collect();
                            tag_resolved_by_address = true;
                            if effective_aids.is_empty() {
                                empty_short_circuit = true;
                            }
                        } else {
                            empty_short_circuit = true;
                        }
                    }
                    Some("multisig") => {
                        let m1 = s.cfg.multisig_code_hash.as_deref().and_then(hex_bytes);
                        let m2 = s
                            .cfg
                            .secp_multisig_cell_type_hash
                            .as_deref()
                            .and_then(hex_bytes);
                        match (m1, m2) {
                            (Some(c1), Some(c2)) => {
                                let matched = all_bound(
                                    &s,
                                    "SELECT a.id FROM addresses a \
                                     JOIN lock_scripts ls ON ls.id = a.lock_script_id \
                                     WHERE a.id = ANY($1) \
                                       AND ((ls.code_hash = $2 AND ls.hash_type = 'data1') \
                                         OR (ls.code_hash = $3 AND ls.hash_type = 'type'))",
                                    &[int_list(&aids), bytes(c1), bytes(c2)],
                                )
                                .await;
                                effective_aids = matched
                                    .iter()
                                    .map(|r| get_str(r, "id"))
                                    .filter(|v| !v.is_empty())
                                    .collect();
                                tag_resolved_by_address = true;
                                if effective_aids.is_empty() {
                                    empty_short_circuit = true;
                                }
                            }
                            _ => empty_short_circuit = true,
                        }
                    }
                    _ => {}
                }
            }

            let mut joins = String::new();
            let mut conds: Vec<String> = Vec::new();
            let mut params: Vec<ckb_explorer_core::db::Bound> = Vec::new();
            let mut idx = 1usize;

            if let Some(bs) = bound_status {
                let bs_int: i64 = match bs.as_str() {
                    "bound" => 0,
                    "unbound" => 1,
                    "binding" => 2,
                    "normal" => 3,
                    _ => -1,
                };
                joins.push_str(" JOIN bitcoin_vouts bv ON bv.cell_output_id = co.id");
                conds.push(format!("bv.address_id = ANY(${idx})"));
                params.push(int_list(&effective_aids));
                idx += 1;
                conds.push(format!("bv.status = ${idx}"));
                params.push(int(bs_int));
                idx += 1;
            } else {
                conds.push(format!("co.address_id = ANY(${idx})"));
                params.push(int_list(&effective_aids));
                idx += 1;
            }

            if !empty_short_circuit && !tag_resolved_by_address {
                if let Some(tag_val) = tag {
                    match tag_val {
                        "fiber" => {
                            if let Some(ch) =
                                s.cfg.fiber_funding_code_hash.as_deref().and_then(hex_bytes)
                            {
                                joins.push_str(" JOIN lock_scripts ls ON ls.id = co.lock_script_id");
                                conds.push(format!("ls.code_hash = ${idx}"));
                                params.push(bytes(ch));
                            } else {
                                empty_short_circuit = true;
                            }
                        }
                        "multisig" => {
                            let m1 = s.cfg.multisig_code_hash.as_deref().and_then(hex_bytes);
                            let m2 = s
                                .cfg
                                .secp_multisig_cell_type_hash
                                .as_deref()
                                .and_then(hex_bytes);
                            match (m1, m2) {
                                (Some(c1), Some(c2)) => {
                                    joins.push_str(
                                        " JOIN lock_scripts ls ON ls.id = co.lock_script_id",
                                    );
                                    conds.push(format!(
                                        "((ls.code_hash = ${idx} AND ls.hash_type = 'data1') OR (ls.code_hash = ${} AND ls.hash_type = 'type'))",
                                        idx + 1
                                    ));
                                    params.push(bytes(c1));
                                    params.push(bytes(c2));
                                }
                                _ => empty_short_circuit = true,
                            }
                        }
                        "deployment" => {
                            joins.push_str(
                                " JOIN contracts ct ON ct.deployed_cell_output_id = co.id",
                            );
                        }
                        _ => empty_short_circuit = true,
                    }
                }
            }

            if empty_short_circuit {
                (vec![], 0)
            } else {
                let where_sql = conds.join(" AND ");
                let list_sql = format!(
                    "SELECT co.* FROM {table} co{joins} WHERE {where_sql} ORDER BY {effective_sort_col} {sort_dir} LIMIT {per} OFFSET {offset}"
                );
                let use_stored_count = bound_status.is_none()
                    && (tag.is_none() || tag_resolved_by_address)
                    && effective_aids.len() == aids.len()
                    && stored_live_cells >= MEGA_ADDRESS_LIVE_CELLS_THRESHOLD;
                if use_stored_count {
                    let rows = all_bound(&s, &list_sql, &params).await;
                    (rows, stored_live_cells)
                } else {
                    let cnt_sql =
                        format!("SELECT count(*) AS c FROM {table} co{joins} WHERE {where_sql}");
                    let can_cache_cnt = bound_status.is_none()
                        && (tag.is_none() || tag_resolved_by_address);
                    let cnt_fut = async {
                        if can_cache_cnt {
                            let max_upd = addrs
                                .iter()
                                .map(|a| epoch_secs(a, "updated_at"))
                                .max()
                                .unwrap_or_default();
                            let ckey = format!(
                                "rust:v1:addr_live_cells_cnt:{}:{max_upd}",
                                effective_aids.join(",")
                            );
                            if let Some(cached) = s.cache_get(&ckey).await {
                                if let Ok(c) = cached.parse::<i64>() {
                                    return c;
                                }
                            }
                            let c = count_bound(&s, &cnt_sql, &params).await;
                            s.cache_put(&ckey, &c.to_string(), 15).await;
                            c
                        } else {
                            count_bound(&s, &cnt_sql, &params).await
                        }
                    };
                    tokio::join!(all_bound(&s, &list_sql, &params), cnt_fut)
                }
            }
        }
    };

    let items = serialize_cell_outputs_v1_items(&s, &rows).await;
    with_cache_control(
        json(v1_list(items, "cell_output", meta_v1(page, per, total))),
        CC,
    )
}
async fn address_txs_csv_query(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    let id = q.get("id").cloned().unwrap_or_default();
    address_txs_csv_impl(s, id, q).await
}
async fn address_txs_csv(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    address_txs_csv_impl(s, id, q).await
}
async fn address_txs_csv_impl(s: AppState, id: String, q: Q) -> Response {
    let addrs = match find_addresses(&s, &id).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let aids: Vec<String> = addrs.iter().map(|a| get_str(a, "id")).collect();
    let range = CsvRange::from_query(&q);
    let mut conds = vec!["ab.address_id = ANY($1)".to_string()];
    let mut params = vec![int_list(&aids)];
    let mut idx = 2usize;
    if let Some(v) = range.start_date {
        conds.push(format!("t.block_timestamp >= ${idx}"));
        params.push(int(v));
        idx += 1;
    }
    if let Some(v) = range.end_date {
        conds.push(format!("t.block_timestamp <= ${idx}"));
        params.push(int(v));
        idx += 1;
    }
    if let Some(v) = range.start_number {
        conds.push(format!("t.block_number >= ${idx}"));
        params.push(int(v));
        idx += 1;
    }
    if let Some(v) = range.end_number {
        conds.push(format!("t.block_number <= ${idx}"));
        params.push(int(v));
        idx += 1;
    }
    let limit = s.cfg.query_default_limit.max(1);
    params.push(int(limit));
    let id_sql = format!(
        "SELECT ab.ckb_transaction_id AS tx_id FROM account_books ab JOIN ckb_transactions t ON t.id = ab.ckb_transaction_id WHERE {} ORDER BY ab.block_number DESC NULLS LAST, ab.tx_index DESC NULLS LAST LIMIT ${idx}",
        conds.join(" AND ")
    );
    let tx_id_rows = all_bound(&s, &id_sql, &params).await;
    let mut tx_ids: Vec<String> = Vec::new();
    let mut seen_tx_ids = std::collections::HashSet::new();
    for r in &tx_id_rows {
        let tid = get_str(r, "tx_id");
        if !tid.is_empty() && seen_tx_ids.insert(tid.clone()) {
            tx_ids.push(tid);
        }
    }

    let mut out_rows = Vec::new();
    if !tx_ids.is_empty() {
        let txs = all_bound(
            &s,
            "SELECT id, tx_hash, block_number, block_timestamp, transaction_fee FROM ckb_transactions WHERE id = ANY($1) ORDER BY id DESC",
            &[int_list(&tx_ids)],
        )
        .await;
        let cell_params = [int_list(&tx_ids), int_list(&aids)];
        let (in_cells, out_cells) = tokio::join!(
            all_bound(
                &s,
                "SELECT id, consumed_by_id AS tx_id, capacity, cell_type, type_hash, udt_amount FROM cell_outputs WHERE consumed_by_id = ANY($1) AND address_id = ANY($2) ORDER BY id ASC",
                &cell_params,
            ),
            all_bound(
                &s,
                "SELECT id, ckb_transaction_id AS tx_id, capacity, cell_type, type_hash, udt_amount FROM cell_outputs WHERE ckb_transaction_id = ANY($1) AND address_id = ANY($2) ORDER BY id ASC",
                &cell_params,
            ),
        );

        let is_udt_cell = |ct: &str| matches!(ct, "3" | "14" | "15" | "17" | "20" | "udt" | "omiga_inscription" | "xudt" | "xudt_compatible" | "ssri");
        let is_dao_cell = |ct: &str| matches!(ct, "1" | "2" | "nervos_dao_deposit" | "nervos_dao_withdrawing");

        let mut udt_hashes: Vec<String> = Vec::new();
        let mut seen_hashes = std::collections::HashSet::new();
        for c in in_cells.iter().chain(out_cells.iter()) {
            let ct = get_str(c, "cell_type");
            if is_udt_cell(&ct) {
                let th = get_str(c, "type_hash");
                if !th.is_empty() && seen_hashes.insert(th.clone()) {
                    udt_hashes.push(th);
                }
            }
        }
        let mut udt_meta: std::collections::HashMap<String, (String, Option<i32>, bool)> =
            std::collections::HashMap::new();
        if !udt_hashes.is_empty() {
            let urows = all_bound(
                &s,
                "SELECT type_hash, symbol, decimal, published FROM udts WHERE type_hash = ANY($1) AND published = true",
                &[text_list(&udt_hashes)],
            )
            .await;
            for u in urows {
                let th = get_str(&u, "type_hash");
                let sym = get_str(&u, "symbol");
                let dec = u
                    .get("decimal")
                    .and_then(|v| match v {
                        Value::Number(n) => n.as_i64().map(|x| x as i32),
                        Value::String(s) => s.parse::<i32>().ok(),
                        _ => None,
                    });
                udt_meta.insert(th, (sym, dec, true));
            }
        }

        let mut in_by_tx: std::collections::HashMap<String, Vec<&Map<String, Value>>> =
            std::collections::HashMap::new();
        for c in &in_cells {
            in_by_tx.entry(get_str(c, "tx_id")).or_default().push(c);
        }
        let mut out_by_tx: std::collections::HashMap<String, Vec<&Map<String, Value>>> =
            std::collections::HashMap::new();
        for c in &out_cells {
            out_by_tx.entry(get_str(c, "tx_id")).or_default().push(c);
        }

        struct UnitAgg {
            capacity: bigdecimal::BigDecimal,
            udt_amount: bigdecimal::BigDecimal,
        }
        let aggregate_cells = |cells: &[&Map<String, Value>]| -> (Vec<String>, std::collections::HashMap<String, UnitAgg>) {
            let mut order: Vec<String> = Vec::new();
            let mut map: std::collections::HashMap<String, UnitAgg> = std::collections::HashMap::new();
            for c in cells {
                let ct = get_str(c, "cell_type");
                let th = get_str(c, "type_hash");
                let unit = if is_dao_cell(&ct) || !is_udt_cell(&ct) || th.is_empty() {
                    "CKB".to_string()
                } else {
                    th
                };
                let cap = parse_big_decimal(&get_str(c, "capacity"));
                let amt = parse_big_decimal(&get_str(c, "udt_amount"));
                if let Some(agg) = map.get_mut(&unit) {
                    agg.capacity += cap;
                    agg.udt_amount += amt;
                } else {
                    order.push(unit.clone());
                    map.insert(
                        unit,
                        UnitAgg {
                            capacity: cap,
                            udt_amount: amt,
                        },
                    );
                }
            }
            (order, map)
        };

        for tx in &txs {
            let txid = get_str(tx, "id");
            let t_ins = in_by_tx.get(&txid).map(|v| v.as_slice()).unwrap_or(&[]);
            let t_outs = out_by_tx.get(&txid).map(|v| v.as_slice()).unwrap_or(&[]);
            let (in_order, in_map) = aggregate_cells(t_ins);
            let (out_order, out_map) = aggregate_cells(t_outs);
            let mut units: Vec<String> = Vec::new();
            for u in in_order.into_iter().chain(out_order) {
                if !units.contains(&u) {
                    units.push(u);
                }
            }
            let has_ckb = units.iter().any(|u| u == "CKB");
            let fee = shannon_to_ckb(&get_str(tx, "transaction_fee"));
            let ts_str = get_str(tx, "block_timestamp");
            let dt = date_utc_ms(ts_str.parse().unwrap_or(0));
            let tx_hash = get_str(tx, "tx_hash");
            let block_no = get_str(tx, "block_number");

            for (i, unit) in units.iter().enumerate() {
                let (token, data) = if unit == "CKB" {
                    (
                        "CKB".to_string(),
                        build_ckb_data(
                            in_map.get(unit).map(|a| &a.capacity),
                            out_map.get(unit).map(|a| &a.capacity),
                        ),
                    )
                } else {
                    let (sym, dec, pub_flag) = udt_meta
                        .get(unit)
                        .cloned()
                        .unwrap_or_else(|| (String::new(), None, false));
                    (
                        udt_token_label(pub_flag, &sym, unit),
                        build_udt_data(
                            in_map.get(unit).map(|a| &a.udt_amount),
                            out_map.get(unit).map(|a| &a.udt_amount),
                            dec,
                        ),
                    )
                };
                let display_fee = if has_ckb {
                    units.len() == 1 || unit == "CKB"
                } else {
                    i == 0
                };
                out_rows.push(vec![
                    tx_hash.clone(),
                    block_no.clone(),
                    ts_str.clone(),
                    token,
                    data.method.to_string(),
                    data.token_in,
                    data.token_out,
                    data.balance_diff,
                    if display_fee {
                        fee.clone()
                    } else {
                        "/".to_string()
                    },
                    dt.clone(),
                ]);
            }
        }
    }

    csv_response(
        "ckb_transactions.csv",
        &[
            "Txn hash",
            "Blockno",
            "UnixTimestamp",
            "Token",
            "Method",
            "Token In",
            "Token Out",
            "Token Balance Change",
            "TxnFee(CKB)",
            "date(UTC)",
        ],
        out_rows,
    )
}

async fn cell_script_show(s: &AppState, id: &str, kind: &str) -> Response {
    let is_input = kind.starts_with("in_");
    let Ok(cid) = id.parse::<i64>() else {
        return e(
            if is_input { 1013 } else { 1015 },
            "URI parameters is invalid",
            "URI parameters should be a integer",
            422,
        );
    };
    let (typ, notfound) = match kind {
        "in_lock" => (
            "lock_script",
            (1014, "Cell Input Not Found", "No cell input records found by given id"),
        ),
        "in_type" => (
            "type_script",
            (1014, "Cell Input Not Found", "No cell input records found by given id"),
        ),
        "out_lock" => (
            "lock_script",
            (1016, "Cell Output Not Found", "No cell output records found by given id"),
        ),
        _ => (
            "type_script",
            (1016, "Cell Output Not Found", "No cell output records found by given id"),
        ),
    };
    let co_id = if is_input {
        match one_bound(
            s,
            "SELECT previous_cell_output_id FROM cell_inputs WHERE id = $1 LIMIT 1",
            &[int(cid)],
        )
        .await
        {
            Some(r) => get_str(&r, "previous_cell_output_id"),
            None => return e(notfound.0, notfound.1, notfound.2, 404),
        }
    } else {
        cid.to_string()
    };
    let co = one_bound(
        s,
        "SELECT lock_script_id, type_script_id FROM cell_outputs WHERE id = $1 LIMIT 1",
        &[int(co_id.parse::<i64>().unwrap_or(-1))],
    )
    .await;
    let Some(co) = co else {
        return e(notfound.0, notfound.1, notfound.2, 404);
    };
    if typ == "lock_script" {
        let sid = get_str(&co, "lock_script_id");
        let ls_val = lock_script_json(s, &co).await;
        if ls_val.is_null() {
            return e(notfound.0, notfound.1, notfound.2, 404);
        }
        return json(v1_data(&Value::String(sid), "lock_script", ls_val));
    }
    let sid = get_str(&co, "type_script_id");
    let Ok(ts_id) = sid.parse::<i64>() else {
        return json(serde_json::json!({ "data": Value::Null }));
    };
    let Some(ts) = one_bound(
        s,
        "SELECT * FROM type_scripts WHERE id = $1 LIMIT 1",
        &[int(ts_id)],
    )
    .await
    else {
        return json(serde_json::json!({ "data": Value::Null }));
    };
    let code_hash = get_str(&ts, "code_hash");
    let hash_type = get_str(&ts, "hash_type");
    let variants = hash_bytea_variants(&code_hash);
    let verified_name = if hash_type == "type" {
        one_bound(
            s,
            "SELECT c.name FROM contracts c JOIN cell_outputs_live co ON co.id = c.deployed_cell_output_id WHERE c.verified = true AND c.type_hash = ANY($1) LIMIT 1",
            &[bytes_list(variants)],
        )
        .await
    } else {
        one_bound(
            s,
            "SELECT c.name FROM contracts c JOIN cell_outputs_live co ON co.id = c.deployed_cell_output_id WHERE c.verified = true AND c.data_hash = ANY($1) LIMIT 1",
            &[bytes_list(variants)],
        )
        .await
    }
    .map(|c| c.get("name").cloned().unwrap_or(Value::Null))
    .unwrap_or(Value::Null);
    json(v1_data(
        &row_id(&ts),
        "type_script",
        serde_json::json!({
            "args": ts.get("args").cloned().unwrap_or(Value::Null),
            "code_hash": ts.get("code_hash").cloned().unwrap_or(Value::Null),
            "hash_type": ts.get("hash_type").cloned().unwrap_or(Value::Null),
            "script_hash": ts.get("script_hash").cloned().unwrap_or(Value::Null),
            "verified_script_name": verified_name,
        }),
    ))
}
async fn cell_data_show(s: &AppState, id: &str, is_input: bool) -> Response {
    let Ok(cid) = id.parse::<i64>() else {
        return e(
            if is_input { 1013 } else { 1015 },
            "URI parameters is invalid",
            "URI parameters should be a integer",
            422,
        );
    };
    let co_id = if is_input {
        match one_bound(
            s,
            "SELECT previous_cell_output_id FROM cell_inputs WHERE id = $1 LIMIT 1",
            &[int(cid)],
        )
        .await
        {
            Some(r)
                if get_str(&r, "previous_cell_output_id") != "0"
                    && !get_str(&r, "previous_cell_output_id").is_empty() =>
            {
                get_str(&r, "previous_cell_output_id")
            }
            _ => {
                return e(
                    1014,
                    "Cell Input Not Found",
                    "No cell input records found by given id",
                    404,
                )
            }
        }
    } else {
        cid.to_string()
    };
    let co = one_bound(
        s,
        "SELECT id, data_size FROM cell_outputs WHERE id = $1 LIMIT 1",
        &[int(co_id.parse::<i64>().unwrap_or(-1))],
    )
    .await;
    let Some(co) = co else {
        return if is_input {
            e(1014, "Cell Input Not Found", "No cell input records found by given id", 404)
        } else {
            e(1016, "Cell Output Not Found", "No cell output records found by given id", 404)
        };
    };
    if !is_input && get_i64(&co, "data_size") > 64000 {
        return e(
            1022,
            "Output Data is Too Large",
            "You can download output data up to 64 KB",
            400,
        );
    }
    let data = one_bound(
        s,
        "SELECT encode(data,'hex') AS data FROM cell_data WHERE cell_output_id = $1 LIMIT 1",
        &[int(co_id.parse::<i64>().unwrap_or(-1))],
    )
    .await;
    let hexdata = data.map(|r| get_str(&r, "data")).unwrap_or_default();
    json(v1_data(
        &Value::String(co_id),
        "data",
        serde_json::json!({ "data": format!("0x{hexdata}") }),
    ))
}

const TYPE_ID_CODE_HASH: &str =
    "0x00000000000000000000000000000000000000000000000000545950455f4944";

fn script_attrs(r: &Map<String, Value>) -> Value {
    serde_json::json!({
        "args": r.get("args").cloned().unwrap_or(Value::Null),
        "code_hash": r.get("code_hash").cloned().unwrap_or(Value::Null),
        "hash_type": r.get("hash_type").cloned().unwrap_or(Value::Null),
        "script_hash": r.get("script_hash").cloned().unwrap_or(Value::Null),
    })
}

async fn suggest_hex_matches(s: &AppState, key: &str, stop_at_first: bool) -> Vec<Value> {
    let mut out: Vec<Value> = Vec::new();
    let push_obj = |out: &mut Vec<Value>, id: Value, typ: &str, attrs: Value| {
        out.push(serde_json::json!({ "id": id, "type": typ, "attributes": attrs }));
    };

    // 1. Block by hash
    if let Ok(b) = find_block(s, key).await {
        let (lb_ep, lb_gl, mc_ep, mc_gl) = coinbase_extras(s, &b).await;
        push_obj(
            &mut out,
            row_id(&b),
            "block",
            block_attrs(&b, lb_ep, lb_gl, mc_ep, mc_gl),
        );
        if stop_at_first {
            return out;
        }
    }
    // 2. CKB transaction by tx_hash
    if let Ok(mut t) = find_tx(s, key).await {
        let ((wits, deps, hdeps), (is_rgb, is_btc, rgb_txid, rgb_step), (lt_ep, lt_gl, mt_ep, mt_gl)) = tokio::join!(
            tx_detail_parts(s, &t),
            tx_rgb_flags(s, &t),
            tx_epoch_extras(s, &t),
        );
        attach_reject_reason(s, &mut t).await;
        push_obj(
            &mut out,
            row_id(&t),
            "ckb_transaction",
            tx_attrs(
                &t,
                true,
                Value::Array(vec![]),
                Value::Array(vec![]),
                wits,
                deps,
                hdeps,
                is_rgb,
                is_btc,
                rgb_txid,
                rgb_step,
                lt_ep,
                lt_gl,
                mt_ep,
                mt_gl,
            ),
        );
        if stop_at_first {
            return out;
        }
    }
    // 3. Address by lock_hash
    if let Ok(mut a) = find_address(s, key).await {
        let (ua, sp, special_addr, btc, lock_script) = address_extras(s, &a).await;
        let lock_info = compute_lock_info(s, &lock_script).await;
        a.insert("lock_info".into(), lock_info);
        push_obj(
            &mut out,
            row_id(&a),
            "address",
            address_attrs(&a, None, ua, sp, special_addr, btc, lock_script),
        );
        if stop_at_first {
            return out;
        }
    }
    // 4. UDT by type_hash (spore_cell/did_cell -> TokenItemSerializer, else UdtSerializer)
    if let Some(u) = find_udt(s, key).await {
        let ut = get_i64(&u, "udt_type");
        if matches!(ut, 3 | 7) {
            if let Some(ts) = one_bound(
                s,
                "SELECT id FROM type_scripts WHERE script_hash = $1 LIMIT 1",
                &[txt(key)],
            )
            .await
            {
                let tsid: i64 = get_str(&ts, "id").parse().unwrap_or(-1);
                if let Some(ti) = one_bound(
                    s,
                    "SELECT ti.id, ti.name, ti.icon_url, ti.metadata_url, ti.status, ti.token_id::text AS token_id, \
                     tc.standard AS tc_standard, tc.name AS tc_name, tc.description AS tc_description, \
                     tc.icon_url AS tc_icon_url, tc.symbol AS tc_symbol, tc.sn AS tc_sn \
                     FROM token_items ti LEFT JOIN token_collections tc ON tc.id = ti.collection_id \
                     WHERE ti.type_script_id = $1 LIMIT 1",
                    &[int(tsid)],
                )
                .await
                {
                    let status_v = ti
                        .get("status")
                        .and_then(|v| enum_name("token_item_status", v).or_else(|| Some(v.clone())))
                        .unwrap_or(Value::Null);
                    push_obj(
                        &mut out,
                        row_id(&ti),
                        "token_item",
                        serde_json::json!({
                            "name": ti.get("name").cloned().unwrap_or(Value::Null),
                            "icon_url": ti.get("icon_url").cloned().unwrap_or(Value::Null),
                            "metadata_url": ti.get("metadata_url").cloned().unwrap_or(Value::Null),
                            "status": status_v,
                            "token_id": get_str(&ti, "token_id"),
                            "token_collection": {
                                "standard": ti.get("tc_standard").cloned().unwrap_or(Value::Null),
                                "name": ti.get("tc_name").cloned().unwrap_or(Value::Null),
                                "description": ti.get("tc_description").cloned().unwrap_or(Value::Null),
                                "icon_url": ti.get("tc_icon_url").cloned().unwrap_or(Value::Null),
                                "symbol": ti.get("tc_symbol").cloned().unwrap_or(Value::Null),
                                "sn": ti.get("tc_sn").cloned().unwrap_or(Value::Null),
                            },
                        }),
                    );
                    if stop_at_first {
                        return out;
                    }
                }
            }
        } else {
            let attrs = enrich_udt_attrs(s, &u).await;
            push_obj(&mut out, row_id(&u), "udt", attrs);
            if stop_at_first {
                return out;
            }
        }
    }
    // 5. TypeScript by type_id (args == key AND code_hash == TYPE_ID_CODE_HASH)
    if let Some(tid_ch) = hex_bytes(TYPE_ID_CODE_HASH) {
        if let Some(ts) = one_bound(
            s,
            "SELECT * FROM type_scripts WHERE args = $1 AND code_hash = $2 LIMIT 1",
            &[txt(key), bytes(tid_ch)],
        )
        .await
        {
            push_obj(&mut out, row_id(&ts), "type_script", script_attrs(&ts));
            if stop_at_first {
                return out;
            }
        }
    }
    // 6. TypeScript by code_hash
    if let Some(raw_ch) = hex_bytes(key) {
        if let Some(ts) = one_bound(
            s,
            "SELECT * FROM type_scripts WHERE code_hash = $1 LIMIT 1",
            &[bytes(raw_ch.clone())],
        )
        .await
        {
            push_obj(&mut out, row_id(&ts), "type_script", script_attrs(&ts));
            if stop_at_first {
                return out;
            }
        }
        // 7. LockScript by code_hash
        if let Some(ls) = one_bound(
            s,
            "SELECT * FROM lock_scripts WHERE code_hash = $1 LIMIT 1",
            &[bytes(raw_ch)],
        )
        .await
        {
            push_obj(&mut out, row_id(&ls), "lock_script", script_attrs(&ls));
            if stop_at_first {
                return out;
            }
        }
    }
    // 8. BitcoinTransaction by txid (without 0x prefix)
    let raw_txid = key.strip_prefix("0x").unwrap_or(key);
    if let Some(bt) = one_bound(
        s,
        "SELECT id, convert_from(txid, 'UTF8') AS txid, convert_from(tx_hash, 'UTF8') AS tx_hash \
         FROM bitcoin_transactions WHERE txid = $1 LIMIT 1",
        &[bytes(raw_txid.as_bytes().to_vec())],
    )
    .await
    {
        let btid = get_i64(&bt, "id");
        let ckb_tx_hash = one_bound(
            s,
            "SELECT t.tx_hash FROM bitcoin_transfers btr JOIN ckb_transactions t ON t.id = btr.ckb_transaction_id WHERE btr.bitcoin_transaction_id = $1 LIMIT 1",
            &[int(btid)],
        )
        .await
        .and_then(|r| r.get("tx_hash").cloned())
        .unwrap_or(Value::Null);
        push_obj(
            &mut out,
            row_id(&bt),
            "bitcoin_transaction",
            serde_json::json!({
                "txid": bt.get("txid").cloned().unwrap_or(Value::Null),
                "transaction_hash": bt.get("tx_hash").cloned().unwrap_or(Value::Null),
                "ckb_transaction_hash": ckb_tx_hash,
            }),
        );
        if stop_at_first {
            return out;
        }
    }
    // 9. TokenCollection by sn
    let colls = all_bound(
        s,
        "SELECT id, standard, name, description, icon_url, symbol, sn, tags FROM token_collections WHERE sn = $1",
        &[txt(key)],
    )
    .await;
    if !colls.is_empty() {
        for c in &colls {
            push_obj(
                &mut out,
                row_id(c),
                "token_collection",
                serde_json::json!({
                    "standard": c.get("standard").cloned().unwrap_or(Value::Null),
                    "name": c.get("name").cloned().unwrap_or(Value::Null),
                    "description": c.get("description").cloned().unwrap_or(Value::Null),
                    "icon_url": c.get("icon_url").cloned().unwrap_or(Value::Null),
                    "symbol": c.get("symbol").cloned().unwrap_or(Value::Null),
                    "sn": c.get("sn").cloned().unwrap_or(Value::Null),
                    "tags": c.get("tags").cloned().unwrap_or(Value::Null),
                }),
            );
        }
    }
    out
}

async fn suggest(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    let raw_key = q.get("q").cloned().unwrap_or_default();
    let key = if raw_key.bytes().any(|b| b.is_ascii_uppercase()) {
        raw_key.to_ascii_lowercase()
    } else {
        raw_key
    };
    let aggregate = q
        .get("filter_by")
        .is_some_and(|v| !v.is_empty() && v.parse::<i64>().unwrap_or(0) == 0);
    let is_digits = !key.is_empty() && key.bytes().all(|b| b.is_ascii_digit());
    let is_valid_hex =
        key.starts_with("0x") && key.len() == 66 && key[2..].bytes().all(|b| b.is_ascii_hexdigit());

    if !aggregate {
        if is_digits {
            if let Ok(n) = key.parse::<i64>() {
                if let Some(b) = one(&s, "blocks", "number", &n.to_string()).await {
                    let (lb_ep, lb_gl, mc_ep, mc_gl) = coinbase_extras(&s, &b).await;
                    return json(v1_data(
                        &row_id(&b),
                        "block",
                        block_attrs(&b, lb_ep, lb_gl, mc_ep, mc_gl),
                    ));
                }
            }
        } else if is_valid_hex {
            let matches = suggest_hex_matches(&s, &key, true).await;
            if !matches.is_empty() {
                // Branch 9 (`token_collection` by `sn`) returns an array in Rails
                // (`TokenCollectionSerializer.new(token_collections)`), whereas branches 1-8 return a single object.
                let is_collection_list = matches
                    .first()
                    .and_then(|v| v.get("type"))
                    .and_then(|t| t.as_str())
                    == Some("token_collection");
                if is_collection_list {
                    return json(serde_json::json!({ "data": matches }));
                }
                if let Some(first) = matches.into_iter().next() {
                    return json(serde_json::json!({ "data": first }));
                }
            }
        } else if let Ok(mut a) = find_address(&s, &key).await {
            let (ua, sp, special_addr, btc, lock_script) = address_extras(&s, &a).await;
            let lock_info = compute_lock_info(&s, &lock_script).await;
            a.insert("lock_info".into(), lock_info);
            return json(v1_data(
                &row_id(&a),
                "address",
                address_attrs(&a, Some(&key), ua, sp, special_addr, btc, lock_script),
            ));
        }
        return e(
            1018,
            "No matching records found",
            "No records found by given query key",
            404,
        );
    }

    // Aggregate query mode (`filter_by=0`, mirrors `SuggestQuery#aggregate_query!`)
    let mut data: Vec<Value> = Vec::new();
    if is_digits {
        if let Ok(n) = key.parse::<i64>() {
            if let Some(b) = one(&s, "blocks", "number", &n.to_string()).await {
                let (lb_ep, lb_gl, mc_ep, mc_gl) = coinbase_extras(&s, &b).await;
                data.push(serde_json::json!({
                    "id": row_id(&b),
                    "type": "block",
                    "attributes": block_attrs(&b, lb_ep, lb_gl, mc_ep, mc_gl),
                }));
                return json(serde_json::json!({ "data": data }));
            }
        }
    }
    if key.len() < 2 {
        return e(
            1018,
            "No matching records found",
            "No records found by given query key",
            404,
        );
    }
    if is_valid_hex {
        data.extend(suggest_hex_matches(&s, &key, false).await);
    }
    if ckb_explorer_core::external::is_valid_ckb_address(&key) {
        if let Ok(mut a) = find_address(&s, &key).await {
            let (ua, sp, special_addr, btc, lock_script) = address_extras(&s, &a).await;
            let lock_info = compute_lock_info(&s, &lock_script).await;
            a.insert("lock_info".into(), lock_info);
            data.push(serde_json::json!({
                "id": row_id(&a),
                "type": "address",
                "attributes": address_attrs(&a, Some(&key), ua, sp, special_addr, btc, lock_script),
            }));
        }
    }
    if let Some(ba) = one_bound(
        &s,
        "SELECT id, convert_from(address_hash, 'UTF8') AS address_hash FROM bitcoin_addresses WHERE address_hash = $1 LIMIT 1",
        &[bytes(key.as_bytes().to_vec())],
    )
    .await
    {
        data.push(serde_json::json!({
            "id": row_id(&ba),
            "type": "bitcoin_address",
            "attributes": { "address_hash": ba.get("address_hash").cloned().unwrap_or(Value::Null) },
        }));
    }
    let pat = format!("%{}%", escape_like(&key));
    let udts = all_bound(
        &s,
        "SELECT * FROM udts WHERE udt_type IN (0, 4, 5, 6) AND published = true AND (LOWER(full_name) LIKE $1 ESCAPE '\\' OR LOWER(symbol) LIKE $1 ESCAPE '\\') LIMIT 50",
        &[txt(&pat)],
    )
    .await;
    for u in &udts {
        let attrs = enrich_udt_attrs(&s, u).await;
        data.push(serde_json::json!({ "id": row_id(u), "type": "udt", "attributes": attrs }));
    }
    let colls = all_bound(
        &s,
        "SELECT id, standard, name, description, icon_url, symbol, sn, tags FROM token_collections WHERE LOWER(name) LIKE $1 ESCAPE '\\' LIMIT 50",
        &[txt(&pat)],
    )
    .await;
    for c in &colls {
        data.push(serde_json::json!({
            "id": row_id(c),
            "type": "token_collection",
            "attributes": {
                "standard": c.get("standard").cloned().unwrap_or(Value::Null),
                "name": c.get("name").cloned().unwrap_or(Value::Null),
                "description": c.get("description").cloned().unwrap_or(Value::Null),
                "icon_url": c.get("icon_url").cloned().unwrap_or(Value::Null),
                "symbol": c.get("symbol").cloned().unwrap_or(Value::Null),
                "sn": c.get("sn").cloned().unwrap_or(Value::Null),
                "tags": c.get("tags").cloned().unwrap_or(Value::Null),
            },
        }));
    }
    let norm_node_key = key.strip_prefix("0x").unwrap_or(&key);
    let nodes = all_bound(
        &s,
        "SELECT id, node_name, node_id, peer_id, addresses, timestamp, chain_hash, auto_accept_min_ckb_funding_amount \
         FROM fiber_graph_nodes WHERE deleted_at IS NULL AND (LOWER(node_name) = $1 OR LOWER(peer_id) = $1 OR LOWER(node_id) = $1) LIMIT 50",
        &[txt(norm_node_key)],
    )
    .await;
    for n in &nodes {
        data.push(serde_json::json!({
            "id": row_id(n),
            "type": "fiber_graph_node",
            "attributes": {
                "id": get_i64(n, "id"),
                "node_name": n.get("node_name").cloned().unwrap_or(Value::Null),
                "node_id": n.get("node_id").cloned().unwrap_or(Value::Null),
                "peer_id": n.get("peer_id").cloned().unwrap_or(Value::Null),
                "addresses": n.get("addresses").cloned().unwrap_or(Value::Null),
                "timestamp": n.get("timestamp").cloned().unwrap_or(Value::Null),
                "chain_hash": n.get("chain_hash").cloned().unwrap_or(Value::Null),
                "auto_accept_min_ckb_funding_amount": n.get("auto_accept_min_ckb_funding_amount").cloned().unwrap_or(Value::Null),
            },
        }));
    }
    if data.is_empty() {
        return e(
            1018,
            "No matching records found",
            "No records found by given query key",
            404,
        );
    }
    json(serde_json::json!({ "data": data }))
}
async fn find_udt(s: &AppState, type_hash: &str) -> Option<Map<String, Value>> {
    let hex = type_hash.strip_prefix("0x").unwrap_or(type_hash);
    one_bound(
        s,
        "SELECT * FROM udts WHERE type_hash = $1 AND published = true LIMIT 1",
        &[txt(&format!("0x{hex}"))],
    )
    .await
}
async fn udt_queries(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    let key = escape_like(&q.get("q").cloned().unwrap_or_default().to_lowercase());
    let pat = format!("%{key}%");
    let rows = all_bound(
        &s,
        "SELECT id, full_name, symbol, udt_type, type_hash, icon_file FROM udts WHERE LOWER(full_name) LIKE $1 ESCAPE '\\' OR LOWER(symbol) LIKE $1 ESCAPE '\\'",
        &[txt(&pat)],
    )
    .await;
    let items: Vec<(Value, Value)> = rows
        .iter()
        .map(|u| {
            let ut = u
                .get("udt_type")
                .and_then(|v| enum_name("udt_type", v).or_else(|| Some(v.clone())))
                .unwrap_or(Value::Null);
            (
                row_id(u),
                serde_json::json!({
                    "full_name": u.get("full_name").cloned().unwrap_or(Value::Null),
                    "symbol": u.get("symbol").cloned().unwrap_or(Value::Null),
                    "udt_type": ut,
                    "type_hash": u.get("type_hash").cloned().unwrap_or(Value::Null),
                    "icon_file": rewrite_udt_icon_file(u.get("icon_file")),
                }),
            )
        })
        .collect();
    json(v1_list_no_meta(items, "udt"))
}

// ---------- statistics / nets / contracts ----------
const STAT_NAMES: &[&str] = &[
    "tip_block_number",
    "average_block_time",
    "current_epoch_difficulty",
    "hash_rate",
    "miner_ranking",
    "blockchain_info",
    "flush_cache_info",
    "address_balance_ranking",
    "maintenance_info",
    "last_n_days_transaction_fee_rates",
    "transaction_fee_rates",
    "pending_transaction_fee_rates",
    "transactions_last_24hrs",
    "transactions_count_per_minute",
];
async fn tip_block_for_stats(s: &AppState) -> Map<String, Value> {
    one_sql(
        s,
        "SELECT number, epoch, length, start_number, difficulty FROM blocks ORDER BY number DESC LIMIT 1",
    )
    .await
    .unwrap_or_default()
}

fn estimated_epoch_time_str(tip: &Map<String, Value>, hash_rate_raw: &str) -> Value {
    use bigdecimal::BigDecimal;
    use std::str::FromStr;
    let Ok(hr) = BigDecimal::from_str(hash_rate_raw) else {
        return Value::Null;
    };
    if hr == 0 {
        return Value::Null;
    }
    let Ok(diff) = BigDecimal::from_str(&get_str(tip, "difficulty")) else {
        return Value::Null;
    };
    let Ok(len) = BigDecimal::from_str(&get_str(tip, "length")) else {
        return Value::Null;
    };
    let q = (diff * len) / hr;
    let truncated = q.with_scale_round(6, bigdecimal::RoundingMode::Down);
    Value::String(trim_decimal_str(&truncated.to_string()))
}

#[derive(serde::Serialize)]
struct OrderedFastJsonApi<A: serde::Serialize> {
    data: OrderedFastJsonApiData<A>,
}

#[derive(serde::Serialize)]
struct OrderedFastJsonApiData<A: serde::Serialize> {
    id: Value,
    #[serde(rename = "type")]
    typ: &'static str,
    attributes: A,
    #[serde(skip_serializing_if = "Option::is_none")]
    relationships: Option<Map<String, Value>>,
}

#[derive(serde::Serialize)]
struct OrderedEpochInfo {
    epoch_number: String,
    epoch_length: String,
    index: String,
}

#[derive(serde::Serialize)]
struct OrderedIndexStatisticAttrs {
    epoch_info: OrderedEpochInfo,
    tip_block_number: String,
    average_block_time: Value,
    current_epoch_difficulty: String,
    hash_rate: Value,
    estimated_epoch_time: Value,
    transactions_last_24hrs: String,
    transactions_count_per_minute: String,
    reorg_started_at: Value,
}

enum StatShowValue {
    Json(Value),
    Raw(Box<serde_json::value::RawValue>),
}

impl serde::Serialize for StatShowValue {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            StatShowValue::Json(v) => v.serialize(serializer),
            StatShowValue::Raw(raw) => raw.serialize(serializer),
        }
    }
}

struct OrderedStatShowAttrs {
    key: String,
    value: StatShowValue,
    created_at_unixtimestamp: String,
}

impl serde::Serialize for OrderedStatShowAttrs {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(Some(2))?;
        map.serialize_entry(&self.key, &self.value)?;
        map.serialize_entry("created_at_unixtimestamp", &self.created_at_unixtimestamp)?;
        map.end()
    }
}

async fn statistics_index(State(s): State<AppState>) -> Response {
    let (row_opt, tip) = tokio::join!(
        one_sql(
            &s,
            "SELECT id, average_block_time, hash_rate, transactions_last_24hrs, transactions_count_per_minute, updated_at FROM statistic_infos ORDER BY id ASC LIMIT 1"
        ),
        tip_block_for_stats(&s),
    );
    let row = row_opt.unwrap_or_default();
    let tip_num = get_i64(&tip, "number");
    let start_num = get_i64(&tip, "start_number");
    let epoch_info = OrderedEpochInfo {
        epoch_number: get_str(&tip, "epoch"),
        epoch_length: get_str(&tip, "length"),
        index: (tip_num - start_num).max(0).to_string(),
    };
    let avg_block_time = match row.get("average_block_time") {
        Some(Value::String(st)) => Value::String(st.clone()),
        Some(Value::Number(n)) => Value::String(n.to_string()),
        _ => Value::Null,
    };
    let hash_rate_raw = get_str(&row, "hash_rate");
    let hash_rate_val = if hash_rate_raw.is_empty() {
        Value::Null
    } else {
        Value::String(trim_decimal_str(&hash_rate_raw))
    };
    let est_epoch_time = if hash_rate_raw.is_empty() {
        Value::Null
    } else {
        estimated_epoch_time_str(&tip, &hash_rate_raw)
    };
    let payload = OrderedFastJsonApi {
        data: OrderedFastJsonApiData {
            id: row_id(&row),
            typ: "index_statistic",
            attributes: OrderedIndexStatisticAttrs {
                epoch_info,
                tip_block_number: tip_num.to_string(),
                average_block_time: avg_block_time,
                current_epoch_difficulty: get_str(&tip, "difficulty"),
                hash_rate: hash_rate_val,
                estimated_epoch_time: est_epoch_time,
                transactions_last_24hrs: crate::http::get_str(&row, "transactions_last_24hrs"),
                transactions_count_per_minute: crate::http::get_str(
                    &row,
                    "transactions_count_per_minute",
                ),
                reorg_started_at: Value::Null,
            },
            relationships: Some(Map::new()),
        },
    };
    with_cache_control(
        json_serialize(&payload),
        "max-age=15, public, must-revalidate, stale-while-revalidate=5",
    )
}
async fn statistics_show(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    if !STAT_NAMES.contains(&id.as_str()) {
        return e(
            1019,
            "URI parameters is invalid",
            "Given statistic info name is invalid",
            422,
        );
    }
    let (row_opt, tip) = tokio::join!(
        one_sql(
            &s,
            "SELECT id, average_block_time, hash_rate, address_balance_ranking, miner_ranking, blockchain_info, updated_at FROM statistic_infos ORDER BY id ASC LIMIT 1"
        ),
        tip_block_for_stats(&s),
    );
    let row = row_opt.unwrap_or_default();
    let v = match id.as_str() {
        "tip_block_number" => StatShowValue::Json(Value::Number(get_i64(&tip, "number").into())),
        "current_epoch_difficulty" => {
            let d = get_str(&tip, "difficulty");
            StatShowValue::Json(
                d.parse::<i64>()
                    .map(|n| Value::Number(n.into()))
                    .unwrap_or(Value::String(d)),
            )
        }
        "flush_cache_info" => StatShowValue::Json(Value::Array(vec![])),
        "hash_rate" => {
            let hr = get_str(&row, "hash_rate");
            StatShowValue::Json(if hr.is_empty() {
                Value::Null
            } else {
                Value::String(trim_decimal_str(&hr))
            })
        }
        "blockchain_info" => match row.get("blockchain_info") {
            Some(Value::String(st)) => {
                // Preserve exact JSON key order stored in DB so Rack 2.2 SHA-256 ETag matches Rails 304 byte-for-byte.
                let trimmed = st.trim().to_string();
                match serde_json::value::RawValue::from_string(trimmed) {
                    Ok(raw) => StatShowValue::Raw(raw),
                    Err(_) => StatShowValue::Json(Value::Null),
                }
            }
            Some(other) => StatShowValue::Json(other.clone()),
            None => StatShowValue::Json(Value::Null),
        },
        _ => StatShowValue::Json(row.get(id.as_str()).cloned().unwrap_or(Value::Null)),
    };
    let payload = OrderedFastJsonApi {
        data: OrderedFastJsonApiData {
            id: row_id(&row),
            typ: "statistic",
            attributes: OrderedStatShowAttrs {
                key: id,
                value: v,
                created_at_unixtimestamp: epoch_secs(&row, "updated_at"),
            },
            relationships: None,
        },
    };
    json_serialize(&payload)
}
async fn statistic_charts(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    let _ = q;
    let rows = all(
        &s,
        "SELECT epoch_number, epoch_length, largest_block_number, hash_rate, difficulty, uncle_rate \
         FROM epoch_statistics ORDER BY epoch_number ASC",
    )
    .await;
    let parse_num_val = |v: Option<&Value>| -> Value {
        let Some(val) = v else {
            return Value::Null;
        };
        match val {
            Value::Number(_) => val.clone(),
            Value::String(st) => {
                let t = st.trim();
                if let Ok(i) = t.parse::<i64>() {
                    Value::Number(i.into())
                } else if let Ok(u) = t.parse::<u64>() {
                    Value::Number(u.into())
                } else if let Ok(f) = t.parse::<f64>() {
                    serde_json::Number::from_f64(f)
                        .map(Value::Number)
                        .unwrap_or_else(|| val.clone())
                } else {
                    val.clone()
                }
            }
            _ => val.clone(),
        }
    };
    let mut running_blk: i64 = 0;
    let row_blocks: Vec<i64> = rows
        .iter()
        .enumerate()
        .map(|(idx, r)| {
            let ep_len = get_i64(r, "epoch_length").max(1);
            let blk = r
                .get("largest_block_number")
                .and_then(|v| v.as_i64())
                .unwrap_or_else(|| {
                    if idx == 0 {
                        ep_len.saturating_sub(1)
                    } else {
                        running_blk.saturating_add(ep_len)
                    }
                });
            running_blk = blk;
            blk
        })
        .collect();
    let hash_rate: Vec<Value> = rows
        .iter()
        .zip(&row_blocks)
        .map(|(r, &blk)| {
            serde_json::json!({
                "block_number": blk,
                "hash_rate": parse_num_val(r.get("hash_rate")),
            })
        })
        .collect();
    let difficulty: Vec<Value> = rows
        .iter()
        .zip(&row_blocks)
        .map(|(r, &blk)| {
            let ep = get_i64(r, "epoch_number");
            serde_json::json!({
                "epoch_number": ep,
                "block_number": blk,
                "difficulty": parse_num_val(r.get("difficulty")),
            })
        })
        .collect();
    let uncle_rate: Vec<Value> = rows
        .iter()
        .map(|r| {
            serde_json::json!({
                "epoch_number": get_i64(r, "epoch_number"),
                "uncle_rate": parse_num_val(r.get("uncle_rate")),
            })
        })
        .collect();
    let a = serde_json::json!({
        "hash_rate": hash_rate,
        "difficulty": difficulty,
        "uncle_rate": uncle_rate,
    });
    json(v1_data(
        &Value::String(epoch_secs_now()),
        "statistic_info_chart",
        a,
    ))
}
async fn nets_index(State(s): State<AppState>) -> Response {
    let info = local_node_info(&s).await;
    let id = Value::String(epoch_secs_now());
    json(v1_data(
        &id,
        "net_info",
        serde_json::json!({"local_node_info": info}),
    ))
}
fn epoch_secs_now() -> String {
    chrono::Utc::now().timestamp().to_string()
}
async fn nets_show(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    if !["addresses", "node_id", "version", "local_node_info"].contains(&id.as_str()) {
        return e(
            1020,
            "URI parameters is invalid",
            "Given net info name is invalid",
            422,
        );
    }
    let info = local_node_info(&s).await;
    let v = if id == "local_node_info" {
        info.clone()
    } else {
        info.get(id.as_str()).cloned().unwrap_or(Value::Null)
    };
    json(v1_data(
        &Value::String(epoch_secs_now()),
        "net_info",
        serde_json::json!({ id: v }),
    ))
}
fn decimal_diff_str(a: &str, b: &str) -> String {
    let da = a
        .parse::<bigdecimal::BigDecimal>()
        .unwrap_or_else(|_| bigdecimal::BigDecimal::from(0));
    let db = b
        .parse::<bigdecimal::BigDecimal>()
        .unwrap_or_else(|_| bigdecimal::BigDecimal::from(0));
    trim_decimal_str(&(da - db).to_plain_string())
}

/// Exact port of Rails `DaoContract#estimated_apc(deposit_epoch, 2190)`.
fn dao_estimated_apc(epoch_number: i64, epoch_index: i64, epoch_length: i64) -> String {
    const GENESIS_ISSUANCE: f64 = 33_600_000_000.0;
    const ANNUAL_PRIMARY_BASE: f64 = 4_200_000_000.0;
    const EPOCHS_IN_YEAR: i64 = 2190;
    const YEARS_IN_PERIOD: i64 = 4;
    const EPOCHS_IN_PERIOD: f64 = 8760.0;
    const SECONDARY_PER_EPOCH: f64 = 1_344_000_000.0 / 2190.0;

    let alpha = |start_ep: i64| -> f64 {
        let i = (((start_ep + 1) as f64) / EPOCHS_IN_PERIOD).floor() as i32;
        let p = ANNUAL_PRIMARY_BASE / 2.0_f64.powi(i) / (EPOCHS_IN_YEAR as f64);
        p / SECONDARY_PER_EPOCH
    };
    let primary_issuance = |num: i64| -> f64 {
        let epochs = ((num as f64) / EPOCHS_IN_PERIOD).floor() as i32;
        let mut sum = GENESIS_ISSUANCE;
        for item in 0..epochs {
            sum += (ANNUAL_PRIMARY_BASE * (YEARS_IN_PERIOD as f64)) / 2.0_f64.powi(item);
        }
        sum + (ANNUAL_PRIMARY_BASE
            * (((num as f64) + 1.0 - (epochs as f64) * EPOCHS_IN_PERIOD)
                / (EPOCHS_IN_YEAR as f64)))
            / 2.0_f64.powi(epochs)
    };
    let secondary_issuance = |num: i64, idx: i64, len: i64| -> f64 {
        let df = num + if len > 0 { idx / len } else { 0 };
        let ep = if df > 0 { df + 1 } else { df };
        (ep as f64) * SECONDARY_PER_EPOCH
    };

    let deposited_epochs = EPOCHS_IN_YEAR;
    let end_epoch_number = epoch_number + deposited_epochs - 1;
    let mut scaled_end = end_epoch_number;
    let mut ratio = (end_epoch_number - epoch_number) / EPOCHS_IN_YEAR;
    if ratio < 1 {
        scaled_end = epoch_number + EPOCHS_IN_YEAR - 1;
        ratio = 1;
    }
    let cp_start = (((epoch_number + 1) as f64) / EPOCHS_IN_PERIOD).ceil() * EPOCHS_IN_PERIOD;
    let cp_end = (((scaled_end + 1) as f64) / EPOCHS_IN_PERIOD).floor() * EPOCHS_IN_PERIOD;
    let cp_size = (((cp_end - cp_start) / EPOCHS_IN_PERIOD) + 1.0) as i64;
    let mut checkpoints: Vec<i64> = if cp_size > 0 {
        (0..cp_size)
            .map(|idx| ((idx as f64) * EPOCHS_IN_PERIOD + cp_start - 1.0) as i64)
            .collect()
    } else {
        Vec::new()
    };
    if checkpoints.is_empty() || checkpoints[0] > epoch_number {
        checkpoints.insert(0, epoch_number);
    }
    if *checkpoints.last().unwrap_or(&0) < scaled_end {
        checkpoints.push(scaled_end);
    }
    let scaled_idx = if epoch_length > 0 {
        epoch_index * 1800 / epoch_length
    } else {
        0
    };
    let mut prod = 1.0_f64;
    for win in checkpoints.windows(2) {
        let s_num = win[0];
        let e_num = win[1];
        let a = alpha(s_num);
        let sn = SECONDARY_PER_EPOCH * (((e_num + scaled_idx / 1800) - (s_num + scaled_idx / 1800)) as f64);
        let tot = primary_issuance(s_num) + secondary_issuance(s_num, scaled_idx, 1800);
        let r = (1.0 + (a + 1.0) * sn / tot).ln() / (a + 1.0);
        prod *= 1.0 + r;
    }
    let rate = prod - 1.0;
    let pct = (rate * 100.0) / (ratio as f64);
    let truncated = (pct * 10_000.0).trunc() / 10_000.0;
    let s = format!("{truncated:.4}");
    let trimmed = s.trim_end_matches('0');
    if trimmed.ends_with('.') {
        format!("{trimmed}0")
    } else {
        trimmed.to_string()
    }
}

async fn contract_show(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    if id != "nervos_dao" {
        return e(
            1021,
            "Contract Not Found",
            "No contract records found by given contract name",
            404,
        );
    }
    let (dc_opt, ds_opt, tip_opt) = tokio::join!(
        one_sql(&s, "SELECT * FROM dao_contracts ORDER BY id ASC LIMIT 1"),
        one_sql(
            &s,
            "SELECT total_dao_deposit, dao_depositors_count, unclaimed_compensation, claimed_compensation, average_deposit_time, mining_reward, deposit_compensation, treasury_amount FROM daily_statistics ORDER BY created_at_unixtimestamp DESC LIMIT 1",
        ),
        one_sql(
            &s,
            "SELECT epoch, (number - start_number) AS block_index_in_epoch, length FROM blocks ORDER BY number DESC LIMIT 1",
        ),
    );
    let dc = dc_opt.unwrap_or_default();
    let ds = ds_opt.unwrap_or_default();
    let tip = tip_opt.unwrap_or_default();

    let total_deposit = get_str(&dc, "total_deposit");
    let depositors_count = get_str(&dc, "depositors_count");
    let unclaimed_comp = get_str(&dc, "unclaimed_compensation");
    let claimed_comp = get_str(&dc, "claimed_compensation");

    let deposit_changes = decimal_diff_str(&total_deposit, &get_str(&ds, "total_dao_deposit"));
    let depositor_changes =
        decimal_diff_str(&depositors_count, &get_str(&ds, "dao_depositors_count"));
    let unclaimed_changes =
        decimal_diff_str(&unclaimed_comp, &get_str(&ds, "unclaimed_compensation"));
    let claimed_changes =
        decimal_diff_str(&claimed_comp, &get_str(&ds, "claimed_compensation"));

    let ep_num = get_i64(&tip, "epoch");
    let ep_idx = get_i64(&tip, "block_index_in_epoch");
    let ep_len = {
        let l = get_i64(&tip, "length");
        if l > 0 { l } else { 1800 }
    };
    let estimated_apc = dao_estimated_apc(ep_num, ep_idx, ep_len);
    let cid = match dc.get("id") {
        Some(v) if !v.is_null() => row_id(&dc),
        _ => Value::String("1".to_string()),
    };
    let a = serde_json::json!({
        "total_deposit": total_deposit,
        "depositors_count": depositors_count,
        "deposit_changes": deposit_changes,
        "unclaimed_compensation_changes": unclaimed_changes,
        "claimed_compensation_changes": claimed_changes,
        "depositor_changes": depositor_changes,
        "unclaimed_compensation": unclaimed_comp,
        "claimed_compensation": claimed_comp,
        "average_deposit_time": get_str(&ds, "average_deposit_time"),
        "mining_reward": get_str(&ds, "mining_reward"),
        "deposit_compensation": get_str(&ds, "deposit_compensation"),
        "treasury_amount": get_str(&ds, "treasury_amount"),
        "estimated_apc": estimated_apc,
    });
    json(v1_data(&cid, "nervos_dao", a))
}
/// Compute exact count of committed DAO transactions without repeated 11s full GIN scans.
/// Returns `Some(count)` only when every underlying DB query succeeded so transient DB errors
/// never poison the 10s short cache or the response page cache.
async fn count_dao_contract_txs_incremental(s: &AppState) -> Option<i64> {
    const SHORT_KEY: &str = "dao_contract_txs_count_short:v1";
    const ANCHOR_KEY: &str = "dao_contract_txs_count_anchor:v1";
    const SAFE_LAG: i64 = 5_000;
    const ADVANCE_THRESHOLD: i64 = 50_000;

    if let Some(cached) = s.cache_get(SHORT_KEY).await {
        if let Ok(c) = cached.parse::<i64>() {
            return Some(c);
        }
    }

    let latest_id: i64 = try_all_bound(
        s,
        "SELECT COALESCE(MAX(id), 0) AS m FROM ckb_transactions_committed",
        &[],
    )
    .await
    .ok()?
    .first()
    .map(|r| get_i64(r, "m"))
    .unwrap_or(0);

    if latest_id <= SAFE_LAG {
        let total = count_bound_opt(
            s,
            "SELECT count(*) AS c FROM ckb_transactions_committed t WHERE t.tags @> ARRAY['dao']::varchar[]",
            &[],
        )
        .await?;
        s.cache_put(SHORT_KEY, &total.to_string(), 10).await;
        return Some(total);
    }

    let parsed_anchor: Option<(i64, i64)> = s.cache_get(ANCHOR_KEY).await.and_then(|raw| {
        let v: Value = serde_json::from_str(&raw).ok()?;
        let aid = v.get("anchor_id")?.as_i64()?;
        let acnt = v.get("anchor_count")?.as_i64()?;
        if aid > 0 && aid <= latest_id && acnt >= 0 {
            Some((aid, acnt))
        } else {
            None
        }
    });

    let (anchor_id, anchor_count) = match parsed_anchor {
        Some((old_aid, old_acnt)) if latest_id - old_aid > ADVANCE_THRESHOLD => {
            let new_aid = latest_id - SAFE_LAG;
            if let Some(delta) = count_bound_opt(
                s,
                "SELECT count(*) AS c FROM ckb_transactions_committed t WHERE t.id > $1 AND t.id <= $2 AND t.tags @> ARRAY['dao']::varchar[]",
                &[int(old_aid), int(new_aid)],
            )
            .await
            {
                let new_acnt = old_acnt + delta;
                let payload = serde_json::json!({ "anchor_id": new_aid, "anchor_count": new_acnt });
                s.cache_put(ANCHOR_KEY, &payload.to_string(), 86_400).await;
                (new_aid, new_acnt)
            } else {
                (old_aid, old_acnt)
            }
        }
        Some(pair) => pair,
        None => {
            let new_aid = latest_id - SAFE_LAG;
            let acnt = count_bound_opt(
                s,
                "SELECT count(*) AS c FROM ckb_transactions_committed t WHERE t.id <= $1 AND t.tags @> ARRAY['dao']::varchar[]",
                &[int(new_aid)],
            )
            .await?;
            let payload = serde_json::json!({ "anchor_id": new_aid, "anchor_count": acnt });
            s.cache_put(ANCHOR_KEY, &payload.to_string(), 86_400).await;
            (new_aid, acnt)
        }
    };

    let tail = count_bound_opt(
        s,
        "SELECT count(*) AS c FROM ckb_transactions_committed t WHERE t.id > $1 AND t.tags @> ARRAY['dao']::varchar[]",
        &[int(anchor_id)],
    )
    .await?;
    let total = anchor_count + tail;
    s.cache_put(SHORT_KEY, &total.to_string(), 10).await;
    Some(total)
}

async fn contract_txs(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    let (page, per) = match pagination(&q) {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    if id != "nervos_dao" {
        return e(
            1021,
            "Contract Not Found",
            "No contract records found by given contract name",
            404,
        );
    }
    const CC: &str = "max-age=10, public, must-revalidate, stale-while-revalidate=5";
    let mut conds = vec!["t.tags @> ARRAY['dao']::varchar[]".to_string()];
    let mut params: Vec<ckb_explorer_core::db::Bound> = Vec::new();
    let mut extra_join = String::new();
    let mut idx = 1usize;
    let mut has_filter = false;
    if let Some(txh) = q.get("tx_hash").filter(|v| !v.is_empty()) {
        if !(txh.starts_with("0x") && txh.len() == 66 && txh[2..].bytes().all(|b| b.is_ascii_hexdigit())) {
            return e(
                1005,
                "URI parameters is invalid",
                "URI parameters should be a transaction hash",
                422,
            );
        }
        has_filter = true;
        conds.push(format!("t.tx_hash = ANY(${idx})"));
        params.push(bytes_list(hash_bytea_variants(txh)));
        idx += 1;
    }
    if let Some(ah) = q.get("address_hash").filter(|v| !v.is_empty()) {
        let a = match find_address(&s, ah).await {
            Ok(a) => a,
            Err(r) => return r,
        };
        has_filter = true;
        let aid: i64 = get_str(&a, "id").parse().unwrap_or(-1);
        extra_join = " JOIN account_books ab ON ab.ckb_transaction_id = t.id".to_string();
        conds.push(format!("ab.address_id = ${idx}"));
        params.push(int(aid));
    }
    if !has_filter && page <= 5 && per <= 25 {
        let resp_key = format!("rust:v1:dao_contract_txs:{page}:{per}");
        if let Some(cached) = s.cache_get(&resp_key).await {
            return with_cache_control(raw_json_response(cached), CC);
        }
    }
    let where_sql = conds.join(" AND ");
    let offset = (page - 1).max(0) * per;
    let list_sql = format!(
        "SELECT t.* FROM ckb_transactions_committed t{extra_join} WHERE {where_sql} ORDER BY t.block_timestamp DESC NULLS LAST, t.id DESC LIMIT {per} OFFSET {offset}"
    );
    let cnt_sql = format!(
        "SELECT count(*) AS c FROM ckb_transactions_committed t{extra_join} WHERE {where_sql}"
    );
    let (rows_res, total_opt) = tokio::join!(try_all_bound(&s, &list_sql, &params), async {
        if !has_filter {
            return count_dao_contract_txs_incremental(&s).await;
        }
        count_bound_opt(&s, &cnt_sql, &params).await
    });
    let (rows, total) = match (rows_res, total_opt) {
        (Ok(rows), Some(total)) => (rows, total),
        (rows_res, total_opt) => {
            tracing::warn!(
                rows_ok = rows_res.is_ok(),
                total_ok = total_opt.is_some(),
                "contract_transactions query failed (not caching)"
            );
            return e(
                500,
                "Internal Server Error",
                "Failed to query contract transactions",
                500,
            );
        }
    };
    let resp = txs_json(&s, rows, page, per, total).await;
    if !has_filter && page <= 5 && per <= 25 && resp.status() == axum::http::StatusCode::OK {
        let (parts, body) = resp.into_parts();
        if let Ok(bytes) = axum::body::to_bytes(body, usize::MAX).await {
            if bytes.len() <= 2 * 1024 * 1024 {
                if let Ok(text) = std::str::from_utf8(&bytes) {
                    let resp_key = format!("rust:v1:dao_contract_txs:{page}:{per}");
                    s.cache_put(&resp_key, text, 10).await;
                }
            }
            return with_cache_control(
                axum::response::Response::from_parts(parts, axum::body::Body::from(bytes)),
                CC,
            );
        }
        return with_cache_control(
            axum::response::Response::from_parts(parts, axum::body::Body::empty()),
            CC,
        );
    }
    with_cache_control(resp, CC)
}
async fn dao_contract_txs(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(_q): Query<Q>,
) -> Response {
    let valid_tx =
        id.starts_with("0x") && id.len() == 66 && id[2..].bytes().all(|b| b.is_ascii_hexdigit());
    if !valid_tx {
        return e(
            1005,
            "URI parameters is invalid",
            "URI parameters should be a transaction hash",
            422,
        );
    }
    let Ok(mut r) = find_tx(&s, &id).await else {
        return e(
            1006,
            "Transaction Not Found",
            "No transaction records found by given transaction hash",
            404,
        );
    };
    attach_reject_reason(&s, &mut r).await;
    let txid: i64 = get_str(&r, "id").parse().unwrap_or(-1);
    let has_dao_out = count_bound(
        &s,
        "SELECT count(*) AS c FROM cell_outputs WHERE ckb_transaction_id = $1 AND cell_type IN (1, 2)",
        &[int(txid)],
    )
    .await;
    let has_dao_in = if has_dao_out == 0 {
        count_bound(
            &s,
            "SELECT count(*) AS c FROM cell_inputs ci JOIN cell_outputs co ON co.id = ci.previous_cell_output_id WHERE ci.ckb_transaction_id = $1 AND co.cell_type IN (1, 2)",
            &[int(txid)],
        )
        .await
    } else {
        1
    };
    if has_dao_out == 0 && has_dao_in == 0 {
        return e(
            1006,
            "Transaction Not Found",
            "No transaction records found by given transaction hash",
            404,
        );
    }
    let ((wits, deps, hdeps), (is_rgb, is_btc, rgb_txid, rgb_step), (lt_ep, lt_gl, mt_ep, mt_gl)) = tokio::join!(
        tx_detail_parts(&s, &r),
        tx_rgb_flags(&s, &r),
        tx_epoch_extras(&s, &r),
    );
    let attrs = tx_attrs(
        &r,
        true,
        Value::Array(vec![]),
        Value::Array(vec![]),
        wits,
        deps,
        hdeps,
        is_rgb,
        is_btc,
        rgb_txid,
        rgb_step,
        lt_ep,
        lt_gl,
        mt_ep,
        mt_gl,
    );
    json(v1_data(&row_id(&r), "ckb_transaction", attrs))
}
async fn dao_depositors(State(s): State<AppState>, Query(_q): Query<Q>) -> Response {
    const CACHE_KEY: &str = "rust:v1:dao_depositors:v1";
    if let Some(cached) = s.cache_get(CACHE_KEY).await {
        return raw_json_response(cached);
    }
    let rows_res = try_all_bound(
        &s,
        "SELECT id, address_hash, dao_deposit, average_deposit_time FROM addresses WHERE is_depositor = true AND dao_deposit > 0 ORDER BY dao_deposit DESC LIMIT 100",
        &[],
    )
    .await;
    let rows = match rows_res {
        Ok(r) => r,
        Err(err) => {
            tracing::warn!(error = %err, "dao_depositors query failed (not caching)");
            return json(v1_list_no_meta(vec![], "dao_depositor"));
        }
    };
    let items = rows
        .iter()
        .map(|r| {
            (
                row_id(r),
                serde_json::json!({
                    "address_hash": r.get("address_hash").cloned().unwrap_or(Value::Null),
                    "dao_deposit": crate::http::get_str(r, "dao_deposit"),
                    "average_deposit_time": crate::http::get_str(r, "average_deposit_time"),
                }),
            )
        })
        .collect();
    let payload = v1_list_no_meta(items, "dao_depositor");
    if !rows.is_empty() {
        s.cache_put(CACHE_KEY, &payload.to_string(), 60).await;
    }
    json(payload)
}
async fn dao_depositors_csv(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    let range = CsvRange::from_query(&q);
    let (start_date, end_date) = extract_dao_dates(&s, &range).await;

    let build_ts_filter = |alias: &str| -> (String, Vec<ckb_explorer_core::db::Bound>) {
        let mut conds: Vec<String> = Vec::new();
        let mut params: Vec<ckb_explorer_core::db::Bound> = Vec::new();
        let mut idx = 1usize;
        if let Some(v) = start_date {
            conds.push(format!("{alias}.block_timestamp >= ${idx}"));
            params.push(int(v));
            idx += 1;
        }
        if let Some(v) = end_date {
            conds.push(format!("{alias}.block_timestamp <= ${idx}"));
            params.push(int(v));
        }
        let clause = if conds.is_empty() {
            String::new()
        } else {
            format!(" AND {}", conds.join(" AND "))
        };
        (clause, params)
    };

    let (dep_ts_sql, dep_params) = build_ts_filter("co");
    let dep_sql = format!(
        "SELECT a.address_hash, COALESCE(SUM(co.capacity), 0)::text AS total_cap \
         FROM cell_outputs_live co \
         JOIN addresses a ON a.id = co.address_id::bigint \
         WHERE co.cell_type = 1{dep_ts_sql} \
         GROUP BY a.address_hash"
    );

    let (wd_ts_sql, wd_params) = build_ts_filter("w");
    let wd_sql = format!(
        "SELECT a.address_hash, COALESCE(SUM(dep.capacity), 0)::text AS total_cap \
         FROM cell_outputs dep \
         JOIN addresses a ON a.id = dep.address_id::bigint \
         WHERE dep.cell_type = 1 \
           AND dep.consumed_by_id IN ( \
               SELECT DISTINCT w.ckb_transaction_id \
               FROM cell_outputs_live w \
               WHERE w.cell_type = 2{wd_ts_sql} \
           ) \
         GROUP BY a.address_hash"
    );

    let (dep_rows, wd_rows) = tokio::join!(
        all_bound(&s, &dep_sql, &dep_params),
        all_bound(&s, &wd_sql, &wd_params),
    );

    let mut order: Vec<String> = Vec::new();
    let mut totals: std::collections::HashMap<String, bigdecimal::BigDecimal> =
        std::collections::HashMap::new();
    for r in dep_rows.iter().chain(wd_rows.iter()) {
        let addr = get_str(r, "address_hash");
        let cap = parse_big_decimal(&get_str(r, "total_cap"));
        if let Some(existing) = totals.get_mut(&addr) {
            *existing += cap;
        } else {
            order.push(addr.clone());
            totals.insert(addr, cap);
        }
    }

    csv_response(
        "dao_depositors.csv",
        &["Address", "Capacity"],
        order
            .into_iter()
            .map(|addr| {
                let cap = totals.get(&addr).cloned().unwrap_or_default();
                vec![addr, shannon_bd_to_ckb(&cap)]
            })
            .collect(),
    )
}
const DAILY_STAT_INDICATORS: &[&str] = &[
    "transactions_count",
    "addresses_count",
    "total_dao_deposit",
    "live_cells_count",
    "dead_cells_count",
    "avg_hash_rate",
    "avg_difficulty",
    "uncle_rate",
    "total_depositors_count",
    "address_balance_distribution",
    "total_tx_fee",
    "occupied_capacity",
    "daily_dao_deposit",
    "daily_dao_depositors_count",
    "daily_dao_withdraw",
    "circulation_ratio",
    "nodes_count",
    "circulating_supply",
    "burnt",
    "locked_capacity",
    "treasury_amount",
    "mining_reward",
    "deposit_compensation",
    "liquidity",
    "created_at_unixtimestamp",
    "ckb_hodl_wave",
    "holder_count",
    "knowledge_size",
    "activity_address_contract_distribution",
    "updated_at",
];

async fn daily_stat(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(_q): Query<Q>,
) -> Response {
    let indicators: Vec<&str> = id.split('-').filter(|x| !x.is_empty()).collect();
    if indicators.is_empty()
        || indicators
            .iter()
            .any(|k| !DAILY_STAT_INDICATORS.contains(k))
    {
        return e(
            1024,
            "URI parameters is invalid",
            "Given indicator name is invalid",
            422,
        );
    }
    let mut select_cols: Vec<&str> = vec!["id", "created_at_unixtimestamp"];
    for &ind in &indicators {
        match ind {
            "burnt" => {
                if !select_cols.contains(&"treasury_amount") {
                    select_cols.push("treasury_amount");
                }
            }
            "liquidity" => {
                if !select_cols.contains(&"circulating_supply") {
                    select_cols.push("circulating_supply");
                }
                if !select_cols.contains(&"total_dao_deposit") {
                    select_cols.push("total_dao_deposit");
                }
            }
            other => {
                if !select_cols.contains(&other) {
                    select_cols.push(other);
                }
            }
        }
    }
    let sql = format!(
        "SELECT {} FROM daily_statistics ORDER BY created_at_unixtimestamp ASC",
        select_cols.join(", ")
    );
    let rows = all(&s, &sql).await;
    let items: Vec<(Value, Value)> = rows
        .iter()
        .map(|row| {
            let mut a = Map::new();
            a.insert(
                "created_at_unixtimestamp".into(),
                Value::String(get_str(row, "created_at_unixtimestamp")),
            );
            for &ind in &indicators {
                let val = match ind {
                    "avg_hash_rate" => Value::String(truncate_decimal_str(
                        &get_str(row, "avg_hash_rate"),
                        6,
                    )),
                    "avg_difficulty" => Value::String(truncate_decimal_str(
                        &get_str(row, "avg_difficulty"),
                        3,
                    )),
                    "circulation_ratio" => Value::String(truncate_decimal_str(
                        &get_str(row, "circulation_ratio"),
                        4,
                    )),
                    "burnt" => {
                        let raw_t = get_str(row, "treasury_amount");
                        let t: i128 = raw_t
                            .trim()
                            .parse::<i128>()
                            .or_else(|_| {
                                use bigdecimal::{BigDecimal, RoundingMode};
                                use std::str::FromStr;
                                BigDecimal::from_str(raw_t.trim())
                                    .map_err(|_| ())
                                    .and_then(|bd| {
                                        bd.with_scale_round(0, RoundingMode::Down)
                                            .to_string()
                                            .parse::<i128>()
                                            .map_err(|_| ())
                                    })
                            })
                            .unwrap_or(0);
                        let burn_quota: i128 = 840_000_000_000_000_000;
                        Value::String((t + burn_quota).to_string())
                    }
                    "liquidity" => Value::String(decimal_diff_str(
                        &get_str(row, "circulating_supply"),
                        &get_str(row, "total_dao_deposit"),
                    )),
                    "total_tx_fee"
                    | "occupied_capacity"
                    | "daily_dao_deposit"
                    | "daily_dao_depositors_count"
                    | "daily_dao_withdraw"
                    | "nodes_count"
                    | "locked_capacity"
                    | "holder_count" => Value::String(get_str(row, ind)),
                    "address_balance_distribution"
                    | "ckb_hodl_wave"
                    | "activity_address_contract_distribution" => match row.get(ind) {
                        Some(Value::String(st)) => {
                            serde_json::from_str(st).unwrap_or(Value::String(st.clone()))
                        }
                        Some(v) => v.clone(),
                        None => Value::Null,
                    },
                    _ => row.get(ind).cloned().unwrap_or(Value::Null),
                };
                a.insert(ind.to_string(), val);
            }
            (row_id(row), Value::Object(a))
        })
        .collect();
    with_cache_control(
        json(v1_list_no_meta(items, "daily_statistic")),
        "public",
    )
}
const EPOCH_STAT_INDICATORS: &[&str] = &[
    "difficulty",
    "uncle_rate",
    "hash_rate",
    "epoch_time",
    "epoch_length",
    "updated_at",
];

fn truncate_decimal_str(raw: &str, scale: i64) -> String {
    use bigdecimal::BigDecimal;
    use std::str::FromStr;
    let Ok(bd) = BigDecimal::from_str(raw) else {
        return raw.to_string();
    };
    let truncated = bd.with_scale_round(scale, bigdecimal::RoundingMode::Down);
    trim_decimal_str(&truncated.to_plain_string())
}

async fn epoch_stat(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    let indicators: Vec<&str> = id.split('-').filter(|x| !x.is_empty()).collect();
    if indicators.is_empty() || indicators.iter().any(|k| !EPOCH_STAT_INDICATORS.contains(k)) {
        return e(
            1024,
            "URI parameters is invalid",
            "Given indicator name is invalid",
            422,
        );
    }
    let limit_opt = q
        .get("limit")
        .and_then(|v| v.parse::<i64>().ok())
        .filter(|&n| n > 0)
        .map(|n| n.min(100_000));
    let mut rows = if let Some(lim) = limit_opt {
        let mut r = all(
            &s,
            &format!("SELECT * FROM epoch_statistics ORDER BY epoch_number DESC LIMIT {lim}"),
        )
        .await;
        r.reverse();
        r
    } else {
        all(&s, "SELECT * FROM epoch_statistics ORDER BY epoch_number ASC").await
    };
    let items: Vec<(Value, Value)> = rows
        .drain(..)
        .map(|row| {
            let mut a = Map::new();
            a.insert("epoch_number".into(), Value::String(get_str(&row, "epoch_number")));
            for &ind in &indicators {
                match ind {
                    "updated_at" => {}
                    "uncle_rate" => {
                        a.insert(
                            "uncle_rate".into(),
                            Value::String(truncate_decimal_str(
                                &get_str(&row, "uncle_rate"),
                                5,
                            )),
                        );
                    }
                    "epoch_length" => {
                        a.insert("epoch_length".into(), Value::String(get_str(&row, "epoch_length")));
                    }
                    other => {
                        a.insert(
                            other.to_string(),
                            row.get(other).cloned().unwrap_or(Value::Null),
                        );
                    }
                }
            }
            a.insert(
                "largest_block".into(),
                serde_json::json!({
                    "number": row.get("largest_block_number").cloned().unwrap_or(Value::Null),
                    "size": row.get("largest_block_size").cloned().unwrap_or(Value::Null),
                }),
            );
            a.insert(
                "largest_tx".into(),
                serde_json::json!({
                    "tx_hash": row.get("largest_tx_hash").cloned().unwrap_or(Value::Null),
                    "bytes": row.get("largest_tx_bytes").cloned().unwrap_or(Value::Null),
                }),
            );
            a.insert(
                "created_at_unixtimestamp".into(),
                Value::String(epoch_secs(&row, "updated_at")),
            );
            (row_id(&row), Value::Object(a))
        })
        .collect();
    with_cache_control(
        json(v1_list_no_meta(items, "epoch_statistic")),
        "max-age=1800, public, stale-while-revalidate=600, stale-if-error=600",
    )
}

const DIST_INDICATORS: &[&str] = &[
    "address_balance_distribution",
    "block_time_distribution",
    "epoch_time_distribution",
    "epoch_length_distribution",
    "average_block_time",
    "nodes_distribution",
    "miner_address_distribution",
    "updated_at",
];

async fn distribution(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(_q): Query<Q>,
) -> Response {
    const CC: &str = "max-age=3600, public, stale-while-revalidate=600, stale-if-error=3600";
    let parts: Vec<&str> = id.split('-').filter(|x| !x.is_empty()).collect();
    let mut miner_checkpoint: Option<Option<i64>> = None;
    let mut valid_keys: Vec<&str> = Vec::new();
    let mut miner_count = 0usize;
    for &p in &parts {
        if DIST_INDICATORS.contains(&p) {
            if p == "miner_address_distribution" {
                miner_count += 1;
                miner_checkpoint = Some(Some(7));
            }
            valid_keys.push(p);
        } else if let Some(rest) = p.strip_prefix("miner_address_distribution") {
            if !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()) {
                miner_count += 1;
                let cp = rest.parse::<i64>().ok().filter(|&n| n == 7 || n == 90);
                miner_checkpoint = Some(cp);
                valid_keys.push("miner_address_distribution");
            } else {
                return e(1024, "URI parameters is invalid", "Given indicator name is invalid", 422);
            }
        } else {
            return e(1024, "URI parameters is invalid", "Given indicator name is invalid", 422);
        }
    }
    if valid_keys.is_empty() || miner_count > 1 {
        return e(1024, "URI parameters is invalid", "Given indicator name is invalid", 422);
    }

    let now_ts = chrono::Utc::now().timestamp();
    if id == "average_block_time" {
        let rows = all(
            &s,
            "SELECT timestamp, avg_block_time_daily, avg_block_time_weekly FROM rolling_avg_block_time ORDER BY timestamp ASC",
        )
        .await;
        let arr: Vec<Value> = rows
            .iter()
            .map(|r| {
                serde_json::json!({
                    "timestamp": get_i64(r, "timestamp"),
                    "avg_block_time_daily": get_str(r, "avg_block_time_daily"),
                    "avg_block_time_weekly": get_str(r, "avg_block_time_weekly"),
                })
            })
            .collect();
        return with_cache_control(
            json(serde_json::json!({
                "data": {
                    "id": now_ts,
                    "type": "distribution_data",
                    "attributes": {
                        "average_block_time": arr,
                    }
                }
            })),
            CC,
        );
    }

    let row = one_sql(
        &s,
        "SELECT * FROM daily_statistics ORDER BY created_at_unixtimestamp DESC NULLS LAST LIMIT 1",
    )
    .await
    .unwrap_or_default();
    let mut raw_attrs: Vec<(String, Box<serde_json::value::RawValue>)> = Vec::new();
    let push_val = |out: &mut Vec<(String, Box<serde_json::value::RawValue>)>, k: &str, v: &Value| {
        if let Ok(rv) = serde_json::value::to_raw_value(v) {
            out.push((k.to_string(), rv));
        }
    };
    push_val(
        &mut raw_attrs,
        "created_at_unixtimestamp",
        &Value::String(get_str(&row, "created_at_unixtimestamp")),
    );
    let mut seen_dist_keys: std::collections::HashSet<&str> = std::collections::HashSet::new();
    for key in valid_keys {
        if !seen_dist_keys.insert(key) {
            continue;
        }
        match key {
            "updated_at" => {}
            "miner_address_distribution" => {
                let raw_dist: Box<serde_json::value::RawValue> = match miner_checkpoint.flatten() {
                    None => serde_json::value::RawValue::from_string("null".into()).unwrap(),
                    Some(checkpoint) => {
                        let cache_key = format!("miner_address_distribution:{checkpoint}");
                        let cached_obj = s.cache_get(&cache_key).await.and_then(|cached| {
                            let trimmed = cached.trim();
                            // Ignore stale cached empty arrays from earlier timeouts.
                            if trimmed.starts_with('{')
                                && serde_json::from_str::<serde_json::Value>(trimmed).is_ok()
                            {
                                serde_json::value::RawValue::from_string(trimmed.to_string()).ok()
                            } else {
                                None
                            }
                        });
                        if let Some(rv) = cached_obj {
                            rv
                        } else {
                            let cutoff_ms =
                                chrono::Utc::now().timestamp_millis() - checkpoint * 86_400 * 1000;
                            match try_all_bound(
                                &s,
                                "SELECT miner_hash, count(*) AS c FROM blocks WHERE timestamp >= $1 AND miner_hash IS NOT NULL GROUP BY miner_hash ORDER BY c DESC",
                                &[int(cutoff_ms)],
                            )
                            .await
                            {
                                Ok(rows) if !rows.is_empty() => {
                                    let cut_off = ((rows.len() as f64) * 0.7).floor() as usize;
                                    let mut entries: Vec<(String, Value)> =
                                        Vec::with_capacity(cut_off + 2);
                                    for r in rows.iter().take(cut_off + 1) {
                                        entries.push((
                                            get_str(r, "miner_hash"),
                                            Value::String(get_str(r, "c")),
                                        ));
                                    }
                                    let tail: Vec<i64> = rows
                                        .iter()
                                        .skip(cut_off + 1)
                                        .map(|r| get_i64(r, "c"))
                                        .collect();
                                    let other_str = if tail.is_empty() {
                                        String::new()
                                    } else {
                                        tail.iter().sum::<i64>().to_string()
                                    };
                                    entries.push(("other".into(), Value::String(other_str)));
                                    let rv = ordered_object_raw(&entries);
                                    s.cache_put(&cache_key, rv.get(), 86_400).await;
                                    rv
                                }
                                Ok(_) => {
                                    serde_json::value::RawValue::from_string("{}".into()).unwrap()
                                }
                                Err(err) => {
                                    tracing::warn!(
                                        checkpoint,
                                        error = %err,
                                        "miner_address_distribution query failed (not caching)"
                                    );
                                    return e(
                                        500,
                                        "Internal Server Error",
                                        "Failed to query miner address distribution",
                                        500,
                                    );
                                }
                            }
                        }
                    }
                };
                raw_attrs.push(("miner_address_distribution".into(), raw_dist));
            }
            "address_balance_distribution"
            | "block_time_distribution"
            | "epoch_time_distribution"
            | "epoch_length_distribution" => {
                let raw = row.get(key).cloned().unwrap_or(Value::Null);
                let parsed = match raw {
                    Value::Null => Value::Array(vec![]),
                    Value::String(st) => {
                        serde_json::from_str(&st).unwrap_or(Value::Array(vec![]))
                    }
                    other => other,
                };
                push_val(&mut raw_attrs, key, &fn_stringify(&parsed));
            }
            "nodes_distribution" => {
                let mut val = row.get("nodes_distribution").cloned().unwrap_or(Value::Null);
                if val.is_null() {
                    if let Some(fb) = one_sql(
                        &s,
                        "SELECT nodes_distribution FROM daily_statistics WHERE nodes_distribution IS NOT NULL ORDER BY created_at_unixtimestamp DESC NULLS LAST LIMIT 1",
                    )
                    .await
                    {
                        val = fb.get("nodes_distribution").cloned().unwrap_or(Value::Null);
                    }
                }
                let parsed = match val {
                    Value::Null => Value::Array(vec![]),
                    Value::String(st) => serde_json::from_str(&st).unwrap_or(Value::Array(vec![])),
                    other => other,
                };
                push_val(&mut raw_attrs, "nodes_distribution", &parsed);
            }
            "average_block_time" => {
                let val = row.get("average_block_time").cloned().unwrap_or(Value::Null);
                let parsed = match val {
                    Value::Null => Value::Array(vec![]),
                    Value::String(st) => serde_json::from_str(&st).unwrap_or(Value::Array(vec![])),
                    other => other,
                };
                push_val(&mut raw_attrs, "average_block_time", &parsed);
            }
            _ => {}
        }
    }
    struct RawAttrMap(Vec<(String, Box<serde_json::value::RawValue>)>);
    impl serde::Serialize for RawAttrMap {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            use serde::ser::SerializeMap;
            let mut m = serializer.serialize_map(Some(self.0.len()))?;
            for (k, v) in &self.0 {
                m.serialize_entry(k, v)?;
            }
            m.end()
        }
    }
    let payload = OrderedFastJsonApi {
        data: OrderedFastJsonApiData {
            id: Value::String(now_ts.to_string()),
            typ: "distribution_data",
            attributes: RawAttrMap(raw_attrs),
            relationships: None,
        },
    };
    with_cache_control(json_serialize(&payload), CC)
}
fn fn_stringify(v: &Value) -> Value {
    match v {
        Value::Array(arr) => Value::Array(arr.iter().map(fn_stringify).collect()),
        Value::Number(n) => Value::String(n.to_string()),
        other => other.clone(),
    }
}

fn parse_scaled8(s: &str) -> i128 {
    let neg = s.starts_with('-');
    let body = s.strip_prefix('-').unwrap_or(s);
    let (whole, frac) = match body.split_once('.') {
        Some((w, f)) => (w, f),
        None => (body, ""),
    };
    let w: i128 = whole.parse().unwrap_or(0);
    let mut frac_padded = String::with_capacity(8);
    for ch in frac.chars().take(8) {
        frac_padded.push(ch);
    }
    while frac_padded.len() < 8 {
        frac_padded.push('0');
    }
    let f: i128 = frac_padded.parse().unwrap_or(0);
    let total = w * 100_000_000 + f;
    if neg { -total } else { total }
}

fn format_scaled8(n: i128) -> String {
    let neg = n < 0;
    let abs = n.abs();
    let whole = abs / 100_000_000;
    let frac = abs % 100_000_000;
    let mut s = format!("{whole}.{frac:08}");
    while s.ends_with('0') {
        s.pop();
    }
    if s.ends_with('.') {
        s.push('0');
    }
    if neg { format!("-{s}") } else { s }
}

fn trunc8(v: f64) -> String {
    format_scaled8((v * 1e8).trunc() as i128)
}
fn primary_monthly(max_year: usize) -> Vec<f64> {
    let mut v = Vec::new();
    for year in 0..max_year {
        let p = 4.2 / (2f64).powi((year / 4) as i32) / 12.0;
        for _ in 0..12 {
            v.push(p);
        }
    }
    v
}
fn total_supplies_monthly(max_year: usize) -> Vec<f64> {
    let secondary_month = 1.344 / 12.0;
    let mut v = Vec::new();
    for year in 0..max_year {
        let primary_month = 4.2 / (2f64).powi((year / 4) as i32) / 12.0;
        if year == 0 {
            v.push(0.0);
            for _ in 0..11 {
                v.push(primary_month + secondary_month);
            }
        } else {
            for _ in 0..12 {
                v.push(primary_month + secondary_month);
            }
        }
    }
    v
}
fn cumulative_supplies(max_year: usize) -> Vec<f64> {
    // rs[i] = 33.6 + sum(total_supplies[0..=i]) (index 0 uses empty sum in nominal_apc, rs still 33.6+first=33.6)
    let supplies = total_supplies_monthly(max_year);
    let mut out = Vec::new();
    let mut cum = 0.0;
    for (i, v) in supplies.iter().enumerate() {
        if i == 0 {
            out.push(33.6);
        } else {
            cum += v;
            out.push(33.6 + cum);
        }
    }
    out
}
fn nominal_apc_series(max_year: usize) -> Vec<String> {
    let supplies = total_supplies_monthly(max_year);
    let mut cum = 0.0;
    let mut out = Vec::new();
    for (i, v) in supplies.iter().enumerate() {
        if i > 0 {
            cum += v;
        }
        let total = 33.6 + cum;
        out.push(trunc8(1.344 / total * 100.0));
    }
    out
}
fn nominal_inflation_series(max_year: usize) -> Vec<String> {
    let primaries = primary_monthly(max_year);
    let rs = cumulative_supplies(max_year);
    let secondary_month = 1.344 / 12.0;
    primaries
        .iter()
        .zip(rs.iter())
        .map(|(p, total)| trunc8((p + secondary_month) / total * 12.0 * 100.0))
        .collect()
}
pub(crate) fn epoch_secs(row: &Map<String, Value>, col: &str) -> String {
    let raw = get_str(row, col);
    for fmt in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M:%S"] {
        if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(&raw, fmt) {
            return dt.and_utc().timestamp().to_string();
        }
    }
    "0".to_string()
}
async fn local_node_info(s: &AppState) -> Value {
    if let Some(cached) = s.cache_get("local_node_info").await {
        if let Ok(v) = serde_json::from_str(&cached) {
            return v;
        }
    }
    let v = s
        .ckb_rpc
        .call("local_node_info", serde_json::json!([]))
        .await
        .unwrap_or(Value::Null);
    if !v.is_null() {
        s.cache_put("local_node_info", &v.to_string(), 14400).await;
    }
    v
}

async fn monetary(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(_q): Query<Q>,
) -> Response {
    let parts: Vec<&str> = id.split('-').filter(|x| !x.is_empty()).collect();
    if parts.is_empty() {
        return e(1024, "URI parameters is invalid", "Given indicator name is invalid", 422);
    }
    let mut a = Map::new();
    let mut apc_count = 0usize;
    for raw_key in parts {
        if raw_key == "nominal_inflation_rate" {
            let series = nominal_inflation_series(50);
            a.insert(
                "nominal_inflation_rate".into(),
                Value::Array(series.into_iter().map(Value::String).collect()),
            );
        } else if raw_key == "real_inflation_rate" {
            let nom = nominal_inflation_series(50);
            let apc = nominal_apc_series(50);
            let series: Vec<Value> = nom
                .iter()
                .zip(apc.iter())
                .map(|(n, a2)| Value::String(format_scaled8(parse_scaled8(n) - parse_scaled8(a2))))
                .collect();
            a.insert("real_inflation_rate".into(), Value::Array(series));
        } else if raw_key == "nominal_apc" {
            apc_count += 1;
            let series = nominal_apc_series(20);
            a.insert(
                "nominal_apc".into(),
                Value::Array(series.into_iter().map(Value::String).collect()),
            );
        } else if let Some(rest) = raw_key.strip_prefix("nominal_apc") {
            if !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()) {
                apc_count += 1;
                let year: usize = rest.parse().unwrap_or(20);
                let series = nominal_apc_series(year);
                a.insert(
                    "nominal_apc".into(),
                    Value::Array(series.into_iter().map(Value::String).collect()),
                );
            } else {
                return e(1024, "URI parameters is invalid", "Given indicator name is invalid", 422);
            }
        } else {
            return e(1024, "URI parameters is invalid", "Given indicator name is invalid", 422);
        }
    }
    if apc_count > 1 {
        return e(1024, "URI parameters is invalid", "Given indicator name is invalid", 422);
    }
    let _ = &s;
    let now_ts = chrono::Utc::now().timestamp();
    with_cache_control(
        json(v1_data(
            &Value::String(now_ts.to_string()),
            "monetary_data",
            Value::Object(a),
        )),
        "max-age=3600, public, stale-while-revalidate=600, stale-if-error=3600",
    )
}
fn parse_dao_fields(dao_hex: &str) -> Option<(u64, u64, u64, u64)> {
    let raw = hex_bytes(dao_hex)?;
    if raw.len() < 32 {
        return None;
    }
    let c_i = u64::from_le_bytes(raw[0..8].try_into().ok()?);
    let ar_i = u64::from_le_bytes(raw[8..16].try_into().ok()?);
    let s_i = u64::from_le_bytes(raw[16..24].try_into().ok()?);
    let u_i = u64::from_le_bytes(raw[24..32].try_into().ok()?);
    Some((c_i, ar_i, s_i, u_i))
}

fn shannons_to_ckb_str(shannons: i128) -> String {
    let neg = shannons < 0;
    let abs = shannons.unsigned_abs();
    let whole = abs / 100_000_000;
    let frac = abs % 100_000_000;
    let sign = if neg { "-" } else { "" };
    if frac == 0 {
        format!("{sign}{whole}")
    } else {
        let frac_s = format!("{frac:08}");
        let trimmed = frac_s.trim_end_matches('0');
        format!("{sign}{whole}.{trimmed}")
    }
}

async fn compute_market_data(s: &AppState, need_total_supply: bool) -> Option<(String, String)> {
    const BURN_QUOTA: i128 = 840_000_000_000_000_000;
    const BUG_BOUNTY_ADDR: &str = "ckb1qyqy6mtud5sgctjwgg6gydd0ea05mr339lnslczzrc";
    const DAO_TYPE_HASH: &str =
        "0x82d76d1b75fe2fd9a27dfbaa65a039221a380d76c926f378d3f81cf3e7e13f2e";
    const DAO_CODE_HASH: &str =
        "0x516be0333273bbe12a723f3be583c524f0b6089326f89c49fc61e24d1f56be21";

    let tip = one_sql(
        s,
        "SELECT number, timestamp, dao FROM blocks ORDER BY number DESC LIMIT 1",
    )
    .await?;
    let (c_i, tip_ar_i, s_i, _u_i) = parse_dao_fields(&get_str(&tip, "dao"))?;
    let tip_ts = get_i64(&tip, "timestamp");

    // Bug bounty address balance
    let bug_bounty_locked: i128 = if let Ok(addr) = find_address(s, BUG_BOUNTY_ADDR).await {
        get_str(&addr, "balance").parse::<i128>().unwrap_or(0)
    } else {
        0
    };

    // Unmade DAO interests (cached 1 day in Redis matching Rails `MarketData#unmade_dao_interests`).
    // Skipped completely for `/api/v1/market_data/circulating_supply`.
    let unmade: i128 = if !need_total_supply {
        0
    } else {
        let cache_key = "rust:market_data:unmade_dao_interests:v2";
        if let Some(cached) = s.cache_get(cache_key).await {
            cached.parse::<i128>().unwrap_or(0)
        } else {
            // Use `cell_outputs_live_type_script_id_idx` via the Nervos DAO `type_scripts` ID(s)
            // to read only live deposit cells without joining `dao_events` or `blocks`.
            let mut dao_hashes = hash_bytea_variants(DAO_TYPE_HASH);
            dao_hashes.extend(hash_bytea_variants(DAO_CODE_HASH));
            let dao_ts_ids: Vec<String> = all_bound(
                s,
                "SELECT id FROM type_scripts WHERE code_hash = ANY($1) AND hash_type = 'type'",
                &[bytes_list(dao_hashes)],
            )
            .await
            .into_iter()
            .map(|r| get_str(&r, "id"))
            .filter(|id| !id.is_empty())
            .collect();

            let rows = if !dao_ts_ids.is_empty() {
                all_bound(
                    s,
                    "SELECT co.capacity, co.occupied_capacity, co.dao, co.block_id \
                     FROM cell_outputs_live co \
                     WHERE co.type_script_id = ANY($1) AND co.cell_type = 1 AND co.block_timestamp <= $2",
                    &[int_list(&dao_ts_ids), int(tip_ts)],
                )
                .await
            } else {
                all_bound(
                    s,
                    "SELECT co.capacity, co.occupied_capacity, co.dao, co.block_id \
                     FROM dao_events de \
                     JOIN cell_outputs_live co ON co.ckb_transaction_id = de.ckb_transaction_id AND co.cell_index = de.cell_index \
                     WHERE de.status = 1 AND de.event_type = 0 AND de.consumed_transaction_id IS NULL AND de.block_timestamp <= $1",
                    &[int(tip_ts)],
                )
                .await
            };

            // Only fetch `blocks.dao` for the rare deposit rows whose `co.dao` is NULL/empty.
            let mut missing_bids: Vec<String> = rows
                .iter()
                .filter(|r| get_str(r, "dao").is_empty())
                .map(|r| get_str(r, "block_id"))
                .filter(|id| !id.is_empty())
                .collect();
            missing_bids.sort();
            missing_bids.dedup();
            let block_daos: std::collections::HashMap<String, String> = if missing_bids.is_empty() {
                std::collections::HashMap::new()
            } else {
                all_bound(
                    s,
                    "SELECT id, dao FROM blocks WHERE id = ANY($1)",
                    &[int_list(&missing_bids)],
                )
                .await
                .into_iter()
                .map(|r| (get_str(&r, "id"), get_str(&r, "dao")))
                .collect()
            };

            let mut total_interest: i128 = 0;
            for r in &rows {
                let dep_dao = {
                    let d = get_str(r, "dao");
                    if d.is_empty() {
                        block_daos
                            .get(&get_str(r, "block_id"))
                            .cloned()
                            .unwrap_or_default()
                    } else {
                        d
                    }
                };
                if let Some((_, dep_ar_i, _, _)) = parse_dao_fields(&dep_dao) {
                    if dep_ar_i > 0 {
                        let cap = trim_decimal_str(&get_str(r, "capacity"))
                            .parse::<i128>()
                            .unwrap_or(0);
                        let occ = trim_decimal_str(&get_str(r, "occupied_capacity"))
                            .parse::<i128>()
                            .unwrap_or(0);
                        let gen_cap = (cap - occ).max(0);
                        let interest = gen_cap * (tip_ar_i as i128) / (dep_ar_i as i128) - gen_cap;
                        total_interest += interest;
                    }
                }
            }
            if !rows.is_empty() {
                s.cache_put(cache_key, &total_interest.to_string(), 86400)
                    .await;
            }
            total_interest
        }
    };

    let c_i = c_i as i128;
    let s_i = s_i as i128;
    let total_supply_shannons = c_i - BURN_QUOTA - (s_i - unmade);
    let circulating_supply_shannons = c_i - s_i - BURN_QUOTA - bug_bounty_locked;
    Some((
        shannons_to_ckb_str(total_supply_shannons),
        shannons_to_ckb_str(circulating_supply_shannons),
    ))
}

async fn market_index(State(s): State<AppState>) -> Response {
    let v = if let Some((total_supply, circulating_supply)) = compute_market_data(&s, true).await {
        serde_json::json!({
            "total_supply": total_supply,
            "circulating_supply": circulating_supply,
        })
    } else {
        let row = one_sql(&s, "SELECT total_supply, circulating_supply FROM daily_statistics ORDER BY created_at_unixtimestamp DESC LIMIT 1").await.unwrap_or_default();
        serde_json::json!({
            "total_supply": row.get("total_supply").cloned().unwrap_or(Value::Null),
            "circulating_supply": row.get("circulating_supply").cloned().unwrap_or(Value::Null),
        })
    };
    with_cache_control(
        json(v),
        "max-age=1800, public, stale-while-revalidate=600, stale-if-error=600",
    )
}
async fn market_show(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    const CC: &str = "max-age=1800, public, stale-while-revalidate=600, stale-if-error=600";
    if !["total_supply", "circulating_supply"].contains(&id.as_str()) {
        return with_cache_control(json(Value::Null), CC);
    }
    let need_total_supply = id == "total_supply";
    let v = if let Some((total_supply, circulating_supply)) =
        compute_market_data(&s, need_total_supply).await
    {
        if need_total_supply {
            Value::String(total_supply)
        } else {
            Value::String(circulating_supply)
        }
    } else {
        let row = one_sql(
            &s,
            &format!(
                "SELECT {id} AS v FROM daily_statistics ORDER BY created_at_unixtimestamp DESC LIMIT 1"
            ),
        )
        .await
        .unwrap_or_default();
        row.get("v").cloned().unwrap_or(Value::Null)
    };
    with_cache_control(json(v), CC)
}
async fn external_stats(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    if id != "tip_block_number" {
        return (axum::http::StatusCode::NO_CONTENT).into_response();
    }
    let row = one_sql(&s, "SELECT number FROM blocks ORDER BY number DESC LIMIT 1")
        .await
        .unwrap_or_default();
    // Rails `render json: Block.recent.first&.number.to_s` emits bare decimal digits (unquoted).
    raw_json_response(get_str(&row, "number"))
}

// ---------- UDT family ----------
const XUDT_VALID_TAGS: &[&str] = &[
    "invalid",
    "suspicious",
    "out-of-length-range",
    "rgb++",
    "layer-1-asset",
    "supply-limited",
    "utility",
    "layer-2-asset",
    "supply-unlimited",
];

async fn enrich_udt_attrs(s: &AppState, r: &Map<String, Value>) -> Value {
    let mut attrs = udt_attrs(r);
    let uid: i64 = get_str(r, "id").parse().unwrap_or(-1);
    let utype = crate::shaping::enum_name("udt_type", r.get("udt_type").unwrap_or(&Value::Null))
        .and_then(|v| v.as_str().map(|x| x.to_string()))
        .unwrap_or_default();
    let published = r.get("published") == Some(&Value::Bool(true));

    // Holders count from udt_holder_allocations sum(ckb_holder_count + btc_holder_count)
    if uid >= 0 {
        if let Some(hc) = one_bound(
            s,
            "SELECT COALESCE(SUM(COALESCE(ckb_holder_count, 0) + COALESCE(btc_holder_count, 0)), 0)::bigint::text AS total FROM udt_holder_allocations WHERE udt_id = $1",
            &[int(uid)],
        )
        .await
        {
            if let Value::Object(ref mut mm) = attrs {
                mm.insert("holders_count".into(), Value::String(get_str(&hc, "total")));
            }
        }
    }

    // xudt_tags for published xudt / xudt_compatible
    if published && matches!(utype.as_str(), "xudt" | "xudt_compatible") && uid >= 0 {
        let tags = one_bound(
            s,
            "SELECT tags FROM xudt_tags WHERE udt_id = $1 LIMIT 1",
            &[int(uid)],
        )
        .await
        .and_then(|x| x.get("tags").cloned())
        .unwrap_or(Value::Null);
        if let Value::Object(ref mut mm) = attrs {
            mm.insert("xudt_tags".into(), tags);
        }
    }

    // omiga_inscription 7 extra fields
    if utype == "omiga_inscription" && uid >= 0 {
        let info = one_bound(
            s,
            "SELECT mint_status, mint_limit, expected_supply, args, type_hash, pre_udt_hash, is_repeated_symbol FROM omiga_inscription_infos WHERE udt_id = $1 LIMIT 1",
            &[int(uid)],
        )
        .await;
        if let Value::Object(ref mut mm) = attrs {
            let ms = info
                .as_ref()
                .and_then(|i| i.get("mint_status"))
                .and_then(|v| enum_name("mint_status", v).or_else(|| Some(v.clone())))
                .unwrap_or(Value::Null);
            let fmt_bd = |col: &str| {
                info.as_ref()
                    .map(|i| decimal_diff_str(&get_str(i, col), "0"))
                    .unwrap_or_default()
            };
            mm.insert("mint_status".into(), ms);
            mm.insert("mint_limit".into(), Value::String(fmt_bd("mint_limit")));
            mm.insert(
                "expected_supply".into(),
                Value::String(fmt_bd("expected_supply")),
            );
            mm.insert(
                "inscription_info_id".into(),
                info.as_ref()
                    .and_then(|i| i.get("args"))
                    .cloned()
                    .unwrap_or(Value::Null),
            );
            mm.insert(
                "info_type_hash".into(),
                info.as_ref()
                    .and_then(|i| i.get("type_hash"))
                    .cloned()
                    .unwrap_or(Value::Null),
            );
            mm.insert(
                "pre_udt_hash".into(),
                info.as_ref()
                    .and_then(|i| i.get("pre_udt_hash"))
                    .cloned()
                    .unwrap_or(Value::Null),
            );
            mm.insert(
                "is_repeated_symbol".into(),
                info.as_ref()
                    .and_then(|i| i.get("is_repeated_symbol"))
                    .cloned()
                    .unwrap_or(Value::Bool(false)),
            );
        }
    }

    // ssri_contract_outpoint for ssri UDTs (code_hash stored as ASCII "0x..." bytes in ssri_contracts)
    if utype == "ssri" {
        let code_hash = get_str(r, "code_hash");
        let ht = get_str(r, "hash_type");
        let mut outpoint = Value::Null;
        if !code_hash.is_empty() {
            let variants = hash_bytea_variants(&code_hash);
            if let Some(sc) = one_bound(
                s,
                "SELECT sc.contract_id, ct.deployed_cell_output_id FROM ssri_contracts sc JOIN contracts ct ON ct.id = sc.contract_id WHERE sc.code_hash = ANY($1) AND sc.hash_type = $2 LIMIT 1",
                &[bytes_list(variants), txt(&ht)],
            )
            .await
            {
                let cell_id: i64 = get_str(&sc, "deployed_cell_output_id").parse().unwrap_or(-1);
                if let Some(cell) = one_bound(
                    s,
                    "SELECT tx_hash, cell_index FROM cell_outputs WHERE id = $1 LIMIT 1",
                    &[int(cell_id)],
                )
                .await
                {
                    outpoint = serde_json::json!({
                        "tx_hash": cell.get("tx_hash").cloned().unwrap_or(Value::Null),
                        "cell_index": cell.get("cell_index").cloned().unwrap_or(Value::Null),
                    });
                }
            }
        }
        if let Value::Object(ref mut mm) = attrs {
            mm.insert("ssri_contract_outpoint".into(), outpoint);
        }
    }
    attrs
}

async fn udt_list(s: AppState, q: Q, kind: &str) -> Response {
    // Udt does not override Kaminari's default_per_page (25).
    let (page, per) = match pagination_with_default(&q, 25) {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    let mut joins = String::new();
    let mut conds: Vec<String> = Vec::new();
    let mut params: Vec<ckb_explorer_core::db::Bound> = Vec::new();
    let mut idx = 1usize;

    match kind {
        "sudt" => {
            conds.push("u.udt_type = 0".to_string());
        }
        "xudt" => {
            if q.get("type").map(|v| !v.is_empty()).unwrap_or(false) {
                conds.push("u.udt_type = 6".to_string());
            } else {
                conds.push("u.udt_type IN (5, 6)".to_string());
            }
            if let Some(sym) = q.get("symbol").filter(|v| !v.is_empty()) {
                conds.push(format!("LOWER(u.symbol) = ${idx}"));
                params.push(txt(&sym.to_lowercase()));
                idx += 1;
            }
        }
        "omiga" => {
            joins.push_str(" JOIN omiga_inscription_infos oii ON oii.udt_id = u.id");
            conds.push("u.udt_type = 4".to_string());
            // Mirror OmigaInscriptionsController#index: pre_udt_hash is bytea while udt_hash is varchar.
            let pre_rows = all(
                &s,
                "SELECT pre_udt_hash FROM omiga_inscription_infos WHERE pre_udt_hash IS NOT NULL",
            )
            .await;
            let pre_hashes: Vec<String> = pre_rows
                .iter()
                .map(|r| get_str(r, "pre_udt_hash"))
                .filter(|h| !h.is_empty())
                .collect();
            if !pre_hashes.is_empty() {
                conds.push(format!(
                    "NOT (oii.mint_status = 1 AND oii.udt_hash = ANY(${idx}))"
                ));
                params.push(text_list(&pre_hashes));
                idx += 1;
            }
        }
        _ => {
            // fungible_tokens: sudt(0), xudt(5), xudt_compatible(6), ssri(8)
            conds.push("u.published = true".to_string());
            conds.push("u.udt_type IN (0, 5, 6, 8)".to_string());
        }
    }
    if matches!(kind, "xudt" | "all") {
        if let Some(raw_tags) = q.get("tags").filter(|v| !v.is_empty()) {
            let valid: Vec<String> = raw_tags
                .split(',')
                .filter_map(|t| {
                    XUDT_VALID_TAGS
                        .iter()
                        .copied()
                        .find(|&v| v == t)
                        .map(str::to_string)
                })
                .collect();
            if !valid.is_empty() {
                joins.push_str(" JOIN xudt_tags xt ON xt.udt_id = u.id");
                let is_union = q.get("union").map(|v| !v.is_empty()).unwrap_or(false);
                if is_union {
                    conds.push(format!("xt.tags && ${idx}::varchar[]"));
                } else {
                    conds.push(format!("xt.tags @> ${idx}::varchar[]"));
                }
                params.push(text_list(&valid));
            }
        }
    }

    let sort_raw = q.get("sort").map(|x| x.as_str()).unwrap_or("id.desc");
    let (sort_key, order_opt) = match sort_raw.split_once('.') {
        Some((k, o)) => (k, Some(o)),
        None => (sort_raw, None),
    };
    let sort_col = match sort_key {
        "created_time" => "u.block_timestamp",
        "transactions" => "u.h24_ckb_transactions_count",
        "addresses_count" => "u.addresses_count",
        "mint_status" if kind == "omiga" => "oii.mint_status",
        _ => "u.id",
    };
    let sort_dir = match order_opt {
        Some(o) if o.eq_ignore_ascii_case("desc") => "DESC",
        _ => "ASC",
    };

    let where_sql = conds.join(" AND ");
    let offset = (page - 1).max(0) * per;
    let list_sql = format!(
        "SELECT u.* FROM udts u{joins} WHERE {where_sql} ORDER BY {sort_col} {sort_dir}, u.full_name ASC, u.id ASC LIMIT {per} OFFSET {offset}"
    );
    let cnt_sql = format!("SELECT count(*) AS c FROM udts u{joins} WHERE {where_sql}");
    let (rows, total) = tokio::join!(
        all_bound(&s, &list_sql, &params),
        count_bound(&s, &cnt_sql, &params),
    );
    let mut items = Vec::with_capacity(rows.len());
    for r in &rows {
        items.push((row_id(r), enrich_udt_attrs(&s, r).await));
    }
    let resp = json(v1_list(items, "udt", meta_v1(page, per, total)));
    match kind {
        "sudt" => with_cache_control(
            resp,
            "max-age=1800, public, stale-while-revalidate=600, stale-if-error=600",
        ),
        "omiga" => resp,
        _ => with_cache_control(resp, "max-age=60, public"),
    }
}
async fn udt_show_h(s: AppState, id: String, kind: &str, q: Q) -> Response {
    let valid_hex =
        id.starts_with("0x") && id.len() == 66 && id[2..].bytes().all(|b| b.is_ascii_hexdigit());
    if !valid_hex {
        return e(
            1025,
            "URI parameters is invalid",
            "URI parameters should be a type hash",
            422,
        );
    }
    let row = if kind == "omiga" {
        let is_closed = q.get("status").map(|v| v.as_str()) == Some("closed");
        if is_closed {
            one_bound(
                &s,
                "SELECT u.* FROM udts u JOIN omiga_inscription_infos oii ON oii.udt_id = u.id WHERE u.published = true AND oii.type_hash = ANY($1) AND oii.mint_status = 1 ORDER BY u.block_timestamp DESC LIMIT 1",
                &[bytes_list(hash_bytea_variants(&id))],
            )
            .await
        } else {
            one_bound(
                &s,
                "SELECT u.* FROM udts u JOIN omiga_inscription_infos oii ON oii.udt_id = u.id WHERE u.published = true AND (u.type_hash = $1 OR oii.type_hash = ANY($2)) ORDER BY u.block_timestamp DESC LIMIT 1",
                &[txt(&id), bytes_list(hash_bytea_variants(&id))],
            )
            .await
        }
    } else {
        find_udt(&s, &id).await
    };
    match row {
        Some(r) => {
            let attrs = enrich_udt_attrs(&s, &r).await;
            json(v1_data(&row_id(&r), "udt", attrs))
        }
        None => udt_err(),
    }
}
async fn udt_update(
    State(s): State<AppState>,
    Path(id): Path<String>,
    body_bytes: axum::body::Bytes,
) -> Response {
    let body: Value = serde_json::from_slice(&body_bytes).unwrap_or(Value::Null);
    let hex = id.strip_prefix("0x").unwrap_or(&id);
    let row = one_bound(
        &s,
        "SELECT * FROM udts WHERE type_hash = $1 LIMIT 1",
        &[txt(&format!("0x{hex}"))],
    )
    .await;
    let Some(row) = row else {
        return udt_err();
    };
    let udt_id: i64 = get_str(&row, "id").parse().unwrap_or(-1);
    let udt_type = enum_name("udt_type", row.get("udt_type").unwrap_or(&Value::Null))
        .and_then(|v| v.as_str().map(|s| s.to_string()))
        .unwrap_or_default();
    let is_xudt = matches!(udt_type.as_str(), "xudt" | "xudt_compatible");

    let has_email = !get_str(&row, "email").is_empty();
    let mut new_email: Option<String> = None;

    if has_email {
        let ver = one_bound(
            &s,
            "SELECT id, token, (sent_at IS NULL OR sent_at + interval '10 minutes' < now()) AS expired \
             FROM udt_verifications WHERE udt_id = $1 ORDER BY id DESC LIMIT 1",
            &[int(udt_id)],
        )
        .await;
        let Some(v) = ver else {
            return e(
                1032,
                "UDT Verification Not Found",
                "No UDT verification records found by given type hash",
                404,
            );
        };
        let raw_token = extract_udt_token(&body);
        let Some(tok_str) = raw_token else {
            return e(1037, "Token is required when you update udt info", "", 400);
        };
        let expired = v.get("expired").and_then(|x| x.as_bool()).unwrap_or(true);
        if expired {
            return e(1034, "Token has expired", "", 400);
        }
        let expected_token = get_i64(&v, "token");
        match parse_udt_token(&tok_str) {
            Some(submitted) if submitted == expected_token => {}
            _ => return e(1035, "Token is not matched", "", 400),
        }
    } else {
        let email = body
            .get("email")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .unwrap_or("");
        if email.is_empty() {
            return e(
                1030,
                "UDT info parameters invalid",
                "Email can't be blank",
                400,
            );
        }
        if !is_valid_udt_email(email) {
            return e(
                1030,
                "UDT info parameters invalid",
                "Validation failed: Email Not a valid email",
                400,
            );
        }
        new_email = Some(email.to_string());
    }

    let parsed_decimal = if !is_xudt {
        match parse_udt_decimal(body.get("decimal")) {
            Ok(d) => d,
            Err(msg) => return e(1030, "UDT info parameters invalid", msg, 400),
        }
    } else {
        None
    };

    if let Err(msg) = validate_udt_icon_file_size(
        body.get("icon_file").and_then(|v| v.as_str()),
        &get_str(&row, "icon_file"),
    ) {
        return e(1030, "UDT info parameters invalid", msg, 400);
    }

    if let Some(p) = &s.pool {
        let mut qb = sqlx::QueryBuilder::<sqlx::Postgres>::new("UPDATE udts SET ");
        let mut sep = qb.separated(", ");

        for col in ["description", "operator_website", "icon_file"] {
            if let Some(v) = body.get(col) {
                match v {
                    Value::String(st) => {
                        sep.push(format!("{col} = "));
                        sep.push_bind_unseparated(st.clone());
                    }
                    Value::Null => {
                        sep.push(format!("{col} = NULL"));
                    }
                    _ => {}
                }
            }
        }

        if !is_xudt {
            for col in ["symbol", "full_name"] {
                if let Some(v) = body.get(col) {
                    match v {
                        Value::String(st) => {
                            sep.push(format!("{col} = "));
                            sep.push_bind_unseparated(st.clone());
                        }
                        Value::Null => {
                            sep.push(format!("{col} = NULL"));
                        }
                        _ => {}
                    }
                }
            }
            if let Some(dec) = parsed_decimal {
                sep.push("decimal = ");
                sep.push_bind_unseparated(dec);
            }
            sep.push("published = true");
        }

        if let Some(em) = new_email {
            sep.push("email = ");
            sep.push_bind_unseparated(em);
        }

        sep.push("updated_at = now()");
        qb.push(" WHERE id = ");
        qb.push_bind(udt_id);

        if let Err(err) = qb.build().execute(p).await {
            tracing::error!(udt_id, error = %err, "failed to update udts row");
            return e(
                1030,
                "UDT info parameters invalid",
                "Failed to persist UDT info",
                500,
            );
        }
    }
    json(Value::String("ok".into()))
}
async fn udt_holder_alloc(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    let valid_th =
        id.starts_with("0x") && id.len() == 66 && id[2..].bytes().all(|b| b.is_ascii_hexdigit());
    if !valid_th {
        return e(
            1025,
            "URI parameters is invalid",
            "URI parameters should be a type hash",
            422,
        );
    }
    let Some(u) = find_udt(&s, &id).await else {
        return udt_err();
    };
    let uid: i64 = get_str(&u, "id").parse().unwrap_or(-1);
    let rows = all_bound(
        &s,
        "SELECT c.name, c.type_hash, c.data_hash, c.hash_type, uha.ckb_holder_count FROM udt_holder_allocations uha JOIN contracts c ON c.id = uha.contract_id WHERE uha.udt_id = $1 AND uha.contract_id IS NOT NULL",
        &[int(uid)],
    )
    .await;
    let btc = one_bound(
        &s,
        "SELECT btc_holder_count FROM udt_holder_allocations WHERE udt_id = $1 AND contract_id IS NULL LIMIT 1",
        &[int(uid)],
    )
    .await;
    let lock_hashes: Vec<Value> = rows
        .iter()
        .map(|r| {
            let th = get_str(r, "type_hash");
            let (code_hash, hash_type) = if !th.is_empty() {
                (Value::String(th), Value::String("type".into()))
            } else {
                (
                    r.get("data_hash").cloned().unwrap_or(Value::Null),
                    r.get("hash_type").cloned().unwrap_or(Value::Null),
                )
            };
            serde_json::json!({
                "name": r.get("name").cloned().unwrap_or(Value::Null),
                "code_hash": code_hash,
                "hash_type": hash_type,
                "holder_count": r.get("ckb_holder_count").cloned().unwrap_or(Value::Null),
            })
        })
        .collect();
    json(serde_json::json!({
        "btc_holder_count": btc.and_then(|r| r.get("btc_holder_count").cloned()).unwrap_or(serde_json::json!(0)),
        "lock_hashes": lock_hashes,
    }))
}
async fn udt_csv_generic(s: AppState, q: Q, filename: &str) -> Response {
    let id = q.get("id").cloned().unwrap_or_default();
    let Some(udt) = one_bound(
        &s,
        "SELECT * FROM udts WHERE type_hash = $1 AND published = true LIMIT 1",
        &[txt(&id)],
    )
    .await
    else {
        return udt_err();
    };
    let uid: i64 = get_str(&udt, "id").parse().unwrap_or(-1);
    let type_hash = get_str(&udt, "type_hash");
    let symbol = get_str(&udt, "symbol");
    let decimal: Option<i32> = udt.get("decimal").and_then(|v| match v {
        Value::Number(n) => n.as_i64().map(|x| x as i32),
        Value::String(s) => s.parse::<i32>().ok(),
        _ => None,
    });
    let unit = udt_token_label(true, &symbol, &type_hash);

    let range = CsvRange::from_query(&q);
    let mut conds = vec!["ut.udt_id = $1".to_string()];
    let mut params = vec![int(uid)];
    let mut idx = 2usize;
    if let Some(v) = range.start_date {
        conds.push(format!("t.block_timestamp >= ${idx}"));
        params.push(int(v));
        idx += 1;
    }
    if let Some(v) = range.end_date {
        conds.push(format!("t.block_timestamp <= ${idx}"));
        params.push(int(v));
        idx += 1;
    }
    if let Some(v) = range.start_number {
        conds.push(format!("t.block_number >= ${idx}"));
        params.push(int(v));
        idx += 1;
    }
    if let Some(v) = range.end_number {
        conds.push(format!("t.block_number <= ${idx}"));
        params.push(int(v));
        idx += 1;
    }
    let limit = s.cfg.query_default_limit.max(1);
    params.push(int(limit));

    let sql = format!(
        "SELECT t.id, t.tx_hash, t.block_number, t.block_timestamp \
         FROM ckb_transactions t \
         JOIN udt_transactions ut ON ut.ckb_transaction_id = t.id \
         WHERE {} \
         ORDER BY t.block_timestamp DESC NULLS LAST, t.id DESC \
         LIMIT ${idx}",
        conds.join(" AND ")
    );
    let txs = all_bound(&s, &sql, &params).await;
    let tx_ids: Vec<String> = txs.iter().map(|r| get_str(r, "id")).collect();

    let mut out_rows = Vec::new();
    if !tx_ids.is_empty() {
        let cell_params = [int_list(&tx_ids), txt(&type_hash)];
        let (in_cells, out_cells) = tokio::join!(
            all_bound(
                &s,
                "SELECT co.consumed_by_id AS tx_id, a.address_hash, co.udt_amount \
                 FROM cell_outputs co \
                 JOIN addresses a ON a.id = co.address_id::bigint \
                 WHERE co.consumed_by_id = ANY($1) \
                   AND co.type_hash = $2 \
                   AND co.cell_type IN (3, 14, 15, 17, 20) \
                 ORDER BY co.id ASC",
                &cell_params,
            ),
            all_bound(
                &s,
                "SELECT co.ckb_transaction_id AS tx_id, a.address_hash, co.udt_amount \
                 FROM cell_outputs co \
                 JOIN addresses a ON a.id = co.address_id::bigint \
                 WHERE co.ckb_transaction_id = ANY($1) \
                   AND co.type_hash = $2 \
                   AND co.cell_type IN (3, 14, 15, 17, 20) \
                 ORDER BY co.id ASC",
                &cell_params,
            ),
        );

        let mut in_by_tx: std::collections::HashMap<String, Vec<&Map<String, Value>>> =
            std::collections::HashMap::new();
        for c in &in_cells {
            in_by_tx.entry(get_str(c, "tx_id")).or_default().push(c);
        }
        let mut out_by_tx: std::collections::HashMap<String, Vec<&Map<String, Value>>> =
            std::collections::HashMap::new();
        for c in &out_cells {
            out_by_tx.entry(get_str(c, "tx_id")).or_default().push(c);
        }

        let group_by_addr = |cells: &[&Map<String, Value>]| -> (Vec<String>, std::collections::HashMap<String, bigdecimal::BigDecimal>) {
            let mut order = Vec::new();
            let mut map: std::collections::HashMap<String, bigdecimal::BigDecimal> =
                std::collections::HashMap::new();
            for c in cells {
                let addr = get_str(c, "address_hash");
                let amt = parse_big_decimal(&get_str(c, "udt_amount"));
                if let Some(existing) = map.get_mut(&addr) {
                    *existing += amt;
                } else {
                    order.push(addr.clone());
                    map.insert(addr, amt);
                }
            }
            (order, map)
        };

        for tx in &txs {
            let txid = get_str(tx, "id");
            let t_ins = in_by_tx.get(&txid).map(|v| v.as_slice()).unwrap_or(&[]);
            let t_outs = out_by_tx.get(&txid).map(|v| v.as_slice()).unwrap_or(&[]);
            let (in_order, in_map) = group_by_addr(t_ins);
            let (out_order, out_map) = group_by_addr(t_outs);
            let mut addrs: Vec<String> = Vec::new();
            for a in in_order.into_iter().chain(out_order) {
                if !addrs.contains(&a) {
                    addrs.push(a);
                }
            }
            let tx_hash = get_str(tx, "tx_hash");
            let block_no = get_str(tx, "block_number");
            let ts_str = get_str(tx, "block_timestamp");
            let dt = date_utc_ms(ts_str.parse().unwrap_or(0));

            for addr in addrs {
                let data = build_udt_data(in_map.get(&addr), out_map.get(&addr), decimal);
                out_rows.push(vec![
                    tx_hash.clone(),
                    block_no.clone(),
                    ts_str.clone(),
                    data.method.to_string(),
                    unit.clone(),
                    data.balance_diff,
                    addr,
                    dt.clone(),
                ]);
            }
        }
    }

    csv_response(
        filename,
        &[
            "Txn hash",
            "Blockno",
            "UnixTimestamp",
            "Method",
            "Token",
            "Amount",
            "Token From",
            "date(UTC)",
        ],
        out_rows,
    )
}
async fn omiga_csv_impl(s: AppState, q: Q) -> Response {
    let id = q.get("id").cloned().unwrap_or_default();
    let is_closed = q.get("status").map(|v| v.as_str()) == Some("closed");
    let udt = if is_closed {
        one_bound(
            &s,
            "SELECT u.*, oii.name AS oii_name, oii.symbol AS oii_symbol \
             FROM udts u JOIN omiga_inscription_infos oii ON oii.udt_id = u.id \
             WHERE oii.type_hash = ANY($1) AND oii.mint_status = 1 \
             ORDER BY u.block_timestamp DESC LIMIT 1",
            &[bytes_list(hash_bytea_variants(&id))],
        )
        .await
    } else {
        one_bound(
            &s,
            "SELECT u.*, oii.name AS oii_name, oii.symbol AS oii_symbol \
             FROM udts u JOIN omiga_inscription_infos oii ON oii.udt_id = u.id \
             WHERE u.type_hash = $1 OR oii.type_hash = ANY($2) \
             ORDER BY u.block_timestamp DESC LIMIT 1",
            &[txt(&id), bytes_list(hash_bytea_variants(&id))],
        )
        .await
    };
    let Some(udt) = udt else {
        return udt_err();
    };
    let uid: i64 = get_str(&udt, "id").parse().unwrap_or(-1);
    let unit = {
        let sym = get_str(&udt, "symbol");
        if !sym.is_empty() {
            sym
        } else {
            let fname = get_str(&udt, "full_name");
            if !fname.is_empty() {
                fname
            } else {
                get_str(&udt, "oii_name")
            }
        }
    };

    let range = CsvRange::from_query(&q);
    let mut conds = vec!["ut.udt_id = $1".to_string()];
    let mut params = vec![int(uid)];
    let mut idx = 2usize;
    if let Some(v) = range.start_date {
        conds.push(format!("t.block_timestamp >= ${idx}"));
        params.push(int(v));
        idx += 1;
    }
    if let Some(v) = range.end_date {
        conds.push(format!("t.block_timestamp <= ${idx}"));
        params.push(int(v));
        idx += 1;
    }
    if let Some(v) = range.start_number {
        conds.push(format!("t.block_number >= ${idx}"));
        params.push(int(v));
        idx += 1;
    }
    if let Some(v) = range.end_number {
        conds.push(format!("t.block_number <= ${idx}"));
        params.push(int(v));
        idx += 1;
    }
    let limit = s.cfg.query_default_limit.max(1);
    params.push(int(limit));

    let sql = format!(
        "SELECT t.id, t.tx_hash, t.block_number, t.block_timestamp \
         FROM ckb_transactions t \
         JOIN udt_transactions ut ON ut.ckb_transaction_id = t.id \
         WHERE {} \
         ORDER BY t.block_timestamp DESC NULLS LAST, t.id DESC \
         LIMIT ${idx}",
        conds.join(" AND ")
    );
    let txs = all_bound(&s, &sql, &params).await;
    let tx_ids: Vec<String> = txs.iter().map(|r| get_str(r, "id")).collect();

    let mut out_rows = Vec::new();
    if !tx_ids.is_empty() {
        let tx_param = [int_list(&tx_ids)];
        let (in_rows, out_cell_rows) = tokio::join!(
            all_bound(
                &s,
                "SELECT DISTINCT consumed_by_id AS tx_id FROM cell_outputs WHERE consumed_by_id = ANY($1) AND cell_type = 14",
                &tx_param,
            ),
            all_bound(
                &s,
                "SELECT co.ckb_transaction_id AS tx_id, COALESCE(cd.data, '\\x'::bytea) AS data \
                 FROM cell_outputs co \
                 LEFT JOIN cell_data cd ON cd.cell_output_id = co.id \
                 WHERE co.ckb_transaction_id = ANY($1) AND co.cell_type = 14 \
                 ORDER BY co.id ASC",
                &tx_param,
            ),
        );

        let has_in: std::collections::HashSet<String> =
            in_rows.into_iter().map(|r| get_str(&r, "tx_id")).collect();
        let mut first_out_data: std::collections::HashMap<String, String> =
            std::collections::HashMap::new();
        for r in out_cell_rows {
            first_out_data
                .entry(get_str(&r, "tx_id"))
                .or_insert_with(|| get_str(&r, "data"));
        }

        for tx in &txs {
            let txid = get_str(tx, "id");
            let has_inputs = has_in.contains(&txid);
            let out_data = first_out_data.get(&txid);
            let method = if !has_inputs && out_data.is_some() {
                "mint"
            } else if has_inputs && out_data.is_some() {
                "rebase_mint"
            } else {
                "unknown"
            };
            let mint_limit = out_data
                .map(|d| parse_omiga_mint_limit(d))
                .unwrap_or_else(|| "0".into());
            let ts_str = get_str(tx, "block_timestamp");
            out_rows.push(vec![
                get_str(tx, "tx_hash"),
                get_str(tx, "block_number"),
                ts_str.clone(),
                method.to_string(),
                unit.clone(),
                mint_limit,
                date_utc_ms(ts_str.parse().unwrap_or(0)),
            ]);
        }
    }

    csv_response(
        "inscription_transactions.csv",
        &[
            "Txn hash",
            "Blockno",
            "UnixTimestamp",
            "Method",
            "Token",
            "Amount",
            "date(UTC)",
        ],
        out_rows,
    )
}
async fn xudt_snapshot_json(State(s): State<AppState>, Query(mut q): Query<Q>) -> Response {
    q.insert("format".into(), "json".into());
    xudt_snapshot(State(s), Query(q)).await
}
async fn xudt_snapshot(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    let type_hash = q.get("id").cloned().unwrap_or_default();
    let number: i64 = q.get("number").and_then(|v| v.parse().ok()).unwrap_or(-1);
    let merge_owner = q
        .get("merge_with_owner")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "true" | "1"))
        .unwrap_or(false);
    let Some(block) = one_bound(
        &s,
        "SELECT * FROM blocks WHERE number = $1 LIMIT 1",
        &[int(number)],
    )
    .await
    else {
        return udt_err();
    };
    let Some(udt) = one_bound(
        &s,
        "SELECT * FROM udts WHERE type_hash = $1 AND published = true AND udt_type IN (5, 6) LIMIT 1",
        &[txt(&type_hash)],
    )
    .await
    else {
        return udt_err();
    };
    let Some(ts_row) = one_bound(
        &s,
        "SELECT id FROM type_scripts WHERE script_hash = $1 LIMIT 1",
        &[txt(&type_hash)],
    )
    .await
    else {
        return udt_err();
    };
    let ts_id: i64 = get_str(&ts_row, "id").parse().unwrap_or(-1);
    let bts: i64 = get_str(&block, "timestamp").parse().unwrap_or(0);
    let sql = if merge_owner {
        "SELECT COALESCE(NULLIF(convert_from(ba.address_hash, 'UTF8'), ''), convert_from(a.address_hash, 'UTF8')) AS owner, SUM(co.udt_amount)::text AS amt \
         FROM cell_outputs co \
         JOIN addresses a ON a.id = co.address_id::bigint \
         LEFT JOIN bitcoin_address_mappings bam ON bam.ckb_address_id = a.id \
         LEFT JOIN bitcoin_addresses ba ON ba.id = bam.bitcoin_address_id \
         WHERE co.type_script_id = $1 \
           AND co.block_timestamp <= $2 \
           AND (co.consumed_block_timestamp IS NULL OR co.consumed_block_timestamp > $2) \
         GROUP BY COALESCE(NULLIF(convert_from(ba.address_hash, 'UTF8'), ''), convert_from(a.address_hash, 'UTF8')) \
         HAVING COALESCE(SUM(co.udt_amount), 0) <> 0 \
         ORDER BY SUM(co.udt_amount) DESC"
    } else {
        "SELECT convert_from(a.address_hash, 'UTF8') AS owner, SUM(co.udt_amount)::text AS amt \
         FROM cell_outputs co \
         JOIN addresses a ON a.id = co.address_id::bigint \
         WHERE co.type_script_id = $1 \
           AND co.block_timestamp <= $2 \
           AND (co.consumed_block_timestamp IS NULL OR co.consumed_block_timestamp > $2) \
         GROUP BY a.address_hash \
         HAVING COALESCE(SUM(co.udt_amount), 0) <> 0 \
         ORDER BY SUM(co.udt_amount) DESC"
    };
    let rows = all_bound(&s, sql, &[int(ts_id), int(bts)]).await;
    let symbol = get_str(&udt, "symbol");
    let decimal: Option<i32> = udt.get("decimal").and_then(|v| match v {
        Value::Number(n) => n.as_i64().map(|x| x as i32),
        Value::String(s) => s.parse::<i32>().ok(),
        _ => None,
    });
    let date = date_utc_ms(bts);
    let bnum = get_str(&block, "number");
    let bts_s = get_str(&block, "timestamp");
    let fmt_amt = |raw: &str| {
        let bd = parse_big_decimal(raw);
        if let Some(d) = decimal {
            parse_udt_amount(&bd, d)
        } else {
            format!("{} (raw)", bd.normalized().to_plain_string())
        }
    };
    if q.get("format").map(|v| v.as_str()) == Some("json") {
        let items: Vec<Value> = rows
            .iter()
            .map(|r| {
                serde_json::json!({
                    "Token Symbol": symbol,
                    "Block Height": bnum,
                    "UnixTimestamp": bts_s,
                    "date(UTC)": date,
                    if merge_owner { "Owner" } else { "CKB Address" }: get_str(r, "owner"),
                    "Amount": fmt_amt(&get_str(r, "amt")),
                })
            })
            .collect();
        return json(Value::Array(items));
    }
    let header: &[&str] = if merge_owner {
        &[
            "Token Symbol",
            "Block Height",
            "UnixTimestamp",
            "date(UTC)",
            "Owner",
            "Amount",
        ]
    } else {
        &[
            "Token Symbol",
            "Block Height",
            "UnixTimestamp",
            "date(UTC)",
            "CKB Address",
            "Amount",
        ]
    };
    csv_response(
        "xudt_snapshot.csv",
        header,
        rows.iter()
            .map(|r| {
                vec![
                    symbol.clone(),
                    bnum.clone(),
                    bts_s.clone(),
                    date.clone(),
                    get_str(r, "owner"),
                    fmt_amt(&get_str(r, "amt")),
                ]
            })
            .collect(),
    )
}
async fn udt_txs_show(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    const CC: &str = "max-age=10, public, must-revalidate, stale-while-revalidate=5";
    let (page, per) = match pagination(&q) {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    let valid_hex =
        id.starts_with("0x") && id.len() == 66 && id[2..].bytes().all(|b| b.is_ascii_hexdigit());
    if !valid_hex {
        return e(
            1025,
            "URI parameters is invalid",
            "URI parameters should be a type hash",
            422,
        );
    }
    let Some(u) = find_udt(&s, &id).await else {
        return udt_err();
    };
    let uid: i64 = get_str(&u, "id").parse().unwrap_or(-1);
    let tx_hash_filter = q.get("tx_hash").filter(|v| !v.is_empty());
    let addr_hash_filter = q.get("address_hash").filter(|v| !v.is_empty());
    let has_filter = tx_hash_filter.is_some() || addr_hash_filter.is_some();

    let mut conds = vec!["ut.udt_id = $1".to_string(), "t.tx_status = 2".to_string()];
    let mut params: Vec<ckb_explorer_core::db::Bound> = vec![int(uid)];
    let mut extra_join = String::new();
    let mut distinct = "";
    let mut idx = 2usize;

    if let Some(txh) = tx_hash_filter {
        if !(txh.starts_with("0x") && txh.len() == 66 && txh[2..].bytes().all(|b| b.is_ascii_hexdigit())) {
            return e(
                1005,
                "URI parameters is invalid",
                "URI parameters should be a transaction hash",
                422,
            );
        }
        conds.push(format!("t.tx_hash = ANY(${idx})"));
        params.push(bytes_list(hash_bytea_variants(txh)));
        idx += 1;
    }
    if let Some(ah) = addr_hash_filter {
        let a = match find_address(&s, ah).await {
            Ok(a) => a,
            Err(r) => return r,
        };
        let aid: i64 = get_str(&a, "id").parse().unwrap_or(-1);
        extra_join = " JOIN account_books ab ON ab.ckb_transaction_id = t.id".to_string();
        conds.push(format!("ab.address_id = ${idx}"));
        params.push(int(aid));
        distinct = "DISTINCT ";
    }
    let offset = (page - 1).max(0) * per;
    const MEGA_UDT_TX_THRESHOLD: i64 = 2_000;

    let (rows, total) = if !has_filter {
        // Unfiltered path: `udt_transactions` only stores committed txs and has composite
        // PK `(udt_id, ckb_transaction_id)`. Count via pure Index-Only Scan (~5ms vs 4.4s
        // joining `ckb_transactions_committed`), then:
        // - For mega UDTs (> 2,000 txs, e.g. 304k-tx tBtc which previously timed out at 15s),
        //   slice `per` IDs via Index-Only Scan Backward on `pk` and PK-join just those rows.
        // - For smaller UDTs (<= 2,000 txs), suppress `ckb_transactions_committed_block_timestamp_id_idx`
        //   with `(t.block_timestamp + 0)` so PG never walks millions of non-UDT transactions.
        let p_uid = [int(uid)];
        let Some(total) = count_bound_opt(
            &s,
            "SELECT count(*) AS c FROM udt_transactions WHERE udt_id = $1",
            &p_uid,
        )
        .await
        else {
            tracing::warn!(udt_id = uid, "udt_transactions count query failed (not caching)");
            return e(
                500,
                "Internal Server Error",
                "Failed to query UDT transactions",
                500,
            );
        };
        if total == 0 || offset >= total {
            (vec![], total)
        } else {
            let p_page = [int(uid), int(per), int(offset)];
            let list_res = if total > MEGA_UDT_TX_THRESHOLD {
                try_all_bound(
                    &s,
                    "WITH page_ids AS MATERIALIZED ( \
                        SELECT ut.ckb_transaction_id \
                        FROM udt_transactions ut \
                        WHERE ut.udt_id = $1 \
                        ORDER BY ut.ckb_transaction_id DESC \
                        LIMIT $2 OFFSET $3 \
                     ) \
                     SELECT t.* \
                     FROM page_ids p \
                     JOIN ckb_transactions t ON t.id = p.ckb_transaction_id AND t.tx_status = 2 \
                     ORDER BY (t.block_timestamp + 0) DESC NULLS LAST, t.tx_index DESC",
                    &p_page,
                )
                .await
            } else {
                try_all_bound(
                    &s,
                    "SELECT t.* \
                     FROM ckb_transactions t \
                     JOIN udt_transactions ut ON ut.ckb_transaction_id = t.id \
                     WHERE ut.udt_id = $1 AND t.tx_status = 2 \
                     ORDER BY (t.block_timestamp + 0) DESC NULLS LAST, t.tx_index DESC \
                     LIMIT $2 OFFSET $3",
                    &p_page,
                )
                .await
            };
            match list_res {
                Ok(rows) => (rows, total),
                Err(err) => {
                    tracing::warn!(udt_id = uid, error = %err, "udt_transactions list query failed (not caching)");
                    return e(
                        500,
                        "Internal Server Error",
                        "Failed to query UDT transactions",
                        500,
                    );
                }
            }
        }
    } else {
        let where_sql = conds.join(" AND ");
        let list_sql = format!(
            "SELECT {distinct}t.* FROM ckb_transactions t JOIN udt_transactions ut ON ut.ckb_transaction_id = t.id{extra_join} WHERE {where_sql} ORDER BY (t.block_timestamp + 0) DESC NULLS LAST, t.tx_index DESC LIMIT {per} OFFSET {offset}"
        );
        let cnt_sql = format!(
            "SELECT count({distinct}t.id) AS c FROM ckb_transactions t JOIN udt_transactions ut ON ut.ckb_transaction_id = t.id{extra_join} WHERE {where_sql}"
        );
        let (rows_res, total_opt) = tokio::join!(
            try_all_bound(&s, &list_sql, &params),
            count_bound_opt(&s, &cnt_sql, &params),
        );
        match (rows_res, total_opt) {
            (Ok(rows), Some(total)) => (rows, total),
            (rows_res, total_opt) => {
                tracing::warn!(
                    udt_id = uid,
                    rows_ok = rows_res.is_ok(),
                    total_ok = total_opt.is_some(),
                    "filtered udt_transactions query failed (not caching)"
                );
                return e(
                    500,
                    "Internal Server Error",
                    "Failed to query UDT transactions",
                    500,
                );
            }
        }
    };
    with_cache_control(txs_json(&s, rows, page, per, total).await, CC)
}
async fn udt_verification_update(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
    headers: HeaderMap,
    body_bytes: axum::body::Bytes,
) -> Response {
    let hex = id.strip_prefix("0x").unwrap_or(&id);
    let udt = one_bound(
        &s,
        "SELECT * FROM udts WHERE type_hash = $1 LIMIT 1",
        &[txt(&format!("0x{hex}"))],
    )
    .await;
    let Some(udt) = udt else {
        return udt_err();
    };
    let email = get_str(&udt, "email");
    if email.is_empty() {
        return e(1033, "UDT has no contact email", "", 400);
    }
    let body: Value = serde_json::from_slice(&body_bytes).unwrap_or(Value::Null);
    let locale = if q.get("locale").map(|s| s.as_str()) == Some("zh_CN")
        || body.get("locale").and_then(|v| v.as_str()) == Some("zh_CN")
    {
        "zh_CN"
    } else {
        "en"
    };
    let client_ip = extract_client_ip(&headers);
    let token_num = ckb_explorer_core::external::generate_udt_verification_token();
    let token_str = format!("{token_num:06}");

    if let Some(p) = &s.pool {
        let uid: i64 = get_str(&udt, "id").parse().unwrap_or(-1);
        let existing = one_bound(
            &s,
            "SELECT id, (sent_at IS NOT NULL AND sent_at + interval '1 minute' > now()) AS too_frequent \
             FROM udt_verifications WHERE udt_id = $1 ORDER BY id DESC LIMIT 1",
            &[int(uid)],
        )
        .await;
        if let Some(ex) = existing {
            if ex
                .get("too_frequent")
                .and_then(|v| v.as_bool())
                .unwrap_or(false)
            {
                return e(1036, "Token sent too frequently", "", 400);
            }
            let vid: i64 = get_str(&ex, "id").parse().unwrap_or(-1);
            if let Err(err) = sqlx::query(
                "UPDATE udt_verifications SET token = $1, sent_at = now(), last_ip = $2::inet, updated_at = now() WHERE id = $3",
            )
            .bind(token_num)
            .bind(client_ip.as_deref())
            .bind(vid)
            .execute(p)
            .await
            {
                tracing::error!(udt_id = uid, error = %err, "failed to update udt_verifications row");
                return e(
                    1031,
                    "UDT verification invalid",
                    "Failed to persist verification token",
                    500,
                );
            }
        } else if let Err(err) = sqlx::query(
            "INSERT INTO udt_verifications (udt_id, token, sent_at, last_ip, created_at, updated_at) \
             VALUES ($1, $2, now(), $3::inet, now(), now())",
        )
        .bind(uid)
        .bind(token_num)
        .bind(client_ip.as_deref())
        .execute(p)
        .await
        {
            tracing::error!(udt_id = uid, error = %err, "failed to insert udt_verifications row");
            return e(
                1031,
                "UDT verification invalid",
                "Failed to persist verification token",
                500,
            );
        }
    }

    if let Err(err) = s.mailer.send_verification(&email, &token_str, locale).await {
        tracing::error!(email = %email, locale, error = %err, "failed to deliver UDT verification email");
    }
    json(Value::String("ok".into()))
}
async fn contract_txs_csv(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    let range = CsvRange::from_query(&q);
    let (start_date, end_date) = extract_dao_dates(&s, &range).await;

    let mut conds = vec!["t.tags @> ARRAY['dao']::varchar[]".to_string()];
    let mut params: Vec<ckb_explorer_core::db::Bound> = Vec::new();
    let mut idx = 1usize;
    if let Some(v) = start_date {
        conds.push(format!("t.block_timestamp >= ${idx}"));
        params.push(int(v));
        idx += 1;
    }
    if let Some(v) = end_date {
        conds.push(format!("t.block_timestamp <= ${idx}"));
        params.push(int(v));
        idx += 1;
    }
    let limit = s.cfg.query_default_limit.max(1);
    params.push(int(limit));
    let tx_sql = format!(
        "SELECT t.id, t.tx_hash, t.block_number, t.block_timestamp, t.transaction_fee \
         FROM ckb_transactions_committed t \
         WHERE {} \
         ORDER BY t.block_timestamp DESC NULLS LAST, t.id DESC \
         LIMIT ${idx}",
        conds.join(" AND ")
    );
    let txs = all_bound(&s, &tx_sql, &params).await;
    let tx_ids: Vec<String> = txs.iter().map(|r| get_str(r, "id")).collect();

    let mut out_rows = Vec::new();
    if !tx_ids.is_empty() {
        let events = all_bound(
            &s,
            "SELECT de.ckb_transaction_id, de.event_type, de.value, a.address_hash \
             FROM dao_events de \
             JOIN addresses a ON a.id = de.address_id::bigint \
             WHERE de.ckb_transaction_id = ANY($1) \
               AND de.event_type IN (0, 2, 3) \
             ORDER BY de.id ASC",
            &[int_list(&tx_ids)],
        )
        .await;
        let mut ev_by_tx: std::collections::HashMap<String, Vec<&Map<String, Value>>> =
            std::collections::HashMap::new();
        for ev in &events {
            ev_by_tx
                .entry(get_str(ev, "ckb_transaction_id"))
                .or_default()
                .push(ev);
        }

        for tx in &txs {
            let txid = get_str(tx, "id");
            let Some(tx_events) = ev_by_tx.get(&txid) else {
                continue;
            };
            let tx_hash = get_str(tx, "tx_hash");
            let block_no = get_str(tx, "block_number");
            let ts_str = get_str(tx, "block_timestamp");
            let fee = shannon_to_ckb(&get_str(tx, "transaction_fee"));
            let dt = date_utc_ms(ts_str.parse().unwrap_or(0));

            for ev in tx_events {
                let method = match get_str(ev, "event_type").as_str() {
                    "0" | "deposit_to_dao" => "Deposit",
                    "2" | "withdraw_from_dao" => "Withdraw Request",
                    "3" | "issue_interest" => "Withdraw Finalization",
                    _ => continue,
                };
                out_rows.push(vec![
                    tx_hash.clone(),
                    get_str(ev, "address_hash"),
                    block_no.clone(),
                    ts_str.clone(),
                    method.to_string(),
                    shannon_to_ckb(&get_str(ev, "value")),
                    "CKB".into(),
                    fee.clone(),
                    dt.clone(),
                ]);
            }
        }
    }

    csv_response(
        "contract_transactions.csv",
        &[
            "Txn hash",
            "Address",
            "Blockno",
            "UnixTimestamp",
            "Method",
            "Amount",
            "Token",
            "TxnFee(CKB)",
            "date(UTC)",
        ],
        out_rows,
    )
}

async fn in_lock(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    cell_script_show(&s, &id, "in_lock").await
}
async fn in_type(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    cell_script_show(&s, &id, "in_type").await
}
async fn out_lock(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    cell_script_show(&s, &id, "out_lock").await
}
async fn out_type(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    cell_script_show(&s, &id, "out_type").await
}
async fn in_data(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    cell_data_show(&s, &id, true).await
}
async fn out_data(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    cell_data_show(&s, &id, false).await
}
async fn addr_dao(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    address_tx_list(s, id, q, "dao").await
}
async fn addr_udt(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    address_tx_list(s, id, q, "udt").await
}
async fn addr_pending(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    address_tx_list(s, id, q, "pending").await
}
async fn addr_normal(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    address_tx_list(s, id, q, "normal").await
}
async fn live_cells(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    address_cells(s, id, q, true).await
}
async fn deployed_cells_h(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    address_cells(s, id, q, false).await
}
async fn sudt_list(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    udt_list(s, q, "sudt").await
}
async fn xudt_list(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    udt_list(s, q, "xudt").await
}
async fn all_list(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    udt_list(s, q, "all").await
}
async fn omiga_list(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    udt_list(s, q, "omiga").await
}
async fn sudt_show(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    udt_show_h(s, id, "sudt", q).await
}
async fn xudt_show(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    udt_show_h(s, id, "xudt", q).await
}
async fn all_show(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    udt_show_h(s, id, "all", q).await
}
async fn omiga_show(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    udt_show_h(s, id, "omiga", q).await
}
async fn sudt_csv(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    udt_csv_generic(s, q, "udt_transactions.csv").await
}
async fn xudt_csv(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    udt_csv_generic(s, q, "xudt_transactions.csv").await
}
async fn omiga_csv(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    omiga_csv_impl(s, q).await
}

// ---------- router ----------
pub fn v1_router() -> Router<AppState> {
    Router::new()
        .route("/blocks", get(blocks_index))
        .route("/blocks/download_csv", get(blocks_csv))
        .route("/blocks/{id}", get(blocks_show))
        .route("/transactions", get(tx_index))
        .route("/transactions/query", post(tx_query))
        .route("/transactions/{id}", get(tx_show))
        .route("/block_transactions/{id}", get(block_txs))
        .route("/addresses/{id}", get(address_show))
        .route("/address_transactions/download_csv", get(address_txs_csv_query))
        .route("/address_transactions/{id}", get(addr_normal))
        .route(
            "/address_transactions/{id}/download_csv",
            get(address_txs_csv),
        )
        .route("/address_dao_transactions/{id}", get(addr_dao))
        .route("/address_udt_transactions/{id}", get(addr_udt))
        .route("/address_pending_transactions/{id}", get(addr_pending))
        .route("/address_live_cells/{id}", get(live_cells))
        .route("/address_deployed_cells/{id}", get(deployed_cells_h))
        .route("/cell_input_lock_scripts/{id}", get(in_lock))
        .route("/cell_input_type_scripts/{id}", get(in_type))
        .route("/cell_output_lock_scripts/{id}", get(out_lock))
        .route("/cell_output_type_scripts/{id}", get(out_type))
        .route("/cell_input_data/{id}", get(in_data))
        .route("/cell_output_data/{id}", get(out_data))
        .route("/suggest_queries", get(suggest))
        .route("/udt_queries", get(udt_queries))
        .route("/statistics", get(statistics_index))
        .route("/statistics/{id}", get(statistics_show))
        .route("/statistic_info_charts", get(statistic_charts))
        .route("/nets", get(nets_index))
        .route("/nets/{id}", get(nets_show))
        .route("/contracts/{id}", get(contract_show))
        .route("/contract_transactions/{id}", get(contract_txs))
        .route("/contract_transactions/download_csv", get(contract_txs_csv))
        .route("/dao_contract_transactions/{id}", get(dao_contract_txs))
        .route("/dao_depositors", get(dao_depositors))
        .route("/dao_depositors/download_csv", get(dao_depositors_csv))
        .route("/daily_statistics/{id}", get(daily_stat))
        .route("/epoch_statistics/{id}", get(epoch_stat))
        .route("/distribution_data/{id}", get(distribution))
        .route("/monetary_data/{id}", get(monetary))
        .route("/udts", get(sudt_list))
        .route("/udts/download_csv", get(sudt_csv))
        .route(
            "/udts/{id}",
            get(sudt_show).put(udt_update).patch(udt_update),
        )
        .route("/udts/{id}/holder_allocation", get(udt_holder_alloc))
        .route("/xudts", get(xudt_list))
        .route("/xudts/download_csv", get(xudt_csv))
        .route("/xudts/snapshot", get(xudt_snapshot))
        .route("/xudts/snapshot.json", get(xudt_snapshot_json))
        .route("/xudts/snapshot.csv", get(xudt_snapshot))
        .route("/xudts/{id}", get(xudt_show))
        .route("/fungible_tokens", get(all_list))
        .route("/fungible_tokens/download_csv", get(sudt_csv))
        .route("/fungible_tokens/{id}", get(all_show))
        .route("/omiga_inscriptions", get(omiga_list))
        .route("/omiga_inscriptions/download_csv", get(omiga_csv))
        .route("/omiga_inscriptions/{id}", get(omiga_show))
        .route("/udt_transactions/{id}", get(udt_txs_show))
        .route(
            "/udt_verifications/{id}",
            put(udt_verification_update).patch(udt_verification_update),
        )
}
pub fn v1_skip_router() -> Router<AppState> {
    Router::new()
        .route("/market_data", get(market_index))
        .route("/market_data/{id}", get(market_show))
        .route("/external/stats/{id}", get(external_stats))
}

const MAX_UDT_ICON_FILE_BYTES: usize = 128 * 1024;

fn validate_udt_icon_file_size(
    new_icon: Option<&str>,
    existing_icon: &str,
) -> Result<(), &'static str> {
    if let Some(icon) = new_icon {
        if !icon.is_empty() && icon != existing_icon && icon.len() > MAX_UDT_ICON_FILE_BYTES {
            return Err("Validation failed: Icon file is too large (maximum is 128 KB)");
        }
    }
    Ok(())
}

/// Match Rails `Udt` email validation: `/\A(.+)@(.+)\z/`.
fn is_valid_udt_email(email: &str) -> bool {
    if email.contains('\n') || email.contains('\r') {
        return false;
    }
    match email.split_once('@') {
        Some((local, domain)) => !local.is_empty() && !domain.is_empty(),
        None => false,
    }
}

fn extract_udt_token(body: &Value) -> Option<String> {
    match body.get("token") {
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        }
        Some(Value::Number(n)) => Some(n.to_string()),
        _ => None,
    }
}

fn parse_udt_token(tok: &str) -> Option<i64> {
    if tok.is_empty() || !tok.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    tok.parse::<i64>().ok()
}

/// Match Rails `Udt` decimal validation: `0 <= decimal <= 39`, allow nil/empty.
fn parse_udt_decimal(val: Option<&Value>) -> Result<Option<i32>, &'static str> {
    let err_msg = "Validation failed: Decimal must be an integer between 0 and 39";
    match val {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(n)) => {
            let d = n.as_i64().ok_or(err_msg)?;
            if (0..=39).contains(&d) {
                Ok(Some(d as i32))
            } else {
                Err(err_msg)
            }
        }
        Some(Value::String(s)) => {
            let t = s.trim();
            if t.is_empty() {
                return Ok(None);
            }
            let d = t.parse::<i64>().map_err(|_| err_msg)?;
            if (0..=39).contains(&d) {
                Ok(Some(d as i32))
            } else {
                Err(err_msg)
            }
        }
        _ => Err(err_msg),
    }
}

fn extract_client_ip(headers: &HeaderMap) -> Option<String> {
    if let Some(xff) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok()) {
        if let Some(first) = xff.split(',').next().map(str::trim) {
            if let Ok(ip) = first.parse::<std::net::IpAddr>() {
                return Some(ip.to_string());
            }
        }
    }
    if let Some(xri) = headers.get("x-real-ip").and_then(|v| v.to_str().ok()) {
        if let Ok(ip) = xri.trim().parse::<std::net::IpAddr>() {
            return Some(ip.to_string());
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::{
        dao_estimated_apc, decimal_diff_str, extract_client_ip, is_valid_udt_email,
        parse_udt_decimal, parse_udt_token, shannons_to_ckb_str, validate_udt_icon_file_size,
        MAX_UDT_ICON_FILE_BYTES,
    };
    use axum::http::{HeaderMap, HeaderValue};
    use serde_json::json;

    #[test]
    fn computes_dao_apc_and_market_data_formatting() {
        assert_eq!(dao_estimated_apc(15483, 500, 1800), "1.9764");
        assert_eq!(decimal_diff_str("100", "100"), "0");
        assert_eq!(
            decimal_diff_str("851576478136279359", "851966473136440455"),
            "-389995000161096"
        );
        assert_eq!(
            shannons_to_ckb_str(5_009_473_486_934_246_764),
            "50094734869.34246764"
        );
        assert_eq!(shannons_to_ckb_str(100_000_000), "1");
    }

    #[test]
    fn validates_udt_icon_file_size_limit() {
        let exact = "a".repeat(MAX_UDT_ICON_FILE_BYTES);
        let too_large = "a".repeat(MAX_UDT_ICON_FILE_BYTES + 1);
        let legacy_large = "b".repeat(MAX_UDT_ICON_FILE_BYTES + 100);

        assert!(validate_udt_icon_file_size(None, "").is_ok());
        assert!(validate_udt_icon_file_size(Some(""), "").is_ok());
        assert!(validate_udt_icon_file_size(Some(&exact), "").is_ok());
        assert_eq!(
            validate_udt_icon_file_size(Some(&too_large), ""),
            Err("Validation failed: Icon file is too large (maximum is 128 KB)")
        );
        // Existing oversized icon left unchanged when editing other fields
        assert!(validate_udt_icon_file_size(Some(&legacy_large), &legacy_large).is_ok());
        assert!(validate_udt_icon_file_size(None, &legacy_large).is_ok());
        assert!(validate_udt_icon_file_size(Some(&too_large), &legacy_large).is_err());
    }

    #[test]
    fn validates_udt_email_decimal_token_and_client_ip() {
        assert!(is_valid_udt_email("owner@example.com"));
        assert!(!is_valid_udt_email("invalid"));
        assert!(!is_valid_udt_email("@example.com"));
        assert!(!is_valid_udt_email("owner@"));
        assert!(!is_valid_udt_email("a@b\nc"));

        assert_eq!(parse_udt_decimal(None), Ok(None));
        assert_eq!(parse_udt_decimal(Some(&json!(""))), Ok(None));
        assert_eq!(parse_udt_decimal(Some(&json!("8"))), Ok(Some(8)));
        assert_eq!(parse_udt_decimal(Some(&json!(39))), Ok(Some(39)));
        assert!(parse_udt_decimal(Some(&json!(40))).is_err());
        assert!(parse_udt_decimal(Some(&json!(-1))).is_err());
        assert!(parse_udt_decimal(Some(&json!("abc"))).is_err());

        assert_eq!(parse_udt_token("001234"), Some(1234));
        assert_eq!(parse_udt_token("123456"), Some(123456));
        assert_eq!(parse_udt_token("12a456"), None);
        assert_eq!(parse_udt_token(""), None);

        let mut h = HeaderMap::new();
        h.insert(
            "x-forwarded-for",
            HeaderValue::from_static("203.0.113.10, 10.0.0.1"),
        );
        assert_eq!(extract_client_ip(&h), Some("203.0.113.10".to_string()));
        h.clear();
        h.insert("x-real-ip", HeaderValue::from_static("198.51.100.7"));
        assert_eq!(extract_client_ip(&h), Some("198.51.100.7".to_string()));
        h.insert("x-real-ip", HeaderValue::from_static("not-an-ip"));
        assert_eq!(extract_client_ip(&h), None);
    }
}

use crate::dbq::*;
use crate::http::*;
use crate::shaping::*;
use crate::state::AppState;
use axum::{
    extract::{Path, Query, RawQuery, State},
    response::Response,
    routing::{get, post},
    Json, Router,
};
use serde_json::{Map, Value};

fn e2(code: i64, title: &str, detail: &str, status: u16) -> Response {
    err(ckb_explorer_core::error::ApiError::v2new(
        title, detail, code, status,
    ))
}
fn notfound() -> Response {
    let mut resp = Response::new(axum::body::Body::empty());
    *resp.status_mut() = axum::http::StatusCode::NOT_FOUND;
    resp.headers_mut().insert(
        axum::http::header::CONTENT_TYPE,
        axum::http::HeaderValue::from_static("application/vnd.api+json"),
    );
    resp
}

async fn generic_list(s: &AppState, q: &Q, table: &str, order: &str, where_c: &str) -> Response {
    let (page, per) = match pagination(q) {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    match page_rows(s, table, order, false, page, per, where_c).await {
        Ok((rows, total)) => json(v2_list(rows.iter().map(generic_v2).collect(), total, per)),
        Err(_) => notfound(),
    }
}
async fn find_tx_row(s: &AppState, hash: &str) -> Option<Map<String, Value>> {
    let raw = hex_bytes(hash)?;
    one_bound(
        s,
        "SELECT * FROM ckb_transactions WHERE tx_hash = $1 LIMIT 1",
        &[bytes(raw)],
    )
    .await
}

// ---------- misc V2 ----------
async fn das_query(State(s): State<AppState>, Json(body): Json<Value>) -> Response {
    let addrs: Vec<String> = body
        .get("addresses")
        .and_then(|v| v.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|x| x.as_str().map(|y| y.to_string()))
                .collect()
        })
        .unwrap_or_default();
    let mut out = Map::new();
    for a in &addrs {
        if !(a.starts_with("ckb1") || a.starts_with("ckt1")) {
            continue;
        }
        // Only 0x05-prefixed lock args can have a DAS reverse record (DasIndexerService#reverse_record);
        // short-circuiting non-0x05 addresses avoids polluting Redis with negative cache keys.
        if !ckb_explorer_core::external::is_das_eligible_address(a) {
            out.insert(a.clone(), Value::Null);
            continue;
        }
        if let Some(v) = s.cache.get(a).await {
            out.insert(
                a.clone(),
                if v.is_empty() {
                    Value::Null
                } else {
                    Value::String(v)
                },
            );
            continue;
        }
        match s.das.query_account(a).await {
            Ok(name) => {
                let name_str = name.as_str().unwrap_or("").to_string();
                s.cache.set(a, &name_str, 3600).await;
                out.insert(
                    a.clone(),
                    if name_str.is_empty() {
                        Value::Null
                    } else {
                        Value::String(name_str)
                    },
                );
            }
            Err(err) => {
                tracing::warn!(address = %a, error = %err, "das_accounts lookup failed (not caching)");
                out.insert(a.clone(), Value::Null);
            }
        }
    }
    json(Value::Object(out))
}
async fn btc_query(State(s): State<AppState>, body_bytes: axum::body::Bytes) -> Response {
    let Ok(body) = serde_json::from_slice::<Value>(&body_bytes) else {
        return json_status(axum::http::StatusCode::NOT_FOUND, serde_json::json!({}));
    };
    let Some(raw_arr) = body.get("txids").and_then(|v| v.as_array()) else {
        // Legacy: missing or non-array params[:txids] raises StandardError -> 404 {}
        return json_status(axum::http::StatusCode::NOT_FOUND, serde_json::json!({}));
    };
    let mut seen = std::collections::HashSet::new();
    let mut txids: Vec<String> = Vec::with_capacity(raw_arr.len());
    for item in raw_arr {
        if let Some(t) = item.as_str() {
            if seen.insert(t.to_string()) {
                txids.push(t.to_string());
            }
        }
    }
    let mut out = Map::new();
    let mut rpc_seq: i64 = 0;
    let mut any_cache_or_rpc_reachable = false;
    let try_signet = s.cfg.net_mode != "mainnet" && s.btc_signet.is_some();
    let is_json_rpc_error = |err_s: &str| -> bool {
        serde_json::from_str::<Value>(err_s)
            .ok()
            .and_then(|v| v.get("code")?.as_i64())
            .is_some()
    };
    for t in &txids {
        let ckey = format!("btc_raw_tx_rpc:{t}");
        if let Some(v) = s.cache.get(&ckey).await {
            if let Ok(parsed) = serde_json::from_str::<Value>(&v) {
                any_cache_or_rpc_reachable = true;
                let key = parsed
                    .pointer("/result/txid")
                    .and_then(|x| x.as_str())
                    .unwrap_or(t.as_str())
                    .to_string();
                out.insert(key, parsed);
                continue;
            }
        }
        rpc_seq += 1;
        let params = serde_json::json!([t, 2]);
        let mut res = Err(String::new());
        if try_signet {
            if let Some(signet) = &s.btc_signet {
                match signet.call("getrawtransaction", params.clone()).await {
                    Ok(v) if !v.is_null() => {
                        any_cache_or_rpc_reachable = true;
                        res = Ok(v);
                    }
                    Ok(_) => {
                        any_cache_or_rpc_reachable = true;
                    }
                    Err(ref e) if is_json_rpc_error(e) => {
                        any_cache_or_rpc_reachable = true;
                    }
                    Err(_) => {}
                }
            }
        }
        if res.is_err() {
            match s.btc.call("getrawtransaction", params).await {
                Ok(v) => {
                    any_cache_or_rpc_reachable = true;
                    res = Ok(v);
                }
                Err(e) => {
                    if is_json_rpc_error(&e) {
                        any_cache_or_rpc_reachable = true;
                    }
                    res = Err(e);
                }
            }
        }
        if let Ok(v) = res {
            if !v.is_null() {
                let key = v
                    .get("txid")
                    .and_then(|x| x.as_str())
                    .unwrap_or(t.as_str())
                    .to_string();
                let envelope = serde_json::json!({
                    "result": v,
                    "error": Value::Null,
                    "id": rpc_seq,
                });
                s.cache.set(&ckey, &envelope.to_string(), 600).await;
                out.insert(key, envelope);
            }
        }
    }
    if !txids.is_empty() && out.is_empty() && !any_cache_or_rpc_reachable {
        return axum::response::IntoResponse::into_response((
            axum::http::StatusCode::NOT_FOUND,
            json(serde_json::json!({})),
        ));
    }
    json(Value::Object(out))
}

fn pickv(m: &Map<String, Value>, keys: &[&str]) -> Value {
    let mut o = serde_json::Map::new();
    for k in keys {
        o.insert((*k).into(), m.get(*k).cloned().unwrap_or(Value::Null));
    }
    Value::Object(o)
}
fn fiber_channel_item(m: &Map<String, Value>) -> Value {
    pickv(
        m,
        &[
            "channel_outpoint",
            "node1",
            "node2",
            "chain_hash",
            "open_transaction_info",
            "closed_transaction_info",
            "last_updated_timestamp_of_node1",
            "last_updated_timestamp_of_node2",
            "created_timestamp",
            "fee_rate_of_node1",
            "fee_rate_of_node2",
            "capacity",
        ],
    )
}
async fn connected_node_ids(s: &AppState, nid: &str) -> Vec<Value> {
    let rows = all_bound(s, "SELECT node1, node2 FROM fiber_graph_channels WHERE deleted_at IS NULL AND closed_transaction_id IS NULL AND (node1 = $1 OR node2 = $1)", &[txt(nid)]).await;
    let mut out: Vec<Value> = Vec::new();
    for r in &rows {
        let other = if get_str(r, "node1") == nid {
            r.get("node2").cloned().unwrap_or(Value::Null)
        } else {
            r.get("node1").cloned().unwrap_or(Value::Null)
        };
        if other != Value::String(nid.to_string()) && !out.contains(&other) {
            out.push(other);
        }
    }
    out
}
async fn fiber_node_item(s: &AppState, r: &Map<String, Value>, include_open_count: bool) -> Value {
    let mut o = match pickv(
        r,
        &[
            "node_name",
            "node_id",
            "addresses",
            "peer_id",
            "timestamp",
            "chain_hash",
        ],
    ) {
        Value::Object(m) => m,
        _ => serde_json::Map::new(),
    };
    o.insert("timestamp".into(), Value::String(get_str(r, "timestamp")));
    o.insert(
        "auto_accept_min_ckb_funding_amount".into(),
        Value::String(get_str(r, "auto_accept_min_ckb_funding_amount")),
    );
    let nid = get_str(r, "node_id");
    let nid_i: i64 = get_str(r, "id").parse().unwrap_or(-1);
    let cap_row = one_bound(s, "SELECT COALESCE(sum(capacity),0) AS c, count(*) AS cnt FROM fiber_graph_channels WHERE deleted_at IS NULL AND closed_transaction_id IS NULL AND (node1 = $1 OR node2 = $1)", &[txt(&nid)]).await;
    o.insert(
        "total_capacity".into(),
        Value::String(
            cap_row
                .as_ref()
                .map(|x| trim_decimal_str(&get_str(x, "c")))
                .unwrap_or_else(|| "0".into()),
        ),
    );
    if include_open_count {
        let open_cnt: i64 = cap_row.as_ref().map(|x| get_i64(x, "cnt")).unwrap_or(0);
        o.insert("open_channels_count".into(), Value::Number(open_cnt.into()));
    }
    o.insert(
        "connected_node_ids".into(),
        Value::Array(connected_node_ids(s, &nid).await),
    );
    // last_updated_timestamp: max(node ts, channel update timestamps, closed tx block timestamps)
    let mut candidates: Vec<i64> = vec![get_str(r, "timestamp").parse().unwrap_or(0)];
    let chans = all_bound(s, "SELECT update_info_of_node1, update_info_of_node2, closed_transaction_id FROM fiber_graph_channels WHERE deleted_at IS NULL AND (node1 = $1 OR node2 = $1)", &[txt(&nid)]).await;
    for c in &chans {
        for col in ["update_info_of_node1", "update_info_of_node2"] {
            if let Some(v) = c.get(col) {
                let parsed: Option<Value> = match v {
                    Value::String(st) => serde_json::from_str(st).ok(),
                    other => Some(other.clone()),
                };
                if let Some(pv) = parsed {
                    let ts = pv
                        .get("timestamp")
                        .map(|x| match x {
                            Value::Number(n) => n.as_i64().unwrap_or(0),
                            Value::String(s) => s.parse().unwrap_or(0),
                            _ => 0,
                        })
                        .unwrap_or(0);
                    if ts > 0 {
                        candidates.push(ts);
                    }
                }
            }
        }
        let ctid: i64 = get_str(c, "closed_transaction_id").parse().unwrap_or(-1);
        if ctid > 0 {
            if let Some(tx) = one_bound(
                s,
                "SELECT block_timestamp FROM ckb_transactions WHERE id = $1 LIMIT 1",
                &[int(ctid)],
            )
            .await
            {
                candidates.push(get_str(&tx, "block_timestamp").parse().unwrap_or(0));
            }
        }
    }
    let last_updated = candidates.into_iter().max().unwrap_or(0);
    o.insert(
        "last_updated_timestamp".into(),
        Value::String(last_updated.to_string()),
    );
    let deleted_ts = match r.get("deleted_at").and_then(|v| v.as_str()) {
        Some(ds) if !ds.is_empty() => chrono::NaiveDateTime::parse_from_str(ds, "%Y-%m-%d %H:%M:%S%.f")
            .ok()
            .map(|dt| {
                let u = dt.and_utc();
                let total_ns = (u.timestamp() as i128) * 1_000_000_000
                    + (u.timestamp_subsec_nanos() as i128);
                let ms = (((total_ns as f64) / 1_000_000_000.0) * 1000.0) as i64;
                Value::String(ms.to_string())
            })
            .unwrap_or(Value::Null),
        _ => Value::Null,
    };
    o.insert("deleted_at_timestamp".into(), deleted_ts);
    let created_ms: i64 = crate::v1::epoch_secs(r, "created_at").parse().unwrap_or(0) * 1000;
    o.insert(
        "created_timestamp".into(),
        Value::String(created_ms.min(last_updated).to_string()),
    );
    // udt_cfg_infos from DB
    let cfgs = all_bound(s, "SELECT u.full_name, u.symbol, u.decimal, u.icon_file, u.args, u.code_hash, u.hash_type, f.auto_accept_amount FROM fiber_udt_cfg_infos f JOIN udts u ON u.id = f.udt_id WHERE f.fiber_graph_node_id = $1 AND f.deleted_at IS NULL", &[int(nid_i)]).await;
    let cfg_items: Vec<Value> = cfgs
        .iter()
        .map(|c| {
            serde_json::json!({
                "full_name": c.get("full_name").cloned().unwrap_or(Value::Null),
                "symbol": c.get("symbol").cloned().unwrap_or(Value::Null),
                "decimal": c.get("decimal").cloned().unwrap_or(Value::Null),
                "icon_file": c.get("icon_file").cloned().unwrap_or(Value::Null),
                "args": c.get("args").cloned().unwrap_or(Value::Null),
                "code_hash": c.get("code_hash").cloned().unwrap_or(Value::Null),
                "hash_type": c.get("hash_type").cloned().unwrap_or(Value::Null),
                "auto_accept_amount": c.get("auto_accept_amount").cloned().unwrap_or(Value::Null),
            })
        })
        .collect();
    o.insert("udt_cfg_infos".into(), Value::Array(cfg_items));
    Value::Object(o)
}
/// Convert a hex (`0x...`) or decimal token_id string (including 256-bit Spore/DOB IDs)
/// into a canonical base-10 decimal string safe for PostgreSQL `$1::numeric`.
pub fn parse_token_id_numeric(raw: &str) -> Option<String> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    if let Some(hex_str) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
        if hex_str.is_empty() || !hex_str.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        let mut digits: Vec<u8> = vec![0];
        for b in hex_str.bytes() {
            let val = match b {
                b'0'..=b'9' => b - b'0',
                b'a'..=b'f' => b - b'a' + 10,
                b'A'..=b'F' => b - b'A' + 10,
                _ => return None,
            };
            let mut carry = val as u32;
            for d in digits.iter_mut() {
                let cur = (*d as u32) * 16 + carry;
                *d = (cur % 10) as u8;
                carry = cur / 10;
            }
            while carry > 0 {
                digits.push((carry % 10) as u8);
                carry /= 10;
            }
        }
        while digits.len() > 1 && *digits.last().unwrap() == 0 {
            digits.pop();
        }
        let out: String = digits.into_iter().rev().map(|d| (b'0' + d) as char).collect();
        return Some(out);
    }
    if s.bytes().all(|b| b.is_ascii_digit()) {
        Some(s.to_string())
    } else {
        None
    }
}

fn type_script_as_json(r: &Map<String, Value>) -> Value {
    serde_json::json!({
        "args": r.get("args").cloned().unwrap_or(Value::Null),
        "code_hash": r.get("code_hash").cloned().unwrap_or(Value::Null),
        "hash_type": r.get("hash_type").cloned().unwrap_or(Value::Null),
        "script_hash": r.get("script_hash").cloned().unwrap_or(Value::Null),
    })
}

fn i64_val(m: &Map<String, Value>, k: &str) -> Value {
    match m.get(k) {
        Some(Value::Number(n)) => Value::Number(n.clone()),
        Some(Value::String(s)) => s
            .parse::<i64>()
            .map(|n| Value::Number(n.into()))
            .unwrap_or(Value::Null),
        _ => Value::Null,
    }
}

async fn token_collection_as_json(s: &AppState, c: &Map<String, Value>) -> Value {
    let creator_id: i64 = get_str(c, "creator_id").parse().unwrap_or(-1);
    let ts_id: i64 = get_str(c, "type_script_id").parse().unwrap_or(-1);
    let cell_id: i64 = get_str(c, "cell_id").parse().unwrap_or(-1);
    let (creator, ts, cell) = tokio::join!(
        async {
            if creator_id > 0 {
                one_bound(
                    s,
                    "SELECT address_hash FROM addresses WHERE id = $1 LIMIT 1",
                    &[int(creator_id)],
                )
                .await
                .map(|r| get_str(&r, "address_hash"))
                .unwrap_or_default()
            } else {
                String::new()
            }
        },
        async {
            if ts_id > 0 {
                one_bound(
                    s,
                    "SELECT args, code_hash, hash_type, script_hash FROM type_scripts WHERE id = $1 LIMIT 1",
                    &[int(ts_id)],
                )
                .await
                .map(|r| type_script_as_json(&r))
                .unwrap_or(Value::Null)
            } else {
                Value::Null
            }
        },
        async {
            if cell_id > 0 {
                one_bound(
                    s,
                    "SELECT block_timestamp FROM cell_outputs WHERE id = $1 LIMIT 1",
                    &[int(cell_id)],
                )
                .await
                .map(|r| i64_val(&r, "block_timestamp"))
                .unwrap_or(Value::Null)
            } else {
                Value::Null
            }
        },
    );
    serde_json::json!({
        "id": i64_val(c, "id"),
        "standard": c.get("standard").cloned().unwrap_or(Value::Null),
        "name": c.get("name").cloned().unwrap_or(Value::Null),
        "description": c.get("description").cloned().unwrap_or(Value::Null),
        "icon_url": c.get("icon_url").cloned().unwrap_or(Value::Null),
        "creator": creator,
        "items_count": i64_val(c, "items_count"),
        "holders_count": i64_val(c, "holders_count"),
        "h24_ckb_transactions_count": i64_val(c, "h24_ckb_transactions_count"),
        "type_script": ts,
        "timestamp": cell,
        "sn": c.get("sn").cloned().unwrap_or(Value::Null),
        "tags": c.get("tags").cloned().unwrap_or_else(|| Value::Array(vec![])),
    })
}

async fn token_item_as_json(
    s: &AppState,
    r: &Map<String, Value>,
    include_collection: bool,
) -> Value {
    let coll_id: i64 = get_str(r, "collection_id").parse().unwrap_or(-1);
    let owner_id: i64 = get_str(r, "owner_id").parse().unwrap_or(-1);
    let cell_id: i64 = get_str(r, "cell_id").parse().unwrap_or(-1);
    let ts_id: i64 = get_str(r, "type_script_id").parse().unwrap_or(-1);

    let (coll_row, owner_hash, cell_row, cell_data_row, ts_row) = tokio::join!(
        async {
            if coll_id > 0 {
                one_bound(
                    s,
                    "SELECT * FROM token_collections WHERE id = $1 LIMIT 1",
                    &[int(coll_id)],
                )
                .await
            } else {
                None
            }
        },
        async {
            if owner_id > 0 {
                one_bound(
                    s,
                    "SELECT address_hash FROM addresses WHERE id = $1 LIMIT 1",
                    &[int(owner_id)],
                )
                .await
                .and_then(|x| x.get("address_hash").cloned())
                .unwrap_or(Value::Null)
            } else {
                Value::Null
            }
        },
        async {
            if cell_id > 0 {
                one_bound(
                    s,
                    "SELECT status, tx_hash, cell_index FROM cell_outputs WHERE id = $1 LIMIT 1",
                    &[int(cell_id)],
                )
                .await
            } else {
                None
            }
        },
        async {
            if cell_id > 0 {
                one_bound(
                    s,
                    "SELECT data FROM cell_data WHERE cell_output_id = $1 LIMIT 1",
                    &[int(cell_id)],
                )
                .await
            } else {
                None
            }
        },
        async {
            if ts_id > 0 {
                one_bound(
                    s,
                    "SELECT args, code_hash, hash_type, script_hash FROM type_scripts WHERE id = $1 LIMIT 1",
                    &[int(ts_id)],
                )
                .await
                .map(|x| type_script_as_json(&x))
                .unwrap_or(Value::Null)
            } else {
                Value::Null
            }
        },
    );

    let standard = coll_row
        .as_ref()
        .and_then(|c| c.get("standard").cloned())
        .unwrap_or(Value::Null);
    let cell_obj = if let Some(co) = &cell_row {
        let st = co
            .get("status")
            .and_then(|v| enum_name("status", v).or_else(|| Some(v.clone())))
            .unwrap_or(Value::Null);
        let data_val = cell_data_row
            .as_ref()
            .map(|d| {
                let s = get_str(d, "data");
                Value::String(if s.is_empty() { "0x".into() } else { s })
            })
            .unwrap_or_else(|| Value::String("0x".into()));
        serde_json::json!({
            "status": st,
            "tx_hash": co.get("tx_hash").cloned().unwrap_or(Value::Null),
            "cell_index": i64_val(co, "cell_index"),
            "data": data_val,
        })
    } else {
        serde_json::json!({
            "status": Value::Null,
            "tx_hash": Value::Null,
            "cell_index": Value::Null,
            "data": Value::Null,
        })
    };

    let mut obj = serde_json::json!({
        "id": i64_val(r, "id"),
        "token_id": Value::String(get_str(r, "token_id")),
        "owner": owner_hash,
        "standard": standard,
        "cell": cell_obj,
        "type_script": ts_row,
        "name": r.get("name").cloned().unwrap_or(Value::Null),
        "metadata_url": r.get("metadata_url").cloned().unwrap_or(Value::Null),
        "icon_url": r.get("icon_url").cloned().unwrap_or(Value::Null),
        "created_at": r.get("created_at").cloned().unwrap_or(Value::Null),
        "updated_at": r.get("updated_at").cloned().unwrap_or(Value::Null),
    });
    if include_collection {
        let coll_json = match &coll_row {
            Some(c) => token_collection_as_json(s, c).await,
            None => Value::Null,
        };
        if let Value::Object(ref mut m) = obj {
            m.insert("collection".into(), coll_json);
        }
    }
    obj
}

async fn token_item_item(s: &AppState, r: &Map<String, Value>) -> Value {
    token_item_as_json(s, r, true).await
}

async fn token_transfer_item(s: &AppState, r: &Map<String, Value>) -> Value {
    let from_id: i64 = get_str(r, "from_id").parse().unwrap_or(-1);
    let to_id: i64 = get_str(r, "to_id").parse().unwrap_or(-1);
    let item_id: i64 = get_str(r, "item_id").parse().unwrap_or(-1);
    let txid: i64 = get_str(r, "transaction_id").parse().unwrap_or(-1);
    let (from, to, item_row, tx) = tokio::join!(
        async {
            if from_id > 0 {
                one_bound(
                    s,
                    "SELECT address_hash FROM addresses WHERE id = $1 LIMIT 1",
                    &[int(from_id)],
                )
                .await
                .and_then(|x| x.get("address_hash").cloned())
                .unwrap_or(Value::Null)
            } else {
                Value::Null
            }
        },
        async {
            if to_id > 0 {
                one_bound(
                    s,
                    "SELECT address_hash FROM addresses WHERE id = $1 LIMIT 1",
                    &[int(to_id)],
                )
                .await
                .and_then(|x| x.get("address_hash").cloned())
                .unwrap_or(Value::Null)
            } else {
                Value::Null
            }
        },
        async {
            if item_id > 0 {
                one_bound(
                    s,
                    "SELECT * FROM token_items WHERE id = $1 LIMIT 1",
                    &[int(item_id)],
                )
                .await
            } else {
                None
            }
        },
        async {
            if txid > 0 {
                one_bound(
                    s,
                    "SELECT tx_hash, block_number, block_timestamp FROM ckb_transactions WHERE id = $1 LIMIT 1",
                    &[int(txid)],
                )
                .await
            } else {
                None
            }
        },
    );
    let item = match &item_row {
        Some(i) => token_item_as_json(s, i, false).await,
        None => Value::Null,
    };
    serde_json::json!({
        "id": i64_val(r, "id"),
        "from": from,
        "to": to,
        "item": item,
        "action": enum_name("action", r.get("action").unwrap_or(&Value::Null)).unwrap_or_else(|| r.get("action").cloned().unwrap_or(Value::Null)),
        "transaction": tx.map(|x| serde_json::json!({
            "tx_hash": x.get("tx_hash").cloned().unwrap_or(Value::Null),
            "block_number": i64_val(&x, "block_number"),
            "block_timestamp": i64_val(&x, "block_timestamp"),
        })).unwrap_or(Value::Null),
    })
}

fn parse_spore_cluster_name(data_hex: &str) -> Option<String> {
    let raw = hex::decode(data_hex.strip_prefix("0x").unwrap_or(data_hex)).ok()?;
    if raw.len() < 12 {
        return None;
    }
    let name_off = u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]) as usize;
    let desc_off = u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]) as usize;
    if name_off + 4 > desc_off || desc_off > raw.len() {
        return None;
    }
    let mut name = String::from_utf8_lossy(&raw[name_off + 4..desc_off]).replace('\0', "");
    if name.chars().count() > 100 {
        let truncated: String = name.chars().take(97).collect();
        name = format!("{truncated}...");
    }
    Some(name)
}

/// Mirror Rails `CellDataComparator#combine_transfers` across all 5 cell categories
/// (`normal`, UDT, `cota_regular`, normal NFTs, and DAO), preserving exact Ruby Hash
/// insertion order per address and within each address's transfer list.
async fn combine_transfers(
    s: &AppState,
    txid_i: i64,
    in_cells: &[Map<String, Value>],
    out_cells: &[Map<String, Value>],
) -> Vec<(String, Vec<Value>)> {
    let cell_type_of = |c: &Map<String, Value>| -> String {
        enum_name("cell_type", c.get("cell_type").unwrap_or(&Value::Null))
            .and_then(|v| v.as_str().map(String::from))
            .unwrap_or_else(|| "normal".into())
    };

    let mut udt_ths: Vec<String> = Vec::new();
    let mut has_cota = false;
    let mut token_item_ths: Vec<String> = Vec::new();
    let mut data_cell_ids: Vec<String> = Vec::new();
    let mut nrc_factory_ts_ids: Vec<String> = Vec::new();

    for c in in_cells.iter().chain(out_cells.iter()) {
        let ct = cell_type_of(c);
        match ct.as_str() {
            "udt" | "omiga_inscription" | "xudt" | "xudt_compatible" => {
                let th = get_str(c, "type_hash");
                if !th.is_empty() {
                    udt_ths.push(th);
                }
            }
            "cota_regular" => {
                has_cota = true;
            }
            "m_nft_token" | "nrc_721_token" | "spore_cell" | "did_cell" => {
                let th = get_str(c, "type_hash");
                if !th.is_empty() {
                    token_item_ths.push(th);
                }
            }
            "m_nft_issuer" | "m_nft_class" | "spore_cluster" => {
                let cid = get_str(c, "id");
                if !cid.is_empty() {
                    data_cell_ids.push(cid);
                }
            }
            "nrc_721_factory" => {
                let tsid = get_str(c, "type_script_id");
                if !tsid.is_empty() {
                    nrc_factory_ts_ids.push(tsid);
                }
            }
            _ => {}
        }
    }
    udt_ths.sort();
    udt_ths.dedup();
    token_item_ths.sort();
    token_item_ths.dedup();
    data_cell_ids.sort();
    data_cell_ids.dedup();
    nrc_factory_ts_ids.sort();
    nrc_factory_ts_ids.dedup();

    let (udt_meta, cota_transfers, token_item_meta, cell_data_map, nrc_factory_ts_map) = tokio::join!(
        async {
            if udt_ths.is_empty() {
                std::collections::HashMap::new()
            } else {
                all_bound(
                    s,
                    "SELECT type_hash, symbol, decimal FROM udts WHERE type_hash = ANY($1) AND published = true",
                    &[text_list(&udt_ths)],
                )
                .await
                .into_iter()
                .map(|r| (get_str(&r, "type_hash"), r))
                .collect()
            }
        },
        async {
            if !has_cota {
                Vec::new()
            } else {
                all_bound(
                    s,
                    "SELECT tt.from_id, tt.to_id, ti.token_id, tc.name AS coll_name \
                     FROM token_transfers tt \
                     JOIN token_items ti ON ti.id = tt.item_id \
                     JOIN token_collections tc ON tc.id = ti.collection_id \
                     WHERE tt.transaction_id = $1 \
                     ORDER BY tt.id ASC",
                    &[int(txid_i)],
                )
                .await
            }
        },
        async {
            if token_item_ths.is_empty() {
                std::collections::HashMap::new()
            } else {
                all_bound(
                    s,
                    "SELECT DISTINCT ON (ts.script_hash) ts.script_hash, ti.token_id, tc.name AS coll_name \
                     FROM token_items ti \
                     JOIN type_scripts ts ON ts.id = ti.type_script_id \
                     LEFT JOIN token_collections tc ON tc.id = ti.collection_id \
                     WHERE ts.script_hash = ANY($1) \
                     ORDER BY ts.script_hash, ti.id ASC",
                    &[text_list(&token_item_ths)],
                )
                .await
                .into_iter()
                .map(|r| (get_str(&r, "script_hash"), r))
                .collect()
            }
        },
        async {
            if data_cell_ids.is_empty() {
                std::collections::HashMap::new()
            } else {
                all_bound(
                    s,
                    "SELECT cell_output_id, data FROM cell_data WHERE cell_output_id = ANY($1)",
                    &[int_list(&data_cell_ids)],
                )
                .await
                .into_iter()
                .map(|r| (get_str(&r, "cell_output_id"), get_str(&r, "data")))
                .collect()
            }
        },
        async {
            if nrc_factory_ts_ids.is_empty() {
                std::collections::HashMap::new()
            } else {
                all_bound(
                    s,
                    "SELECT id, code_hash, hash_type, args FROM type_scripts WHERE id = ANY($1)",
                    &[int_list(&nrc_factory_ts_ids)],
                )
                .await
                .into_iter()
                .map(|r| (get_str(&r, "id"), r))
                .collect()
            }
        },
    );

    let mut addr_order: Vec<String> = Vec::new();
    let mut per_addr: std::collections::HashMap<String, Vec<Value>> =
        std::collections::HashMap::new();
    let push_transfer = |addr_order: &mut Vec<String>,
                         per_addr: &mut std::collections::HashMap<String, Vec<Value>>,
                         aid: String,
                         val: Value| {
        if !per_addr.contains_key(&aid) {
            addr_order.push(aid.clone());
        }
        per_addr.entry(aid).or_default().push(val);
    };

    // 1. diff_normal_cells
    let mut norm_keys: Vec<String> = Vec::new();
    let mut norm_in: std::collections::HashMap<String, f64> = std::collections::HashMap::new();
    let mut norm_out: std::collections::HashMap<String, f64> = std::collections::HashMap::new();
    for c in in_cells {
        if cell_type_of(c) == "normal" {
            let k = get_str(c, "address_id");
            if !norm_in.contains_key(&k) {
                norm_keys.push(k.clone());
            }
            *norm_in.entry(k).or_default() += decimal_to_f64(c, "capacity");
        }
    }
    for c in out_cells {
        if cell_type_of(c) == "normal" {
            let k = get_str(c, "address_id");
            if !norm_in.contains_key(&k) && !norm_out.contains_key(&k) {
                norm_keys.push(k.clone());
            }
            *norm_out.entry(k).or_default() += decimal_to_f64(c, "capacity");
        }
    }
    for k in norm_keys {
        let diff = norm_out.get(&k).copied().unwrap_or(0.0) - norm_in.get(&k).copied().unwrap_or(0.0);
        push_transfer(
            &mut addr_order,
            &mut per_addr,
            k,
            serde_json::json!({
                "capacity": format_capacity_str(diff),
                "cell_type": "normal",
            }),
        );
    }

    // 2. diff_udt_cells
    let mut udt_keys: Vec<(String, String, String)> = Vec::new();
    let mut udt_in: std::collections::HashMap<(String, String, String), (f64, f64)> =
        std::collections::HashMap::new();
    let mut udt_out: std::collections::HashMap<(String, String, String), (f64, f64)> =
        std::collections::HashMap::new();
    for c in in_cells {
        let ct = cell_type_of(c);
        if matches!(
            ct.as_str(),
            "udt" | "omiga_inscription" | "xudt" | "xudt_compatible"
        ) {
            let k = (get_str(c, "address_id"), get_str(c, "type_hash"), ct);
            if !udt_in.contains_key(&k) {
                udt_keys.push(k.clone());
            }
            let e = udt_in.entry(k).or_default();
            e.0 += decimal_to_f64(c, "capacity");
            e.1 += decimal_to_f64(c, "udt_amount");
        }
    }
    for c in out_cells {
        let ct = cell_type_of(c);
        if matches!(
            ct.as_str(),
            "udt" | "omiga_inscription" | "xudt" | "xudt_compatible"
        ) {
            let k = (get_str(c, "address_id"), get_str(c, "type_hash"), ct);
            if !udt_in.contains_key(&k) && !udt_out.contains_key(&k) {
                udt_keys.push(k.clone());
            }
            let e = udt_out.entry(k).or_default();
            e.0 += decimal_to_f64(c, "capacity");
            e.1 += decimal_to_f64(c, "udt_amount");
        }
    }
    for k in udt_keys {
        let (ci, ai) = udt_in.get(&k).copied().unwrap_or((0.0, 0.0));
        let (co, ao) = udt_out.get(&k).copied().unwrap_or((0.0, 0.0));
        let u = udt_meta.get(&k.1);
        push_transfer(
            &mut addr_order,
            &mut per_addr,
            k.0.clone(),
            serde_json::json!({
                "capacity": format_capacity_str(co - ci),
                "cell_type": k.2,
                "udt_info": {
                    "symbol": u.map(|x| get_str(x, "symbol")).unwrap_or_default(),
                    "decimal": u.map(|x| get_str(x, "decimal")).unwrap_or_default(),
                    "type_hash": k.1,
                    "amount": format!("{:.6}", ao - ai),
                },
            }),
        );
    }

    // 3. diff_cota_nft_cells
    if has_cota {
        let mut cota_keys: Vec<String> = Vec::new();
        let mut cota_in: std::collections::HashMap<String, f64> = std::collections::HashMap::new();
        let mut cota_out: std::collections::HashMap<String, f64> = std::collections::HashMap::new();
        for c in in_cells {
            if cell_type_of(c) == "cota_regular" {
                let k = get_str(c, "address_id");
                if !cota_in.contains_key(&k) {
                    cota_keys.push(k.clone());
                }
                *cota_in.entry(k).or_default() += decimal_to_f64(c, "capacity");
            }
        }
        for c in out_cells {
            if cell_type_of(c) == "cota_regular" {
                let k = get_str(c, "address_id");
                if !cota_in.contains_key(&k) && !cota_out.contains_key(&k) {
                    cota_keys.push(k.clone());
                }
                *cota_out.entry(k).or_default() += decimal_to_f64(c, "capacity");
            }
        }
        for k in cota_keys {
            let diff =
                cota_out.get(&k).copied().unwrap_or(0.0) - cota_in.get(&k).copied().unwrap_or(0.0);
            let mut info: Vec<Value> = Vec::new();
            for tt in &cota_transfers {
                if get_str(tt, "from_id") == k {
                    info.push(hash_value_to_s(serde_json::json!({
                        "name": tt.get("coll_name").cloned().unwrap_or(Value::Null),
                        "count": -1,
                        "token_id": tt.get("token_id").cloned().unwrap_or(Value::Null),
                    })));
                }
                if get_str(tt, "to_id") == k {
                    info.push(hash_value_to_s(serde_json::json!({
                        "name": tt.get("coll_name").cloned().unwrap_or(Value::Null),
                        "count": 1,
                        "token_id": tt.get("token_id").cloned().unwrap_or(Value::Null),
                    })));
                }
            }
            push_transfer(
                &mut addr_order,
                &mut per_addr,
                k,
                serde_json::json!({
                    "capacity": format_capacity_str(diff),
                    "cell_type": "cota_regular",
                    "cota_info": info,
                }),
            );
        }
    }

    // 4. diff_normal_nft_cells
    let is_normal_nft = |ct: &str| {
        matches!(
            ct,
            "m_nft_token"
                | "nrc_721_token"
                | "spore_cell"
                | "did_cell"
                | "m_nft_issuer"
                | "m_nft_class"
                | "nrc_721_factory"
                | "cota_registry"
                | "spore_cluster"
        )
    };
    let mut nft_keys: Vec<(String, String, String)> = Vec::new();
    let mut nft_in: std::collections::HashMap<(String, String, String), (f64, i64)> =
        std::collections::HashMap::new();
    let mut nft_out: std::collections::HashMap<(String, String, String), (f64, i64)> =
        std::collections::HashMap::new();
    let mut nft_first_cell: std::collections::HashMap<String, (&Map<String, Value>, String)> =
        std::collections::HashMap::new();
    for c in in_cells {
        let ct = cell_type_of(c);
        if is_normal_nft(&ct) {
            let th = get_str(c, "type_hash");
            nft_first_cell
                .entry(th.clone())
                .or_insert_with(|| (c, ct.clone()));
            let k = (get_str(c, "address_id"), ct, th);
            if !nft_in.contains_key(&k) {
                nft_keys.push(k.clone());
            }
            let e = nft_in.entry(k).or_default();
            e.0 += decimal_to_f64(c, "capacity");
            e.1 -= 1;
        }
    }
    for c in out_cells {
        let ct = cell_type_of(c);
        if is_normal_nft(&ct) {
            let th = get_str(c, "type_hash");
            nft_first_cell
                .entry(th.clone())
                .or_insert_with(|| (c, ct.clone()));
            let k = (get_str(c, "address_id"), ct, th);
            if !nft_in.contains_key(&k) && !nft_out.contains_key(&k) {
                nft_keys.push(k.clone());
            }
            let e = nft_out.entry(k).or_default();
            e.0 += decimal_to_f64(c, "capacity");
            e.1 += 1;
        }
    }
    if !nft_keys.is_empty() {
        let mut nft_info_cache: std::collections::HashMap<String, Option<Map<String, Value>>> =
            std::collections::HashMap::new();
        for (th, (cell, ct)) in &nft_first_cell {
            let info_opt = match ct.as_str() {
                "m_nft_token" | "nrc_721_token" | "spore_cell" | "did_cell" => {
                    let item = token_item_meta.get(th);
                    let mut m = Map::new();
                    m.insert(
                        "token_id".into(),
                        item.and_then(|x| x.get("token_id").cloned())
                            .unwrap_or(Value::Null),
                    );
                    m.insert(
                        "name".into(),
                        item.and_then(|x| x.get("coll_name").cloned())
                            .unwrap_or(Value::Null),
                    );
                    Some(m)
                }
                "m_nft_issuer" => {
                    let data = cell_data_map
                        .get(&get_str(cell, "id"))
                        .map(|s| s.as_str())
                        .unwrap_or("");
                    let mut m = Map::new();
                    m.insert(
                        "name".into(),
                        Value::String(crate::v1::parse_m_nft_issuer_name(data)),
                    );
                    Some(m)
                }
                "m_nft_class" => {
                    let data = cell_data_map
                        .get(&get_str(cell, "id"))
                        .map(|s| s.as_str())
                        .unwrap_or("");
                    let (name, _) = crate::v1::parse_m_nft_class_data(data);
                    let mut m = Map::new();
                    m.insert("name".into(), Value::String(name));
                    Some(m)
                }
                "nrc_721_factory" => {
                    let tsid = get_str(cell, "type_script_id");
                    let name_v = if let Some(ts) = nrc_factory_ts_map.get(&tsid) {
                        let ch = get_str(ts, "code_hash");
                        if !ch.is_empty() {
                            one_bound(
                                s,
                                "SELECT name FROM nrc_factory_cells WHERE code_hash = ANY($1) AND hash_type = $2 AND args = $3 AND verified = true LIMIT 1",
                                &[
                                    bytes_list(hash_bytea_variants(&ch)),
                                    txt(&get_str(ts, "hash_type")),
                                    txt(&get_str(ts, "args")),
                                ],
                            )
                            .await
                            .and_then(|r| r.get("name").cloned())
                            .unwrap_or(Value::Null)
                        } else {
                            Value::Null
                        }
                    } else {
                        Value::Null
                    };
                    let mut m = Map::new();
                    m.insert("name".into(), name_v);
                    Some(m)
                }
                "spore_cluster" => {
                    let data = cell_data_map
                        .get(&get_str(cell, "id"))
                        .map(|s| s.as_str())
                        .unwrap_or("");
                    let mut m = Map::new();
                    m.insert(
                        "name".into(),
                        parse_spore_cluster_name(data)
                            .map(Value::String)
                            .unwrap_or(Value::Null),
                    );
                    Some(m)
                }
                _ => None,
            };
            nft_info_cache.insert(th.clone(), info_opt);
        }

        for k in nft_keys {
            let (ci, cnt_i) = nft_in.get(&k).copied().unwrap_or((0.0, 0));
            let (co, cnt_o) = nft_out.get(&k).copied().unwrap_or((0.0, 0));
            let mut obj = Map::new();
            obj.insert(
                "capacity".into(),
                Value::String(format_capacity_str(co - ci)),
            );
            obj.insert("cell_type".into(), Value::String(k.1.clone()));
            obj.insert("count".into(), Value::Number((cnt_o + cnt_i).into()));
            if let Some(Some(extra)) = nft_info_cache.get(&k.2) {
                for (ek, ev) in extra {
                    obj.insert(ek.clone(), ev.clone());
                }
            }
            push_transfer(
                &mut addr_order,
                &mut per_addr,
                k.0.clone(),
                hash_value_to_s(Value::Object(obj)),
            );
        }
    }

    // 5. diff_dao_capacities
    let mut dao_keys: Vec<(String, String)> = Vec::new();
    let mut dao_in: std::collections::HashMap<(String, String), f64> =
        std::collections::HashMap::new();
    let mut dao_out: std::collections::HashMap<(String, String), f64> =
        std::collections::HashMap::new();
    for c in in_cells {
        let ct = cell_type_of(c);
        if matches!(ct.as_str(), "nervos_dao_deposit" | "nervos_dao_withdrawing") {
            let k = (get_str(c, "address_id"), ct);
            if !dao_in.contains_key(&k) {
                dao_keys.push(k.clone());
            }
            *dao_in.entry(k).or_default() += decimal_to_f64(c, "capacity");
        }
    }
    for c in out_cells {
        let ct = cell_type_of(c);
        if matches!(ct.as_str(), "nervos_dao_deposit" | "nervos_dao_withdrawing") {
            let k = (get_str(c, "address_id"), ct);
            if !dao_in.contains_key(&k) && !dao_out.contains_key(&k) {
                dao_keys.push(k.clone());
            }
            *dao_out.entry(k).or_default() += decimal_to_f64(c, "capacity");
        }
    }
    for k in dao_keys {
        let diff =
            dao_out.get(&k).copied().unwrap_or(0.0) - dao_in.get(&k).copied().unwrap_or(0.0);
        push_transfer(
            &mut addr_order,
            &mut per_addr,
            k.0.clone(),
            serde_json::json!({
                "capacity": format_capacity_str(diff),
                "cell_type": k.1,
            }),
        );
    }

    addr_order
        .into_iter()
        .filter_map(|aid| per_addr.remove(&aid).map(|tlist| (aid, tlist)))
        .collect()
}

async fn tx_details(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    let Some(tx) = find_tx_row(&s, &id).await else {
        return notfound();
    };
    let txid_i: i64 = get_str(&tx, "id").parse().unwrap_or(-1);
    let p1 = [int(txid_i)];
    let p2 = [int(txid_i)];
    let (in_cells, out_cells) = tokio::join!(
        all_bound(
            &s,
            "SELECT co.id, co.capacity, co.cell_type, co.type_hash, co.udt_amount, co.address_id, co.type_script_id FROM cell_inputs ci JOIN cell_outputs co ON co.id = ci.previous_cell_output_id WHERE ci.ckb_transaction_id = $1 ORDER BY ci.\"index\" ASC",
            &p1,
        ),
        all_bound(
            &s,
            "SELECT co.id, co.capacity, co.cell_type, co.type_hash, co.udt_amount, co.address_id, co.type_script_id FROM cell_outputs co WHERE co.ckb_transaction_id = $1 ORDER BY co.cell_index ASC",
            &p2,
        ),
    );
    let combined = combine_transfers(&s, txid_i, &in_cells, &out_cells).await;
    let addr_ids: Vec<String> = combined
        .iter()
        .map(|(aid, _)| aid.clone())
        .filter(|x| !x.is_empty())
        .collect();
    let addr_map: std::collections::HashMap<String, String> = if addr_ids.is_empty() {
        std::collections::HashMap::new()
    } else {
        all_bound(
            &s,
            "SELECT id, address_hash FROM addresses WHERE id = ANY($1)",
            &[int_list(&addr_ids)],
        )
        .await
        .into_iter()
        .map(|r| (get_str(&r, "id"), get_str(&r, "address_hash")))
        .collect()
    };
    let data: Vec<Value> = combined
        .into_iter()
        .map(|(aid, tlist)| {
            serde_json::json!({
                "address": addr_map.get(&aid).cloned().unwrap_or_default(),
                "transfers": tlist,
            })
        })
        .collect();

    with_cache_control(
        json(v2_data(Value::Array(data))),
        "max-age=10, public, must-revalidate",
    )
}
async fn tx_raw(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    const CC: &str = "max-age=86400, public";
    let Some(tx) = find_tx_row(&s, &id).await else {
        return notfound();
    };
    let tx_hash = get_str(&tx, "tx_hash");
    let cache_key = format!("rust:v2:tx_raw:{tx_hash}");
    if let Some(cached) = s.cache_get(&cache_key).await {
        if let Ok(v) = serde_json::from_str::<Value>(&cached) {
            return with_cache_control(json(v), CC);
        }
    }

    let txid_i: i64 = get_str(&tx, "id").parse().unwrap_or(-1);
    let p_in = [int(txid_i)];
    let p_out = [int(txid_i)];
    let ((wits, cell_deps, header_deps), in_rows, out_rows) = tokio::join!(
        crate::v1::tx_detail_parts(&s, &tx),
        all_bound(
            &s,
            "SELECT ci.previous_cell_output_id, ci.previous_tx_hash, ci.previous_index, ci.since, co.tx_hash, co.cell_index AS prev_co_cell_index \
             FROM cell_inputs ci \
             LEFT JOIN cell_outputs co ON co.id = ci.previous_cell_output_id \
             WHERE ci.ckb_transaction_id = $1 \
             ORDER BY ci.\"index\" ASC, ci.id ASC",
            &p_in,
        ),
        all_bound(
            &s,
            "SELECT id, capacity, lock_script_id, type_script_id FROM cell_outputs WHERE ckb_transaction_id = $1 ORDER BY cell_index ASC",
            &p_out,
        ),
    );

    let mut ls_ids: Vec<String> = out_rows
        .iter()
        .map(|r| get_str(r, "lock_script_id"))
        .filter(|x| !x.is_empty())
        .collect();
    ls_ids.sort();
    ls_ids.dedup();
    let mut ts_ids: Vec<String> = out_rows
        .iter()
        .map(|r| get_str(r, "type_script_id"))
        .filter(|x| !x.is_empty())
        .collect();
    ts_ids.sort();
    ts_ids.dedup();
    let out_ids: Vec<String> = out_rows
        .iter()
        .map(|r| get_str(r, "id"))
        .filter(|x| !x.is_empty())
        .collect();

    let (ls_map, ts_map, cd_map) = tokio::join!(
        async {
            if ls_ids.is_empty() {
                std::collections::HashMap::new()
            } else {
                all_bound(
                    &s,
                    "SELECT id, code_hash, hash_type, args FROM lock_scripts WHERE id = ANY($1)",
                    &[int_list(&ls_ids)],
                )
                .await
                .into_iter()
                .map(|r| (get_str(&r, "id"), r))
                .collect()
            }
        },
        async {
            if ts_ids.is_empty() {
                std::collections::HashMap::new()
            } else {
                all_bound(
                    &s,
                    "SELECT id, code_hash, hash_type, args FROM type_scripts WHERE id = ANY($1)",
                    &[int_list(&ts_ids)],
                )
                .await
                .into_iter()
                .map(|r| (get_str(&r, "id"), r))
                .collect()
            }
        },
        async {
            if out_ids.is_empty() {
                std::collections::HashMap::new()
            } else {
                all_bound(
                    &s,
                    "SELECT cell_output_id, data FROM cell_data WHERE cell_output_id = ANY($1)",
                    &[int_list(&out_ids)],
                )
                .await
                .into_iter()
                .map(|r| (get_str(&r, "cell_output_id"), get_str(&r, "data")))
                .collect()
            }
        },
    );

    let parse_u128 = |s: &str| -> u128 {
        s.split('.').next().unwrap_or("0").parse::<u128>().unwrap_or(0)
    };
    let script_to_node = |m: &Map<String, Value>| -> Value {
        serde_json::json!({
            "args": m.get("args").cloned().unwrap_or(Value::Null),
            "code_hash": m.get("code_hash").cloned().unwrap_or(Value::Null),
            "hash_type": m.get("hash_type").cloned().unwrap_or(Value::Null),
        })
    };

    let inputs: Vec<Value> = in_rows
        .iter()
        .map(|r| {
            let since_hex = format!("0x{:x}", parse_u128(&get_str(r, "since")));
            let has_prev = r
                .get("previous_cell_output_id")
                .map(|v| !v.is_null())
                .unwrap_or(false);
            if has_prev {
                let idx_hex = if let Some(v) = r.get("previous_index").filter(|v| !v.is_null()) {
                    let n: u64 = v
                        .as_i64()
                        .map(|x| x as u64)
                        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
                        .unwrap_or(0);
                    format!("0x{n:x}")
                } else {
                    format!("0x{:x}", get_i64(r, "prev_co_cell_index") as u64)
                };
                let prev_txh = {
                    let h = get_str(r, "previous_tx_hash");
                    if h.is_empty() {
                        get_str(r, "tx_hash")
                    } else {
                        h
                    }
                };
                serde_json::json!({
                    "previous_output": {
                        "index": idx_hex,
                        "tx_hash": prev_txh,
                    },
                    "since": since_hex,
                })
            } else {
                serde_json::json!({
                    "previous_output": {
                        "index": "0xffffffff",
                        "tx_hash": "0x0000000000000000000000000000000000000000000000000000000000000000",
                    },
                    "since": since_hex,
                })
            }
        })
        .collect();

    let mut outputs: Vec<Value> = Vec::with_capacity(out_rows.len());
    let mut outputs_data: Vec<Value> = Vec::with_capacity(out_rows.len());
    for r in &out_rows {
        let cap_hex = format!("0x{:x}", parse_u128(&get_str(r, "capacity")));
        let lock = ls_map
            .get(&get_str(r, "lock_script_id"))
            .map(script_to_node)
            .unwrap_or(Value::Null);
        let typ = ts_map
            .get(&get_str(r, "type_script_id"))
            .map(script_to_node)
            .unwrap_or(Value::Null);
        outputs.push(serde_json::json!({
            "capacity": cap_hex,
            "lock": lock,
            "type": typ,
        }));
        let oid = get_str(r, "id");
        let data = cd_map
            .get(&oid)
            .filter(|d| !d.is_empty())
            .cloned()
            .unwrap_or_else(|| "0x".into());
        outputs_data.push(Value::String(data));
    }

    let version_hex = format!("0x{:x}", get_i64(&tx, "version") as u64);
    let payload = serde_json::json!({
        "hash": tx_hash,
        "header_deps": header_deps,
        "cell_deps": cell_deps,
        "inputs": inputs,
        "outputs": outputs,
        "outputs_data": outputs_data,
        "version": version_hex,
        "witnesses": wits,
    });
    s.cache_put(&cache_key, &payload.to_string(), 600).await;
    with_cache_control(json(payload), CC)
}
/// Parse OP_RETURN scriptPubKey hex stored in `bitcoin_vouts.data` (Rails stores ASCII hex bytes
/// in PG bytea, so `row_to_map` yields `"0x36613230..."` whose UTF-8 is `"6a20<64-hex>"`).
fn extract_op_return_commitment(raw_val: &Value) -> Option<String> {
    let raw = raw_val.as_str()?;
    let hex_body = raw.strip_prefix("0x").unwrap_or(raw);
    let script_hex = if let Ok(bytes) = hex::decode(hex_body) {
        if bytes.iter().all(|b| b.is_ascii_hexdigit()) {
            String::from_utf8(bytes).unwrap_or_else(|_| hex_body.to_string())
        } else {
            hex_body.to_string()
        }
    } else {
        hex_body.to_string()
    };
    let lower = script_hex.to_ascii_lowercase();
    let rest = lower.strip_prefix("6a")?;
    if rest.len() < 2 {
        return None;
    }
    let push_byte = u8::from_str_radix(&rest[0..2], 16).ok()?;
    let payload_hex = if push_byte <= 0x4b {
        let byte_len = (push_byte as usize) * 2;
        rest.get(2..2 + byte_len)?
    } else if push_byte == 0x4c && rest.len() >= 4 {
        let byte_len = (u8::from_str_radix(&rest[2..4], 16).ok()? as usize) * 2;
        rest.get(4..4 + byte_len)?
    } else {
        &rest[2..]
    };
    Some(payload_hex.to_string())
}

fn molecule_pack_script(code_hash_hex: &str, hash_type_str: &str, args_hex: &str) -> Option<Vec<u8>> {
    let ch = hex::decode(code_hash_hex.strip_prefix("0x").unwrap_or(code_hash_hex)).ok()?;
    if ch.len() != 32 {
        return None;
    }
    let ht: u8 = match hash_type_str {
        "data" => 0,
        "type" => 1,
        "data1" => 2,
        "data2" => 4,
        _ => 0,
    };
    let args = hex::decode(args_hex.strip_prefix("0x").unwrap_or(args_hex)).unwrap_or_default();
    let args_len = args.len() as u32;
    let total_size: u32 = 16 + 32 + 1 + 4 + args_len;
    let mut buf = Vec::with_capacity(total_size as usize);
    buf.extend_from_slice(&total_size.to_le_bytes());
    buf.extend_from_slice(&16u32.to_le_bytes());
    buf.extend_from_slice(&(16u32 + 32).to_le_bytes());
    buf.extend_from_slice(&(16u32 + 32 + 1).to_le_bytes());
    buf.extend_from_slice(&ch);
    buf.push(ht);
    buf.extend_from_slice(&args_len.to_le_bytes());
    buf.extend_from_slice(&args);
    Some(buf)
}

fn molecule_pack_output(
    capacity: u64,
    lock_packed: &[u8],
    type_packed: Option<&[u8]>,
) -> Vec<u8> {
    let type_bytes = type_packed.unwrap_or(&[]);
    let off0: u32 = 16;
    let off1: u32 = off0 + 8;
    let off2: u32 = off1 + lock_packed.len() as u32;
    let total: u32 = off2 + type_bytes.len() as u32;
    let mut buf = Vec::with_capacity(total as usize);
    buf.extend_from_slice(&total.to_le_bytes());
    buf.extend_from_slice(&off0.to_le_bytes());
    buf.extend_from_slice(&off1.to_le_bytes());
    buf.extend_from_slice(&off2.to_le_bytes());
    buf.extend_from_slice(&capacity.to_le_bytes());
    buf.extend_from_slice(lock_packed);
    buf.extend_from_slice(type_bytes);
    buf
}

fn decimal_to_f64(m: &Map<String, Value>, k: &str) -> f64 {
    get_str(m, k).parse::<f64>().unwrap_or(0.0)
}

fn format_capacity_str(v: f64) -> String {
    if v == 0.0 {
        "0".to_string()
    } else if v.fract() == 0.0 && v.abs() < 1e18 {
        format!("{:.0}", v)
    } else {
        format!("{v}")
    }
}

async fn tx_rgb_digest(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    use sha2::{Digest as _, Sha256};

    let Some(tx) = find_tx_row(&s, &id).await else {
        return notfound();
    };
    let txid_i: i64 = get_str(&tx, "id").parse().unwrap_or(-1);
    let p1 = [int(txid_i)];
    let p2 = [int(txid_i)];
    let p3 = [int(txid_i)];
    let p4 = [int(txid_i)];
    let (vouts, ann, in_cells, out_cells) = tokio::join!(
        all_bound(
            &s,
            "SELECT bv.*, ba.address_hash FROM bitcoin_vouts bv LEFT JOIN bitcoin_addresses ba ON ba.id = bv.bitcoin_address_id WHERE bv.ckb_transaction_id = $1",
            &p1,
        ),
        one_bound(
            &s,
            "SELECT leap_direction, transfer_step FROM bitcoin_annotations WHERE ckb_transaction_id = $1 LIMIT 1",
            &p2,
        ),
        all_bound(
            &s,
            "SELECT co.id, co.tx_hash, co.cell_index, co.capacity, co.cell_type, co.type_hash, co.udt_amount, co.address_id, co.lock_script_id, co.type_script_id FROM cell_inputs ci JOIN cell_outputs co ON co.id = ci.previous_cell_output_id WHERE ci.ckb_transaction_id = $1 ORDER BY ci.\"index\" ASC",
            &p3,
        ),
        all_bound(
            &s,
            "SELECT co.id, co.tx_hash, co.cell_index, co.capacity, co.cell_type, co.type_hash, co.udt_amount, co.address_id, co.lock_script_id, co.type_script_id FROM cell_outputs co WHERE co.ckb_transaction_id = $1 ORDER BY co.cell_index ASC",
            &p4,
        ),
    );

    let opr = vouts
        .iter()
        .find(|v| v.get("op_return") == Some(&Value::Bool(true)));
    let mut txid_v = Value::Null;
    let mut conf_v = Value::Null;
    let mut commit_v = Value::Null;
    let mut commit_verified_v = Value::Null;

    if let Some(op) = opr {
        let extracted_commit = op.get("data").and_then(extract_op_return_commitment);
        let btid: i64 = get_str(op, "bitcoin_transaction_id").parse().unwrap_or(-1);
        if let Some(bt) = one_bound(
            &s,
            "SELECT txid, block_height FROM bitcoin_transactions WHERE id = $1 LIMIT 1",
            &[int(btid)],
        )
        .await
        {
            let btc_txid = get_str(&bt, "txid");
            txid_v = Value::String(btc_txid.clone());
            commit_v = extracted_commit
                .clone()
                .map(Value::String)
                .unwrap_or(Value::Null);
            let ckey = format!("btc_confirmations:{btc_txid}");
            let conf_i64: i64 = if let Some(cached) = s.cache.get(&ckey).await {
                cached.parse().unwrap_or(0)
            } else {
                let params = serde_json::json!([&btc_txid, 2]);
                let mut rpc_val: Option<Value> = None;
                if s.cfg.net_mode != "mainnet" {
                    if let Some(signet) = &s.btc_signet {
                        if let Ok(v) = signet.call("getrawtransaction", params.clone()).await {
                            if !v.is_null() {
                                rpc_val = Some(v);
                            }
                        }
                    }
                }
                if rpc_val.is_none() {
                    if let Ok(v) = s.btc.call("getrawtransaction", params).await {
                        if !v.is_null() {
                            rpc_val = Some(v);
                        }
                    }
                }
                let c = rpc_val
                    .as_ref()
                    .and_then(|v| v.get("confirmations"))
                    .and_then(|x| x.as_i64())
                    .unwrap_or(0);
                s.cache.set(&ckey, &c.to_string(), 30).await;
                c
            };
            conf_v = Value::Number(conf_i64.into());

            if let Some(ref expected_commit) = extracted_commit {
                let rgb_ins: Vec<&Map<String, Value>> = in_cells
                    .iter()
                    .filter(|c| !get_str(c, "type_script_id").is_empty())
                    .collect();
                let rgb_outs: Vec<&Map<String, Value>> = out_cells
                    .iter()
                    .filter(|c| !get_str(c, "type_script_id").is_empty())
                    .collect();
                if rgb_ins.len() <= 255 && rgb_outs.len() <= 255 {
                    let ls_ids: Vec<String> = rgb_outs
                        .iter()
                        .map(|c| get_str(c, "lock_script_id"))
                        .filter(|x| !x.is_empty())
                        .collect();
                    let ts_ids: Vec<String> = rgb_outs
                        .iter()
                        .map(|c| get_str(c, "type_script_id"))
                        .filter(|x| !x.is_empty())
                        .collect();
                    let out_ids: Vec<String> = rgb_outs.iter().map(|c| get_str(c, "id")).collect();
                    let (ls_map, ts_map, cd_map) = tokio::join!(
                        async {
                            if ls_ids.is_empty() {
                                std::collections::HashMap::new()
                            } else {
                                all_bound(
                                    &s,
                                    "SELECT id, code_hash, hash_type, args FROM lock_scripts WHERE id = ANY($1)",
                                    &[int_list(&ls_ids)],
                                )
                                .await
                                .into_iter()
                                .map(|r| (get_str(&r, "id"), r))
                                .collect()
                            }
                        },
                        async {
                            if ts_ids.is_empty() {
                                std::collections::HashMap::new()
                            } else {
                                all_bound(
                                    &s,
                                    "SELECT id, code_hash, hash_type, args FROM type_scripts WHERE id = ANY($1)",
                                    &[int_list(&ts_ids)],
                                )
                                .await
                                .into_iter()
                                .map(|r| (get_str(&r, "id"), r))
                                .collect()
                            }
                        },
                        async {
                            if out_ids.is_empty() {
                                std::collections::HashMap::new()
                            } else {
                                all_bound(
                                    &s,
                                    "SELECT cell_output_id, data FROM cell_data WHERE cell_output_id = ANY($1)",
                                    &[int_list(&out_ids)],
                                )
                                .await
                                .into_iter()
                                .map(|r| (get_str(&r, "cell_output_id"), get_str(&r, "data")))
                                .collect()
                            }
                        },
                    );
                    let mut hasher = Sha256::new();
                    hasher.update(b"RGB++");
                    hasher.update([0u8, 0u8]);
                    hasher.update([rgb_ins.len() as u8, rgb_outs.len() as u8]);
                    let mut ok = true;
                    for inp in &rgb_ins {
                        let txh = get_str(inp, "tx_hash");
                        if let Ok(b) = hex::decode(txh.strip_prefix("0x").unwrap_or(&txh)) {
                            if b.len() == 32 {
                                hasher.update(&b);
                                let idx: u32 = get_str(inp, "cell_index").parse().unwrap_or(0);
                                hasher.update(idx.to_le_bytes());
                            } else {
                                ok = false;
                            }
                        } else {
                            ok = false;
                        }
                    }
                    for outp in &rgb_outs {
                        let lsid = get_str(outp, "lock_script_id");
                        let tsid = get_str(outp, "type_script_id");
                        let Some(ls) = ls_map.get(&lsid) else {
                            ok = false;
                            break;
                        };
                        let raw_args = get_str(ls, "args");
                        let zeroed_args = if raw_args.len() >= 10 {
                            format!("{}{}", &raw_args[..10], "0".repeat(64))
                        } else {
                            raw_args
                        };
                        let Some(lp) = molecule_pack_script(
                            &get_str(ls, "code_hash"),
                            &get_str(ls, "hash_type"),
                            &zeroed_args,
                        ) else {
                            ok = false;
                            break;
                        };
                        let tp = ts_map.get(&tsid).and_then(|ts| {
                            molecule_pack_script(
                                &get_str(ts, "code_hash"),
                                &get_str(ts, "hash_type"),
                                &get_str(ts, "args"),
                            )
                        });
                        let cap_u64: u64 = get_str(outp, "capacity")
                            .split('.')
                            .next()
                            .unwrap_or("0")
                            .parse()
                            .unwrap_or(0);
                        let packed_out = molecule_pack_output(cap_u64, &lp, tp.as_deref());
                        hasher.update(&packed_out);
                        let oid = get_str(outp, "id");
                        let data_hex = cd_map.get(&oid).map(|x| x.as_str()).unwrap_or("0x");
                        let data_bytes = hex::decode(data_hex.strip_prefix("0x").unwrap_or(data_hex))
                            .unwrap_or_default();
                        hasher.update((data_bytes.len() as u32).to_le_bytes());
                        hasher.update(&data_bytes);
                    }
                    if ok {
                        let first = hasher.finalize();
                        let second = Sha256::digest(first);
                        let calc_hex = hex::encode(second);
                        commit_verified_v = Value::Bool(calc_hex == *expected_commit);
                    }
                }
            }
        }
    }

    let mut addr_ids: Vec<String> = in_cells
        .iter()
        .chain(out_cells.iter())
        .map(|c| get_str(c, "address_id"))
        .filter(|x| !x.is_empty())
        .collect();
    addr_ids.sort();
    addr_ids.dedup();
    let (btc_by_ckb_addr, combined) = tokio::join!(
        async {
            if addr_ids.is_empty() {
                std::collections::HashMap::new()
            } else {
                all_bound(
                    &s,
                    "SELECT DISTINCT ON (bv.address_id) bv.address_id, ba.address_hash FROM bitcoin_vouts bv JOIN bitcoin_addresses ba ON ba.id = bv.bitcoin_address_id WHERE bv.address_id = ANY($1) ORDER BY bv.address_id, bv.id ASC",
                    &[int_list(&addr_ids)],
                )
                .await
                .into_iter()
                .map(|r| (get_str(&r, "address_id"), get_str(&r, "address_hash")))
                .collect()
            }
        },
        combine_transfers(&s, txid_i, &in_cells, &out_cells),
    );
    let mut transfers: Vec<Value> = Vec::new();
    for (aid, tlist) in combined {
        if let Some(btc_addr) = btc_by_ckb_addr.get(&aid) {
            transfers.push(serde_json::json!({
                "address": btc_addr,
                "transfers": tlist,
            }));
        }
    }

    let leap_dir = ann
        .as_ref()
        .and_then(|a| a.get("leap_direction"))
        .and_then(|v| enum_name("leap_direction", v).or_else(|| Some(v.clone())))
        .unwrap_or(Value::Null);
    let step = ann
        .as_ref()
        .and_then(|a| a.get("transfer_step"))
        .and_then(|v| enum_name("transfer_step", v).or_else(|| Some(v.clone())))
        .unwrap_or(Value::Null);

    let resp = json(serde_json::json!({"data": {
        "txid": txid_v,
        "confirmations": conf_v,
        "commitment": commit_v,
        "leap_direction": leap_dir,
        "transfer_step": step,
        "transfers": transfers,
        "commitment_verified": commit_verified_v,
    }}));
    with_cache_control(resp, "max-age=10, public, must-revalidate")
}
async fn display_io(s: AppState, id: String, q: Q, inputs: bool) -> Response {
    let (page, per) = match pagination(&q) {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    let Some(tx) = find_tx_row(&s, &id).await else {
        return notfound();
    };
    let (slice, total) = crate::v1::display_cells_pub_paged(&s, &tx, inputs, page, per).await;
    let page_size_val = match q.get("page_size") {
        Some(raw) if !raw.is_empty() => Value::String(raw.clone()),
        _ => Value::Number(10.into()),
    };
    let resp = json(serde_json::json!({"data": slice, "meta": {"total": total, "page_size": page_size_val}}));
    with_cache_control(resp, "max-age=15, public, must-revalidate")
}
/// `GET /api/v2/transactions/{id}/details` — mirrors `Api::V2::TransactionsController#details`
/// (distinct from `/api/v2/ckb_transactions/{id}/details`): aggregates net CKB capacity across
/// normal (`cell_type == "normal"`) display inputs/outputs per address.
async fn v2_transactions_details(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    let Some(tx) = find_tx_row(&s, &id).await else {
        return notfound();
    };
    let (ins, outs) = tokio::join!(
        crate::v1::display_cells_pub(&s, &tx, true),
        crate::v1::display_cells_pub(&s, &tx, false),
    );
    let mut order: Vec<String> = Vec::new();
    let mut caps: std::collections::HashMap<String, i128> = std::collections::HashMap::new();
    let mut apply = |val: &Value, sign: i128| {
        let Some(arr) = val.as_array() else { return };
        for cell in arr {
            if cell.get("cell_type").and_then(|v| v.as_str()) != Some("normal") {
                continue;
            }
            let addr = cell
                .get("address_hash")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let cap: i128 = match cell.get("capacity") {
                Some(Value::String(st)) => st.split('.').next().unwrap_or("0").parse().unwrap_or(0),
                Some(Value::Number(n)) => n.as_i64().unwrap_or(0) as i128,
                _ => 0,
            };
            if !caps.contains_key(&addr) {
                order.push(addr.clone());
            }
            *caps.entry(addr).or_insert(0) += sign * cap;
        }
    };
    apply(&ins, -1);
    apply(&outs, 1);
    let data: Vec<Value> = order
        .into_iter()
        .map(|addr| {
            let cap = caps.get(&addr).copied().unwrap_or(0);
            serde_json::json!({
                "address": addr,
                "transfers": [{
                    "asset": "CKB",
                    "capacity": cap.to_string(),
                    "token_name": "CKB",
                    "entity_type": "CKB",
                    "transfer_type": "simple_transfer",
                }]
            })
        })
        .collect();
    json(serde_json::json!({ "data": data }))
}

async fn pending_index(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    let (page, per) = match pagination(&q) {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    let sort_raw = q.get("sort").map(|x| x.as_str()).unwrap_or("id.desc");
    let (sort_col, sort_dir) = {
        let mut it = sort_raw.splitn(2, '.');
        let c = match it.next().unwrap_or("id") {
            "time" => "created_at",
            "fee" => "transaction_fee",
            "capacity" => "capacity_involved",
            _ => "id",
        };
        let d = match it.next() {
            Some(o) if o.eq_ignore_ascii_case("desc") => "DESC",
            _ => "ASC",
        };
        (c, d)
    };
    let offset = (page - 1).max(0) * per;
    const FILTER: &str = "EXISTS (SELECT 1 FROM cell_inputs ci WHERE ci.ckb_transaction_id = t.id AND (ci.previous_cell_output_id IS NOT NULL OR ci.from_cell_base = true))";
    let rows = all(
        &s,
        &format!("SELECT t.* FROM ckb_transactions_pending t WHERE {FILTER} ORDER BY t.{sort_col} {sort_dir} NULLS LAST, t.id DESC LIMIT {per} OFFSET {offset}"),
    )
    .await;
    let total = count_sql(
        &s,
        &format!("SELECT count(*) FROM ckb_transactions_pending t WHERE {FILTER}"),
    )
    .await;
    let data: Vec<Value> = rows
        .iter()
        .map(|r| {
            let created_raw = get_str(r, "created_at");
            let create_ts: i64 =
                chrono::NaiveDateTime::parse_from_str(&created_raw, "%Y-%m-%d %H:%M:%S%.f")
                    .ok()
                    .map(|dt| {
                        let u = dt.and_utc();
                        let total_ns = (u.timestamp() as i128) * 1_000_000_000
                            + (u.timestamp_subsec_nanos() as i128);
                        (((total_ns as f64) / 1_000_000_000.0) * 1000.0) as i64
                    })
                    .unwrap_or(0);
            let cap_val = get_str(r, "capacity_involved")
                .parse::<i64>()
                .map(|n| Value::Number(n.into()))
                .unwrap_or_else(|_| r.get("capacity_involved").cloned().unwrap_or(Value::Null));
            let fee_val = get_str(r, "transaction_fee")
                .parse::<i64>()
                .map(|n| Value::Number(n.into()))
                .unwrap_or_else(|_| r.get("transaction_fee").cloned().unwrap_or(Value::Null));
            serde_json::json!({
                "transaction_hash": r.get("tx_hash").cloned().unwrap_or(Value::Null),
                "capacity_involved": cap_val,
                "transaction_fee": fee_val,
                "created_at": r.get("created_at").cloned().unwrap_or(Value::Null),
                "create_timestamp": create_ts,
            })
        })
        .collect();
    with_cache_control(
        json(v2_list(data, total, per)),
        "max-age=10, public, must-revalidate, stale-while-revalidate=5",
    )
}
async fn pending_count(State(s): State<AppState>) -> Response {
    json(
        serde_json::json!({"data": count_sql(&s, "SELECT count(*) FROM ckb_transactions_pending").await}),
    )
}
async fn monitors_daily(State(s): State<AppState>, Query(_q): Query<Q>) -> Response {
    let latest = one_sql(
        &s,
        "SELECT created_at_unixtimestamp FROM daily_statistics ORDER BY created_at_unixtimestamp DESC NULLS LAST LIMIT 1",
    )
    .await;
    let ok = latest
        .and_then(|r| get_str(&r, "created_at_unixtimestamp").parse::<i64>().ok())
        .map(|ts| {
            let yesterday_start = (chrono::Utc::now().date_naive() - chrono::Duration::days(1))
                .and_hms_opt(0, 0, 0)
                .map(|dt| dt.and_utc().timestamp())
                .unwrap_or(0);
            ts >= yesterday_start
        })
        .unwrap_or(false);
    json(serde_json::json!({ "status": if ok { "ok" } else { "error" } }))
}
async fn dao_events(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    let Some(addr_key) = q.get("address").filter(|v| !v.is_empty()) else {
        return notfound();
    };
    let Ok(addr) = crate::v1::find_address(&s, addr_key).await else {
        return notfound();
    };
    let (page, per) = match pagination(&q) {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    let aid: i64 = get_str(&addr, "id").parse().unwrap_or(-1);
    let offset = (page - 1).max(0) * per;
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
    let mut activities = Vec::with_capacity(rows.len());
    for r in &rows {
        let txid: i64 = get_str(r, "id").parse().unwrap_or(-1);
        let ((is_rgb, is_btc, rgb_txid, rgb_step), ins, outs) = tokio::join!(
            crate::v1::tx_rgb_flags_pub(&s, txid),
            crate::v1::display_cells_pub(&s, r, true),
            crate::v1::display_cells_pub(&s, r, false),
        );
        let ins_cnt = ins.as_array().map(|a| a.len() as i64).unwrap_or(0);
        let outs_cnt = outs.as_array().map(|a| a.len() as i64).unwrap_or(0);
        let mut attrs = tx_preview_attrs(
            r,
            ins,
            outs,
            ins_cnt,
            outs_cnt,
            Value::Null,
            is_rgb,
            is_btc,
            rgb_txid,
            rgb_step,
        );
        if let Value::Object(ref mut m) = attrs {
            m.remove("is_cellbase");
            m.remove("income");
        }
        activities.push(attrs);
    }
    json(serde_json::json!({
        "data": {
            "id": get_i64(&addr, "id"),
            "address": addr.get("address_hash").cloned().unwrap_or(Value::Null),
            "deposit_capacity": get_str(&addr, "dao_deposit"),
            "average_deposit_time": get_str(&addr, "average_deposit_time"),
            "activities": activities,
        },
        "meta": {
            "total": total,
            "page_size": per,
        }
    }))
}
async fn blocks_versions(State(s): State<AppState>) -> Response {
    let tip_epoch = one_sql(&s, "SELECT epoch FROM blocks ORDER BY number DESC LIMIT 1")
        .await
        .map(|r| get_i64(&r, "epoch"))
        .unwrap_or(0);
    let min_epoch = (tip_epoch - 42).max(0);
    let rows = all_bound(
        &s,
        "SELECT COALESCE(NULLIF(ckb_node_version, ''), 'others') AS version, count(*) AS blocks_count FROM blocks WHERE epoch >= $1 GROUP BY 1 ORDER BY CASE WHEN COALESCE(NULLIF(ckb_node_version, ''), 'others') = 'others' THEN 1 ELSE 0 END, 1 ASC",
        &[int(min_epoch)],
    )
    .await;
    let data: Vec<Value> = rows
        .iter()
        .map(|r| {
            serde_json::json!({
                "version": get_str(r, "version"),
                "blocks_count": get_i64(r, "blocks_count"),
            })
        })
        .collect();
    json(v2_data(Value::Array(data)))
}
async fn blocks_by_epoch(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    let epoch_num: i64 = q
        .get("epoch_number")
        .or_else(|| q.get("epoch"))
        .and_then(|v| v.parse().ok())
        .unwrap_or(-1);
    let epoch_idx: i64 = q
        .get("epoch_index")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let Some(b) = one_bound(
        &s,
        "SELECT * FROM blocks WHERE epoch = $1 ORDER BY number ASC LIMIT 1 OFFSET $2",
        &[int(epoch_num), int(epoch_idx.max(0))],
    )
    .await
    else {
        return json(serde_json::json!({ "data": Value::Null }));
    };
    let (lb_ep, lb_gl, mc_ep, mc_gl) = crate::v1::coinbase_extras(&s, &b).await;
    json(v1_data(
        &row_id(&b),
        "block",
        block_attrs(&b, lb_ep, lb_gl, mc_ep, mc_gl),
    ))
}
async fn stats_tx_fees(State(s): State<AppState>) -> Response {
    let row = one_sql(&s, "SELECT * FROM statistic_infos ORDER BY id DESC LIMIT 1")
        .await
        .unwrap_or_default();
    let parse = |k: &str| {
        row.get(k)
            .and_then(|v| {
                if let Value::String(st) = v {
                    serde_json::from_str(st).ok()
                } else {
                    Some(v.clone())
                }
            })
            .unwrap_or(Value::Null)
    };
    with_cache_control(
        json(
            serde_json::json!({"transaction_fee_rates": parse("transaction_fee_rates"), "pending_transaction_fee_rates": parse("pending_transaction_fee_rates"), "last_n_days_transaction_fee_rates": parse("last_n_days_transaction_fee_rates")}),
        ),
        "max-age=15, public",
    )
}
async fn stats_contract_dist(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    // Rails: Contract.active (+ optional type_hash filter)
    let active = "addresses_count != 0 AND total_referring_cells_capacity != 0 AND ckb_transactions_count != 0";
    let hashes: Vec<String> = q
        .get("code_hashes")
        .map(|h| {
            h.split(',')
                .map(|x| x.trim().trim_start_matches("0x").to_string())
                .filter(|x| !x.is_empty())
                .collect()
        })
        .unwrap_or_default();
    let rows = if hashes.is_empty() {
        all_bound(
            &s,
            &format!("SELECT * FROM contracts WHERE {active} LIMIT 1000"),
            &[],
        )
        .await
    } else {
        let mut variants = Vec::new();
        for h in &hashes {
            variants.extend(hash_bytea_variants(h));
        }
        all_bound(
            &s,
            &format!("SELECT * FROM contracts WHERE {active} AND type_hash = ANY($1) LIMIT 1000"),
            &[bytes_list(variants)],
        )
        .await
    };
    fn ckb_amount_json(shannon: &str) -> Value {
        // Exact decimal: value = shannon / 10^8 truncated to 8 dp, rendered as JSON number (no f64).
        let (neg, s) = if let Some(rest) = shannon.trim().strip_prefix('-') {
            (true, rest)
        } else {
            (false, shannon.trim())
        };
        let (int_part, frac_part) = match s.split_once('.') {
            Some((a, b)) => (a, b),
            None => (s, ""),
        };
        let mut digits = format!("{}{}", int_part, frac_part);
        while digits.len() > 1 && digits.starts_with('0') {
            digits.remove(0);
        }
        if digits.is_empty() {
            digits = "0".into();
        }
        let shift = frac_part.len() + 8; // decimal places to shift left
        let point_pos = digits.len() as i64 - shift as i64;
        let (ip, fp_raw) = if point_pos <= 0 {
            (
                "0".to_string(),
                format!("{}{}", "0".repeat((-point_pos) as usize), digits),
            )
        } else {
            let pp = point_pos as usize;
            (digits[..pp].to_string(), digits[pp..].to_string())
        };
        let mut frac = fp_raw.chars().take(8).collect::<String>();
        while frac.ends_with('0') {
            frac.pop();
        }
        let num_str = if frac.is_empty() {
            format!("{}{ip}", if neg { "-" } else { "" })
        } else {
            format!("{}{}.{}", if neg { "-" } else { "" }, ip, frac)
        };
        num_str
            .parse::<serde_json::Number>()
            .map(Value::Number)
            .unwrap_or_else(|_| serde_json::json!(0))
    }
    let data: Vec<Value> = rows
        .iter()
        .map(|r| {
            let (code_hash, hash_type) = match r.get("type_hash") {
                Some(v) if !v.is_null() && v.as_str().map(|x| !x.is_empty()).unwrap_or(true) => (
                    r.get("type_hash").cloned().unwrap_or(Value::Null),
                    Value::String("type".into()),
                ),
                _ => (
                    r.get("data_hash").cloned().unwrap_or(Value::Null),
                    r.get("hash_type").cloned().unwrap_or(Value::Null),
                ),
            };
            serde_json::json!({
                "name": r.get("name").cloned().unwrap_or(Value::Null),
                "code_hash": code_hash,
                "hash_type": hash_type,
                "tx_count": r.get("ckb_transactions_count").cloned().unwrap_or(Value::Null),
                "h24_tx_count": r.get("h24_ckb_transactions_count").cloned().unwrap_or(Value::Null),
                "ckb_amount": ckb_amount_json(&get_str(r, "total_referring_cells_capacity")),
                "address_count": r.get("addresses_count").cloned().unwrap_or(Value::Null),
            })
        })
        .collect();
    with_cache_control(json(Value::Array(data)), "max-age=1800, public")
}

// ---------- NFT / CoTA ----------
const TOKEN_COLLECTION_VALID_TAGS: &[&str] = &[
    "invalid",
    "suspicious",
    "out-of-length-range",
    "rgb++",
    "layer-1-asset",
    "layer-2-asset",
    "supply-limited",
];

async fn nft_collections(
    State(s): State<AppState>,
    RawQuery(rq): RawQuery,
    Query(q): Query<Q>,
) -> Response {
    let page: i64 = q
        .get("page")
        .and_then(|v| v.parse().ok())
        .filter(|&n| (1..=MAX_PAGE).contains(&n))
        .unwrap_or(1);
    let per: i64 = q
        .get("items")
        .or_else(|| q.get("page_size"))
        .or_else(|| q.get("per_page"))
        .and_then(|v| v.parse().ok())
        .filter(|&n| (1..=100).contains(&n))
        .unwrap_or(20);

    let mut conds: Vec<String> = Vec::new();
    let mut params: Vec<ckb_explorer_core::db::Bound> = Vec::new();
    let mut next_idx = 1usize;

    if let Some(t) = q.get("type").filter(|v| !v.is_empty()) {
        conds.push(format!("standard = ${next_idx}"));
        params.push(txt(t));
        next_idx += 1;
    }
    if let Some(raw_tags) = q.get("tags").filter(|v| !v.is_empty()) {
        let valid: Vec<String> = raw_tags
            .split(',')
            .filter_map(|t| {
                TOKEN_COLLECTION_VALID_TAGS
                    .iter()
                    .copied()
                    .find(|&v| v == t)
                    .map(str::to_string)
            })
            .collect();
        let is_union = q.get("union").map(|v| !v.is_empty()).unwrap_or(false);
        if !valid.is_empty() {
            if is_union {
                conds.push(format!("tags && ${next_idx}::varchar[]"));
            } else {
                conds.push(format!("tags @> ${next_idx}::varchar[]"));
            }
            params.push(text_list(&valid));
        }
    }

    let sort_raw = q.get("sort").map(|s| s.as_str()).unwrap_or("id.desc");
    let (sort_key, order_opt) = match sort_raw.split_once('.') {
        Some((k, o)) => (k, Some(o)),
        None => (sort_raw, None),
    };
    let sort_col = match sort_key {
        "transactions" => "h24_ckb_transactions_count",
        "holder" => "holders_count",
        "minted" => "items_count",
        "timestamp" => "block_timestamp",
        _ => "id",
    };
    let sort_dir = match order_opt {
        Some(o) if o.eq_ignore_ascii_case("desc") => "DESC",
        _ => "ASC",
    };

    let where_sql = if conds.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", conds.join(" AND "))
    };
    let offset = (page - 1).max(0) * per;
    let list_sql = format!(
        "SELECT * FROM token_collections{where_sql} ORDER BY {sort_col} {sort_dir}, block_timestamp DESC LIMIT {per} OFFSET {offset}"
    );
    let cnt_sql = format!("SELECT count(*) AS c FROM token_collections{where_sql}");
    let (rows, total) = tokio::join!(
        all_bound(&s, &list_sql, &params),
        count_bound(&s, &cnt_sql, &params),
    );
    let mut items = Vec::with_capacity(rows.len());
    for r in &rows {
        items.push(token_collection_as_json(&s, r).await);
    }
    let in_count = items.len() as i64;
    json(serde_json::json!({
        "data": items,
        "pagination": pagy_metadata_json("/api/v2/nft/collections", rq.as_deref(), &q, total, page, per, in_count),
    }))
}
async fn nft_collection_show(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    match find_token_collection(&s, &id).await {
        Some(c) => json(token_collection_as_json(&s, &c).await),
        None => notfound(),
    }
}
async fn nft_holders(
    State(s): State<AppState>,
    Path(cid): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    let Some(coll) = find_token_collection(&s, &cid).await else {
        return e2(
            2001,
            "token collection not found",
            "No token collection found by given script hash or id",
            404,
        );
    };
    let coll_id: i64 = get_str(&coll, "id").parse().unwrap_or(-1);
    let mut conds = vec!["ti.collection_id = $1".to_string(), "ti.status = 1".to_string()];
    let mut params: Vec<ckb_explorer_core::db::Bound> = vec![int(coll_id)];
    if let Some(ah) = q.get("address_hash").filter(|v| !v.is_empty()) {
        if let Ok(a) = crate::v1::find_address(&s, ah).await {
            let aid: i64 = get_str(&a, "id").parse().unwrap_or(-1);
            conds.push("ti.owner_id = $2".to_string());
            params.push(int(aid));
        } else {
            return json(serde_json::json!({ "data": {} }));
        }
    }
    let sort_dir = match q.get("sort").map(|s| s.as_str()) {
        Some(s) if s.eq_ignore_ascii_case("quantity.asc") => "ASC",
        Some(s) if s.eq_ignore_ascii_case("quantity") => "ASC",
        _ => "DESC",
    };
    let rows = all_bound(
        &s,
        &format!(
            "SELECT a.address_hash, count(*) AS cnt FROM token_items ti JOIN addresses a ON a.id = ti.owner_id WHERE {} GROUP BY a.address_hash ORDER BY cnt {sort_dir}, a.address_hash ASC",
            conds.join(" AND ")
        ),
        &params,
    )
    .await;
    let mut entries: Vec<(String, Value)> = Vec::with_capacity(rows.len());
    for r in &rows {
        let addr = get_str(r, "address_hash");
        if !addr.is_empty() {
            entries.push((addr, Value::Number(get_i64(r, "cnt").into())));
        }
    }
    #[derive(serde::Serialize)]
    struct HoldersResp {
        data: Box<serde_json::value::RawValue>,
    }
    json_serialize(&HoldersResp {
        data: ordered_object_raw(&entries),
    })
}
fn pagy_series(page: i64, pages: i64) -> Vec<Value> {
    if pages <= 0 {
        return vec![];
    }
    let last = pages;
    let size = [1i64, 4, 4, 1];
    let mut series: Vec<Value> = Vec::new();
    if size.iter().sum::<i64>() >= last {
        for p in 1..=last {
            series.push(Value::Number(p.into()));
        }
    } else {
        let left_gap_start = 1 + size[0];
        let mut left_gap_end = page - size[1] - 1;
        let mut right_gap_start = page + size[2] + 1;
        let right_gap_end = last - size[3];
        if left_gap_end > right_gap_end {
            left_gap_end = right_gap_end;
        }
        if left_gap_start > right_gap_start {
            right_gap_start = left_gap_start;
        }
        let mut start = 1i64;
        if left_gap_end - left_gap_start > 0 {
            for p in start..left_gap_start {
                series.push(Value::Number(p.into()));
            }
            series.push(Value::String("gap".into()));
            start = left_gap_end + 1;
        }
        if right_gap_end - right_gap_start > 0 {
            for p in start..right_gap_start {
                series.push(Value::Number(p.into()));
            }
            series.push(Value::String("gap".into()));
            start = right_gap_end + 1;
        }
        for p in start..=last {
            series.push(Value::Number(p.into()));
        }
    }
    for v in &mut series {
        if v.as_i64() == Some(page) {
            *v = Value::String(page.to_string());
            break;
        }
    }
    series
}

fn pagy_metadata_json(
    base_path: &str,
    raw_query: Option<&str>,
    q: &Q,
    total: i64,
    page: i64,
    per: i64,
    in_count: i64,
) -> Value {
    let offset = (page - 1).max(0) * per;
    let pages = if total == 0 {
        1
    } else {
        (total + per - 1) / per
    };
    let from = if in_count == 0 { 0 } else { offset + 1 };
    let to = if in_count == 0 { 0 } else { offset + in_count };
    let prev = if page > 1 && page <= pages {
        Value::Number((page - 1).into())
    } else {
        Value::Null
    };
    let next = if page < pages {
        Value::Number((page + 1).into())
    } else {
        Value::Null
    };
    let page_url_for = |p: i64| build_pagy_url(base_path, raw_query, q, &p.to_string());
    let scaffold_url = build_pagy_url(base_path, raw_query, q, "__pagy_page__");
    let empty_page_url = build_pagy_url(base_path, raw_query, q, "");
    let prev_url = prev
        .as_i64()
        .map(page_url_for)
        .unwrap_or_else(|| empty_page_url.clone());
    let next_url = next
        .as_i64()
        .map(page_url_for)
        .unwrap_or(empty_page_url);
    let vars_page = match q.get("page") {
        Some(raw) => Value::String(raw.clone()),
        None => Value::Number(page.into()),
    };
    let series = pagy_series(page, pages);
    serde_json::json!({
        "scaffold_url": scaffold_url,
        "first_url": page_url_for(1),
        "prev_url": prev_url,
        "page_url": page_url_for(page),
        "next_url": next_url,
        "last_url": page_url_for(pages),
        "count": total,
        "page": page,
        "items": per,
        "vars": {
            "page": vars_page,
            "items": per,
            "outset": 0,
            "size": [1, 4, 4, 1],
            "page_param": "page",
            "params": {},
            "fragment": "",
            "link_extra": "",
            "i18n_key": "pagy.item_name",
            "cycle": false,
            "count": total,
            "overflow": "empty_page",
            "metadata": [
                "scaffold_url",
                "first_url",
                "prev_url",
                "page_url",
                "next_url",
                "last_url",
                "count",
                "page",
                "items",
                "vars",
                "pages",
                "last",
                "in",
                "from",
                "to",
                "prev",
                "next",
                "series",
            ],
        },
        "pages": pages,
        "last": pages,
        "in": in_count,
        "from": from,
        "to": to,
        "prev": prev,
        "next": next,
        "series": series,
    })
}

fn build_pagy_url(base_path: &str, raw_query: Option<&str>, q: &Q, page_val: &str) -> String {
    let mut pairs: Vec<(String, String)> = Vec::new();
    let mut replaced = false;
    if let Some(rq) = raw_query {
        for seg in rq.split('&').filter(|x| !x.is_empty()) {
            let (k, v) = seg.split_once('=').unwrap_or((seg, ""));
            if k == "page" {
                pairs.push(("page".to_string(), page_val.to_string()));
                replaced = true;
            } else {
                pairs.push((k.to_string(), v.to_string()));
            }
        }
    } else {
        let mut keys: Vec<&String> = q.keys().collect();
        keys.sort();
        for k in keys {
            if k == "page" {
                pairs.push(("page".to_string(), page_val.to_string()));
                replaced = true;
            } else {
                pairs.push((k.clone(), q[k].clone()));
            }
        }
    }
    if !replaced {
        pairs.push(("page".to_string(), page_val.to_string()));
    }
    let qs: Vec<String> = pairs.into_iter().map(|(k, v)| format!("{k}={v}")).collect();
    format!("{base_path}?{}", qs.join("&"))
}

async fn nft_items_index(
    State(s): State<AppState>,
    RawQuery(rq): RawQuery,
    Query(q): Query<Q>,
) -> Response {
    nft_items_index_impl(&s, rq.as_deref(), &q, None).await
}
async fn coll_items_index(
    State(s): State<AppState>,
    Path(cid): Path<String>,
    RawQuery(rq): RawQuery,
    Query(q): Query<Q>,
) -> Response {
    nft_items_index_impl(&s, rq.as_deref(), &q, Some(&cid)).await
}
async fn nft_items_index_impl(
    s: &AppState,
    raw_query: Option<&str>,
    q: &Q,
    path_coll_id: Option<&str>,
) -> Response {
    let page: i64 = q
        .get("page")
        .and_then(|v| v.parse().ok())
        .filter(|&n| (1..=MAX_PAGE).contains(&n))
        .unwrap_or(1);
    let per: i64 = q
        .get("items")
        .or_else(|| q.get("page_size"))
        .or_else(|| q.get("per_page"))
        .and_then(|v| v.parse().ok())
        .filter(|&n| (1..=100).contains(&n))
        .unwrap_or(20);
    let mut conds: Vec<String> = vec!["ti.status = 1".to_string()];
    let mut params: Vec<ckb_explorer_core::db::Bound> = Vec::new();
    let mut next_idx = 1usize;

    if let Some(owner) = q.get("owner").filter(|v| !v.is_empty()) {
        match crate::v1::find_address(s, owner).await {
            Ok(a) => {
                let aid: i64 = get_str(&a, "id").parse().unwrap_or(-1);
                conds.push(format!("ti.owner_id = ${next_idx}"));
                params.push(int(aid));
                next_idx += 1;
            }
            Err(_) => {
                return e2(
                    2009,
                    "address not found",
                    "No address found by given address hash or lock hash",
                    404,
                );
            }
        }
    }
    let coll_raw = path_coll_id
        .map(String::from)
        .or_else(|| q.get("collection_id").filter(|v| !v.is_empty()).cloned());
    if let Some(cid_raw) = coll_raw {
        let cid_opt = find_token_collection(s, &cid_raw)
            .await
            .and_then(|r| get_str(&r, "id").parse::<i64>().ok());
        if let Some(cid) = cid_opt {
            conds.push(format!("ti.collection_id = ${next_idx}"));
            params.push(int(cid));
            next_idx += 1;
        } else if path_coll_id.is_some() {
            return notfound();
        } else {
            conds.push("1 = 0".to_string());
        }
    }
    if let Some(std_val) = q.get("standard").filter(|v| !v.is_empty()) {
        conds.push(format!("tc.standard = ${next_idx}"));
        params.push(txt(std_val));
        next_idx += 1;
    }
    if let Some(tid) = q.get("token_id").filter(|v| !v.is_empty()) {
        if let Some(num) = parse_token_id_numeric(tid) {
            conds.push(format!("ti.token_id = ${next_idx}::numeric"));
            params.push(txt(&num));
        } else {
            conds.push("1 = 0".to_string());
        }
    }

    let where_sql = conds.join(" AND ");
    let offset = (page - 1).max(0) * per;
    let list_sql = format!(
        "SELECT ti.* FROM token_items ti JOIN token_collections tc ON tc.id = ti.collection_id WHERE {where_sql} ORDER BY ti.token_id ASC LIMIT {per} OFFSET {offset}"
    );
    let cnt_sql = format!(
        "SELECT count(*) AS c FROM token_items ti JOIN token_collections tc ON tc.id = ti.collection_id WHERE {where_sql}"
    );
    let (rows, total) = tokio::join!(
        all_bound(s, &list_sql, &params),
        count_bound(s, &cnt_sql, &params),
    );
    let mut items = Vec::with_capacity(rows.len());
    for r in &rows {
        items.push(token_item_item(s, r).await);
    }
    let base_path = match path_coll_id {
        Some(cid) => format!("/api/v2/nft/collections/{cid}/items"),
        None => "/api/v2/nft/items".to_string(),
    };
    let in_count = items.len() as i64;
    json(serde_json::json!({
        "data": items,
        "pagination": pagy_metadata_json(&base_path, raw_query, q, total, page, per, in_count),
    }))
}
async fn find_token_collection(s: &AppState, cid: &str) -> Option<Map<String, Value>> {
    if !cid.is_empty() && cid.bytes().all(|b| b.is_ascii_digit()) {
        if let Ok(n) = cid.parse::<i64>() {
            return one_bound(
                s,
                "SELECT * FROM token_collections WHERE id = $1 LIMIT 1",
                &[int(n)],
            )
            .await;
        }
    }
    if let Some(c) = one_bound(
        s,
        "SELECT * FROM token_collections WHERE sn = $1 LIMIT 1",
        &[txt(cid)],
    )
    .await
    {
        return Some(c);
    }
    if let Some(ts) = one_bound(
        s,
        "SELECT id FROM type_scripts WHERE script_hash = $1 LIMIT 1",
        &[txt(cid)],
    )
    .await
    {
        let tsid: i64 = get_str(&ts, "id").parse().unwrap_or(-1);
        return one_bound(
            s,
            "SELECT * FROM token_collections WHERE type_script_id = $1 LIMIT 1",
            &[int(tsid)],
        )
        .await;
    }
    None
}

async fn nft_item_show(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    let Some(tid_num) = parse_token_id_numeric(&id) else {
        return notfound();
    };
    if let Some(r) = one_bound(
        &s,
        "SELECT * FROM token_items WHERE token_id = $1::numeric LIMIT 1",
        &[txt(&tid_num)],
    )
    .await
    {
        return json(token_item_as_json(&s, &r, true).await);
    }
    notfound()
}

async fn coll_item_show_impl(s: &AppState, cid: &str, iid: &str) -> Response {
    let Some(coll) = find_token_collection(s, cid).await else {
        return notfound();
    };
    let Some(tid_num) = parse_token_id_numeric(iid) else {
        return notfound();
    };
    let coll_id: i64 = get_str(&coll, "id").parse().unwrap_or(-1);
    match one_bound(
        s,
        "SELECT * FROM token_items WHERE collection_id = $1 AND token_id = $2::numeric LIMIT 1",
        &[int(coll_id), txt(&tid_num)],
    )
    .await
    {
        Some(item) => json(token_item_as_json(s, &item, true).await),
        None => notfound(),
    }
}

fn pagy_object_json(q: &Q, total: i64, page: i64, per: i64) -> Value {
    let pages = if total == 0 {
        1
    } else {
        (total + per - 1) / per
    };
    let offset = (page - 1).max(0) * per;
    let (from, to, in_count) = if total == 0 || page > pages {
        (0, 0, 0)
    } else {
        let f = offset + 1;
        let t = (offset + per).min(total);
        (f, t, t - f + 1)
    };
    let prev = if page > 1 && page <= pages {
        Value::Number((page - 1).into())
    } else {
        Value::Null
    };
    let next = if page < pages {
        Value::Number((page + 1).into())
    } else {
        Value::Null
    };
    let vars_page = match q.get("page") {
        Some(raw) => Value::String(raw.clone()),
        None => Value::Number(page.into()),
    };
    serde_json::json!({
        "count": total,
        "page": page,
        "items": per,
        "vars": {
            "page": vars_page,
            "items": per,
            "outset": 0,
            "size": [1, 4, 4, 1],
            "page_param": "page",
            "params": {},
            "fragment": "",
            "link_extra": "",
            "i18n_key": "pagy.item_name",
            "cycle": false,
            "count": total,
            "overflow": "empty_page",
            "metadata": [
                "scaffold_url",
                "first_url",
                "prev_url",
                "page_url",
                "next_url",
                "last_url",
                "count",
                "page",
                "items",
                "vars",
                "pages",
                "last",
                "in",
                "from",
                "to",
                "prev",
                "next",
                "series",
            ],
        },
        "outset": 0,
        "last": pages,
        "pages": pages,
        "offset": offset,
        "params": {},
        "from": from,
        "to": to,
        "in": in_count,
        "prev": prev,
        "next": next,
        "overflow": page > pages,
    })
}

async fn nft_transfers_impl(s: &AppState, q: &Q, path_coll_id: Option<&str>) -> Response {
    let page: i64 = q
        .get("page")
        .and_then(|v| v.parse().ok())
        .filter(|&p| (1..=MAX_PAGE).contains(&p))
        .unwrap_or(1);
    let per: i64 = q
        .get("limit")
        .or_else(|| q.get("items"))
        .or_else(|| q.get("page_size"))
        .and_then(|v| v.parse().ok())
        .filter(|&n| n > 0 && n <= 100)
        .unwrap_or(20);
    let offset = (page - 1).max(0) * per;

    let mut conds: Vec<String> = Vec::new();
    let mut params: Vec<ckb_explorer_core::db::Bound> = Vec::new();
    let mut next_idx = 1usize;

    let coll_param = path_coll_id
        .map(String::from)
        .or_else(|| q.get("collection_id").filter(|v| !v.is_empty()).cloned());
    if let Some(cid) = coll_param {
        let Some(coll) = find_token_collection(s, &cid).await else {
            return json(serde_json::json!({
                "data": [],
                "pagination": pagy_object_json(q, 0, page, per),
            }));
        };
        let coll_id: i64 = get_str(&coll, "id").parse().unwrap_or(-1);
        if let Some(raw_tid) = q.get("token_id").filter(|v| !v.is_empty()) {
            let Some(tid_num) = parse_token_id_numeric(raw_tid) else {
                return json(serde_json::json!({
                    "data": [],
                    "pagination": pagy_object_json(q, 0, page, per),
                }));
            };
            let item = one_bound(
                s,
                "SELECT id FROM token_items WHERE collection_id = $1 AND token_id = $2::numeric LIMIT 1",
                &[int(coll_id), txt(&tid_num)],
            )
            .await;
            let Some(it) = item else {
                return json(serde_json::json!({
                    "data": [],
                    "pagination": pagy_object_json(q, 0, page, per),
                }));
            };
            let iid: i64 = get_str(&it, "id").parse().unwrap_or(-1);
            conds.push(format!("tt.item_id = ${next_idx}"));
            params.push(int(iid));
            next_idx += 1;
        } else {
            conds.push(format!("ti.collection_id = ${next_idx}"));
            params.push(int(coll_id));
            next_idx += 1;
        }
    }

    if let Some(from_addr) = q.get("from").filter(|v| !v.is_empty()) {
        if let Ok(a) = crate::v1::find_address(s, from_addr).await {
            let aid: i64 = get_str(&a, "id").parse().unwrap_or(-1);
            conds.push(format!("tt.from_id = ${next_idx}"));
            params.push(int(aid));
            next_idx += 1;
        } else {
            return json(serde_json::json!({
                "data": [],
                "pagination": pagy_object_json(q, 0, page, per),
            }));
        }
    }
    if let Some(to_addr) = q.get("to").filter(|v| !v.is_empty()) {
        if let Ok(a) = crate::v1::find_address(s, to_addr).await {
            let aid: i64 = get_str(&a, "id").parse().unwrap_or(-1);
            conds.push(format!("tt.to_id = ${next_idx}"));
            params.push(int(aid));
            next_idx += 1;
        } else {
            return json(serde_json::json!({
                "data": [],
                "pagination": pagy_object_json(q, 0, page, per),
            }));
        }
    }
    if let Some(addr) = q.get("address_hash").filter(|v| !v.is_empty()) {
        if let Ok(a) = crate::v1::find_address(s, addr).await {
            let aid: i64 = get_str(&a, "id").parse().unwrap_or(-1);
            conds.push(format!("(tt.from_id = ${next_idx} OR tt.to_id = ${next_idx})"));
            params.push(int(aid));
            next_idx += 1;
        } else {
            return json(serde_json::json!({
                "data": [],
                "pagination": pagy_object_json(q, 0, page, per),
            }));
        }
    }
    if let Some(act) = q.get("transfer_action").filter(|v| !v.is_empty()) {
        let act_int = match act.as_str() {
            "normal" => Some(0),
            "mint" => Some(1),
            "destruction" => Some(2),
            _ => act.parse::<i64>().ok(),
        };
        if let Some(n) = act_int {
            conds.push(format!("tt.action = ${next_idx}"));
            params.push(int(n));
            next_idx += 1;
        }
    }
    let mut extra_join = String::new();
    if let Some(txh) = q.get("tx_hash").filter(|v| !v.is_empty()) {
        if let Some(raw) = hex_bytes(txh) {
            extra_join = " JOIN ckb_transactions ct ON ct.id = tt.transaction_id".to_string();
            conds.push(format!("ct.tx_hash = ${next_idx}"));
            params.push(bytes(raw));
        } else {
            return json(serde_json::json!({
                "data": [],
                "pagination": pagy_object_json(q, 0, page, per),
            }));
        }
    }

    let where_sql = if conds.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", conds.join(" AND "))
    };
    let rows_sql = format!(
        "SELECT tt.* FROM token_transfers tt JOIN token_items ti ON ti.id = tt.item_id{extra_join}{where_sql} ORDER BY tt.transaction_id DESC LIMIT {per} OFFSET {offset}"
    );
    let cnt_sql = format!(
        "SELECT count(*) AS c FROM token_transfers tt JOIN token_items ti ON ti.id = tt.item_id{extra_join}{where_sql}"
    );
    let (rows, total) = tokio::join!(
        all_bound(s, &rows_sql, &params),
        count_bound(s, &cnt_sql, &params),
    );
    let mut items = Vec::with_capacity(rows.len());
    for r in &rows {
        items.push(token_transfer_item(s, r).await);
    }
    json(serde_json::json!({
        "data": items,
        "pagination": pagy_object_json(q, total, page, per),
    }))
}

async fn nft_transfers(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    nft_transfers_impl(&s, &q, None).await
}

async fn coll_transfers(
    State(s): State<AppState>,
    Path(cid): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    nft_transfers_impl(&s, &q, Some(&cid)).await
}
async fn nft_transfer_show(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    match one_bound(
        &s,
        "SELECT * FROM token_transfers WHERE id = $1 LIMIT 1",
        &[int(id.parse().unwrap_or(-1))],
    )
    .await
    {
        Some(r) => json(token_transfer_item(&s, &r).await),
        None => notfound(),
    }
}
async fn nft_transfers_csv(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    let header: &[&str] = &[
        "Txn hash",
        "Blockno",
        "UnixTimestamp",
        "NFT ID",
        "Method",
        "NFT From",
        "NFT to",
        "TxnFee(CKB)",
        "date(UTC)",
    ];
    let Some(cid_raw) = q
        .get("collection_id")
        .map(|v| v.trim())
        .filter(|v| !v.is_empty())
    else {
        return csv_response("token_transfers.csv", header, vec![]);
    };
    let coll = if cid_raw.bytes().all(|b| b.is_ascii_digit()) {
        let cid: i64 = cid_raw.parse().unwrap_or(-1);
        one_bound(
            &s,
            "SELECT id FROM token_collections WHERE id = $1 LIMIT 1",
            &[int(cid)],
        )
        .await
    } else {
        one_bound(
            &s,
            "SELECT id FROM token_collections WHERE sn = $1 LIMIT 1",
            &[txt(cid_raw)],
        )
        .await
    };
    let Some(coll) = coll else {
        return csv_response("token_transfers.csv", header, vec![]);
    };
    let coll_id: i64 = get_str(&coll, "id").parse().unwrap_or(-1);

    let range = crate::csv_export::CsvRange::from_query(&q);
    let mut conds = vec!["ti.collection_id = $1".to_string()];
    let mut params = vec![int(coll_id)];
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
        "SELECT tt.id, ti.token_id, tt.action, convert_from(fa.address_hash, 'UTF8') AS from_addr, convert_from(ta.address_hash, 'UTF8') AS to_addr, \
         t.tx_hash, t.block_number, t.block_timestamp, t.transaction_fee \
         FROM token_transfers tt \
         JOIN token_items ti ON ti.id = tt.item_id \
         JOIN ckb_transactions t ON t.id = tt.transaction_id \
         LEFT JOIN addresses fa ON fa.id = tt.from_id \
         LEFT JOIN addresses ta ON ta.id = tt.to_id \
         WHERE {} \
         ORDER BY tt.id DESC \
         LIMIT ${idx}",
        conds.join(" AND ")
    );
    let rows = all_bound(&s, &sql, &params).await;
    fn method_for(action: &str) -> String {
        match action {
            "normal" | "0" => "Transfer".into(),
            "destruction" | "2" => "Burn".into(),
            _ => "Mint".into(),
        }
    }
    csv_response(
        "token_transfers.csv",
        header,
        rows.iter()
            .map(|r| {
                let from_addr = get_str(r, "from_addr");
                let to_addr = get_str(r, "to_addr");
                vec![
                    get_str(r, "tx_hash"),
                    get_str(r, "block_number"),
                    get_str(r, "block_timestamp"),
                    get_str(r, "token_id"),
                    method_for(&get_str(r, "action")),
                    if from_addr.is_empty() {
                        "/".into()
                    } else {
                        from_addr
                    },
                    if to_addr.is_empty() {
                        "/".into()
                    } else {
                        to_addr
                    },
                    crate::csv_export::shannon_to_ckb(&get_str(r, "transaction_fee")),
                    crate::csv_export::date_utc_ms(
                        get_str(r, "block_timestamp").parse().unwrap_or(0),
                    ),
                ]
            })
            .collect(),
    )
}
async fn item_transfers(s: AppState, id: String, q: Q) -> Response {
    let (page, per) = match pagination(&q) {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    let rows = all(
        &s,
        &format!(
            "SELECT * FROM token_transfers WHERE item_id = {} ORDER BY id DESC LIMIT {} OFFSET {}",
            id.parse::<i64>().unwrap_or(-1),
            per,
            (page - 1).max(0) * per
        ),
    )
    .await;
    let total = count_sql(
        &s,
        &format!(
            "SELECT count(*) FROM token_transfers WHERE item_id = {}",
            id.parse::<i64>().unwrap_or(-1)
        ),
    )
    .await;
    json(v2_list(rows.iter().map(generic_v2).collect(), total, per))
}
// CoTA (external aggregator proxied through trait; local tables as fallback data)
async fn cota_classes(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    match s
        .cota
        .call("get_aggregator_info", serde_json::json!([]))
        .await
    {
        Ok(v) if !v.is_null() && v != serde_json::json!({}) => return json(v),
        _ => {}
    }
    generic_list(&s, &q, "token_collections", "id", "standard = 'cota'").await
}
async fn cota_tokens(
    State(s): State<AppState>,
    Path(cid): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    let (page, per) = match pagination(&q) {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    let Some(coll) = find_token_collection(&s, &cid).await else {
        return notfound();
    };
    let coll_id: i64 = get_str(&coll, "id").parse().unwrap_or(-1);
    let offset = (page - 1).max(0) * per;
    let p_list = [int(coll_id), int(per), int(offset)];
    let p_cnt = [int(coll_id)];
    let (rows, total) = tokio::join!(
        all_bound(
            &s,
            "SELECT * FROM token_items WHERE collection_id = $1 ORDER BY id DESC LIMIT $2 OFFSET $3",
            &p_list,
        ),
        count_bound(
            &s,
            "SELECT count(*) AS c FROM token_items WHERE collection_id = $1",
            &p_cnt,
        ),
    );
    let items: Vec<Value> = rows
        .iter()
        .map(|r| {
            let mut v = generic_v2(r);
            if let (Some(obj), Some(raw_status)) = (v.as_object_mut(), r.get("status")) {
                if let Some(mapped) = enum_name("token_item_status", raw_status) {
                    obj.insert("status".into(), mapped);
                }
            }
            v
        })
        .collect();
    json(v2_list(items, total, per))
}
async fn cota_token_claimed(
    State(s): State<AppState>,
    Path(ids): Path<(String, String)>,
    Query(q): Query<Q>,
) -> Response {
    let lock_script = q
        .get("owner")
        .map(|o| ckb_explorer_core::external::address_to_lock_hash(o))
        .unwrap_or_else(|| q.get("lock_script").cloned().unwrap_or_default());
    let token_index = ids.1.parse::<i64>().unwrap_or(0);
    match s.cota.call("is_claimed", serde_json::json!({"cota_id": ids.0, "lock_script": lock_script, "token_index": format!("0x{token_index:x}")})).await {
        Ok(v) if v != serde_json::json!({}) => json(v),
        Ok(_) => json(serde_json::json!({"claimed": false})),
        Err(e) => e2(500, "Internal Server Error", &e, 500),
    }
}
async fn cota_token_sender(
    State(s): State<AppState>,
    Path(ids): Path<(String, String)>,
    Query(q): Query<Q>,
) -> Response {
    let lock_script = q
        .get("owner")
        .map(|o| ckb_explorer_core::external::address_to_lock_hash(o))
        .unwrap_or_else(|| q.get("lock_script").cloned().unwrap_or_default());
    let token_index = ids.1.parse::<i64>().unwrap_or(0);
    match s.cota.call("get_cota_nft_sender", serde_json::json!({"cota_id": ids.0, "lock_script": lock_script, "token_index": format!("0x{token_index:x}")})).await {
        Ok(v) if v != serde_json::json!({}) => json(v),
        Ok(_) => json(serde_json::json!({"sender": Value::Null})),
        Err(e) => e2(500, "Internal Server Error", &e, 500),
    }
}
async fn cota_txs(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    // Mirror Api::V2::Cota::TransactionsController#index -> CotaAggregator#get_history_transactions
    let cota_id = q.get("class_id").cloned().unwrap_or_default();
    let token_idx_num: u64 = q
        .get("token_id")
        .and_then(|v| {
            v.strip_prefix("0x")
                .and_then(|h| u64::from_str_radix(h, 16).ok())
                .or_else(|| v.parse::<u64>().ok())
        })
        .unwrap_or(0);
    let token_index = format!("0x{token_idx_num:08x}");
    let page_val = q.get("page").cloned();
    let page_size_val = q.get("page_size").cloned();
    let params = serde_json::json!({
        "cota_id": cota_id,
        "token_index": token_index,
        "page": page_val.as_deref().and_then(|v| v.parse::<i64>().ok()),
        "page_size": page_size_val.as_deref().and_then(|v| v.parse::<i64>().ok()),
    });
    match s.cota.call("get_history_transactions", params).await {
        Ok(res) => json(serde_json::json!({
            "data": res,
            "pagination": {
                "page": page_val.map(Value::String).unwrap_or(Value::Null),
            }
        })),
        Err(e) => e2(500, "Internal Server Error", &e, 500),
    }
}
async fn cota_issuer_show(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    let lock_hash = ckb_explorer_core::external::address_to_lock_hash(&id);
    match s
        .cota
        .call(
            "get_issuer_info",
            serde_json::json!({"lock_script": lock_hash}),
        )
        .await
    {
        Ok(v) => json(v),
        Err(e) => e2(500, "Internal Server Error", &e, 500),
    }
}
async fn coll_item_transfers(
    State(s): State<AppState>,
    Path((cid, iid)): Path<(String, String)>,
    Query(mut q): Query<Q>,
) -> Response {
    q.entry("token_id".to_string()).or_insert(iid);
    nft_transfers_impl(&s, &q, Some(&cid)).await
}
async fn item_transfers_h(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    item_transfers(s, id, q).await
}
async fn coll_item_transfer_show(
    State(s): State<AppState>,
    Path((_cid, _iid, tid)): Path<(String, String, String)>,
) -> Response {
    nft_transfer_show(State(s), Path(tid)).await
}
async fn cota_issuer_minted(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    let lock_hash = ckb_explorer_core::external::address_to_lock_hash(&id);
    // Legacy get_mint_cota_nft sends method "is_claimed" with {lock_script,page,page_size}
    let page = q.get("page").cloned().unwrap_or_default();
    let page_size = q.get("page_size").cloned().unwrap_or_default();
    match s
        .cota
        .call(
            "is_claimed",
            serde_json::json!({"lock_script": lock_hash, "page": page, "page_size": page_size}),
        )
        .await
    {
        Ok(v) => json(serde_json::json!({
            "data": v.get("nfts").cloned().unwrap_or(Value::Null),
            "pagination": {"total": v.get("total").cloned().unwrap_or(Value::Null), "page_size": v.get("page_size").cloned().unwrap_or(Value::Null)}
        })),
        Err(e) => e2(500, "Internal Server Error", &e, 500),
    }
}

// ---------- RGB / Bitcoin ----------
async fn rgb_txs(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    let (page, per) = match pagination(&q) {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    let mut conds = vec!["ba.tags @> ARRAY['rgbpp']::varchar[]".to_string()];
    let mut params: Vec<ckb_explorer_core::db::Bound> = Vec::new();
    let mut ld_cache_key = "all".to_string();
    if let Some(ld) = q.get("leap_direction").filter(|v| !v.is_empty()) {
        let ld_int = match ld.as_str() {
            "in" => Some(0),
            "withinBTC" => Some(1),
            "leapoutBTC" => Some(2),
            _ => ld.parse::<i64>().ok(),
        };
        if let Some(n) = ld_int {
            conds.push("ba.leap_direction = $1".to_string());
            params.push(int(n));
            ld_cache_key = n.to_string();
        }
    }
    let sort_raw = q.get("sort").map(|x| x.as_str()).unwrap_or("number.desc");
    let (sort_col, outer_sort_col, sort_dir) = {
        let mut it = sort_raw.splitn(2, '.');
        let (c, oc) = match it.next().unwrap_or("number") {
            "time" => ("t.block_timestamp", "p.block_timestamp"),
            "confirmation" => ("t.block_number", "p.block_number"),
            _ => ("t.block_number", "p.block_number"),
        };
        let d = match it.next() {
            Some(o) if o.eq_ignore_ascii_case("asc") => "ASC",
            _ => "DESC",
        };
        (c, oc, d)
    };
    let where_sql = conds.join(" AND ");
    let offset = (page - 1).max(0) * per;
    // Materialize matching `bitcoin_annotations` rows and suppress `ckb_transactions_committed`
    // order-index scans (`({sort_col} + 0)`): with `LIMIT 1` / `LIMIT 10`, PostgreSQL otherwise
    // walks `ckb_transactions_committed_block_number_idx` backwards across millions of non-RGB++
    // transactions until hitting the 15s statement timeout.
    let list_sql = format!(
        "WITH ba_rows AS MATERIALIZED ( \
            SELECT ba.ckb_transaction_id, ba.leap_direction, ba.transfer_step, ba.tags \
            FROM bitcoin_annotations ba \
            WHERE {where_sql} \
         ), \
         page_rows AS ( \
            SELECT t.id, t.tx_hash, t.block_id, t.block_number, t.block_timestamp, ba.leap_direction, ba.transfer_step, ba.tags \
            FROM ba_rows ba \
            JOIN ckb_transactions t ON t.id = ba.ckb_transaction_id AND t.tx_status = 2 \
            ORDER BY ({sort_col} + 0) {sort_dir}, t.id DESC \
            LIMIT {per} OFFSET {offset} \
         ) \
         SELECT p.id, p.tx_hash, p.block_id, p.block_number, p.block_timestamp, p.leap_direction, p.transfer_step, p.tags, \
         (SELECT convert_from(bt.txid, 'UTF8') FROM bitcoin_transfers btr JOIN bitcoin_transactions bt ON bt.id = btr.bitcoin_transaction_id WHERE btr.ckb_transaction_id = p.id ORDER BY btr.lock_type ASC LIMIT 1) AS rgb_txid, \
         ((SELECT count(*) FROM bitcoin_vouts bv WHERE bv.ckb_transaction_id = p.id AND bv.op_return = false) - (SELECT count(*) FROM bitcoin_vins bvi WHERE bvi.ckb_transaction_id = p.id)) AS rgb_cell_changes \
         FROM page_rows p \
         ORDER BY {outer_sort_col} {sort_dir}, p.id DESC"
    );
    // Match Rails Kaminari `BitcoinAnnotation.where(...).count` without joining all 4
    // `ckb_transactions` partitions, and cache for 15s in Redis.
    let cnt_sql = format!("SELECT count(*) AS c FROM bitcoin_annotations ba WHERE {where_sql}");
    let cnt_cache_key = format!("rust:v2:rgb_txs:count:{ld_cache_key}");
    let cnt_fut = async {
        if let Some(cached) = s.cache_get(&cnt_cache_key).await {
            if let Ok(c) = cached.parse::<i64>() {
                return c;
            }
        }
        let c = count_bound(&s, &cnt_sql, &params).await;
        s.cache_put(&cnt_cache_key, &c.to_string(), 15).await;
        c
    };
    let (rows, total) = tokio::join!(all_bound(&s, &list_sql, &params), cnt_fut);
    let data: Vec<Value> = rows
        .iter()
        .map(|r| {
            serde_json::json!({
                "id": get_i64(r, "id"),
                "tx_hash": r.get("tx_hash").cloned().unwrap_or(Value::Null),
                "block_id": get_i64(r, "block_id"),
                "block_number": get_i64(r, "block_number"),
                "block_timestamp": get_i64(r, "block_timestamp"),
                "leap_direction": enum_name("leap_direction", r.get("leap_direction").unwrap_or(&Value::Null)).unwrap_or_else(|| r.get("leap_direction").cloned().unwrap_or(Value::Null)),
                "transfer_step": enum_name("transfer_step", r.get("transfer_step").unwrap_or(&Value::Null)).unwrap_or_else(|| r.get("transfer_step").cloned().unwrap_or(Value::Null)),
                "rgb_cell_changes": get_i64(r, "rgb_cell_changes"),
                "rgb_txid": r.get("rgb_txid").cloned().unwrap_or(Value::Null),
            })
        })
        .collect();
    json(
        serde_json::json!({"data": {"ckb_transactions": data}, "meta": {"total": total, "page_size": per}}),
    )
}
async fn btc_stats(State(s): State<AppState>, Query(_q): Query<Q>) -> Response {
    let rows = all(&s, "SELECT * FROM bitcoin_statistics ORDER BY timestamp ASC").await;
    let data: Vec<Value> = rows
        .iter()
        .map(|r| {
            let mut m = r.clone();
            if let Ok(id_n) = get_str(r, "id").parse::<i64>() {
                m.insert("id".into(), Value::Number(id_n.into()));
            }
            if let Ok(ts_n) = get_str(r, "timestamp").parse::<i64>() {
                m.insert("timestamp".into(), Value::Number(ts_n.into()));
            }
            Value::Object(m)
        })
        .collect();
    with_cache_control(
        json(v2_data(Value::Array(data))),
        "max-age=900, public, stale-while-revalidate=300, stale-if-error=300",
    )
}
async fn btc_ckb_address_ids(s: &AppState, btc_addr: &str) -> Option<Vec<String>> {
    let rows = all_bound(
        s,
        "SELECT m.ckb_address_id FROM bitcoin_address_mappings m JOIN bitcoin_addresses ba ON ba.id = m.bitcoin_address_id WHERE ba.address_hash = $1",
        &[bytes(btc_addr.as_bytes().to_vec())],
    )
    .await;
    if rows.is_empty() {
        let ba = one_bound(
            s,
            "SELECT id FROM bitcoin_addresses WHERE address_hash = $1 LIMIT 1",
            &[bytes(btc_addr.as_bytes().to_vec())],
        )
        .await;
        ba?;
    }
    Some(
        rows.into_iter()
            .map(|r| get_str(&r, "ckb_address_id"))
            .filter(|x| !x.is_empty())
            .collect(),
    )
}

async fn btc_addr_show(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    let Some(aids) = btc_ckb_address_ids(&s, &id).await else {
        return e2(
            2009,
            "address not found",
            "No address found by given address hash or lock hash",
            404,
        );
    };
    let (unbound_cnt, bound_cnt) = if aids.is_empty() {
        (0_i64, 0_i64)
    } else if let Some(row) = one_bound(
        &s,
        "SELECT COUNT(*) FILTER (WHERE bv.status = 1) AS unbound_cnt, COUNT(*) FILTER (WHERE bv.status = 0) AS bound_cnt FROM bitcoin_vouts bv JOIN cell_outputs_live co ON co.id = bv.cell_output_id WHERE bv.address_id = ANY($1)",
        &[int_list(&aids)],
    )
    .await
    {
        (
            get_str(&row, "unbound_cnt").parse().unwrap_or(0),
            get_str(&row, "bound_cnt").parse().unwrap_or(0),
        )
    } else {
        (0, 0)
    };
    with_cache_control(
        json(serde_json::json!({
            "unbound_live_cells_count": unbound_cnt,
            "bound_live_cells_count": bound_cnt,
        })),
        "max-age=60, public, must-revalidate, stale-while-revalidate=10",
    )
}
async fn btc_addr_rgb_cells(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    const CC: &str = "max-age=60, public, must-revalidate, stale-while-revalidate=10";
    let Some(aids) = btc_ckb_address_ids(&s, &id).await else {
        return e2(
            2009,
            "address not found",
            "No address found by given address hash or lock hash",
            404,
        );
    };
    let (page, per) = match pagination(&q) {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    let offset = (page - 1).max(0) * per;
    let mut rgb_cells = Map::new();
    let total = if aids.is_empty() {
        0
    } else {
        let p_groups = [int_list(&aids), int(per), int(offset)];
        let p_cnt = [int_list(&aids)];
        let (groups, total) = tokio::join!(
            all_bound(
                &s,
                "SELECT bv.bitcoin_transaction_id, bv.\"index\", convert_from(bt.txid, 'UTF8') AS btc_txid \
                 FROM bitcoin_vouts bv \
                 JOIN cell_outputs_live co ON co.id = bv.cell_output_id \
                 LEFT JOIN bitcoin_transactions bt ON bt.id = bv.bitcoin_transaction_id \
                 WHERE bv.address_id = ANY($1) \
                 GROUP BY bv.bitcoin_transaction_id, bv.\"index\", bt.txid \
                 ORDER BY bv.bitcoin_transaction_id DESC, bv.\"index\" ASC \
                 LIMIT $2 OFFSET $3",
                &p_groups,
            ),
            count_bound(
                &s,
                "SELECT count(*) AS c FROM (SELECT 1 FROM bitcoin_vouts bv JOIN cell_outputs_live co ON co.id = bv.cell_output_id WHERE bv.address_id = ANY($1) GROUP BY bv.bitcoin_transaction_id, bv.\"index\") sub",
                &p_cnt,
            ),
        );
        let mut group_cells: Vec<(String, Vec<Map<String, Value>>)> =
            Vec::with_capacity(groups.len());
        let mut flat_cells: Vec<Map<String, Value>> = Vec::new();
        for g in &groups {
            let btx_id: i64 = get_str(g, "bitcoin_transaction_id").parse().unwrap_or(-1);
            let vout_idx: i64 = get_i64(g, "index");
            let btc_txid = get_str(g, "btc_txid");
            let key = format!("[\"{btc_txid}\", {vout_idx}]");
            let cells = all_bound(
                &s,
                "SELECT co.* FROM bitcoin_vouts bv JOIN cell_outputs_live co ON co.id = bv.cell_output_id WHERE bv.bitcoin_transaction_id = $1 AND bv.\"index\" = $2 ORDER BY co.id ASC",
                &[int(btx_id), int(vout_idx)],
            )
            .await;
            flat_cells.extend(cells.iter().cloned());
            group_cells.push((key, cells));
        }
        let enriched_items = crate::v1::serialize_cell_outputs_v1_items(&s, &flat_cells).await;
        let mut enriched_iter = enriched_items.into_iter();
        for (key, cells) in group_cells {
            let serialized: Vec<Value> = cells
                .iter()
                .filter_map(|_| enriched_iter.next())
                .map(|(cid, attrs)| {
                    serde_json::json!({
                        "data": {
                            "id": cid,
                            "type": "cell_output",
                            "attributes": attrs,
                        }
                    })
                })
                .collect();
            rgb_cells.insert(key, Value::Array(serialized));
        }
        total
    };
    with_cache_control(
        json(serde_json::json!({
            "data": { "rgb_cells": Value::Object(rgb_cells) },
            "meta": { "total": total, "page_size": per },
        })),
        CC,
    )
}
async fn btc_addr_udt_accounts(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    let Some(aids) = btc_ckb_address_ids(&s, &id).await else {
        return e2(
            2009,
            "address not found",
            "No address found by given address hash or lock hash",
            404,
        );
    };
    let mut accounts: Vec<Value> = Vec::new();
    if !aids.is_empty() {
        // Mirror BitcoinAddressesController#udt_accounts: where.not(bitcoin_vouts: { status: ["unbound", "binding"] })
        // In SQL, NOT (bv.status IN (1, 2)) excludes rows with NULL bv.status as well.
        let grouped = all_bound(
            &s,
            "SELECT co.cell_type, co.type_hash, COALESCE(SUM(co.udt_amount), 0)::text AS amount FROM cell_outputs_live co JOIN bitcoin_vouts bv ON bv.cell_output_id = co.id WHERE co.address_id = ANY($1) AND co.cell_type IN (3, 15, 17) AND bv.status NOT IN (1, 2) GROUP BY co.cell_type, co.type_hash",
            &[int_list(&aids)],
        )
        .await;
        let type_hashes: Vec<String> = grouped
            .iter()
            .map(|r| get_str(r, "type_hash"))
            .filter(|x| !x.is_empty())
            .collect();
        let udts_map: std::collections::HashMap<String, Map<String, Value>> = if type_hashes.is_empty() {
            std::collections::HashMap::new()
        } else {
            all_bound(
                &s,
                "SELECT type_hash, symbol, decimal, icon_file, udt_type, code_hash, args, hash_type FROM udts WHERE type_hash = ANY($1) AND published = true",
                &[text_list(&type_hashes)],
            )
            .await
            .into_iter()
            .map(|r| (get_str(&r, "type_hash"), r))
            .collect()
        };
        for g in &grouped {
            let th = get_str(g, "type_hash");
            let Some(u) = udts_map.get(&th) else {
                continue;
            };
            let udt_type = enum_name("udt_type", u.get("udt_type").unwrap_or(&Value::Null))
                .unwrap_or_else(|| u.get("udt_type").cloned().unwrap_or(Value::Null));
            let amt_str = get_str(g, "amount");
            let amt_val = amt_str
                .trim_end_matches(".00")
                .trim_end_matches(".0")
                .to_string();
            accounts.push(serde_json::json!({
                "symbol": u.get("symbol").cloned().unwrap_or(Value::Null),
                "decimal": u.get("decimal").cloned().unwrap_or(Value::Null),
                "amount": amt_val,
                "type_hash": th,
                "udt_icon_file": rewrite_udt_icon_file(u.get("icon_file")),
                "udt_type": udt_type,
                "udt_type_script": {
                    "args": u.get("args").cloned().unwrap_or(Value::Null),
                    "code_hash": u.get("code_hash").cloned().unwrap_or(Value::Null),
                    "hash_type": u.get("hash_type").cloned().unwrap_or(Value::Null),
                },
            }));
        }
    }
    with_cache_control(
        json(serde_json::json!({ "data": { "udt_accounts": accounts } })),
        "max-age=60, public, must-revalidate, stale-while-revalidate=10",
    )
}
async fn rgb_live_cells(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    let page: i64 = q
        .get("page")
        .and_then(|v| v.parse().ok())
        .filter(|&n| (1..=MAX_PAGE).contains(&n))
        .unwrap_or(1);
    let per: i64 = q
        .get("page_size")
        .and_then(|v| v.parse().ok())
        .filter(|&n| n >= 1)
        .map(|n: i64| n.min(1000))
        .unwrap_or(10);
    // Mirror RgbLiveCellsController#index: code_hash must be in this network's rgbpp_code_hash list.
    let code_hash = q.get("code_hash").map(|v| v.as_str()).unwrap_or("");
    let allowed = s
        .cfg
        .rgbpp_code_hash
        .iter()
        .any(|h| h.eq_ignore_ascii_case(code_hash));
    let Some(raw_ch) = allowed
        .then(|| hex_bytes(code_hash))
        .flatten()
        .filter(|b| b.len() == 32)
    else {
        return json(serde_json::json!({
            "cells": [],
            "meta": { "total": 0, "page_size": per },
        }));
    };
    let offset = (page - 1).max(0) * per;
    let p_rows = [bytes(raw_ch.clone()), int(per), int(offset)];
    let p_cnt = [bytes(raw_ch)];
    let (rows, total) = tokio::join!(
        all_bound(
            &s,
            "SELECT co.tx_hash, co.cell_index \
             FROM bitcoin_vouts bv \
             JOIN cell_outputs_live co ON co.id = bv.cell_output_id \
             JOIN lock_scripts ls ON ls.id = co.lock_script_id \
             WHERE bv.status = 0 AND bv.op_return = false AND ls.code_hash = $1 \
             ORDER BY bv.id ASC LIMIT $2 OFFSET $3",
            &p_rows,
        ),
        count_bound(
            &s,
            "SELECT count(*) AS c \
             FROM bitcoin_vouts bv \
             JOIN cell_outputs_live co ON co.id = bv.cell_output_id \
             JOIN lock_scripts ls ON ls.id = co.lock_script_id \
             WHERE bv.status = 0 AND bv.op_return = false AND ls.code_hash = $1",
            &p_cnt,
        ),
    );
    let cells: Vec<Value> = rows
        .iter()
        .map(|r| {
            serde_json::json!({
                "tx_hash": r.get("tx_hash").cloned().unwrap_or(Value::Null),
                "cell_index": get_i64(r, "cell_index"),
            })
        })
        .collect();
    json(serde_json::json!({
        "cells": cells,
        "meta": { "total": total, "page_size": per },
    }))
}
async fn rgb_assets_stats(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    // Mirror RgbppAssetsStatistic enums:
    //   enum :network, %i[global ckb btc] -> 0=global, 1=ckb, 2=btc
    //   enum :indicator, %i[ft_count dob_count holders_count transactions_count] -> 0..=3
    let mut conds: Vec<String> = Vec::new();
    let mut params: Vec<ckb_explorer_core::db::Bound> = Vec::new();
    let mut idx = 1usize;
    if let Some(net) = q.get("network").filter(|v| !v.is_empty()) {
        let net_int = match net.as_str() {
            "global" => Some(0),
            "ckb" => Some(1),
            "btc" => Some(2),
            _ => net.parse::<i64>().ok().filter(|n| (0..=2).contains(n)),
        };
        if let Some(n) = net_int {
            conds.push(format!("network = ${idx}"));
            params.push(int(n));
            idx += 1;
        } else {
            conds.push("1 = 0".to_string());
        }
    }
    if let Some(inds) = q.get("indicators").filter(|v| !v.is_empty()) {
        let mut ind_ids: Vec<String> = Vec::new();
        for raw in inds.split(',').map(|x| x.trim()).filter(|x| !x.is_empty()) {
            let mapped = match raw {
                "ft_count" => Some(0),
                "dob_count" => Some(1),
                "holders_count" => Some(2),
                "transactions_count" => Some(3),
                _ => raw.parse::<i64>().ok().filter(|n| (0..=3).contains(n)),
            };
            if let Some(n) = mapped {
                ind_ids.push(n.to_string());
            }
        }
        if !ind_ids.is_empty() {
            conds.push(format!("indicator = ANY(${idx})"));
            params.push(int_list(&ind_ids));
        } else {
            conds.push("1 = 0".to_string());
        }
    }
    let where_sql = if conds.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", conds.join(" AND "))
    };
    let rows = all_bound(
        &s,
        &format!("SELECT indicator, value, network, created_at_unixtimestamp FROM rgbpp_assets_statistics{where_sql} ORDER BY created_at_unixtimestamp ASC"),
        &params,
    )
    .await;
    let data: Vec<Value> = rows
        .iter()
        .map(|r| {
            let ind = match get_str(r, "indicator").as_str() {
                "0" => Value::String("ft_count".into()),
                "1" => Value::String("dob_count".into()),
                "2" => Value::String("holders_count".into()),
                "3" => Value::String("transactions_count".into()),
                other if !other.is_empty() => Value::String(other.to_string()),
                _ => Value::Null,
            };
            let net = match get_str(r, "network").as_str() {
                "0" => Value::String("global".into()),
                "1" => Value::String("ckb".into()),
                "2" => Value::String("btc".into()),
                other if !other.is_empty() => Value::String(other.to_string()),
                _ => Value::Null,
            };
            serde_json::json!({
                "indicator": ind,
                "value": trim_decimal_str(&get_str(r, "value")),
                "network": net,
                "created_at_unixtimestamp": get_str(r, "created_at_unixtimestamp"),
            })
        })
        .collect();
    with_cache_control(
        json(v2_data(Value::Array(data))),
        "max-age=900, public, stale-while-revalidate=300, stale-if-error=300",
    )
}
async fn rgb_top_holders(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    const CC: &str = "max-age=900, public, stale-while-revalidate=300, stale-if-error=300";
    // Mirror RgbTopHoldersController#show: xudt (5) or xudt_compatible (6) only; else empty 404.
    let Some(udt) = one_bound(
        &s,
        "SELECT id, total_amount::text AS total_amount FROM udts WHERE udt_type IN (5, 6) AND type_hash = $1 LIMIT 1",
        &[txt(&id)],
    )
    .await
    else {
        return notfound();
    };
    let uid: i64 = get_str(&udt, "id").parse().unwrap_or(-1);
    let total_amount_dec = get_str(&udt, "total_amount")
        .parse::<bigdecimal::BigDecimal>()
        .unwrap_or_else(|_| bigdecimal::BigDecimal::from(0));
    let total_amount_f: f64 = get_str(&udt, "total_amount").parse::<f64>().unwrap_or(0.0);
    let total_is_zero = total_amount_dec == 0;

    let p1 = [int(uid)];
    let p2 = [int(uid)];
    let (btc_rows, ckb_rows) = tokio::join!(
        all_bound(
            &s,
            "SELECT convert_from(ba.address_hash, 'UTF8') AS holder_addr, SUM(ua.amount)::text AS amount \
             FROM bitcoin_address_mappings bam \
             JOIN bitcoin_addresses ba ON ba.id = bam.bitcoin_address_id \
             JOIN udt_accounts ua ON ua.address_id = bam.ckb_address_id \
             WHERE ua.udt_id = $1 AND ua.amount > 0 \
             GROUP BY bam.bitcoin_address_id, ba.address_hash \
             ORDER BY SUM(ua.amount) DESC LIMIT 10",
            &p1,
        ),
        all_bound(
            &s,
            "SELECT convert_from(a.address_hash, 'UTF8') AS holder_addr, ua.amount::text AS amount \
             FROM udt_accounts ua \
             JOIN addresses a ON a.id = ua.address_id \
             LEFT JOIN bitcoin_address_mappings bam ON bam.ckb_address_id = ua.address_id \
             WHERE ua.udt_id = $1 AND bam.bitcoin_address_id IS NULL AND ua.amount > 0 \
             ORDER BY ua.amount DESC LIMIT 10",
            &p2,
        ),
    );
    let mut merged: Vec<(bigdecimal::BigDecimal, Value)> =
        Vec::with_capacity(btc_rows.len() + ckb_rows.len());
    let mut push_rows = |rows: &[Map<String, Value>], net: &str| {
        for r in rows {
            let amt_str = trim_decimal_str(&get_str(r, "amount"));
            let amt_dec = amt_str
                .parse::<bigdecimal::BigDecimal>()
                .unwrap_or_else(|_| bigdecimal::BigDecimal::from(0));
            let amt_f: f64 = amt_str.parse::<f64>().unwrap_or(0.0);
            let ratio = if total_is_zero || total_amount_f == 0.0 {
                "0".to_string()
            } else {
                format!("{:.5}", amt_f / total_amount_f)
            };
            merged.push((
                amt_dec,
                serde_json::json!({
                    "address_hash": get_str(r, "holder_addr"),
                    "amount": amt_str,
                    "position_ratio": ratio,
                    "network": net,
                }),
            ));
        }
    };
    push_rows(&btc_rows, "btc");
    push_rows(&ckb_rows, "ckb");
    merged.sort_by(|a, b| b.0.cmp(&a.0));
    let top10: Vec<Value> = merged.into_iter().take(10).map(|(_, v)| v).collect();
    with_cache_control(json(v2_data(Value::Array(top10))), CC)
}
async fn udt_hourly_index(State(s): State<AppState>, Query(_q): Query<Q>) -> Response {
    const CC: &str = "max-age=900, public, stale-while-revalidate=300, stale-if-error=300";
    const CACHE_KEY: &str = "rust:v2:udt_hourly_statistics:v2";
    if let Some(cached) = s.cache_get(CACHE_KEY).await {
        if let Ok(v) = serde_json::from_str::<Value>(&cached) {
            return with_cache_control(json(v), CC);
        }
    }
    let rows = all(
        &s,
        "SELECT created_at_unixtimestamp, COALESCE(SUM(ckb_transactions_count), 0)::bigint::text AS ckb_transactions_count, COALESCE(SUM(holders_count), 0)::bigint::text AS holders_count FROM udt_hourly_statistics GROUP BY created_at_unixtimestamp ORDER BY created_at_unixtimestamp DESC",
    )
    .await;
    let data: Vec<Value> = rows
        .iter()
        .map(|r| {
            serde_json::json!({
                "ckb_transactions_count": get_str(r, "ckb_transactions_count"),
                "holders_count": get_str(r, "holders_count"),
                "created_at_unixtimestamp": get_str(r, "created_at_unixtimestamp"),
            })
        })
        .collect();
    let payload = v2_data(Value::Array(data));
    if !rows.is_empty() {
        s.cache_put(CACHE_KEY, &payload.to_string(), 300).await;
    }
    with_cache_control(json(payload), CC)
}
async fn udt_hourly_show(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    const CC: &str = "max-age=900, public, stale-while-revalidate=300, stale-if-error=300";
    // Mirror UdtHourlyStatisticsController#show: must exist and be published=true (else 404).
    let udt = if id.starts_with("0x") {
        one_bound(
            &s,
            "SELECT id FROM udts WHERE type_hash = $1 AND published = true LIMIT 1",
            &[txt(&id)],
        )
        .await
    } else if let Ok(num_id) = id.parse::<i64>() {
        one_bound(
            &s,
            "SELECT id FROM udts WHERE id = $1 AND published = true LIMIT 1",
            &[int(num_id)],
        )
        .await
    } else {
        None
    };
    let Some(u) = udt else {
        return notfound();
    };
    let uid: i64 = get_str(&u, "id").parse().unwrap_or(-1);
    let rows = all_bound(
        &s,
        "SELECT ckb_transactions_count, amount, holders_count, created_at_unixtimestamp FROM udt_hourly_statistics WHERE udt_id = $1 ORDER BY created_at_unixtimestamp ASC",
        &[int(uid)],
    )
    .await;
    let data: Vec<Value> = rows
        .iter()
        .map(|r| {
            serde_json::json!({
                "ckb_transactions_count": get_str(r, "ckb_transactions_count"),
                "amount": get_str(r, "amount"),
                "holders_count": get_str(r, "holders_count"),
                "created_at_unixtimestamp": get_str(r, "created_at_unixtimestamp"),
            })
        })
        .collect();
    with_cache_control(json(v2_data(Value::Array(data))), CC)
}

// ---------- Scripts ----------
async fn scripts_index(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    let (page, per) = match pagination(&q) {
        Ok(v) => (v.0, v.1),
        Err(e) => return err(e),
    };
    let mut conds = vec!["c.verified = true".to_string()];
    if let Some(st) = q.get("script_type") {
        if st.contains("lock") {
            conds.push("c.is_lock_script = true".to_string());
        }
        if st.contains("type") {
            conds.push("c.is_type_script = true".to_string());
        }
    }
    if let Some(notes) = q.get("notes").filter(|v| !v.is_empty()) {
        let mut note_conds: Vec<&str> = Vec::new();
        for note in notes.split(',') {
            match note.trim() {
                "ownerless_cell" => note_conds.push("c.is_zero_lock = true"),
                "deprecated" => note_conds.push("c.deprecated = true"),
                "rfc" => note_conds.push("(c.rfc IS NOT NULL AND c.rfc <> '')"),
                "website" => note_conds.push("(c.website IS NOT NULL AND c.website <> '')"),
                "open_source" => {
                    note_conds.push("(c.source_url IS NOT NULL AND c.source_url <> '')")
                }
                _ => {}
            }
        }
        if !note_conds.is_empty() {
            conds.push(format!("({})", note_conds.join(" OR ")));
        }
    }
    let sort_raw = q.get("sort").map(|x| x.as_str()).unwrap_or("timestamp.asc");
    let (sort_col, sort_dir) = {
        let mut it = sort_raw.splitn(2, '.');
        let c = match it.next().unwrap_or("timestamp") {
            "capacity" => "c.total_referring_cells_capacity",
            "transactions" => "c.ckb_transactions_count",
            _ => "c.deployed_block_timestamp",
        };
        let d = match it.next() {
            Some(o) if o.eq_ignore_ascii_case("desc") => "DESC",
            _ => "ASC",
        };
        (c, d)
    };
    let where_sql = conds.join(" AND ");
    let offset = (page - 1).max(0) * per;
    let list_sql = format!(
        "SELECT c.* FROM contracts c JOIN cell_outputs_live co ON co.id = c.deployed_cell_output_id WHERE {where_sql} ORDER BY {sort_col} {sort_dir} LIMIT {per} OFFSET {offset}"
    );
    let cnt_sql = format!(
        "SELECT count(*) AS c FROM contracts c JOIN cell_outputs_live co ON co.id = c.deployed_cell_output_id WHERE {where_sql}"
    );
    let (rows, total) = tokio::join!(all(&s, &list_sql), count_sql(&s, &cnt_sql));
    let data: Vec<Value> = rows
        .iter()
        .map(|r| {
            let dep_type = r
                .get("dep_type")
                .and_then(|v| enum_name("dep_type", v).or_else(|| Some(v.clone())))
                .unwrap_or(Value::Null);
            let ts_val = get_str(r, "deployed_block_timestamp")
                .parse::<i64>()
                .map(|n| Value::Number(n.into()))
                .unwrap_or_else(|_| r.get("deployed_block_timestamp").cloned().unwrap_or(Value::Null));
            serde_json::json!({
                "type_hash": r.get("type_hash").cloned().unwrap_or(Value::Null),
                "data_hash": r.get("data_hash").cloned().unwrap_or(Value::Null),
                "hash_type": r.get("hash_type").cloned().unwrap_or(Value::Null),
                "dep_type": dep_type,
                "name": r.get("name").cloned().unwrap_or(Value::Null),
                "is_type_script": r.get("is_type_script").cloned().unwrap_or(Value::Null),
                "is_lock_script": r.get("is_lock_script").cloned().unwrap_or(Value::Null),
                "is_zero_lock": r.get("is_zero_lock").cloned().unwrap_or(Value::Null),
                "deprecated": r.get("deprecated").cloned().unwrap_or(Value::Null),
                "deployed_block_timestamp": ts_val,
                "total_referring_cells_capacity": get_str(r, "total_referring_cells_capacity"),
                "rfc": r.get("rfc").cloned().unwrap_or(Value::Null),
                "website": r.get("website").cloned().unwrap_or(Value::Null),
                "source_url": r.get("source_url").cloned().unwrap_or(Value::Null),
            })
        })
        .collect();
    json(serde_json::json!({"data": data, "meta": {"total": total, "page_size": per}}))
}
async fn find_contracts(s: &AppState, q: &Q) -> Vec<Map<String, Value>> {
    let ht = q.get("hash_type").cloned().unwrap_or_default();
    let ch = q.get("code_hash").cloned().unwrap_or_default();
    if ch.is_empty() {
        return vec![];
    }
    let col = match ht.as_str() {
        "data" | "data1" | "data2" => "data_hash",
        "type" => "type_hash",
        _ => return vec![],
    };
    all_bound(
        s,
        &format!("SELECT * FROM contracts WHERE {col} = ANY($1) LIMIT 100"),
        &[bytes_list(hash_bytea_variants(&ch))],
    )
    .await
}
async fn script_general(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    let cs = find_contracts(&s, &q).await;
    if cs.is_empty() {
        return notfound();
    }
    let mut data: Vec<Value> = Vec::new();
    for r in &cs {
        let deployed_id: i64 = get_str(r, "deployed_cell_output_id").parse().unwrap_or(-1);
        let deployed = one_bound(
            &s,
            "SELECT capacity, status FROM cell_outputs WHERE id = $1 LIMIT 1",
            &[int(deployed_id)],
        )
        .await;
        let capacity_deployed = {
            let raw = deployed
                .as_ref()
                .map(|d| get_str(d, "capacity"))
                .unwrap_or_else(|| "0".into());
            trim_decimal_str(&raw)
        };
        let is_dead = deployed
            .as_ref()
            .map(|d| get_i64(d, "status") == 1)
            .unwrap_or(false);
        let ccid: i64 = get_str(r, "contract_cell_id").parse().unwrap_or(-1);
        let out_point = one_bound(
            &s,
            "SELECT tx_hash, cell_index FROM cell_outputs WHERE id = $1 LIMIT 1",
            &[int(ccid)],
        )
        .await
        .map(|c| Value::String(format!("{}-{}", get_str(&c, "tx_hash"), get_i64(&c, "cell_index"))))
        .unwrap_or(Value::Null);
        let dep_type = r
            .get("dep_type")
            .and_then(|v| enum_name("dep_type", v).or_else(|| Some(v.clone())))
            .unwrap_or(Value::Null);
        let tx_cnt = get_str(r, "ckb_transactions_count")
            .parse::<i64>()
            .map(|n| Value::Number(n.into()))
            .unwrap_or_else(|_| r.get("ckb_transactions_count").cloned().unwrap_or(Value::Null));
        let ref_cnt = get_str(r, "referring_cells_count")
            .parse::<i64>()
            .map(|n| Value::Number(n.into()))
            .unwrap_or_else(|_| r.get("referring_cells_count").cloned().unwrap_or(Value::Null));
        data.push(serde_json::json!({
            "name": r.get("name").cloned().unwrap_or(Value::Null), "type_hash": r.get("type_hash").cloned().unwrap_or(Value::Null),
            "data_hash": r.get("data_hash").cloned().unwrap_or(Value::Null), "hash_type": r.get("hash_type").cloned().unwrap_or(Value::Null),
            "is_lock_script": r.get("is_lock_script").cloned().unwrap_or(Value::Null), "is_type_script": r.get("is_type_script").cloned().unwrap_or(Value::Null),
            "rfc": r.get("rfc").cloned().unwrap_or(Value::Null), "website": r.get("website").cloned().unwrap_or(Value::Null),
            "description": r.get("description").cloned().unwrap_or(Value::Null), "deprecated": r.get("deprecated").cloned().unwrap_or(Value::Null),
            "verified": r.get("verified").cloned().unwrap_or(Value::Null), "source_url": r.get("source_url").cloned().unwrap_or(Value::Null),
            "capacity_of_deployed_cells": capacity_deployed, "capacity_of_referring_cells": get_str(r, "total_referring_cells_capacity"),
            "count_of_transactions": tx_cnt,
            "count_of_referring_cells": ref_cnt,
            "script_out_point": out_point, "dep_type": dep_type,
            "is_zero_lock": r.get("is_zero_lock").cloned().unwrap_or(Value::Null), "is_deployed_cell_dead": is_dead,
        }));
    }
    let resp = json(serde_json::json!({"data": data}));
    with_cache_control(
        resp,
        "max-age=15, public, must-revalidate, stale-while-revalidate=5",
    )
}

fn cell_pick(m: &Map<String, Value>) -> Value {
    let mut o = match pickv(
        m,
        &[
            "id",
            "capacity",
            "ckb_transaction_id",
            "created_at",
            "updated_at",
            "status",
            "cell_type",
            "address_id",
            "block_id",
            "tx_hash",
            "cell_index",
            "consumed_by_id",
            "data_size",
            "occupied_capacity",
            "block_timestamp",
            "consumed_block_timestamp",
            "type_hash",
            "udt_amount",
            "dao",
            "lock_script_id",
            "type_script_id",
        ],
    ) {
        Value::Object(x) => x,
        _ => serde_json::Map::new(),
    };
    map_enums(&mut o);
    for col in [
        "id",
        "ckb_transaction_id",
        "address_id",
        "block_id",
        "consumed_by_id",
        "occupied_capacity",
        "block_timestamp",
        "consumed_block_timestamp",
        "lock_script_id",
        "type_script_id",
    ] {
        if let Some(Value::String(st)) = o.get(col) {
            if let Ok(n) = st.parse::<i64>() {
                o.insert(col.into(), Value::Number(n.into()));
            }
        }
    }
    Value::Object(o)
}
async fn script_tx_item(s: &AppState, r: &Map<String, Value>) -> Value {
    let txid: i64 = get_str(r, "id").parse().unwrap_or(-1);
    let p_txid = [int(txid)];
    let (ins, outs, (_wits_str, deps, hdeps), wit_rows) = tokio::join!(
        crate::v1::display_cells_pub(s, r, true),
        crate::v1::display_cells_pub(s, r, false),
        crate::v1::tx_detail_parts(s, r),
        all_bound(
            s,
            "SELECT id, encode(data, 'hex') AS d, ckb_transaction_id, \"index\" FROM witnesses WHERE ckb_transaction_id = $1 ORDER BY \"index\" ASC",
            &p_txid,
        ),
    );
    let wits = Value::Array(
        wit_rows
            .iter()
            .map(|w| {
                serde_json::json!({
                    "id": get_i64(w, "id"),
                    "data": format!("0x{}", get_str(w, "d")),
                    "ckb_transaction_id": get_i64(w, "ckb_transaction_id"),
                    "index": get_i64(w, "index"),
                })
            })
            .collect(),
    );
    let int_val = |m: &Map<String, Value>, col: &str| -> Value {
        match m.get(col) {
            Some(Value::Number(n)) => Value::Number(n.clone()),
            Some(Value::String(st)) => st
                .parse::<i64>()
                .map(|n| Value::Number(n.into()))
                .unwrap_or_else(|_| Value::String(st.clone())),
            Some(v) => v.clone(),
            None => Value::Null,
        }
    };
    let id_list = |rows: Vec<Map<String, Value>>, col: &str| -> Value {
        Value::Array(rows.iter().map(|x| int_val(x, col)).collect())
    };
    let contained_address_ids = id_list(
        all_bound(
            s,
            "SELECT DISTINCT address_id FROM account_books WHERE ckb_transaction_id = $1",
            &[int(txid)],
        )
        .await,
        "address_id",
    );
    let contained_udt_ids = id_list(
        all_bound(
            s,
            "SELECT udt_id FROM udt_transactions WHERE ckb_transaction_id = $1",
            &[int(txid)],
        )
        .await,
        "udt_id",
    );
    let dao_address_ids = id_list(
        all_bound(
            s,
            "SELECT DISTINCT address_id FROM dao_events WHERE ckb_transaction_id = $1",
            &[int(txid)],
        )
        .await,
        "address_id",
    );
    let udt_address_ids = id_list(
        all_bound(
            s,
            "SELECT address_id FROM address_udt_transactions WHERE ckb_transaction_id = $1",
            &[int(txid)],
        )
        .await,
        "address_id",
    );
    let (is_rgb, has_btc_vout, rgb_txid, _rgb_step) = crate::v1::tx_rgb_flags_pub(s, txid).await;
    serde_json::json!({
        "id": int_val(r, "id"),
        "tx_hash": r.get("tx_hash").cloned().unwrap_or(Value::Null),
        "block_id": int_val(r, "block_id"),
        "block_number": int_val(r, "block_number"),
        "block_timestamp": int_val(r, "block_timestamp"),
        "transaction_fee": int_val(r, "transaction_fee"),
        "is_cellbase": r.get("is_cellbase").cloned().unwrap_or(Value::Null),
        "header_deps": hdeps, "cell_deps": deps, "witnesses": wits,
        "live_cell_changes": int_val(r, "live_cell_changes"),
        "capacity_involved": int_val(r, "capacity_involved"),
        "contained_address_ids": contained_address_ids,
        "tags": r.get("tags").cloned().unwrap_or(Value::Null),
        "contained_udt_ids": contained_udt_ids,
        "dao_address_ids": dao_address_ids,
        "udt_address_ids": udt_address_ids,
        "bytes": int_val(r, "bytes"),
        "tx_status": match r.get("tx_status") { Some(Value::Number(n)) => Value::String(match n.as_i64() { Some(0) => "pending".into(), Some(1) => "proposed".into(), Some(2) => "committed".into(), Some(3) => "rejected".into(), _ => "committed".into() }), other => other.cloned().unwrap_or(Value::Null) },
        "display_inputs": ins, "display_outputs": outs,
        "is_rgb_transaction": is_rgb, "is_btc_time_lock": has_btc_vout, "rgb_txid": rgb_txid,
    })
}

async fn script_txs(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    let cs = find_contracts(&s, &q).await;
    if cs.is_empty() {
        return notfound();
    }
    let (page, per) = match pagination(&q) {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    let deployed_ids: Vec<String> = cs
        .iter()
        .map(|r| get_str(r, "deployed_cell_output_id"))
        .filter(|x| !x.is_empty())
        .collect();
    let mut cell_ids: Vec<String> = if deployed_ids.is_empty() {
        vec![]
    } else {
        all_bound(
            &s,
            "SELECT DISTINCT contract_cell_id FROM cell_deps_out_points WHERE deployed_cell_output_id = ANY($1) AND contract_cell_id IS NOT NULL",
            &[int_list(&deployed_ids)],
        )
        .await
        .iter()
        .map(|r| get_str(r, "contract_cell_id"))
        .filter(|x| !x.is_empty())
        .collect()
    };
    if cell_ids.is_empty() {
        cell_ids = cs
            .iter()
            .map(|r| get_str(r, "contract_cell_id"))
            .filter(|x| !x.is_empty())
            .collect();
    }
    if cell_ids.is_empty() {
        return json(
            serde_json::json!({"data": {"ckb_transactions": [], "meta": {"total": 0, "page_size": per}}}),
        );
    }
    let limit = s.cfg.query_default_limit.max(1);
    let restrict = q.get("restrict").map(|v| v.as_str()) == Some("true");
    let offset_i64 = (page - 1).max(0).saturating_mul(per.max(0));
    let per_i64 = per.max(0);
    // Fetch committed tx IDs in ONE zero-sort LATERAL scan per `contract_cell_id`
    // using `index_on_cell_dependencies_contract_cell_block_tx (contract_cell_id, block_number DESC, tx_index DESC)`.
    // Filtering `block_number IS NOT NULL` + `DESC` (instead of `DESC NULLS LAST`) lets PostgreSQL
    // read the index in order and stop at `LIMIT`, avoiding a 10s+ full sort of all contract txs.
    //
    // When `restrict=false` and the requested page ends before `limit` (the common case, e.g.
    // `page=1&page_size=10` vs `limit=500`), only fetch `offset + per` heap rows per
    // `contract_cell_id` (50x fewer random heap reads on cold pages) and compute `meta.total`
    // (capped at `limit`) via an Index-Only Scan on `index_on_cell_dependencies_contract_cell_block_tx`.
    const TOP_CD_SQL: &str = "\
        SELECT cd.ckb_transaction_id \
        FROM UNNEST($1::bigint[]) AS cc(cid) \
        CROSS JOIN LATERAL ( \
            SELECT ckb_transaction_id, block_number, tx_index \
            FROM cell_dependencies \
            WHERE contract_cell_id = cc.cid \
              AND block_number IS NOT NULL \
            ORDER BY block_number DESC, tx_index DESC \
            LIMIT $2 \
        ) cd \
        ORDER BY cd.block_number DESC, cd.tx_index DESC \
        LIMIT $2";
    const TOP_CD_RESTRICT_SQL: &str = "\
        SELECT cd.ckb_transaction_id \
        FROM UNNEST($1::bigint[]) AS cc(cid) \
        CROSS JOIN LATERAL ( \
            SELECT ckb_transaction_id, block_number, tx_index \
            FROM cell_dependencies \
            WHERE contract_cell_id = cc.cid \
              AND block_number IS NOT NULL \
              AND is_used = true \
            ORDER BY block_number DESC, tx_index DESC \
            LIMIT $2 \
        ) cd \
        ORDER BY cd.block_number DESC, cd.tx_index DESC \
        LIMIT $2";
    const COUNT_CD_SQL: &str = "\
        SELECT COUNT(*)::bigint AS c FROM ( \
            SELECT 1 \
            FROM UNNEST($1::bigint[]) AS cc(cid) \
            CROSS JOIN LATERAL ( \
                SELECT 1 \
                FROM cell_dependencies \
                WHERE contract_cell_id = cc.cid \
                  AND block_number IS NOT NULL \
                ORDER BY block_number DESC, tx_index DESC \
                LIMIT $2 \
            ) cd \
            LIMIT $2 \
        ) t";

    let cell_ids_param = int_list(&cell_ids);
    let (total, page_tx_ids): (i64, Vec<String>) = if !restrict && offset_i64 >= limit {
        // Page lies past the `query_default_limit` cap: skip heap fetches and count via Index-Only Scan.
        let total = count_bound(&s, COUNT_CD_SQL, &[cell_ids_param, int(limit)]).await;
        (total, vec![])
    } else if !restrict && offset_i64.saturating_add(per_i64) < limit {
        let fetch_limit = offset_i64.saturating_add(per_i64).max(1);
        let top_cd_rows = all_bound(&s, TOP_CD_SQL, &[cell_ids_param.clone(), int(fetch_limit)]).await;
        let top_tx_ids: Vec<String> = top_cd_rows
            .iter()
            .map(|r| get_str(r, "ckb_transaction_id"))
            .filter(|x| !x.is_empty())
            .collect();
        let total = if (top_tx_ids.len() as i64) < fetch_limit {
            top_tx_ids.len() as i64
        } else {
            count_bound(&s, COUNT_CD_SQL, &[cell_ids_param, int(limit)]).await
        };
        let offset = offset_i64 as usize;
        let per_usize = per_i64 as usize;
        let page_tx_ids = if offset < top_tx_ids.len() {
            top_tx_ids[offset..(offset + per_usize).min(top_tx_ids.len())].to_vec()
        } else {
            vec![]
        };
        (total, page_tx_ids)
    } else {
        let sql = if restrict { TOP_CD_RESTRICT_SQL } else { TOP_CD_SQL };
        let top_cd_rows = all_bound(&s, sql, &[cell_ids_param, int(limit)]).await;
        let top_tx_ids: Vec<String> = top_cd_rows
            .iter()
            .map(|r| get_str(r, "ckb_transaction_id"))
            .filter(|x| !x.is_empty())
            .collect();
        let total = top_tx_ids.len() as i64;
        let offset = offset_i64 as usize;
        let per_usize = per_i64 as usize;
        let page_tx_ids = if offset < top_tx_ids.len() {
            top_tx_ids[offset..(offset + per_usize).min(top_tx_ids.len())].to_vec()
        } else {
            vec![]
        };
        (total, page_tx_ids)
    };
    let rows = if page_tx_ids.is_empty() {
        vec![]
    } else {
        let fetched = all_bound(
            &s,
            "SELECT * FROM ckb_transactions WHERE id = ANY($1) AND tx_status = 2",
            &[int_list(&page_tx_ids)],
        )
        .await;
        let by_id: std::collections::HashMap<String, Map<String, Value>> = fetched
            .into_iter()
            .map(|r| (get_str(&r, "id"), r))
            .collect();
        page_tx_ids
            .iter()
            .filter_map(|id| by_id.get(id).cloned())
            .collect()
    };
    let mut items = Vec::new();
    for r in &rows {
        items.push(script_tx_item(&s, r).await);
    }
    json(
        serde_json::json!({"data": {"ckb_transactions": items, "meta": {"total": total, "page_size": per}}}),
    )
}
async fn script_cells(s: AppState, q: Q, deployed: bool) -> Response {
    let cs = find_contracts(&s, &q).await;
    if cs.is_empty() {
        return notfound();
    }
    let (page, per) = match pagination(&q) {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    const ZERO_LOCK_HASH: &str =
        "0x0000000000000000000000000000000000000000000000000000000000000000";
    if deployed {
        if cs.len() == 1 && get_str(&cs[0], "type_hash") == ZERO_LOCK_HASH {
            let resp = json(
                serde_json::json!({"data": {"deployed_cells": [], "meta": {"total": 0, "page_size": per}}}),
            );
            return with_cache_control(
                resp,
                "max-age=15, public, must-revalidate, stale-while-revalidate=5",
            );
        }
        let ids: Vec<String> = cs
            .iter()
            .map(|r| get_str(r, "deployed_cell_output_id"))
            .filter(|x| !x.is_empty())
            .collect();
        let list_sql = format!(
            "SELECT * FROM cell_outputs WHERE id = ANY($1) ORDER BY id DESC LIMIT {} OFFSET {}",
            per,
            (page - 1).max(0) * per
        );
        let p1 = [int_list(&ids)];
        let p2 = [int_list(&ids)];
        let (rows_res, total_opt) = tokio::join!(
            try_all_bound(&s, &list_sql, &p1),
            count_bound_opt(&s, "SELECT count(*) AS c FROM cell_outputs WHERE id = ANY($1)", &p2),
        );
        let (rows, total) = match (rows_res, total_opt) {
            (Ok(rows), Some(total)) => (rows, total),
            (rows_res, total_opt) => {
                tracing::warn!(
                    rows_ok = rows_res.is_ok(),
                    total_ok = total_opt.is_some(),
                    "scripts/deployed_cells query failed (not caching)"
                );
                return e2(
                    500,
                    "Internal Server Error",
                    "Failed to query deployed cells",
                    500,
                );
            }
        };
        let resp = json(
            serde_json::json!({"data": {"deployed_cells": rows.iter().map(cell_pick).collect::<Vec<_>>(), "meta": {"total": total, "page_size": per}}}),
        );
        return with_cache_control(
            resp,
            "max-age=15, public, must-revalidate, stale-while-revalidate=5",
        );
    }
    // Referring cells: mirrors Contract.referring_cells_query + ScriptsController#referring_cells.
    // Inline strictly validated 32-byte hex literals (like CkbUtils.hexes_to_bins_sql) so PG uses
    // exact MCV selectivity for rare lock hashes (e.g. zero-lock) instead of scanning all live cells.
    let mut lock_lits: Vec<String> = Vec::new();
    let mut type_lits: Vec<String> = Vec::new();
    for c in &cs {
        let is_lock = c
            .get("is_lock_script")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let is_type = c
            .get("is_type_script")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        for field in ["type_hash", "data_hash"] {
            let h = get_str(c, field);
            if let Some(raw) = hex_bytes(&h).filter(|b| b.len() == 32) {
                let lit = format!("E'\\\\x{}'::bytea", hex::encode(raw));
                if is_lock {
                    if !lock_lits.contains(&lit) {
                        lock_lits.push(lit);
                    }
                } else if is_type && !type_lits.contains(&lit) {
                    type_lits.push(lit);
                }
            }
        }
    }
    // Optional address_hash filter (ScriptsController#referring_cells lines 96-99).
    let mut addr_ids: Option<Vec<String>> = None;
    if let Some(ah) = q.get("address_hash").filter(|v| !v.is_empty()) {
        match crate::v1::find_addresses(&s, ah).await {
            Ok(addrs) if !addrs.is_empty() => {
                addr_ids = Some(addrs.iter().map(|a| get_str(a, "id")).collect());
            }
            _ => {
                let resp = json(
                    serde_json::json!({"data": {"referring_cells": [], "meta": {"total": 0, "page_size": per}}}),
                );
                return with_cache_control(
                    resp,
                    "max-age=15, public, must-revalidate, stale-while-revalidate=5",
                );
            }
        }
    }
    // Optional args filter (ScriptsController#referring_cells lines 92-95).
    let args_ts_id: Option<i64> = if let Some(args_val) = q.get("args").filter(|v| !v.is_empty()) {
        one_bound(
            &s,
            "SELECT id FROM type_scripts WHERE args = $1 LIMIT 1",
            &[txt(args_val)],
        )
        .await
        .and_then(|r| get_str(&r, "id").parse::<i64>().ok())
    } else {
        None
    };

    let limit = s.cfg.query_default_limit.max(1);
    let offset = (page - 1).max(0) * per;
    let (rows, total) = if lock_lits.is_empty() && type_lits.is_empty() && args_ts_id.is_none() {
        (vec![], 0)
    } else {
        let mut joins = String::new();
        let mut contract_conds: Vec<String> = Vec::new();
        let use_left = args_ts_id.is_some();
        let join_kw = if use_left { "LEFT JOIN" } else { "JOIN" };
        if !lock_lits.is_empty() {
            joins.push_str(&format!(" {join_kw} lock_scripts ls ON ls.id = co.lock_script_id"));
            contract_conds.push(format!("ls.code_hash IN ({})", lock_lits.join(", ")));
        }
        if !type_lits.is_empty() {
            joins.push_str(&format!(" {join_kw} type_scripts ts ON ts.id = co.type_script_id"));
            contract_conds.push(format!("ts.code_hash IN ({})", type_lits.join(", ")));
        }
        let mut params: Vec<ckb_explorer_core::db::Bound> = Vec::new();
        let mut idx = 1usize;
        let mut top_conds: Vec<String> = Vec::new();
        match (contract_conds.is_empty(), args_ts_id) {
            (false, Some(tsid)) => {
                top_conds.push(format!(
                    "(({}) OR co.type_script_id = ${idx})",
                    contract_conds.join(" AND ")
                ));
                params.push(int(tsid));
                idx += 1;
            }
            (false, None) => {
                top_conds.push(contract_conds.join(" AND "));
            }
            (true, Some(tsid)) => {
                top_conds.push(format!("co.type_script_id = ${idx}"));
                params.push(int(tsid));
                idx += 1;
            }
            (true, None) => {}
        }
        if let Some(aids) = addr_ids {
            top_conds.push(format!("co.address_id = ANY(${idx})"));
            params.push(int_list(&aids));
            let _ = idx;
        }
        let where_sql = top_conds.join(" AND ");
        // Two-step capped lookup:
        // 1) Count up to `limit + 1` WITHOUT `ORDER BY` so PG uses an Index-Only Scan on
        //    `cell_outputs_live_{lock,type}_script_id_idx` (~2ms) instead of walking all
        //    millions of live cells backwards by `block_timestamp DESC` on rare scripts
        //    (e.g., zero-lock has 475 live cells, which previously timed out at 15s cold).
        // 2) If `probe_cnt <= limit` (rare script), suppress `block_timestamp` index ordering
        //    with `(co.block_timestamp + 0)` so PG fetches and sorts only the <=500 matching
        //    rows. If `probe_cnt > limit` (common script like secp256k1), let PG walk
        //    `block_timestamp DESC` stopping after just `offset + eff_per` rows.
        let probe_limit = limit.saturating_add(1);
        let probe_sql = format!(
            "SELECT count(*) AS c FROM (SELECT 1 FROM cell_outputs_live co{joins} WHERE {where_sql} LIMIT {probe_limit}) sub"
        );
        let Some(probe_cnt) = count_bound_opt(&s, &probe_sql, &params).await else {
            tracing::warn!("scripts/referring_cells count probe failed (not caching)");
            return e2(
                500,
                "Internal Server Error",
                "Failed to query referring cells",
                500,
            );
        };
        let total = probe_cnt.min(limit);
        if total == 0 || offset >= total {
            (vec![], total)
        } else {
            let eff_per = per.min(total - offset);
            let order_expr = if probe_cnt <= limit {
                "(co.block_timestamp + 0) DESC, co.cell_index DESC"
            } else {
                "co.block_timestamp DESC, co.cell_index DESC"
            };
            let list_sql = format!(
                "SELECT co.* FROM cell_outputs_live co{joins} WHERE {where_sql} ORDER BY {order_expr} LIMIT {eff_per} OFFSET {offset}"
            );
            match try_all_bound(&s, &list_sql, &params).await {
                Ok(rows) => (rows, total),
                Err(err) => {
                    tracing::warn!(error = %err, "scripts/referring_cells list query failed (not caching)");
                    return e2(
                        500,
                        "Internal Server Error",
                        "Failed to query referring cells",
                        500,
                    );
                }
            }
        }
    };
    let resp = json(
        serde_json::json!({"data": {"referring_cells": rows.iter().map(cell_pick).collect::<Vec<_>>(), "meta": {"total": total, "page_size": per}}}),
    );
    with_cache_control(
        resp,
        "max-age=15, public, must-revalidate, stale-while-revalidate=5",
    )
}

// ---------- Fiber ----------
async fn fiber_graph_nodes(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    let (page, per) = match pagination(&q) {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    let offset = (page - 1).max(0) * per;
    let (rows, total) = if let Some(search) = q.get("q").filter(|v| !v.is_empty()) {
        let pat = format!("%{}%", escape_like(&search.to_lowercase()));
        let p1 = [txt(&pat)];
        let p2 = [txt(&pat)];
        let sql = format!("SELECT * FROM fiber_graph_nodes WHERE LOWER(node_name) LIKE $1 ESCAPE '\\' OR LOWER(node_id) LIKE $1 ESCAPE '\\' OR LOWER(peer_id) LIKE $1 ESCAPE '\\' ORDER BY id DESC LIMIT {per} OFFSET {offset}");
        tokio::join!(
            all_bound(&s, &sql, &p1),
            count_bound(
                &s,
                "SELECT count(*) AS c FROM fiber_graph_nodes WHERE LOWER(node_name) LIKE $1 ESCAPE '\\' OR LOWER(node_id) LIKE $1 ESCAPE '\\' OR LOWER(peer_id) LIKE $1 ESCAPE '\\'",
                &p2,
            ),
        )
    } else {
        let sql = format!("SELECT * FROM fiber_graph_nodes ORDER BY id DESC LIMIT {per} OFFSET {offset}");
        tokio::join!(
            all(&s, &sql),
            count_sql(&s, "SELECT count(*) FROM fiber_graph_nodes"),
        )
    };
    let mut items = Vec::with_capacity(rows.len());
    for r in &rows {
        items.push(fiber_node_item(&s, r, true).await);
    }
    json(
        serde_json::json!({"data": {"fiber_graph_nodes": items}, "meta": {"total": total, "page_size": per}}),
    )
}
async fn fiber_node_addresses(State(s): State<AppState>) -> Response {
    let rows = all(
        &s,
        "SELECT node_id, addresses FROM fiber_graph_nodes WHERE deleted_at IS NULL",
    )
    .await;
    let mut data: Vec<Value> = Vec::new();
    for r in &rows {
        let nid = get_str(r, "node_id");
        data.push(serde_json::json!({"node_id": r.get("node_id").cloned().unwrap_or(Value::Null), "addresses": r.get("addresses").cloned().unwrap_or(Value::Null), "connections": connected_node_ids(&s, &nid).await}));
    }
    json(serde_json::json!({"data": data}))
}
async fn fiber_graph_node_show(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    match one_bound(
        &s,
        "SELECT * FROM fiber_graph_nodes WHERE node_id = $1 LIMIT 1",
        &[txt(&id)],
    )
    .await
    {
        Some(r) => json(serde_json::json!({"data": fiber_node_item(&s, &r, false).await})),
        None => e2(
            2013,
            "fiber graph node not found",
            "No graph node found by given node id",
            404,
        ),
    }
}
fn format_fiber_update_info(v: Option<&Value>) -> Value {
    crate::shaping::hash_value_to_s(v.cloned().unwrap_or(Value::Null))
}

async fn build_fiber_channel_tx_infos(
    s: &AppState,
    rows: &[Map<String, Value>],
) -> (
    std::collections::HashMap<i64, Value>,
    std::collections::HashMap<i64, Value>,
    std::collections::HashMap<i64, Value>,
) {
    let mut tx_ids: Vec<String> = Vec::new();
    let mut cell_ids: Vec<String> = Vec::new();
    let mut udt_ids: Vec<String> = Vec::new();
    let mut closed_tx_ids: Vec<String> = Vec::new();
    for r in rows {
        let oid = get_str(r, "open_transaction_id");
        if !oid.is_empty() && !tx_ids.contains(&oid) {
            tx_ids.push(oid);
        }
        let cid = get_str(r, "closed_transaction_id");
        if !cid.is_empty() {
            if !tx_ids.contains(&cid) {
                tx_ids.push(cid.clone());
            }
            if !closed_tx_ids.contains(&cid) {
                closed_tx_ids.push(cid);
            }
        }
        let coid = get_str(r, "cell_output_id");
        if !coid.is_empty() && !cell_ids.contains(&coid) {
            cell_ids.push(coid);
        }
        let uid = get_str(r, "udt_id");
        if !uid.is_empty() && !udt_ids.contains(&uid) {
            udt_ids.push(uid);
        }
    }
    let tx_map: std::collections::HashMap<i64, Map<String, Value>> = if tx_ids.is_empty() {
        Default::default()
    } else {
        all_bound(
            s,
            "SELECT id, tx_hash, block_number, block_timestamp FROM ckb_transactions WHERE id = ANY($1) AND tx_status = 2",
            &[int_list(&tx_ids)],
        )
        .await
        .into_iter()
        .map(|r| (get_i64(&r, "id"), r))
        .collect()
    };
    let funding_map: std::collections::HashMap<i64, Map<String, Value>> = if cell_ids.is_empty() {
        Default::default()
    } else {
        all_bound(
            s,
            "SELECT co.id, co.capacity, co.cell_type, co.type_hash, co.udt_amount, convert_from(a.address_hash, 'UTF8') AS addr \
             FROM cell_outputs co LEFT JOIN addresses a ON a.id = co.address_id::bigint \
             WHERE co.id = ANY($1) AND co.status IN (0, 1)",
            &[int_list(&cell_ids)],
        )
        .await
        .into_iter()
        .map(|r| (get_i64(&r, "id"), r))
        .collect()
    };
    let closed_outputs: Vec<Map<String, Value>> = if closed_tx_ids.is_empty() {
        vec![]
    } else {
        all_bound(
            s,
            "SELECT co.ckb_transaction_id, co.capacity, co.cell_type, co.type_hash, co.udt_amount, convert_from(a.address_hash, 'UTF8') AS addr \
             FROM cell_outputs co LEFT JOIN addresses a ON a.id = co.address_id::bigint \
             WHERE co.ckb_transaction_id = ANY($1) AND co.status IN (0, 1) ORDER BY co.cell_index ASC",
            &[int_list(&closed_tx_ids)],
        )
        .await
    };
    let mut udt_type_hashes: Vec<String> = Vec::new();
    for c in funding_map.values().chain(closed_outputs.iter()) {
        let th = get_str(c, "type_hash");
        if !th.is_empty() && !udt_type_hashes.contains(&th) {
            udt_type_hashes.push(th);
        }
    }
    let udt_by_id: std::collections::HashMap<i64, Map<String, Value>> = if udt_ids.is_empty() {
        Default::default()
    } else {
        all_bound(
            s,
            "SELECT id, full_name, symbol, decimal, icon_file, type_hash, published FROM udts WHERE id = ANY($1)",
            &[int_list(&udt_ids)],
        )
        .await
        .into_iter()
        .map(|r| (get_i64(&r, "id"), r))
        .collect()
    };
    let udt_by_hash: std::collections::HashMap<String, Map<String, Value>> =
        if udt_type_hashes.is_empty() {
            Default::default()
        } else {
            all_bound(
                s,
                "SELECT type_hash, symbol, decimal, published FROM udts WHERE published = true AND type_hash = ANY($1)",
                &[text_list(&udt_type_hashes)],
            )
            .await
            .into_iter()
            .map(|r| (get_str(&r, "type_hash"), r))
            .collect()
        };
    let cell_udt_info = |c: &Map<String, Value>| -> Value {
        let ct = get_i64(c, "cell_type");
        if !matches!(ct, 3 | 15 | 17 | 20) {
            return Value::Null;
        }
        let th = get_str(c, "type_hash");
        let u = udt_by_hash.get(&th);
        crate::shaping::hash_value_to_s(serde_json::json!({
            "symbol": u.and_then(|x| x.get("symbol").cloned()).unwrap_or(Value::Null),
            "amount": trim_decimal_str(&get_str(c, "udt_amount")),
            "decimal": u.and_then(|x| x.get("decimal").cloned()).unwrap_or(Value::Null),
            "type_hash": if th.is_empty() { Value::Null } else { Value::String(th) },
            "published": u.and_then(|x| x.get("published").cloned()) == Some(Value::Bool(true)),
        }))
    };
    let mut closed_out_map: std::collections::HashMap<i64, Vec<Value>> = Default::default();
    for co in &closed_outputs {
        let ctid = get_i64(co, "ckb_transaction_id");
        let cap_s = trim_decimal_str(&get_str(co, "capacity"));
        closed_out_map.entry(ctid).or_default().push(serde_json::json!({
            "capacity": if cap_s.is_empty() { "0".to_string() } else { cap_s },
            "udt_info": cell_udt_info(co),
            "address": co.get("addr").cloned().unwrap_or(Value::Null),
        }));
    }

    let mut open_infos = std::collections::HashMap::new();
    let mut closed_infos = std::collections::HashMap::new();
    let mut udt_cfg_infos = std::collections::HashMap::new();
    for r in rows {
        let ch_id = get_i64(r, "id");
        let oid = get_i64(r, "open_transaction_id");
        let coid = get_i64(r, "cell_output_id");
        let open_tx = tx_map.get(&oid);
        let fcell = funding_map.get(&coid);
        let open_info = if let Some(tx) = open_tx {
            let cap_s = fcell
                .map(|c| trim_decimal_str(&get_str(c, "capacity")))
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "0".to_string());
            serde_json::json!({
                "tx_hash": tx.get("tx_hash").cloned().unwrap_or(Value::Null),
                "block_number": get_i64(tx, "block_number"),
                "block_timestamp": get_i64(tx, "block_timestamp"),
                "capacity": cap_s,
                "udt_info": fcell.map(cell_udt_info).unwrap_or(Value::Null),
                "address": fcell.and_then(|c| c.get("addr").cloned()).unwrap_or(Value::Null),
            })
        } else {
            serde_json::json!({})
        };
        open_infos.insert(ch_id, open_info);

        let cid_str = get_str(r, "closed_transaction_id");
        let closed_info = if let Ok(cid) = cid_str.parse::<i64>() {
            if let Some(ctx) = tx_map.get(&cid) {
                serde_json::json!({
                    "tx_hash": ctx.get("tx_hash").cloned().unwrap_or(Value::Null),
                    "block_number": get_i64(ctx, "block_number"),
                    "block_timestamp": open_tx.map(|t| get_i64(t, "block_timestamp")).unwrap_or_else(|| get_i64(ctx, "block_timestamp")),
                    "close_accounts": closed_out_map.get(&cid).cloned().unwrap_or_default(),
                })
            } else {
                serde_json::json!({})
            }
        } else {
            serde_json::json!({})
        };
        closed_infos.insert(ch_id, closed_info);

        let uid_str = get_str(r, "udt_id");
        let ucfg = uid_str
            .parse::<i64>()
            .ok()
            .and_then(|uid| udt_by_id.get(&uid))
            .map(|u| {
                serde_json::json!({
                    "full_name": u.get("full_name").cloned().unwrap_or(Value::Null),
                    "symbol": u.get("symbol").cloned().unwrap_or(Value::Null),
                    "decimal": u.get("decimal").cloned().unwrap_or(Value::Null),
                    "icon_file": rewrite_udt_icon_file(u.get("icon_file")),
                })
            })
            .unwrap_or(Value::Null);
        udt_cfg_infos.insert(ch_id, ucfg);
    }
    (open_infos, closed_infos, udt_cfg_infos)
}

async fn fiber_node_x(s: AppState, id: String, q: Q, kind: &str) -> Response {
    let Some(_node) = one_bound(
        &s,
        "SELECT * FROM fiber_graph_nodes WHERE node_id = $1 LIMIT 1",
        &[txt(&id)],
    )
    .await
    else {
        return e2(
            2013,
            "fiber graph node not found",
            "No graph node found by given node id",
            404,
        );
    };
    let (page, per) = match pagination(&q) {
        Ok(v) => v,
        Err(e) => return err(e),
    };

    // Shared channel filters for GraphNodes::GraphChannels and GraphNodes::Transactions (with_deleted).
    let mut joins = String::new();
    let mut conds: Vec<String> = vec!["(fgc.node1 = $1 OR fgc.node2 = $1)".to_string()];
    let mut params: Vec<ckb_explorer_core::db::Bound> = vec![txt(&id)];
    let mut idx = 2usize;

    if let Some(ah) = q.get("address_hash").filter(|v| !v.is_empty()) {
        match crate::v1::find_address(&s, ah).await {
            Ok(a) => {
                let aid: i64 = get_str(&a, "id").parse().unwrap_or(-1);
                joins.push_str(" JOIN fiber_account_books fab ON fab.fiber_graph_channel_id = fgc.id");
                conds.push(format!("fab.address_id = ${idx}"));
                params.push(int(aid));
                idx += 1;
            }
            Err(_) => {
                let key = if kind == "channels" {
                    "fiber_graph_channels"
                } else {
                    "fiber_graph_transactions"
                };
                return json(
                    serde_json::json!({"data": {key: []}, "meta": {"total": 0, "page_size": per}}),
                );
            }
        }
    }
    if let Some(th) = q.get("type_hash").filter(|v| !v.is_empty()) {
        let min_val = q
            .get("min_token_amount")
            .filter(|v| !v.is_empty())
            .and_then(|v| v.parse::<u128>().ok());
        let max_val = q
            .get("max_token_amount")
            .filter(|v| !v.is_empty())
            .and_then(|v| v.parse::<u128>().ok());
        if th == "0x0" {
            conds.push("fgc.udt_id IS NULL".to_string());
            if let Some(v) = min_val {
                conds.push(format!("fgc.capacity >= ${idx}::numeric"));
                params.push(txt(&v.to_string()));
                idx += 1;
            }
            if let Some(v) = max_val {
                conds.push(format!("fgc.capacity <= ${idx}::numeric"));
                params.push(txt(&v.to_string()));
                idx += 1;
            }
        } else {
            joins.push_str(" JOIN udts u ON u.id = fgc.udt_id");
            conds.push(format!("u.type_hash = ${idx}"));
            params.push(txt(th));
            idx += 1;
            if min_val.is_some() || max_val.is_some() {
                joins.push_str(" JOIN cell_outputs fco ON fco.id = fgc.cell_output_id");
                if let Some(v) = min_val {
                    conds.push(format!("fco.udt_amount >= ${idx}::numeric"));
                    params.push(txt(&v.to_string()));
                    idx += 1;
                }
                if let Some(v) = max_val {
                    conds.push(format!("fco.udt_amount <= ${idx}::numeric"));
                    params.push(txt(&v.to_string()));
                    idx += 1;
                }
            }
        }
    }

    if kind == "channels" {
        match q.get("status").map(|v| v.as_str()) {
            Some("closed") => conds.push("fgc.closed_transaction_id IS NOT NULL".to_string()),
            Some("open") => conds.push("fgc.closed_transaction_id IS NULL".to_string()),
            _ => {}
        }
        if let Some(sd) = q.get("start_date").and_then(|v| v.parse::<i64>().ok()) {
            conds.push(format!("fgc.created_timestamp >= ${idx}"));
            params.push(int(sd));
            idx += 1;
        }
        if let Some(ed) = q.get("end_date").and_then(|v| v.parse::<i64>().ok()) {
            conds.push(format!("fgc.created_timestamp <= ${idx}"));
            params.push(int(ed));
            idx += 1;
        }
        let sort_raw = q.get("sort").map(|v| v.as_str()).unwrap_or("position_time.desc");
        let (sort_col, sort_dir) = {
            let mut it = sort_raw.splitn(2, '.');
            let c = match it.next().unwrap_or("position_time") {
                "position_time" => "fgc.created_timestamp",
                _ => "fgc.capacity",
            };
            let d = match it.next() {
                Some(o) if o.eq_ignore_ascii_case("desc") => "DESC",
                _ => "ASC",
            };
            (c, d)
        };
        let where_sql = conds.join(" AND ");
        let offset = (page - 1).max(0) * per;
        let p_cnt = params.clone();
        let mut p_list = params;
        p_list.push(int(per));
        p_list.push(int(offset));
        let list_sql = format!(
            "SELECT DISTINCT fgc.* FROM fiber_graph_channels fgc{joins} WHERE {where_sql} ORDER BY {sort_col} {sort_dir} LIMIT ${idx} OFFSET ${}",
            idx + 1
        );
        let cnt_sql = format!(
            "SELECT count(DISTINCT fgc.id) AS c FROM fiber_graph_channels fgc{joins} WHERE {where_sql}"
        );
        let (rows, total) = tokio::join!(
            all_bound(&s, &list_sql, &p_list),
            count_bound(&s, &cnt_sql, &p_cnt),
        );
        let (open_infos, closed_infos, udt_cfg_infos) = build_fiber_channel_tx_infos(&s, &rows).await;
        let items: Vec<Value> = rows
            .iter()
            .map(|r| {
                let ch_id = get_i64(r, "id");
                let mut o = Map::new();
                for k in ["channel_outpoint", "node1", "node2", "chain_hash"] {
                    o.insert(k.into(), r.get(k).cloned().unwrap_or(Value::Null));
                }
                o.insert(
                    "open_transaction_info".into(),
                    open_infos.get(&ch_id).cloned().unwrap_or(serde_json::json!({})),
                );
                o.insert(
                    "closed_transaction_info".into(),
                    closed_infos.get(&ch_id).cloned().unwrap_or(serde_json::json!({})),
                );
                o.insert(
                    "update_info_of_node1".into(),
                    format_fiber_update_info(r.get("update_info_of_node1")),
                );
                o.insert(
                    "update_info_of_node2".into(),
                    format_fiber_update_info(r.get("update_info_of_node2")),
                );
                o.insert("created_timestamp".into(), Value::String(get_str(r, "created_timestamp")));
                o.insert("fee_rate_of_node1".into(), Value::String(get_str(r, "fee_rate_of_node1")));
                o.insert("fee_rate_of_node2".into(), Value::String(get_str(r, "fee_rate_of_node2")));
                o.insert("capacity".into(), Value::String(trim_decimal_str(&get_str(r, "capacity"))));
                o.insert(
                    "udt_cfg_info".into(),
                    udt_cfg_infos.get(&ch_id).cloned().unwrap_or(Value::Null),
                );
                Value::Object(o)
            })
            .collect();
        return json(
            serde_json::json!({"data": {"fiber_graph_channels": items}, "meta": {"total": total, "page_size": per}}),
        );
    }

    // transactions: mirrors GraphNodes::Transactions
    let _ = idx;
    let where_sql = conds.join(" AND ");
    let channels = all_bound(
        &s,
        &format!("SELECT DISTINCT fgc.* FROM fiber_graph_channels fgc{joins} WHERE {where_sql}"),
        &params,
    )
    .await;
    if channels.is_empty() {
        return json(
            serde_json::json!({"data": {"fiber_graph_transactions": []}, "meta": {"total": 0, "page_size": per}}),
        );
    }
    let (open_infos, closed_infos, _) = build_fiber_channel_tx_infos(&s, &channels).await;
    let mut txs: Vec<(i64, Value)> = Vec::new();
    let status_filter = q.get("status").map(|v| v.as_str());
    let start_date = q.get("start_date").and_then(|v| v.parse::<i64>().ok());
    let end_date = q.get("end_date").and_then(|v| v.parse::<i64>().ok());
    for ch in &channels {
        let ch_id = get_i64(ch, "id");
        let is_udt = !get_str(ch, "udt_id").is_empty();
        let mut push_entry = |info: &Value, is_open: bool| {
            if matches!(status_filter, Some("open")) && !is_open {
                return;
            }
            if matches!(status_filter, Some("closed")) && is_open {
                return;
            }
            let ts = info
                .get("block_timestamp")
                .and_then(|v| v.as_i64())
                .unwrap_or(0);
            if start_date.is_some_and(|sd| ts < sd) || end_date.is_some_and(|ed| ts > ed) {
                return;
            }
            let mut m = info.as_object().cloned().unwrap_or_default();
            m.insert("is_open".into(), Value::Bool(is_open));
            m.insert("is_udt".into(), Value::Bool(is_udt));
            txs.push((ts, Value::Object(m)));
        };
        if let Some(open_info) = open_infos.get(&ch_id) {
            push_entry(open_info, true);
        }
        if !get_str(ch, "closed_transaction_id").is_empty() {
            if let Some(closed_info) = closed_infos.get(&ch_id) {
                push_entry(closed_info, false);
            }
        }
    }
    let desc = q
        .get("sort")
        .map(|v| v.as_str())
        .unwrap_or("block_timestamp.desc")
        == "block_timestamp.desc";
    if desc {
        txs.sort_by_key(|a| std::cmp::Reverse(a.0));
    } else {
        txs.sort_by_key(|a| a.0);
    }
    let total = txs.len() as i64;
    let offset = ((page - 1).max(0) * per) as usize;
    let items: Vec<Value> = txs
        .into_iter()
        .skip(offset)
        .take(per as usize)
        .map(|(_, v)| v)
        .collect();
    json(
        serde_json::json!({"data": {"fiber_graph_transactions": items}, "meta": {"total": total, "page_size": per}}),
    )
}
async fn fiber_channels_index(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    let (page, per) = match pagination(&q) {
        Ok(v) => v,
        Err(e) => return err(e),
    };
    let mut conds: Vec<String> = vec!["deleted_at IS NULL".to_string()];
    let mut params: Vec<ckb_explorer_core::db::Bound> = Vec::new();
    let mut idx = 1usize;
    if q.get("status").map(|v| v.as_str()) == Some("closed") {
        conds.push("closed_transaction_id IS NOT NULL".to_string());
    }
    if let Some(ah) = q.get("address_hash").filter(|v| !v.is_empty()) {
        match crate::v1::find_address(&s, ah).await {
            Ok(a) => {
                let aid: i64 = get_str(&a, "id").parse().unwrap_or(-1);
                conds.push(format!("address_id = ${idx}"));
                params.push(int(aid));
                idx += 1;
            }
            Err(_) => {
                return json(
                    serde_json::json!({"data": {"fiber_graph_channels": []}, "meta": {"total": 0, "page_size": per}}),
                );
            }
        }
    }
    let where_sql = conds.join(" AND ");
    let offset = (page - 1).max(0) * per;
    let p_cnt = params.clone();
    let mut p_list = params;
    p_list.push(int(per));
    p_list.push(int(offset));
    let list_sql = format!(
        "SELECT * FROM fiber_graph_channels WHERE {where_sql} ORDER BY id DESC LIMIT ${idx} OFFSET ${}",
        idx + 1
    );
    let cnt_sql = format!("SELECT count(*) AS c FROM fiber_graph_channels WHERE {where_sql}");
    let (rows, total) = tokio::join!(
        all_bound(&s, &list_sql, &p_list),
        count_bound(&s, &cnt_sql, &p_cnt),
    );
    let (open_infos, closed_infos, udt_cfg_infos) = build_fiber_channel_tx_infos(&s, &rows).await;
    let items: Vec<Value> = rows
        .iter()
        .map(|r| {
            let ch_id = get_i64(r, "id");
            let mut o = match fiber_channel_item(r) {
                Value::Object(m) => m,
                _ => serde_json::Map::new(),
            };
            o.insert(
                "open_transaction_info".into(),
                open_infos.get(&ch_id).cloned().unwrap_or(serde_json::json!({})),
            );
            o.insert(
                "closed_transaction_info".into(),
                closed_infos.get(&ch_id).cloned().unwrap_or(serde_json::json!({})),
            );
            o.insert(
                "last_updated_timestamp_of_node1".into(),
                Value::String(get_str(r, "last_updated_timestamp_of_node1")),
            );
            o.insert(
                "last_updated_timestamp_of_node2".into(),
                Value::String(get_str(r, "last_updated_timestamp_of_node2")),
            );
            o.insert(
                "created_timestamp".into(),
                Value::String(get_str(r, "created_timestamp")),
            );
            o.insert(
                "fee_rate_of_node1".into(),
                Value::String(get_str(r, "fee_rate_of_node1")),
            );
            o.insert(
                "fee_rate_of_node2".into(),
                Value::String(get_str(r, "fee_rate_of_node2")),
            );
            o.insert(
                "capacity".into(),
                Value::String(trim_decimal_str(&get_str(r, "capacity"))),
            );
            o.insert(
                "udt_cfg_info".into(),
                udt_cfg_infos.get(&ch_id).cloned().unwrap_or(Value::Null),
            );
            Value::Object(o)
        })
        .collect();
    json(
        serde_json::json!({"data": {"fiber_graph_channels": items}, "meta": {"total": total, "page_size": per}}),
    )
}
async fn fiber_stats_index(State(s): State<AppState>) -> Response {
    let rows = all(
        &s,
        "SELECT * FROM fiber_statistics ORDER BY created_at_unixtimestamp DESC LIMIT 7",
    )
    .await;
    // Collect UDT type_hashes referenced by total_liquidity jsonb maps to mirror FiberStatistic#parsed_total_liquidity.
    let mut type_hashes: Vec<String> = Vec::new();
    for r in &rows {
        if let Some(Value::Object(m)) = r.get("total_liquidity") {
            for k in m.keys() {
                if !k.is_empty() && !type_hashes.contains(k) {
                    type_hashes.push(k.clone());
                }
            }
        }
    }
    let udts_map: std::collections::HashMap<String, Map<String, Value>> = if type_hashes.is_empty() {
        Default::default()
    } else {
        all_bound(
            &s,
            "SELECT type_hash, symbol, decimal, published FROM udts WHERE type_hash = ANY($1)",
            &[text_list(&type_hashes)],
        )
        .await
        .into_iter()
        .map(|u| (get_str(&u, "type_hash"), u))
        .collect()
    };
    let data: Vec<Value> = rows
        .iter()
        .map(|r| {
            let parsed_liq = match r.get("total_liquidity") {
                Some(Value::Object(m)) => {
                    let entries: Vec<Value> = m
                        .iter()
                        .map(|(th, amt)| {
                            let amt_s = match amt {
                                Value::String(st) => st.clone(),
                                Value::Number(n) => n.to_string(),
                                _ => String::new(),
                            };
                            if th.is_empty() {
                                serde_json::json!({ "symbol": "CKB", "amount": amt_s })
                            } else if let Some(u) = udts_map.get(th) {
                                let is_pub = u.get("published") == Some(&Value::Bool(true));
                                serde_json::json!({
                                    "symbol": get_str(u, "symbol"),
                                    "amount": amt_s,
                                    "decimal": get_str(u, "decimal"),
                                    "type_hash": th,
                                    "published": is_pub,
                                })
                            } else {
                                serde_json::json!({
                                    "symbol": "",
                                    "amount": amt_s,
                                    "decimal": "",
                                    "type_hash": th,
                                    "published": false,
                                })
                            }
                        })
                        .collect();
                    Value::Array(entries)
                }
                Some(other) => other.clone(),
                None => Value::Null,
            };
            serde_json::json!({
                "total_nodes": get_str(r, "total_nodes"),
                "total_channels": get_str(r, "total_channels"),
                "total_capacity": get_str(r, "total_capacity"),
                "mean_value_locked": get_str(r, "mean_value_locked"),
                "mean_fee_rate": get_str(r, "mean_fee_rate"),
                "medium_value_locked": get_str(r, "medium_value_locked"),
                "medium_fee_rate": get_str(r, "medium_fee_rate"),
                "created_at_unixtimestamp": get_str(r, "created_at_unixtimestamp"),
                "total_liquidity": parsed_liq,
            })
        })
        .collect();
    with_cache_control(
        json(v2_data(Value::Array(data))),
        "max-age=900, public, stale-while-revalidate=300, stale-if-error=300",
    )
}
async fn fiber_stats_show(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    const ALLOWED: &[&str] = &[
        "total_nodes",
        "total_channels",
        "total_capacity",
        "mean_value_locked",
        "mean_fee_rate",
        "medium_value_locked",
        "medium_fee_rate",
        "total_liquidity",
        "created_at_unixtimestamp",
    ];
    if !ALLOWED.contains(&id.as_str()) {
        return notfound();
    }
    let select_sql = if id == "created_at_unixtimestamp" {
        "SELECT created_at_unixtimestamp FROM fiber_statistics ORDER BY created_at_unixtimestamp DESC LIMIT 14".to_string()
    } else {
        format!("SELECT {id}, created_at_unixtimestamp FROM fiber_statistics ORDER BY created_at_unixtimestamp DESC LIMIT 14")
    };
    let rows = all(&s, &select_sql).await;
    let data: Vec<Value> = rows
        .iter()
        .map(|r| {
            let v = if id == "total_liquidity" {
                r.get(&id).cloned().unwrap_or(Value::Null)
            } else {
                Value::String(get_str(r, &id))
            };
            let mut m = serde_json::Map::new();
            m.insert(id.clone(), v);
            m.insert(
                "created_at_unixtimestamp".into(),
                Value::String(get_str(r, "created_at_unixtimestamp")),
            );
            Value::Object(m)
        })
        .collect();
    with_cache_control(
        json(v2_data(Value::Array(data))),
        "max-age=900, public, stale-while-revalidate=300, stale-if-error=300",
    )
}

async fn txs_list(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    generic_list(&s, &q, "ckb_transactions", "id", "").await
}
async fn tx_show_g(State(s): State<AppState>, Path(id): Path<String>) -> Response {
    let Some(raw) = hex_bytes(&id) else {
        return notfound();
    };
    match one_bound(
        &s,
        "SELECT * FROM ckb_transactions WHERE tx_hash = $1 LIMIT 1",
        &[bytes(raw)],
    )
    .await
    {
        Some(r) => json(v2_data(generic_v2(&r))),
        None => notfound(),
    }
}
async fn disp_in(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    display_io(s, id, q, true).await
}
async fn disp_out(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    display_io(s, id, q, false).await
}
async fn script_dep(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    script_cells(s, q, true).await
}
async fn script_ref(State(s): State<AppState>, Query(q): Query<Q>) -> Response {
    script_cells(s, q, false).await
}
async fn gn_addrs(State(s): State<AppState>) -> Response {
    fiber_node_addresses(State(s)).await
}
async fn gn_channels(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<Q>,
) -> Response {
    fiber_node_x(s, id, q, "channels").await
}
async fn gn_txs(State(s): State<AppState>, Path(id): Path<String>, Query(q): Query<Q>) -> Response {
    fiber_node_x(s, id, q, "txs").await
}

async fn coll_item_show(
    State(s): State<AppState>,
    Path((cid, iid)): Path<(String, String)>,
) -> Response {
    coll_item_show_impl(&s, &cid, &iid).await
}
async fn item_transfer_show2(
    State(s): State<AppState>,
    Path((_iid, tid)): Path<(String, String)>,
) -> Response {
    nft_transfer_show(State(s), Path(tid)).await
}
pub fn v2_router() -> Router<AppState> {
    Router::new()
        .route("/das_accounts", post(das_query))
        .route("/bitcoin_transactions", post(btc_query))
        .route("/ckb_transactions", get(txs_list))
        .route("/ckb_transactions/{id}", get(tx_show_g))
        .route("/ckb_transactions/{id}/details", get(tx_details))
        .route("/ckb_transactions/{id}/display_inputs", get(disp_in))
        .route("/ckb_transactions/{id}/display_outputs", get(disp_out))
        .route("/ckb_transactions/{id}/rgb_digest", get(tx_rgb_digest))
        .route("/transactions/{id}/raw", get(tx_raw))
        .route("/transactions/{id}/details", get(v2_transactions_details))
        .route("/pending_transactions", get(pending_index))
        .route("/pending_transactions/count", get(pending_count))
        .route("/monitors/daily_statistics", get(monitors_daily))
        .route("/dao_events", get(dao_events))
        .route("/scripts", get(scripts_index))
        .route("/scripts/ckb_transactions", get(script_txs))
        .route("/scripts/deployed_cells", get(script_dep))
        .route("/scripts/referring_cells", get(script_ref))
        .route("/scripts/general_info", get(script_general))
        .route("/blocks/ckb_node_versions", get(blocks_versions))
        .route("/blocks/by_epoch", get(blocks_by_epoch))
        .route("/statistics/transaction_fees", get(stats_tx_fees))
        .route(
            "/statistics/contract_resource_distributed",
            get(stats_contract_dist),
        )
        .route("/rgb_transactions", get(rgb_txs))
        .route("/bitcoin_statistics", get(btc_stats))
        .route("/bitcoin_addresses/{id}", get(btc_addr_show))
        .route("/bitcoin_addresses/{id}/rgb_cells", get(btc_addr_rgb_cells))
        .route(
            "/bitcoin_addresses/{id}/udt_accounts",
            get(btc_addr_udt_accounts),
        )
        .route("/rgb_live_cells", get(rgb_live_cells))
        .route("/udt_hourly_statistics", get(udt_hourly_index))
        .route("/udt_hourly_statistics/{id}", get(udt_hourly_show))
        .route("/rgb_assets_statistics", get(rgb_assets_stats))
        .route("/rgb_top_holders/{id}", get(rgb_top_holders))
        // NFT
        .route("/nft/collections", get(nft_collections))
        .route("/nft/collections/{id}", get(nft_collection_show))
        .route("/nft/collections/{id}/holders", get(nft_holders))
        .route(
            "/nft/collections/{collection_id}/items",
            get(coll_items_index),
        )
        .route(
            "/nft/collections/{collection_id}/items/{id}",
            get(coll_item_show),
        )
        .route(
            "/nft/collections/{collection_id}/transfers",
            get(coll_transfers),
        )
        .route(
            "/nft/collections/{collection_id}/items/{id}/transfers",
            get(coll_item_transfers),
        )
        .route(
            "/nft/collections/{collection_id}/items/{id}/transfers/{tid}",
            get(coll_item_transfer_show),
        )
        .route("/nft/items", get(nft_items_index))
        .route("/nft/items/{id}", get(nft_item_show))
        .route("/nft/items/{id}/transfers", get(item_transfers_h))
        .route("/nft/items/{id}/transfers/{tid}", get(item_transfer_show2))
        .route("/nft/transfers", get(nft_transfers))
        .route("/nft/transfers/download_csv", get(nft_transfers_csv))
        .route("/nft/transfers/{id}", get(nft_transfer_show))
        // CoTA
        .route("/nft/cota/nft_classes", get(cota_classes))
        .route("/nft/cota/nft_classes/{id}/tokens", get(cota_tokens))
        .route(
            "/nft/cota/nft_classes/{id}/tokens/{token_id}/claimed",
            get(cota_token_claimed),
        )
        .route(
            "/nft/cota/nft_classes/{id}/tokens/{token_id}/sender",
            get(cota_token_sender),
        )
        .route("/nft/cota/transactions", get(cota_txs))
        .route("/nft/cota/issuers/{id}", get(cota_issuer_show))
        .route("/nft/cota/issuers/{id}/minted", get(cota_issuer_minted))
        // Fiber
        .route("/fiber/graph_nodes", get(fiber_graph_nodes))
        .route("/fiber/graph_nodes/addresses", get(gn_addrs))
        .route("/fiber/graph_nodes/{node_id}", get(fiber_graph_node_show))
        .route(
            "/fiber/graph_nodes/{node_id}/graph_channels",
            get(gn_channels),
        )
        .route("/fiber/graph_nodes/{node_id}/transactions", get(gn_txs))
        .route("/fiber/graph_channels", get(fiber_channels_index))
        .route("/fiber/statistics", get(fiber_stats_index))
        .route("/fiber/statistics/{id}", get(fiber_stats_show))
}

#[cfg(test)]
mod tests {
    use super::{build_pagy_url, extract_op_return_commitment, pagy_series, parse_token_id_numeric};
    use serde_json::json;

    #[test]
    fn parses_256bit_decimal_and_hex_token_ids() {
        let big_dec =
            "28279983618522428625943032659237187883126864524731697693913272178837258606918";
        assert_eq!(parse_token_id_numeric(big_dec).as_deref(), Some(big_dec));
        assert_eq!(parse_token_id_numeric("0x0").as_deref(), Some("0"));
        assert_eq!(parse_token_id_numeric("0xff").as_deref(), Some("255"));
        assert_eq!(
            parse_token_id_numeric(
                "0x3e89f4e2a9c4b07e53f2f3b5f49a6b3b37a0b6c4a4c1d1f2a7f9e3d2c1b0a946"
            )
            .as_deref(),
            Some("28287144796972409035271673509940785392243958204423595502687245809544453990726")
        );
        assert_eq!(parse_token_id_numeric("NaN"), None);
        assert_eq!(parse_token_id_numeric(""), None);
    }

    #[test]
    fn extracts_op_return_commitment_from_ascii_hex_bytea() {
        let raw_ascii = format!(
            "0x{}",
            hex::encode("6a2021fdb26d8724e10d3ff65d0cccc41127eff592947278b9dae5854365b3a8f51f")
        );
        assert_eq!(
            extract_op_return_commitment(&json!(raw_ascii)).as_deref(),
            Some("21fdb26d8724e10d3ff65d0cccc41127eff592947278b9dae5854365b3a8f51f")
        );
    }

    #[test]
    fn builds_pagy_series_and_preserves_query_order() {
        assert_eq!(
            pagy_series(50, 252),
            vec![
                json!(1),
                json!("gap"),
                json!(46),
                json!(47),
                json!(48),
                json!(49),
                json!("50"),
                json!(51),
                json!(52),
                json!(53),
                json!(54),
                json!("gap"),
                json!(252),
            ]
        );
        // Pagy 5.10.1 does not emit "gap" for a single-page hole (page 2 or page 19)
        assert_eq!(
            pagy_series(7, 20),
            vec![
                json!(1),
                json!(2),
                json!(3),
                json!(4),
                json!(5),
                json!(6),
                json!("7"),
                json!(8),
                json!(9),
                json!(10),
                json!(11),
                json!("gap"),
                json!(20),
            ]
        );
        assert_eq!(
            pagy_series(14, 20),
            vec![
                json!(1),
                json!("gap"),
                json!(10),
                json!(11),
                json!(12),
                json!(13),
                json!("14"),
                json!(15),
                json!(16),
                json!(17),
                json!(18),
                json!(19),
                json!(20),
            ]
        );
        let q = std::collections::HashMap::new();
        assert_eq!(
            build_pagy_url("/api/v2/nft/items", Some("page=50&page_size=20"), &q, "1"),
            "/api/v2/nft/items?page=1&page_size=20"
        );
    }
}

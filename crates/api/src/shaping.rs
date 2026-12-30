//! Legacy serializer shaping. V1: most numeric attributes are JSON strings (`.to_s`).
use crate::http::{get_i64, get_str, str_map};
use serde_json::{Map, Value};

fn pick(m: &Map<String, Value>, keys: &[&str]) -> Map<String, Value> {
    let mut out = Map::new();
    for k in keys {
        out.insert((*k).into(), m.get(*k).cloned().unwrap_or(Value::Null));
    }
    out
}
fn sfield(m: &Map<String, Value>, k: &str) -> Value {
    match m.get(k) {
        Some(Value::String(x)) => Value::String(x.clone()),
        Some(Value::Number(n)) => Value::String(n.to_string()),
        Some(Value::Null) | None => Value::String("0".into()),
        Some(v) => v.clone(),
    }
}
fn sfield_or_empty(m: &Map<String, Value>, k: &str) -> Value {
    match m.get(k) {
        Some(Value::String(x)) => Value::String(x.clone()),
        Some(Value::Number(n)) => Value::String(n.to_string()),
        Some(Value::Null) | None => Value::String(String::new()),
        Some(v) => v.clone(),
    }
}

/// Rewrite legacy OSS icon hosts to `images.nftbox.me` (matches Rails `Udt#icon_file`).
pub fn rewrite_udt_icon_file(v: Option<&Value>) -> Value {
    match v {
        Some(Value::String(s)) => {
            if s.contains("oss.jinse.cc") {
                Value::String(s.replace("oss.jinse.cc", "images.nftbox.me"))
            } else if s.contains("goldenlegend.oss-cn-hangzhou.aliyuncs.com") {
                Value::String(
                    s.replace("goldenlegend.oss-cn-hangzhou.aliyuncs.com", "images.nftbox.me"),
                )
            } else {
                Value::String(s.clone())
            }
        }
        Some(other) => other.clone(),
        None => Value::Null,
    }
}

/// Mask email matching Rails `UdtSerializer` (`sub(/\A(..)(.*)@(.*)(..)\z/)`).
fn mask_udt_email(v: Option<&Value>) -> Value {
    let Some(Value::String(email)) = v else {
        return Value::Null;
    };
    let Some((local, domain)) = email.split_once('@') else {
        return Value::String(email.clone());
    };
    let lchars: Vec<char> = local.chars().collect();
    let dchars: Vec<char> = domain.chars().collect();
    if lchars.len() < 2 || dchars.len() < 2 {
        return Value::String(email.clone());
    }
    let head: String = lchars[..2].iter().collect();
    let lstars = "*".repeat(lchars.len() - 2);
    let dstars = "*".repeat(dchars.len() - 2);
    let tail: String = dchars[dchars.len() - 2..].iter().collect();
    Value::String(format!("{head}{lstars}@{dstars}{tail}"))
}
fn add_big(a: &Map<String, Value>, x: &str, y: &str) -> String {
    let p = |k: &str| get_str(a, k).parse::<i128>().unwrap_or(0);
    (p(x) + p(y)).to_string()
}

fn int_or_null(v: Option<&Value>) -> Value {
    match v {
        Some(Value::Number(n)) => Value::Number(n.clone()),
        Some(Value::String(s)) => s
            .parse::<i64>()
            .map(|n| Value::Number(n.into()))
            .unwrap_or(Value::Null),
        _ => Value::Null,
    }
}

pub fn trim_decimal_str(s: &str) -> String {
    if !s.contains('.') {
        return s.to_string();
    }
    let trimmed = s.trim_end_matches('0').trim_end_matches('.');
    if trimmed.is_empty() || trimmed == "-" {
        "0".to_string()
    } else {
        trimmed.to_string()
    }
}

pub fn block_attrs(
    m: &Map<String, Value>,
    largest_block_in_epoch: Value,
    largest_block: Value,
    max_cycles_in_epoch: Value,
    max_cycles: Value,
) -> Value {
    let mut a = pick(
        m,
        &[
            "block_hash",
            "uncle_block_hashes",
            "miner_hash",
            "transactions_root",
            "miner_message",
        ],
    );
    a.insert(
        "reward_status".into(),
        m.get("reward_status")
            .and_then(|v| enum_name("reward_status", v).or_else(|| Some(v.clone())))
            .unwrap_or(Value::Null),
    );
    a.insert(
        "received_tx_fee_status".into(),
        m.get("received_tx_fee_status")
            .and_then(|v| enum_name("received_tx_fee_status", v).or_else(|| Some(v.clone())))
            .unwrap_or(Value::Null),
    );
    for k in [
        "number",
        "start_number",
        "length",
        "version",
        "proposals_count",
        "uncles_count",
        "timestamp",
        "reward",
        "cell_consumed",
        "total_transaction_fee",
        "total_cell_capacity",
        "received_tx_fee",
        "epoch",
        "nonce",
        "difficulty",
    ] {
        a.insert(k.into(), sfield(m, k));
    }
    let block_index = if let Some(v) = m.get("block_index_in_epoch").filter(|v| !v.is_null()) {
        match v {
            Value::String(s) => Value::String(s.clone()),
            Value::Number(n) => Value::String(n.to_string()),
            _ => Value::String("0".into()),
        }
    } else {
        let num = get_i64(m, "number");
        let start = get_i64(m, "start_number");
        Value::String((num - start).max(0).to_string())
    };
    a.insert("block_index_in_epoch".into(), block_index);
    a.insert(
        "transactions_count".into(),
        sfield(m, "ckb_transactions_count"),
    );
    a.insert(
        "miner_reward".into(),
        Value::String(add_big(m, "received_tx_fee", "reward")),
    );
    a.insert("size".into(), int_or_null(m.get("block_size")));
    a.insert(
        "largest_block_in_epoch".into(),
        int_or_null(Some(&largest_block_in_epoch)),
    );
    a.insert("largest_block".into(), int_or_null(Some(&largest_block)));
    a.insert("cycles".into(), int_or_null(m.get("cycles")));
    a.insert(
        "max_cycles_in_epoch".into(),
        int_or_null(Some(&max_cycles_in_epoch)),
    );
    a.insert("max_cycles".into(), int_or_null(Some(&max_cycles)));
    Value::Object(a)
}

pub fn block_list_attrs(m: &Map<String, Value>) -> Value {
    serde_json::json!({
        "miner_hash": m.get("miner_hash").cloned().unwrap_or(Value::Null),
        "number": sfield(m, "number"), "timestamp": sfield(m, "timestamp"),
        "reward": sfield(m, "reward"), "transactions_count": sfield(m, "ckb_transactions_count"),
        "live_cell_changes": sfield(m, "live_cell_changes"),
    })
}

#[allow(clippy::too_many_arguments)]
pub fn tx_attrs(
    m: &Map<String, Value>,
    detail: bool,
    inputs: Value,
    outputs: Value,
    witnesses: Value,
    cell_deps: Value,
    header_deps: Value,
    is_rgb: bool,
    is_btc_time: bool,
    rgb_txid: Value,
    rgb_step: Value,
    largest_tx_in_epoch: Value,
    largest_tx: Value,
    max_cycles_in_epoch: Value,
    max_cycles: Value,
) -> Value {
    let mut a = pick(m, &["is_cellbase"]);
    let tx_status = m
        .get("tx_status")
        .and_then(|v| enum_name("tx_status", v).or_else(|| Some(v.clone())))
        .unwrap_or(Value::Null);
    let is_rejected = tx_status.as_str() == Some("rejected");
    a.insert("tx_status".into(), tx_status);
    a.insert(
        "transaction_hash".into(),
        m.get("tx_hash").cloned().unwrap_or(Value::Null),
    );
    for k in [
        "transaction_fee",
        "block_number",
        "block_timestamp",
        "version",
    ] {
        a.insert(k.into(), sfield_or_empty(m, k));
    }
    if detail {
        a.insert("witnesses".into(), witnesses);
        a.insert("cell_deps".into(), cell_deps);
        a.insert("header_deps".into(), header_deps);
        a.insert(
            "detailed_message".into(),
            if is_rejected {
                m.get("detailed_message").cloned().unwrap_or(Value::Null)
            } else {
                Value::Null
            },
        );
        a.insert("income".into(), Value::Null);
        a.insert("bytes".into(), int_or_null(m.get("bytes")));
        a.insert(
            "largest_tx_in_epoch".into(),
            int_or_null(Some(&largest_tx_in_epoch)),
        );
        a.insert("largest_tx".into(), int_or_null(Some(&largest_tx)));
        a.insert("cycles".into(), int_or_null(m.get("cycles")));
        a.insert(
            "max_cycles_in_epoch".into(),
            int_or_null(Some(&max_cycles_in_epoch)),
        );
        a.insert("max_cycles".into(), int_or_null(Some(&max_cycles)));
        a.insert("is_rgb_transaction".into(), Value::Bool(is_rgb));
        a.insert("is_btc_time_lock".into(), Value::Bool(is_btc_time));
        a.insert("rgb_txid".into(), rgb_txid);
        a.insert("rgb_transfer_step".into(), rgb_step);
    } else {
        a.insert("is_rgb_transaction".into(), Value::Bool(is_rgb));
        a.insert("is_btc_time_lock".into(), Value::Bool(is_btc_time));
        a.insert("rgb_txid".into(), rgb_txid);
        a.insert("rgb_transfer_step".into(), rgb_step);
    }
    a.insert("display_inputs".into(), inputs);
    a.insert("display_outputs".into(), outputs);
    Value::Object(a)
}

#[allow(clippy::too_many_arguments)]
pub fn tx_preview_attrs(
    m: &Map<String, Value>,
    display_inputs: Value,
    display_outputs: Value,
    display_inputs_count: i64,
    display_outputs_count: i64,
    income: Value,
    is_rgb: bool,
    is_btc_time: bool,
    rgb_txid: Value,
    rgb_step: Value,
) -> Value {
    let created_raw = get_str(m, "created_at");
    let (created_at_str, create_ts_str) =
        if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(&created_raw, "%Y-%m-%d %H:%M:%S%.f")
        {
            let utc = dt.and_utc();
            (
                utc.format("%Y-%m-%d %H:%M:%S UTC").to_string(),
                utc.timestamp_millis().to_string(),
            )
        } else {
            (created_raw, "0".to_string())
        };
    serde_json::json!({
        "is_cellbase": m.get("is_cellbase").cloned().unwrap_or(Value::Bool(false)),
        "transaction_hash": m.get("tx_hash").cloned().unwrap_or(Value::Null),
        "block_number": sfield_or_empty(m, "block_number"),
        "block_timestamp": sfield_or_empty(m, "block_timestamp"),
        "display_inputs_count": display_inputs_count,
        "display_outputs_count": display_outputs_count,
        "display_inputs": display_inputs,
        "display_outputs": display_outputs,
        "income": income,
        "is_rgb_transaction": is_rgb,
        "is_btc_time_lock": is_btc_time,
        "rgb_txid": rgb_txid,
        "rgb_transfer_step": rgb_step,
        "created_at": created_at_str,
        "create_timestamp": create_ts_str,
    })
}

pub fn address_attrs(
    m: &Map<String, Value>,
    query_address: Option<&str>,
    udt_accounts: Value,
    is_special: bool,
    special_address: Option<Value>,
    bitcoin_address_hash: Value,
    lock_script: Value,
) -> Value {
    let mut a = pick(m, &["lock_info"]);
    let addr_val = query_address
        .map(|q| Value::String(q.to_string()))
        .unwrap_or_else(|| m.get("address_hash").cloned().unwrap_or(Value::Null));
    a.insert("address_hash".into(), addr_val);
    a.insert("balance".into(), sfield(m, "balance"));
    a.insert(
        "transactions_count".into(),
        sfield(m, "ckb_transactions_count"),
    );
    // Rails `object.dao_deposit.to_s`: nil -> "" (not "0").
    let dao_dep = match m.get("dao_deposit") {
        Some(Value::String(x)) => Value::String(x.clone()),
        Some(Value::Number(n)) => Value::String(n.to_string()),
        _ => Value::String(String::new()),
    };
    a.insert("dao_deposit".into(), dao_dep);
    a.insert("interest".into(), sfield(m, "interest"));
    a.insert("is_special".into(), Value::String(is_special.to_string()));
    if is_special {
        a.insert(
            "special_address".into(),
            special_address.unwrap_or(Value::Null),
        );
    }
    a.insert("live_cells_count".into(), sfield(m, "live_cells_count"));
    a.insert("mined_blocks_count".into(), sfield(m, "mined_blocks_count"));
    // Rails `object.average_deposit_time.to_s`: nil -> "" (not "0").
    let avg_dep = match m.get("average_deposit_time") {
        Some(Value::String(x)) => Value::String(x.clone()),
        Some(Value::Number(n)) => Value::String(n.to_string()),
        _ => Value::String(String::new()),
    };
    a.insert("average_deposit_time".into(), avg_dep);
    a.insert("udt_accounts".into(), udt_accounts);
    a.insert("lock_script".into(), lock_script);
    let interest: i128 = get_str(m, "interest").parse().unwrap_or(0);
    let unclaimed: i128 = get_str(m, "unclaimed_compensation").parse().unwrap_or(0);
    a.insert(
        "dao_compensation".into(),
        Value::String((interest + unclaimed).to_string()),
    );
    a.insert("balance_occupied".into(), sfield(m, "balance_occupied"));
    a.insert("bitcoin_address_hash".into(), bitcoin_address_hash);
    Value::Object(a)
}

pub fn udt_attrs(m: &Map<String, Value>) -> Value {
    let mut a = pick(
        m,
        &[
            "symbol",
            "full_name",
            "published",
            "description",
            "type_hash",
            "issuer_address",
            "udt_type",
            "operator_website",
        ],
    );
    a.insert("icon_file".into(), rewrite_udt_icon_file(m.get("icon_file")));
    if let Some(v) = m.get("udt_type").cloned() {
        if let Some(mapped) = enum_name("udt_type", &v) {
            a.insert("udt_type".into(), mapped);
        }
    }
    let published = m.get("published") == Some(&Value::Bool(true));
    let type_script = if published && m.get("code_hash").is_some() {
        serde_json::json!({
            "args": m.get("args").cloned().unwrap_or(Value::Null),
            "code_hash": m.get("code_hash").cloned().unwrap_or(Value::Null),
            "hash_type": m.get("hash_type").cloned().unwrap_or(Value::Null),
        })
    } else {
        m.get("type_script").cloned().unwrap_or(Value::Null)
    };
    a.insert("type_script".into(), type_script);
    a.insert("email".into(), mask_udt_email(m.get("email")));
    a.insert("total_amount".into(), sfield_or_empty(m, "total_amount"));
    a.insert("addresses_count".into(), sfield_or_empty(m, "addresses_count"));
    a.insert("decimal".into(), sfield_or_empty(m, "decimal"));
    a.insert("created_at".into(), sfield_or_empty(m, "block_timestamp"));
    a.insert(
        "h24_ckb_transactions_count".into(),
        sfield_or_empty(m, "h24_ckb_transactions_count"),
    );
    a.insert(
        "holders_count".into(),
        if m.contains_key("holders_count") {
            sfield_or_empty(m, "holders_count")
        } else {
            sfield_or_empty(m, "addresses_count")
        },
    );
    Value::Object(a)
}

pub fn enum_name(col: &str, v: &Value) -> Option<Value> {
    let n: i64 = match v {
        Value::Number(x) => x.as_i64()?,
        Value::String(s) => s.parse().ok()?,
        _ => return None,
    };
    let name = match col {
        "udt_type" => [
            "sudt",
            "m_nft_token",
            "nrc_721_token",
            "spore_cell",
            "omiga_inscription",
            "xudt",
            "xudt_compatible",
            "did_cell",
            "ssri",
        ]
        .get(n as usize),
        "cell_type" => [
            "normal",
            "nervos_dao_deposit",
            "nervos_dao_withdrawing",
            "udt",
            "m_nft_issuer",
            "m_nft_class",
            "m_nft_token",
            "nrc_721_token",
            "nrc_721_factory",
            "cota_registry",
            "cota_regular",
            "spore_cluster",
            "spore_cell",
            "omiga_inscription_info",
            "omiga_inscription",
            "xudt",
            "unique_cell",
            "xudt_compatible",
            "did_cell",
            "stablepp_pool",
            "ssri",
        ]
        .get(n as usize),
        "action" => ["normal", "mint", "destruction"].get(n as usize),
        "event_type" => match n {
            0 => Some(&"deposit_to_dao"),
            2 => Some(&"withdraw_from_dao"),
            3 => Some(&"issue_interest"),
            _ => None,
        },
        "mint_status" => ["minting", "closed", "rebase_start"].get(n as usize),
        "token_item_status" => ["burnt", "normal"].get(n as usize),
        "status" => ["live", "dead", "pending", "rejected"].get(n as usize),
        "tx_status" => ["pending", "proposed", "committed", "rejected"].get(n as usize),
        "reward_status" => ["pending", "issued"].get(n as usize),
        "received_tx_fee_status" => ["pending", "calculated"].get(n as usize),
        "transfer_step" => ["isomorphic", "unlock"].get(n as usize),
        "leap_direction" => ["in", "withinBTC", "leapoutBTC"].get(n as usize),
        "bitcoin_vout_status" => ["bound", "unbound", "binding", "normal"].get(n as usize),
        "dep_type" => ["code", "dep_group"].get(n as usize),
        _ => None,
    }?;
    Some(Value::String((*name).to_string()))
}
pub fn map_enums(m: &mut Map<String, Value>) {
    for col in [
        "udt_type",
        "cell_type",
        "action",
        "event_type",
        "mint_status",
        "status",
    ] {
        if let Some(v) = m.get(col).cloned() {
            if let Some(mapped) = enum_name(col, &v) {
                m.insert(col.to_string(), mapped);
            }
        }
    }
}

/// Generic V1 attributes: strip id/soft-delete/timestamps, stringify numbers.
pub fn generic_v1_attrs(m: &Map<String, Value>) -> Value {
    let mut out = Map::new();
    for (k, v) in m {
        if ["id", "created_at", "updated_at", "deleted_at"].contains(&k.as_str()) {
            continue;
        }
        let v = if let Some(mapped) = enum_name(k, v) {
            mapped
        } else {
            match v {
                Value::Number(n) => Value::String(n.to_string()),
                other => other.clone(),
            }
        };
        out.insert(k.clone(), v);
    }
    Value::Object(out)
}

pub fn generic_v2(m: &Map<String, Value>) -> Value {
    let mut out = m.clone();
    out.remove("deleted_at");
    map_enums(&mut out);
    Value::Object(out)
}

pub fn tx_list_attrs(m: &Map<String, Value>) -> Value {
    serde_json::json!({
        "transaction_hash": m.get("tx_hash").cloned().unwrap_or(Value::Null),
        "block_number": sfield_or_empty(m, "block_number"),
        "block_timestamp": sfield_or_empty(m, "block_timestamp"),
        "capacity_involved": sfield(m, "capacity_involved"),
        "live_cell_changes": sfield(m, "live_cell_changes"),
    })
}

/// Mirror Rails `CkbUtils.hash_value_to_s`: preserve booleans and arrays,
/// recurse into objects, and stringify numbers and nulls (`nil.to_s == ""`).
pub fn hash_value_to_s(v: Value) -> Value {
    match v {
        Value::Object(m) => Value::Object(
            m.into_iter()
                .map(|(k, val)| {
                    let mapped = match val {
                        Value::Bool(b) => Value::Bool(b),
                        Value::Array(arr) => Value::Array(arr),
                        Value::Object(_) => hash_value_to_s(val),
                        Value::String(s) => Value::String(s),
                        Value::Number(n) => Value::String(n.to_string()),
                        Value::Null => Value::String(String::new()),
                    };
                    (k, mapped)
                })
                .collect(),
        ),
        other => other,
    }
}

pub fn _unused(_m: &Map<String, Value>) {
    let _ = get_i64(_m, "id");
    let _ = str_map(_m.clone(), &[]);
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn hash_value_to_s_mirrors_rails_ckb_utils() {
        let out = hash_value_to_s(json!({
            "id": 42,
            "from_cellbase": false,
            "capacity": "10000000000",
            "occupied_capacity": 6100000000_i64,
            "consumed_tx_hash": null,
            "tags": ["xudt"],
            "since": { "raw": "0x0000000000000000", "median_timestamp": 1700000000000_i64 },
        }));
        assert_eq!(out["id"], json!("42"));
        assert_eq!(out["from_cellbase"], json!(false));
        assert_eq!(out["capacity"], json!("10000000000"));
        assert_eq!(out["occupied_capacity"], json!("6100000000"));
        assert_eq!(out["consumed_tx_hash"], json!(""));
        assert_eq!(out["tags"], json!(["xudt"]));
        assert_eq!(
            out["since"],
            json!({ "raw": "0x0000000000000000", "median_timestamp": "1700000000000" })
        );
    }

    #[test]
    fn enum_name_maps_rgbpp_and_cell_status() {
        assert_eq!(
            enum_name("transfer_step", &json!(0)),
            Some(json!("isomorphic"))
        );
        assert_eq!(
            enum_name("transfer_step", &json!(1)),
            Some(json!("unlock"))
        );
        assert_eq!(enum_name("leap_direction", &json!(0)), Some(json!("in")));
        assert_eq!(
            enum_name("leap_direction", &json!(2)),
            Some(json!("leapoutBTC"))
        );
        assert_eq!(enum_name("status", &json!(0)), Some(json!("live")));
        assert_eq!(enum_name("status", &json!(1)), Some(json!("dead")));
        assert_eq!(
            enum_name("token_item_status", &json!(0)),
            Some(json!("burnt"))
        );
        assert_eq!(
            enum_name("token_item_status", &json!(1)),
            Some(json!("normal"))
        );
    }

    #[test]
    fn create_timestamp_uses_exact_utc_millis() {
        for (iso, expected) in [
            ("2024-04-10 13:43:02.378", "1712756582378"),
            ("2024-04-29 14:31:51.117", "1714401111117"),
            ("2024-08-23 23:03:20.413", "1724454200413"),
            ("2023-12-31 07:29:18.081", "1704007758081"),
        ] {
            let mut m = serde_json::Map::new();
            m.insert("created_at".into(), json!(iso));
            let out = super::tx_preview_attrs(
                &m,
                json!([]),
                json!([]),
                0,
                0,
                json!(null),
                false,
                false,
                json!(null),
                json!(null),
            );
            assert_eq!(out["create_timestamp"], json!(expected), "failed for {iso}");
            assert!(
                out["created_at"].as_str().unwrap().ends_with(" UTC"),
                "expected UTC created_at for {iso}, got {:?}",
                out["created_at"]
            );
        }
    }
}

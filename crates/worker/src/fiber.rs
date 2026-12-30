use crate::watermarks::{beijing_beginning_of_day, retry_on_deadlock};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use bigdecimal::BigDecimal;
use ckb_explorer_core::Config;
use serde_json::{json, Value};
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::collections::HashMap;
use std::str::FromStr;
use std::time::Duration;

/// Mockable Fiber Graph JSON-RPC 2.0 client.
#[async_trait]
pub trait FiberRpcClient: Send + Sync {
    async fn call(&self, method: &str, params: Value) -> Result<Value>;
}

pub struct HttpFiberClient {
    url: String,
    client: reqwest::Client,
}

impl HttpFiberClient {
    pub fn from_config(cfg: &Config) -> Option<Self> {
        let url = cfg.fiber_node_url.as_ref()?.trim();
        if url.is_empty() {
            return None;
        }
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(60))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Some(Self {
            url: url.to_string(),
            client,
        })
    }
}

#[async_trait]
impl FiberRpcClient for HttpFiberClient {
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
            .with_context(|| format!("Fiber RPC {method} to {} failed", self.url))?;
        if !resp.status().is_success() {
            return Err(anyhow!(
                "Fiber RPC {method} returned HTTP {}",
                resp.status()
            ));
        }
        let val: Value = resp.json().await?;
        if let Some(err) = val.get("error").filter(|v| !v.is_null()) {
            return Err(anyhow!("Fiber RPC {method} error: {err}"));
        }
        val.get("result")
            .filter(|v| !v.is_null())
            .cloned()
            .ok_or_else(|| anyhow!("Fiber RPC {method} response missing non-null 'result'"))
    }
}

fn parse_hex_i64(val: Option<&Value>) -> Option<i64> {
    let v = val?;
    if let Some(n) = v.as_i64() {
        return Some(n);
    }
    let s = v.as_str()?;
    if let Some(hex_s) = s.strip_prefix("0x") {
        i64::from_str_radix(hex_s, 16).ok()
    } else {
        s.parse::<i64>().ok()
    }
}

fn parse_hex_u128(val: Option<&Value>) -> Option<u128> {
    let v = val?;
    if let Some(n) = v.as_u64() {
        return Some(n as u128);
    }
    let s = v.as_str()?;
    if let Some(hex_s) = s.strip_prefix("0x") {
        u128::from_str_radix(hex_s, 16).ok()
    } else {
        s.parse::<u128>().ok()
    }
}

fn extract_peer_id(addresses: &[String]) -> Option<String> {
    let first = addresses.first()?;
    let parts: Vec<&str> = first.split('/').collect();
    for (i, part) in parts.iter().enumerate() {
        if (*part == "p2p" || *part == "ipfs") && i + 1 < parts.len() {
            return Some(parts[i + 1].to_string());
        }
    }
    None
}

/// Paginate Fiber RPC `graph_nodes` or `graph_channels` until cursor terminates.
async fn paginate_fiber<C: FiberRpcClient>(
    client: &C,
    method: &str,
    list_key: &str,
) -> Result<Vec<Value>> {
    let mut all = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let params = match &cursor {
            Some(c) => json!([{ "limit": "0x64", "after": c }]),
            None => json!([{ "limit": "0x64" }]),
        };
        let res = client.call(method, params).await?;
        let arr = res
            .get(list_key)
            .and_then(|v| v.as_array())
            .ok_or_else(|| {
                anyhow!("Fiber RPC {method} response missing array field '{list_key}'")
            })?;
        all.extend(arr.iter().cloned());
        let next = res
            .get("last_cursor")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        match next {
            None => break,
            Some(ref c) if c == "0x" || Some(c) == cursor.as_ref() => break,
            Some(c) => cursor = Some(c),
        }
    }
    Ok(all)
}

/// `FiberGraphDetectWorker` replacement (every 4h):
/// Syncs `fiber_graph_nodes`, `fiber_udt_cfg_infos`, `fiber_graph_channels` (with `paranoia` soft-delete),
/// and recomputes daily `fiber_statistics`.
pub async fn run_fiber_graph_detect<C: FiberRpcClient>(
    pool: &PgPool,
    client: &C,
) -> Result<(usize, usize)> {
    let nodes = paginate_fiber(client, "graph_nodes", "nodes").await?;
    let channels = paginate_fiber(client, "graph_channels", "channels").await?;

    let mut db_tx = pool.begin().await?;
    let mut active_node_ids: Vec<String> = Vec::with_capacity(nodes.len());
    let mut active_outpoints: Vec<String> = Vec::with_capacity(channels.len());

    // 1. Upsert fiber_graph_nodes & fiber_udt_cfg_infos (reviving deleted_at = NULL).
    //    Fiber v0.11+ renamed `node_id` -> `pubkey` (and `node_name` -> `alias`); support both.
    for node in &nodes {
        let Some(node_id) = node
            .get("node_id")
            .or_else(|| node.get("pubkey"))
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        active_node_ids.push(node_id.to_string());

        let node_name = node
            .get("node_name")
            .or_else(|| node.get("alias"))
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let addresses: Vec<String> = node
            .get("addresses")
            .and_then(|v| v.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default();
        let peer_id = extract_peer_id(&addresses);
        let timestamp = parse_hex_i64(node.get("timestamp")).unwrap_or(0);
        let chain_hash = node.get("chain_hash").and_then(|v| v.as_str());
        let min_funding = parse_hex_u128(node.get("auto_accept_min_ckb_funding_amount"))
            .map(BigDecimal::from);

        let graph_node_id: i64 = sqlx::query_scalar(
            "INSERT INTO fiber_graph_nodes \
                (node_name, node_id, addresses, timestamp, chain_hash, \
                 auto_accept_min_ckb_funding_amount, peer_id, deleted_at, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, NULL, NOW(), NOW()) \
             ON CONFLICT (node_id) DO UPDATE SET \
                node_name = EXCLUDED.node_name, \
                addresses = EXCLUDED.addresses, \
                timestamp = EXCLUDED.timestamp, \
                chain_hash = EXCLUDED.chain_hash, \
                auto_accept_min_ckb_funding_amount = EXCLUDED.auto_accept_min_ckb_funding_amount, \
                peer_id = EXCLUDED.peer_id, \
                deleted_at = NULL, \
                updated_at = NOW() \
             RETURNING id",
        )
        .bind(node_name)
        .bind(node_id)
        .bind(&addresses)
        .bind(timestamp)
        .bind(chain_hash)
        .bind(&min_funding)
        .bind(peer_id.as_deref())
        .fetch_one(&mut *db_tx)
        .await?;

        if let Some(udt_cfgs) = node
            .get("udt_cfg_infos")
            .and_then(|v| v.as_array())
        {
            for info in udt_cfgs {
                let Some(script) = info.get("script") else {
                    continue;
                };
                let Some(udt_id) = find_udt_by_script(&mut db_tx, script).await? else {
                    continue;
                };
                let auto_amt = BigDecimal::from(
                    parse_hex_u128(info.get("auto_accept_amount")).unwrap_or(0),
                );
                sqlx::query(
                    "INSERT INTO fiber_udt_cfg_infos \
                        (fiber_graph_node_id, udt_id, auto_accept_amount, deleted_at, created_at, updated_at) \
                     VALUES ($1, $2, $3, NULL, NOW(), NOW()) \
                     ON CONFLICT (fiber_graph_node_id, udt_id) DO UPDATE SET \
                        auto_accept_amount = EXCLUDED.auto_accept_amount, \
                        deleted_at = NULL, \
                        updated_at = NOW()",
                )
                .bind(graph_node_id)
                .bind(udt_id)
                .bind(&auto_amt)
                .execute(&mut *db_tx)
                .await?;
            }
        }
    }

    // 2. Upsert fiber_graph_channels (reviving deleted_at = NULL).
    for ch in &channels {
        let Some(outpoint) = ch.get("channel_outpoint").and_then(|v| v.as_str()) else {
            continue;
        };
        active_outpoints.push(outpoint.to_string());

        let node1 = ch.get("node1").and_then(|v| v.as_str()).unwrap_or("");
        let node2 = ch.get("node2").and_then(|v| v.as_str()).unwrap_or("");
        let created_ts = parse_hex_i64(ch.get("created_timestamp")).unwrap_or(0);
        let capacity = BigDecimal::from(parse_hex_u128(ch.get("capacity")).unwrap_or(0));
        let chain_hash = ch.get("chain_hash").and_then(|v| v.as_str());
        let udt_id = if let Some(script) = ch.get("udt_type_script").filter(|v| v.is_object()) {
            find_udt_by_script(&mut db_tx, script).await?
        } else {
            None
        };

        // Parse channel_outpoint: 66-char tx_hash ("0x...") + 8-char LE u32 cell_index.
        // Skip channels whose funding cell is not yet synced (matching Ruby FiberGraphChannel validation;
        // `outpoint` remains in `active_outpoints` so an existing row isn't soft-deleted).
        let (open_tx_id, cell_output_id, address_id) =
            resolve_channel_outpoint(&mut db_tx, outpoint).await?;
        let (Some(open_tx_id), Some(cell_output_id)) = (open_tx_id, cell_output_id) else {
            tracing::warn!(channel_outpoint = outpoint, "fiber channel funding cell not yet synced; skipping");
            continue;
        };

        let u1_json = parse_channel_update_info(ch.get("update_info_of_node1"));
        let u2_json = parse_channel_update_info(ch.get("update_info_of_node2"));

        let ch_id: i64 = sqlx::query_scalar(
            "INSERT INTO fiber_graph_channels \
                (channel_outpoint, node1, node2, created_timestamp, capacity, chain_hash, \
                 udt_id, open_transaction_id, cell_output_id, address_id, \
                 update_info_of_node1, update_info_of_node2, \
                 deleted_at, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, NULL, NOW(), NOW()) \
             ON CONFLICT (channel_outpoint) DO UPDATE SET \
                node1 = EXCLUDED.node1, \
                node2 = EXCLUDED.node2, \
                created_timestamp = EXCLUDED.created_timestamp, \
                capacity = EXCLUDED.capacity, \
                chain_hash = EXCLUDED.chain_hash, \
                udt_id = COALESCE(EXCLUDED.udt_id, fiber_graph_channels.udt_id), \
                open_transaction_id = COALESCE(EXCLUDED.open_transaction_id, fiber_graph_channels.open_transaction_id), \
                cell_output_id = COALESCE(EXCLUDED.cell_output_id, fiber_graph_channels.cell_output_id), \
                address_id = COALESCE(EXCLUDED.address_id, fiber_graph_channels.address_id), \
                update_info_of_node1 = EXCLUDED.update_info_of_node1, \
                update_info_of_node2 = EXCLUDED.update_info_of_node2, \
                deleted_at = NULL, \
                updated_at = NOW() \
             RETURNING id",
        )
        .bind(outpoint)
        .bind(node1)
        .bind(node2)
        .bind(created_ts)
        .bind(&capacity)
        .bind(chain_hash)
        .bind(udt_id)
        .bind(open_tx_id)
        .bind(cell_output_id)
        .bind(address_id)
        .bind(&u1_json)
        .bind(&u2_json)
        .fetch_one(&mut *db_tx)
        .await?;

        // Populate `fiber_account_books` for ALL participating addresses of `open_transaction.account_books`
        // (matching Ruby `FiberGraphDetectWorker#build_fiber_account_books`), plus fallback to funding cell address.
        let inserted_ab = sqlx::query(
            "INSERT INTO fiber_account_books (fiber_graph_channel_id, ckb_transaction_id, address_id) \
             SELECT $1, $2, ab.address_id \
             FROM account_books ab \
             WHERE ab.ckb_transaction_id = $2 \
             ON CONFLICT (address_id, ckb_transaction_id) DO NOTHING",
        )
        .bind(ch_id)
        .bind(open_tx_id)
        .execute(&mut *db_tx)
        .await?;

        if inserted_ab.rows_affected() == 0 {
            if let Some(addr_id) = address_id {
                sqlx::query(
                    "INSERT INTO fiber_account_books (fiber_graph_channel_id, ckb_transaction_id, address_id) \
                     VALUES ($1, $2, $3) \
                     ON CONFLICT (address_id, ckb_transaction_id) DO NOTHING",
                )
                .bind(ch_id)
                .bind(open_tx_id)
                .bind(addr_id)
                .execute(&mut *db_tx)
                .await?;
            }
        }
    }

    // 3. Soft-delete missing nodes (+ cascade fiber_udt_cfg_infos) and missing channels (paranoia semantics).
    //    Safety guard: NEVER wipe all existing rows when the parsed active list is empty (protects against
    //    RPC field renames, transient empty node snapshots, or misconfigured endpoints).
    if active_node_ids.is_empty() {
        tracing::warn!(
            raw_nodes = nodes.len(),
            "skipping fiber_graph_nodes soft-delete because active_node_ids is empty"
        );
    } else {
        let deleted_node_ids: Vec<i64> = sqlx::query_scalar(
            "UPDATE fiber_graph_nodes SET deleted_at = NOW() \
             WHERE deleted_at IS NULL AND NOT (node_id = ANY($1)) \
             RETURNING id",
        )
        .bind(&active_node_ids)
        .fetch_all(&mut *db_tx)
        .await?;
        if !deleted_node_ids.is_empty() {
            sqlx::query(
                "UPDATE fiber_udt_cfg_infos SET deleted_at = NOW() \
                 WHERE deleted_at IS NULL AND fiber_graph_node_id = ANY($1)",
            )
            .bind(&deleted_node_ids)
            .execute(&mut *db_tx)
            .await?;
        }
    }

    if active_outpoints.is_empty() {
        tracing::warn!(
            raw_channels = channels.len(),
            "skipping fiber_graph_channels soft-delete because active_outpoints is empty"
        );
    } else {
        sqlx::query(
            "UPDATE fiber_graph_channels SET deleted_at = NOW() \
             WHERE deleted_at IS NULL AND NOT (channel_outpoint = ANY($1))",
        )
        .bind(&active_outpoints)
        .execute(&mut *db_tx)
        .await?;
    }

    // 4. Recompute daily `fiber_statistics` snapshot (Beijing day boundary).
    compute_fiber_statistics(&mut db_tx).await?;

    db_tx.commit().await?;
    Ok((active_node_ids.len(), active_outpoints.len()))
}

/// `UpdateFiberChannelWorker` replacement (every 1h, enabled only when `FIBER_NODE_URL` is set):
/// Single SQL reconciliation marking `closed_transaction_id` on open channels (including soft-deleted)
/// whose funding `cell_output` has been consumed, locking rows in deterministic `id ASC` order with
/// deadlock retry.
pub async fn run_update_fiber_channels(pool: &PgPool) -> Result<usize> {
    retry_on_deadlock(|| async {
        let mut db_tx = pool.begin().await?;
        let closed_rows = sqlx::query(
            "WITH to_close AS ( \
                SELECT fgc.id AS channel_id, \
                       co.consumed_by_id::bigint AS tx_id, \
                       co.address_id::bigint AS addr_id \
                FROM fiber_graph_channels fgc \
                JOIN cell_outputs co ON co.id = fgc.cell_output_id AND co.status = 1 \
                WHERE fgc.closed_transaction_id IS NULL \
                  AND co.consumed_by_id IS NOT NULL \
                ORDER BY fgc.id ASC \
             ) \
             UPDATE fiber_graph_channels fgc \
             SET closed_transaction_id = tc.tx_id, updated_at = NOW() \
             FROM to_close tc \
             WHERE fgc.id = tc.channel_id \
             RETURNING fgc.id AS channel_id, tc.tx_id, tc.addr_id",
        )
        .fetch_all(&mut *db_tx)
        .await
        .context("failed to reconcile closed fiber_graph_channels")?;

        let count = closed_rows.len();
        for r in closed_rows {
            let ch_id: i64 = r.try_get("channel_id")?;
            let tx_id: i64 = r.try_get("tx_id")?;
            let addr_id: i64 = r.try_get("addr_id")?;
            let inserted = sqlx::query(
                "INSERT INTO fiber_account_books (fiber_graph_channel_id, ckb_transaction_id, address_id) \
                 SELECT $1, $2, ab.address_id \
                 FROM account_books ab \
                 WHERE ab.ckb_transaction_id = $2 \
                 ON CONFLICT (address_id, ckb_transaction_id) DO NOTHING",
            )
            .bind(ch_id)
            .bind(tx_id)
            .execute(&mut *db_tx)
            .await?;
            if inserted.rows_affected() == 0 {
                sqlx::query(
                    "INSERT INTO fiber_account_books (fiber_graph_channel_id, ckb_transaction_id, address_id) \
                     VALUES ($1, $2, $3) \
                     ON CONFLICT (address_id, ckb_transaction_id) DO NOTHING",
                )
                .bind(ch_id)
                .bind(tx_id)
                .bind(addr_id)
                .execute(&mut *db_tx)
                .await?;
            }
        }

        db_tx.commit().await?;
        Ok(count)
    })
    .await
}

async fn find_udt_by_script(
    db_tx: &mut Transaction<'_, Postgres>,
    script: &Value,
) -> Result<Option<i64>> {
    let Some(ch) = script.get("code_hash").and_then(|v| v.as_str()) else {
        return Ok(None);
    };
    let Some(ht) = script.get("hash_type").and_then(|v| v.as_str()) else {
        return Ok(None);
    };
    let args = script.get("args").and_then(|v| v.as_str()).unwrap_or("0x");
    let Ok(ch_bytes) = hex::decode(ch.trim_start_matches("0x")) else {
        return Ok(None);
    };
    let id: Option<i64> = sqlx::query_scalar(
        "SELECT id FROM udts WHERE code_hash = $1 AND hash_type = $2 AND args = $3 LIMIT 1",
    )
    .bind(&ch_bytes)
    .bind(ht)
    .bind(args)
    .fetch_optional(&mut **db_tx)
    .await?;
    Ok(id)
}

async fn resolve_channel_outpoint(
    db_tx: &mut Transaction<'_, Postgres>,
    outpoint: &str,
) -> Result<(Option<i64>, Option<i64>, Option<i64>)> {
    if outpoint.len() < 74 || !outpoint.starts_with("0x") {
        return Ok((None, None, None));
    }
    let Ok(tx_hash_bytes) = hex::decode(&outpoint[2..66]) else {
        return Ok((None, None, None));
    };
    let Ok(idx_bytes) = hex::decode(&outpoint[66..74]) else {
        return Ok((None, None, None));
    };
    let cell_index = u32::from_le_bytes(idx_bytes.try_into().unwrap_or([0; 4])) as i32;

    let row = sqlx::query(
        "SELECT co.id AS cell_id, co.ckb_transaction_id AS tx_id, co.address_id::bigint AS addr_id \
         FROM cell_outputs co \
         WHERE co.tx_hash = $1 AND co.cell_index = $2 AND co.status IN (0, 1) \
         ORDER BY co.status ASC LIMIT 1",
    )
    .bind(&tx_hash_bytes)
    .bind(cell_index)
    .fetch_optional(&mut **db_tx)
    .await?;

    if let Some(r) = row {
        Ok((
            r.try_get("tx_id")?,
            Some(r.try_get("cell_id")?),
            r.try_get("addr_id")?,
        ))
    } else {
        Ok((None, None, None))
    }
}

fn parse_channel_update_info(val: Option<&Value>) -> Value {
    let Some(obj) = val.and_then(|v| v.as_object()).filter(|m| !m.is_empty()) else {
        return json!({});
    };
    let ts = parse_hex_i64(obj.get("timestamp"));
    let enabled = obj.get("enabled").and_then(|v| v.as_bool());
    let outbound = obj.get("outbound_liquidity").cloned().unwrap_or(Value::Null);
    let tlc_expiry = parse_hex_i64(obj.get("tlc_expiry_delta"));
    // Use u128 for tlc_minimum_value so UDT channels with > i64::MAX base units never overflow.
    let tlc_min_val = parse_hex_u128(obj.get("tlc_minimum_value")).map(|n| {
        if let Ok(n64) = u64::try_from(n) {
            Value::Number(serde_json::Number::from(n64))
        } else {
            Value::String(n.to_string())
        }
    });
    let fee_rate = parse_hex_i64(obj.get("fee_rate"));

    json!({
        "timestamp": ts,
        "enabled": enabled,
        "outbound_liquidity": outbound,
        "tlc_expiry_delta": tlc_expiry,
        "tlc_minimum_value": tlc_min_val,
        "fee_rate": fee_rate,
    })
}

async fn compute_fiber_statistics(db_tx: &mut Transaction<'_, Postgres>) -> Result<()> {
    let total_nodes: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM fiber_graph_nodes WHERE deleted_at IS NULL",
    )
    .fetch_one(&mut **db_tx)
    .await?;

    let active_channels = sqlx::query(
        "SELECT capacity::text AS cap_s, update_info_of_node1, update_info_of_node2 \
         FROM fiber_graph_channels WHERE deleted_at IS NULL",
    )
    .fetch_all(&mut **db_tx)
    .await?;

    let total_channels = active_channels.len() as i64;
    let mut total_capacity: i128 = 0;
    let mut caps: Vec<i128> = Vec::with_capacity(active_channels.len());
    let mut pair_fee_sums: Vec<i128> = Vec::new();
    let mut all_fee_rates: Vec<i128> = Vec::new();

    for r in &active_channels {
        let cap: i128 = r
            .try_get::<Option<String>, _>("cap_s")?
            .and_then(|s| parse_decimal_i128(&s))
            .unwrap_or(0);
        total_capacity = total_capacity.saturating_add(cap);
        caps.push(cap);

        let u1: Value = r
            .try_get::<Option<Value>, _>("update_info_of_node1")?
            .unwrap_or(Value::Null);
        let u2: Value = r
            .try_get::<Option<Value>, _>("update_info_of_node2")?
            .unwrap_or(Value::Null);
        let f1 = parse_hex_i64(u1.get("fee_rate")).map(i128::from);
        let f2 = parse_hex_i64(u2.get("fee_rate")).map(i128::from);
        if let (Some(a), Some(b)) = (f1, f2) {
            pair_fee_sums.push(a.saturating_add(b));
        }
        if let Some(a) = f1 {
            all_fee_rates.push(a);
        }
        if let Some(b) = f2 {
            all_fee_rates.push(b);
        }
    }

    let total_capacity_i64 = clamp_i128_to_i64(total_capacity);
    let mean_value_locked = if total_channels > 0 {
        clamp_i128_to_i64(total_capacity / (total_channels as i128))
    } else {
        0
    };
    let mean_fee_rate = if !pair_fee_sums.is_empty() {
        let sum: i128 = pair_fee_sums
            .iter()
            .fold(0i128, |acc, &v| acc.saturating_add(v));
        clamp_i128_to_i32(sum / (pair_fee_sums.len() as i128))
    } else {
        0
    };
    let medium_value_locked = median_i128(&mut caps).map(clamp_i128_to_i64);
    let medium_fee_rate = median_i128(&mut all_fee_rates).map(clamp_i128_to_i32);

    // `total_liquidity` matching FiberStatistic#total_liquidity (intentionally includes soft-deleted
    // channels with `closed_transaction_id IS NULL`, matching `FiberGraphChannel.with_deleted`).
    let liq_rows = sqlx::query(
        "SELECT fgc.capacity::text AS cap_s, co.cell_type, co.type_hash, co.udt_amount::text AS udt_s \
         FROM fiber_graph_nodes fgn \
         JOIN fiber_graph_channels fgc ON (fgc.node1 = fgn.node_id OR fgc.node2 = fgn.node_id) \
         LEFT JOIN cell_outputs co ON co.id = fgc.cell_output_id AND co.status IN (0, 1) \
         WHERE fgn.deleted_at IS NULL AND fgc.closed_transaction_id IS NULL",
    )
    .fetch_all(&mut **db_tx)
    .await?;

    let mut liq_map: HashMap<String, BigDecimal> = HashMap::new();
    for r in liq_rows {
        let ct: Option<i32> = r.try_get("cell_type")?;
        if matches!(ct, Some(3) | Some(15) | Some(17)) {
            if let Some(th) = r.try_get::<Option<String>, _>("type_hash")? {
                let amt = r
                    .try_get::<Option<String>, _>("udt_s")?
                    .and_then(|s| BigDecimal::from_str(&s).ok())
                    .unwrap_or_else(|| BigDecimal::from(0u8));
                *liq_map.entry(th).or_insert_with(|| BigDecimal::from(0u8)) += amt;
                continue;
            }
        }
        let cap = r
            .try_get::<Option<String>, _>("cap_s")?
            .and_then(|s| BigDecimal::from_str(&s).ok())
            .unwrap_or_else(|| BigDecimal::from(0u8));
        *liq_map
            .entry(String::new())
            .or_insert_with(|| BigDecimal::from(0u8)) += cap;
    }

    let mut liq_json = serde_json::Map::new();
    for (k, v) in liq_map {
        // Match Ruby `Hash.new { |h, k| h[k] = 0.0 }` + `hash_value_to_s` float string formatting ("10000.0").
        liq_json.insert(k, Value::String(v.with_scale(1).to_plain_string()));
    }

    let day_ts = beijing_beginning_of_day(chrono::Utc::now().timestamp()) as i32;
    sqlx::query(
        "INSERT INTO fiber_statistics \
            (total_nodes, total_channels, total_capacity, mean_value_locked, mean_fee_rate, \
             medium_value_locked, medium_fee_rate, total_liquidity, created_at_unixtimestamp, \
             created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW(), NOW()) \
         ON CONFLICT (created_at_unixtimestamp) DO UPDATE SET \
            total_nodes = EXCLUDED.total_nodes, \
            total_channels = EXCLUDED.total_channels, \
            total_capacity = EXCLUDED.total_capacity, \
            mean_value_locked = EXCLUDED.mean_value_locked, \
            mean_fee_rate = EXCLUDED.mean_fee_rate, \
            medium_value_locked = EXCLUDED.medium_value_locked, \
            medium_fee_rate = EXCLUDED.medium_fee_rate, \
            total_liquidity = EXCLUDED.total_liquidity, \
            updated_at = NOW()",
    )
    .bind(total_nodes as i32)
    .bind(total_channels as i32)
    .bind(total_capacity_i64)
    .bind(mean_value_locked)
    .bind(mean_fee_rate)
    .bind(medium_value_locked)
    .bind(medium_fee_rate)
    .bind(Value::Object(liq_json))
    .bind(day_ts)
    .execute(&mut **db_tx)
    .await?;

    Ok(())
}

fn parse_decimal_i128(s: &str) -> Option<i128> {
    let trimmed = s.trim();
    let int_part = trimmed.split('.').next()?;
    int_part.parse::<i128>().ok()
}

fn clamp_i128_to_i64(v: i128) -> i64 {
    v.clamp(i64::MIN as i128, i64::MAX as i128) as i64
}

fn clamp_i128_to_i32(v: i128) -> i32 {
    v.clamp(i32::MIN as i128, i32::MAX as i128) as i32
}

fn median_i128(vals: &mut [i128]) -> Option<i128> {
    if vals.is_empty() {
        return None;
    }
    vals.sort_unstable();
    let mid = vals.len() / 2;
    Some(if vals.len() % 2 == 1 {
        vals[mid]
    } else {
        let a = vals[mid - 1];
        let b = vals[mid];
        (a / 2) + (b / 2) + ((a % 2 + b % 2) / 2)
    })
}

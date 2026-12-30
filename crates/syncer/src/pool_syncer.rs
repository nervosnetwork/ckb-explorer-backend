use crate::advisory_lock::{with_advisory_lock, CKB_SYNCER_LOCK_NAME};
use crate::cell_classifier::CellClassifier;
use crate::tx_parser::{
    parse_pool_tx_entry, parse_rejected_tx_event, ParsedPendingTx, RejectedTxEvent,
};
use anyhow::{Context, Result};
use bigdecimal::BigDecimal;
use ckb_explorer_core::Config;
use ckb_jsonrpc_types::PoolTransactionEntry;
use futures_util::{SinkExt, StreamExt};
use sqlx::{postgres::PgPoolOptions, PgConnection, PgPool, Row};
use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch, RwLock};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing_subscriber::EnvFilter;

const TX_STATUS_PENDING: i32 = 0;
const TX_STATUS_COMMITTED: i32 = 2;
const TX_STATUS_REJECTED: i32 = 3;

const CELL_STATUS_PENDING: i16 = 2;
const CELL_STATUS_REJECTED: i16 = 3;

const BATCH_SIZE: usize = 100;
const BATCH_FLUSH_MS: u64 = 100;
const REJECTED_GC_INTERVAL_SECS: u64 = 3600;
const REJECTED_RETENTION_HOURS: i64 = 4;
const SSRI_REFRESH_INTERVAL_SECS: u64 = 300;

#[derive(Debug, Clone)]
pub enum PoolEvent {
    NewTransaction(Box<PoolTransactionEntry>),
    RejectedTransaction(RejectedTxEvent),
}

/// Normalize `CKB_WS_URL`: legacy Ruby config often sets `http://host:28114` or `https://...`
/// because `Async::HTTP::Endpoint` accepted HTTP schemes for WebSockets.
pub fn normalize_ws_url(raw: &str) -> String {
    if let Some(rest) = raw.strip_prefix("http://") {
        format!("ws://{rest}")
    } else if let Some(rest) = raw.strip_prefix("https://") {
        format!("wss://{rest}")
    } else {
        raw.to_string()
    }
}

/// Refresh SSRI UDT `(code_hash, hash_type)` set from `ssri_contracts` table so
/// `CellClassifier` classifies SSRI cells without touching Redis.
pub async fn load_ssri_udt_code_hashes(pool: &PgPool) -> HashSet<(String, String)> {
    let rows = sqlx::query(
        "SELECT code_hash, hash_type FROM ssri_contracts WHERE is_udt = true AND code_hash IS NOT NULL AND hash_type IS NOT NULL",
    )
    .fetch_all(pool)
    .await;
    let Ok(rows) = rows else {
        return HashSet::new();
    };
    let mut set = HashSet::with_capacity(rows.len());
    for row in rows {
        let code_hash: Option<String> = row
            .try_get::<Option<Vec<u8>>, _>("code_hash")
            .ok()
            .flatten()
            .map(|b| crate::codecs::decode_hex_bytea(&b));
        let hash_type: Option<String> = row.try_get("hash_type").ok().flatten();
        if let (Some(ch), Some(ht)) = (code_hash, hash_type) {
            set.insert((ch, ht));
        }
    }
    set
}

/// Import a batch of `PoolTransactionEntry` items into PostgreSQL on an already-locked
/// connection (caller holds `"CkbSyncer"` advisory lock).
pub async fn import_pending_entries(
    conn: &mut PgConnection,
    entries: &[PoolTransactionEntry],
    classifier: &CellClassifier,
) -> Result<usize> {
    if entries.is_empty() {
        return Ok(0);
    }

    // 1. Check which tx hashes are already committed so we update confirmation_time instead of inserting duplicates.
    let mut all_tx_hashes_bytes: Vec<Vec<u8>> = Vec::with_capacity(entries.len());
    for entry in entries {
        all_tx_hashes_bytes.push(entry.transaction.hash.as_bytes().to_vec());
    }

    let committed_rows = sqlx::query(
        "SELECT id, tx_hash, block_timestamp, confirmation_time \
         FROM ckb_transactions \
         WHERE tx_status = $1 AND tx_hash = ANY($2)",
    )
    .bind(TX_STATUS_COMMITTED)
    .bind(&all_tx_hashes_bytes)
    .fetch_all(&mut *conn)
    .await
    .context("failed to query committed txs")?;

    let mut committed_map: HashMap<Vec<u8>, (i64, Option<i64>, Option<i64>)> =
        HashMap::with_capacity(committed_rows.len());
    for row in committed_rows {
        let id: i64 = row.try_get("id")?;
        let tx_hash: Vec<u8> = row.try_get("tx_hash")?;
        let block_ts: Option<i64> = row.try_get("block_timestamp").ok();
        let conf_time: Option<i64> = row.try_get("confirmation_time").ok();
        committed_map.insert(tx_hash, (id, block_ts, conf_time));
    }

    let mut to_import_entries: Vec<&PoolTransactionEntry> = Vec::new();
    for entry in entries {
        let h_bytes = entry.transaction.hash.as_bytes();
        if let Some(&(tx_id, block_ts, conf_time)) = committed_map.get(h_bytes) {
            if conf_time.is_none() {
                if let Some(bts) = block_ts {
                    let pool_ts = u64::from(entry.timestamp) as i64;
                    let computed = bts.saturating_sub(pool_ts) / 1000;
                    sqlx::query(
                        "UPDATE ckb_transactions \
                         SET confirmation_time = $1, updated_at = NOW() \
                         WHERE id = $2 AND tx_status = $3 AND confirmation_time IS NULL",
                    )
                    .bind(computed)
                    .bind(tx_id)
                    .bind(TX_STATUS_COMMITTED)
                    .execute(&mut *conn)
                    .await
                    .context("failed to backfill confirmation_time on committed tx")?;
                }
            }
        } else {
            to_import_entries.push(entry);
        }
    }

    if to_import_entries.is_empty() {
        return Ok(0);
    }

    // 2. Preload any matching omiga_inscription_infos type_hashes for cell classification.
    let mut candidate_type_hashes: Vec<String> = Vec::new();
    for entry in &to_import_entries {
        for out in &entry.transaction.inner.outputs {
            if let Some(ts) = &out.type_ {
                let parsed = crate::tx_parser::parse_script(ts);
                candidate_type_hashes.push(parsed.script_hash_hex);
            }
        }
    }
    candidate_type_hashes.sort();
    candidate_type_hashes.dedup();

    let omiga_set: HashSet<String> = if candidate_type_hashes.is_empty() {
        HashSet::new()
    } else {
        sqlx::query_scalar::<_, String>(
            "SELECT udt_hash FROM omiga_inscription_infos WHERE udt_hash = ANY($1)",
        )
        .bind(&candidate_type_hashes)
        .fetch_all(&mut *conn)
        .await
        .unwrap_or_default()
        .into_iter()
        .collect()
    };

    // 3. Parse all pending transactions, deduplicating by tx_hash_hex (keeping the latest entry)
    // so duplicate WS events in the same micro-batch cannot double-count account_books.income.
    let mut parsed_txs: Vec<ParsedPendingTx> = Vec::with_capacity(to_import_entries.len());
    let mut seen_idx: HashMap<String, usize> = HashMap::with_capacity(to_import_entries.len());
    for entry in &to_import_entries {
        match parse_pool_tx_entry(entry, classifier, |th| omiga_set.contains(th)) {
            Ok(p) => {
                if let Some(&existing_i) = seen_idx.get(&p.tx_hash_hex) {
                    parsed_txs[existing_i] = p;
                } else {
                    seen_idx.insert(p.tx_hash_hex.clone(), parsed_txs.len());
                    parsed_txs.push(p);
                }
            }
            Err(err) => {
                tracing::warn!(error = %err, "skipping malformed pool transaction");
            }
        }
    }

    if parsed_txs.is_empty() {
        return Ok(0);
    }

    let imported = parsed_txs.len();
    import_parsed_pending_txs(conn, &parsed_txs).await?;
    Ok(imported)
}

/// Write a batch of parsed pending transactions atomically inside a single PostgreSQL transaction.
pub async fn import_parsed_pending_txs(
    conn: &mut PgConnection,
    txs: &[ParsedPendingTx],
) -> Result<()> {
    if txs.is_empty() {
        return Ok(());
    }

    let mut db_tx = sqlx::Connection::begin(&mut *conn)
        .await
        .context("failed to begin PG transaction for pending tx batch")?;

    // 0. If any incoming pending tx was previously marked `rejected` (tx_status = 3) and re-entered
    //    the mempool, delete the stale rejected row and its children first so (0, H) and (3, H) never coexist.
    let incoming_hashes: Vec<&[u8]> = txs.iter().map(|p| p.tx_hash_bytes.as_slice()).collect();
    let stale_rejected_ids: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM ckb_transactions WHERE tx_status = $1 AND tx_hash = ANY($2)",
    )
    .bind(TX_STATUS_REJECTED)
    .bind(&incoming_hashes)
    .fetch_all(&mut *db_tx)
    .await?;
    if !stale_rejected_ids.is_empty() {
        delete_tx_rows(
            &mut db_tx,
            &stale_rejected_ids,
            CELL_STATUS_REJECTED,
            TX_STATUS_REJECTED,
        )
        .await?;
    }

    // 1. Upsert ckb_transactions (pending partition: tx_status = 0).
    let mut tx_id_map: HashMap<String, i64> = HashMap::with_capacity(txs.len());
    for p in txs {
        let tx_id: i64 = sqlx::query_scalar(
            "INSERT INTO ckb_transactions \
                (tx_hash, tx_status, version, is_cellbase, transaction_fee, bytes, cycles, \
                 live_cell_changes, confirmation_time, created_at, updated_at) \
             VALUES ($1, $2, $3, false, $4, $5, $6, $7, $8, NOW(), NOW()) \
             ON CONFLICT (tx_status, tx_hash) DO UPDATE SET \
                transaction_fee = EXCLUDED.transaction_fee, \
                bytes = EXCLUDED.bytes, \
                cycles = EXCLUDED.cycles, \
                live_cell_changes = EXCLUDED.live_cell_changes, \
                confirmation_time = COALESCE(ckb_transactions.confirmation_time, EXCLUDED.confirmation_time), \
                updated_at = NOW() \
             RETURNING id",
        )
        .bind(&p.tx_hash_bytes)
        .bind(TX_STATUS_PENDING)
        .bind(p.version)
        .bind(p.transaction_fee)
        .bind(p.bytes)
        .bind(p.cycles)
        .bind(p.live_cell_changes)
        .bind(p.pool_timestamp_ms)
        .fetch_one(&mut *db_tx)
        .await
        .with_context(|| format!("failed to upsert pending ckb_transaction {}", p.tx_hash_hex))?;
        tx_id_map.insert(p.tx_hash_hex.clone(), tx_id);
    }

    // 2. Deduplicate and upsert lock_scripts, type_scripts, and addresses.
    let mut lock_script_ids: HashMap<String, i64> = HashMap::new();
    let mut type_script_ids: HashMap<String, i64> = HashMap::new();
    let mut address_ids: HashMap<String, i64> = HashMap::new();

    for p in txs {
        for out in &p.outputs {
            let ls = &out.lock_script;
            if !lock_script_ids.contains_key(&ls.script_hash_hex) {
                let id: i64 = sqlx::query_scalar(
                    "INSERT INTO lock_scripts (args, code_hash, hash_type, script_hash, created_at, updated_at) \
                     VALUES ($1, $2, $3, $4, NOW(), NOW()) \
                     ON CONFLICT (script_hash) DO UPDATE SET updated_at = NOW() \
                     RETURNING id",
                )
                .bind(&ls.args_hex)
                .bind(&ls.code_hash_bytes)
                .bind(&ls.hash_type)
                .bind(&ls.script_hash_hex)
                .fetch_one(&mut *db_tx)
                .await
                .context("failed to upsert lock_script")?;
                lock_script_ids.insert(ls.script_hash_hex.clone(), id);
            }

            if !address_ids.contains_key(&ls.script_hash_hex) {
                let lock_script_id = lock_script_ids[&ls.script_hash_hex];
                // Rails stores address_hash as UTF-8 bytes of bech32m address, and lock_hash as ASCII "0x..." bytes.
                let id: i64 = sqlx::query_scalar(
                    "INSERT INTO addresses (address_hash, lock_hash, lock_script_id, created_at, updated_at) \
                     VALUES ($1, $2, $3, NOW(), NOW()) \
                     ON CONFLICT (lock_hash) DO UPDATE SET \
                        lock_script_id = COALESCE(addresses.lock_script_id, EXCLUDED.lock_script_id), \
                        updated_at = NOW() \
                     RETURNING id",
                )
                .bind(out.address_hash.as_bytes())
                .bind(ls.script_hash_hex.as_bytes())
                .bind(lock_script_id)
                .fetch_one(&mut *db_tx)
                .await
                .context("failed to upsert address")?;
                address_ids.insert(ls.script_hash_hex.clone(), id);
            }

            if let Some(ts) = &out.type_script {
                if !type_script_ids.contains_key(&ts.script_hash_hex) {
                    let id: i64 = sqlx::query_scalar(
                        "INSERT INTO type_scripts (args, code_hash, hash_type, script_hash, created_at, updated_at) \
                         VALUES ($1, $2, $3, $4, NOW(), NOW()) \
                         ON CONFLICT (script_hash) DO UPDATE SET updated_at = NOW() \
                         RETURNING id",
                    )
                    .bind(&ts.args_hex)
                    .bind(&ts.code_hash_bytes)
                    .bind(&ts.hash_type)
                    .bind(&ts.script_hash_hex)
                    .fetch_one(&mut *db_tx)
                    .await
                    .context("failed to upsert type_script")?;
                    type_script_ids.insert(ts.script_hash_hex.clone(), id);
                }
            }
        }
    }

    // 3. Upsert cell_outputs (pending partition: status = 2) and cell_data.
    let mut output_account_caps: HashMap<(i64, i64), i128> = HashMap::new();
    for p in txs {
        let tx_id = tx_id_map[&p.tx_hash_hex];
        for out in &p.outputs {
            let lock_script_id = lock_script_ids[&out.lock_script.script_hash_hex];
            let address_id = address_ids[&out.lock_script.script_hash_hex];
            let type_script_id = out
                .type_script
                .as_ref()
                .map(|t| type_script_ids[&t.script_hash_hex]);
            let type_hash = out
                .type_script
                .as_ref()
                .map(|t| t.script_hash_hex.as_str());
            let cap_bd = BigDecimal::from(out.capacity);
            let occ_bd = BigDecimal::from(out.occupied_capacity);
            let addr_bd = BigDecimal::from(address_id);
            let udt_amt_bd = out
                .udt_amount
                .as_deref()
                .and_then(|s| BigDecimal::from_str(s).ok());

            let cell_output_id: i64 = sqlx::query_scalar(
                "INSERT INTO cell_outputs \
                    (capacity, ckb_transaction_id, status, address_id, tx_hash, cell_index, \
                     cell_type, data_size, occupied_capacity, type_hash, udt_amount, \
                     lock_script_id, type_script_id, data_hash, created_at, updated_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, NOW(), NOW()) \
                 ON CONFLICT (tx_hash, cell_index, status) DO UPDATE SET \
                    ckb_transaction_id = EXCLUDED.ckb_transaction_id, \
                    capacity = EXCLUDED.capacity, \
                    address_id = EXCLUDED.address_id, \
                    cell_type = EXCLUDED.cell_type, \
                    data_size = EXCLUDED.data_size, \
                    occupied_capacity = EXCLUDED.occupied_capacity, \
                    type_hash = EXCLUDED.type_hash, \
                    udt_amount = EXCLUDED.udt_amount, \
                    lock_script_id = EXCLUDED.lock_script_id, \
                    type_script_id = EXCLUDED.type_script_id, \
                    data_hash = EXCLUDED.data_hash, \
                    updated_at = NOW() \
                 RETURNING id",
            )
            .bind(&cap_bd)
            .bind(tx_id)
            .bind(CELL_STATUS_PENDING)
            .bind(&addr_bd)
            .bind(&p.tx_hash_bytes)
            .bind(out.cell_index)
            .bind(out.cell_type.as_i32())
            .bind(out.data_size)
            .bind(&occ_bd)
            .bind(type_hash)
            .bind(&udt_amt_bd)
            .bind(lock_script_id)
            .bind(type_script_id)
            .bind(out.data_hash_hex.as_deref().map(|s| s.as_bytes()))
            .fetch_one(&mut *db_tx)
            .await
            .context("failed to upsert pending cell_output")?;

            if let Some(data_bytes) = &out.data_bytes {
                sqlx::query(
                    "INSERT INTO cell_data (cell_output_id, data) VALUES ($1, $2) \
                     ON CONFLICT (cell_output_id) DO UPDATE SET data = EXCLUDED.data",
                )
                .bind(cell_output_id)
                .bind(data_bytes)
                .execute(&mut *db_tx)
                .await
                .context("failed to upsert cell_data")?;
            }

            *output_account_caps.entry((tx_id, address_id)).or_insert(0) += out.capacity as i128;
        }
    }

    // 4. Upsert witnesses & header_dependencies.
    for p in txs {
        let tx_id = tx_id_map[&p.tx_hash_hex];
        for w in &p.witnesses {
            sqlx::query(
                "INSERT INTO witnesses (ckb_transaction_id, data, index) VALUES ($1, $2, $3) \
                 ON CONFLICT (ckb_transaction_id, index) DO UPDATE SET data = EXCLUDED.data",
            )
            .bind(tx_id)
            .bind(&w.data)
            .bind(w.index)
            .execute(&mut *db_tx)
            .await
            .context("failed to upsert witness")?;
        }
        for hd in &p.header_deps {
            sqlx::query(
                "INSERT INTO header_dependencies (ckb_transaction_id, header_hash, index) \
                 VALUES ($1, $2, $3) \
                 ON CONFLICT (ckb_transaction_id, index) DO UPDATE SET header_hash = EXCLUDED.header_hash",
            )
            .bind(tx_id)
            .bind(&hd.header_hash_bytes)
            .bind(hd.index)
            .execute(&mut *db_tx)
            .await
            .context("failed to upsert header_dependency")?;
        }
    }

    // 5. Resolve cell_deps out_points against cell_outputs and upsert cell_dependencies.
    let mut dep_outpoints: Vec<(Vec<u8>, i32)> = Vec::new();
    for p in txs {
        for cd in &p.cell_deps {
            dep_outpoints.push((cd.out_point_tx_hash_bytes.clone(), cd.out_point_index));
        }
    }
    let dep_cell_map = resolve_cell_outputs_by_outpoints(&mut db_tx, &dep_outpoints).await?;

    for p in txs {
        let tx_id = tx_id_map[&p.tx_hash_hex];
        for cd in &p.cell_deps {
            if let Some(info) =
                dep_cell_map.get(&(cd.out_point_tx_hash_bytes.clone(), cd.out_point_index))
            {
                sqlx::query(
                    "INSERT INTO cell_dependencies (ckb_transaction_id, contract_cell_id, dep_type) \
                     VALUES ($1, $2, $3) \
                     ON CONFLICT (ckb_transaction_id, contract_cell_id, dep_type) DO NOTHING",
                )
                .bind(tx_id)
                .bind(info.id)
                .bind(cd.dep_type)
                .execute(&mut *db_tx)
                .await
                .context("failed to upsert cell_dependency")?;
            }
        }
    }

    // 6. Resolve cell_inputs previous_outputs and upsert cell_inputs.
    let mut inp_outpoints: Vec<(Vec<u8>, i32)> = Vec::new();
    for p in txs {
        for inp in &p.inputs {
            if !inp.from_cell_base {
                if let Ok(raw) = hex::decode(inp.previous_tx_hash_hex.trim_start_matches("0x")) {
                    inp_outpoints.push((raw, inp.previous_index));
                }
            }
        }
    }
    let inp_cell_map = resolve_cell_outputs_by_outpoints(&mut db_tx, &inp_outpoints).await?;

    let mut input_account_caps: HashMap<(i64, i64), i128> = HashMap::new();
    for p in txs {
        let tx_id = tx_id_map[&p.tx_hash_hex];
        for inp in &p.inputs {
            let prev_info = if !inp.from_cell_base {
                hex::decode(inp.previous_tx_hash_hex.trim_start_matches("0x"))
                    .ok()
                    .and_then(|raw| inp_cell_map.get(&(raw, inp.previous_index)))
            } else {
                None
            };
            let prev_cell_id = prev_info.map(|i| i.id);
            let prev_cell_type = prev_info.map(|i| i.cell_type);
            if let Some(info) = prev_info {
                if let Some(addr_id) = info.address_id {
                    *input_account_caps.entry((tx_id, addr_id)).or_insert(0) +=
                        info.capacity as i128;
                }
            }
            let since_bd = BigDecimal::from(inp.since);
            // Rails CellInput does not declare `:ckb_hash` on `previous_tx_hash`, so it stores ASCII "0x..." bytes.
            sqlx::query(
                "INSERT INTO cell_inputs \
                    (ckb_transaction_id, previous_cell_output_id, from_cell_base, since, \
                     cell_type, index, previous_tx_hash, previous_index, created_at, updated_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW(), NOW()) \
                 ON CONFLICT (ckb_transaction_id, index) DO UPDATE SET \
                    previous_cell_output_id = EXCLUDED.previous_cell_output_id, \
                    from_cell_base = EXCLUDED.from_cell_base, \
                    since = EXCLUDED.since, \
                    cell_type = EXCLUDED.cell_type, \
                    previous_tx_hash = EXCLUDED.previous_tx_hash, \
                    previous_index = EXCLUDED.previous_index, \
                    updated_at = NOW()",
            )
            .bind(tx_id)
            .bind(prev_cell_id)
            .bind(inp.from_cell_base)
            .bind(&since_bd)
            .bind(prev_cell_type)
            .bind(inp.index)
            .bind(inp.previous_tx_hash_hex.as_bytes())
            .bind(inp.previous_index)
            .execute(&mut *db_tx)
            .await
            .context("failed to upsert cell_input")?;
        }
    }

    // 7. Compute and upsert account_books (net income = outputs - inputs per (tx_id, address_id)).
    let mut all_book_keys: HashSet<(i64, i64)> = HashSet::new();
    all_book_keys.extend(output_account_caps.keys().copied());
    all_book_keys.extend(input_account_caps.keys().copied());

    for (tx_id, address_id) in all_book_keys {
        let out_cap = output_account_caps.get(&(tx_id, address_id)).copied().unwrap_or(0);
        let in_cap = input_account_caps.get(&(tx_id, address_id)).copied().unwrap_or(0);
        let income_bd = BigDecimal::from(out_cap - in_cap);
        sqlx::query(
            "INSERT INTO account_books (address_id, ckb_transaction_id, income) \
             VALUES ($1, $2, $3) \
             ON CONFLICT (address_id, ckb_transaction_id) DO UPDATE SET income = EXCLUDED.income",
        )
        .bind(address_id)
        .bind(tx_id)
        .bind(&income_bd)
        .execute(&mut *db_tx)
        .await
        .context("failed to upsert account_book")?;
    }

    db_tx
        .commit()
        .await
        .context("failed to commit pending tx batch")?;
    Ok(())
}

#[derive(Debug, Clone)]
struct ResolvedCellOutput {
    id: i64,
    cell_type: i32,
    address_id: Option<i64>,
    capacity: i64,
}

async fn resolve_cell_outputs_by_outpoints(
    tx: &mut PgConnection,
    outpoints: &[(Vec<u8>, i32)],
) -> Result<HashMap<(Vec<u8>, i32), ResolvedCellOutput>> {
    if outpoints.is_empty() {
        return Ok(HashMap::new());
    }
    let mut unique_hashes: Vec<Vec<u8>> = outpoints.iter().map(|(h, _)| h.clone()).collect();
    unique_hashes.sort();
    unique_hashes.dedup();
    let wanted: HashSet<(Vec<u8>, i32)> = outpoints.iter().cloned().collect();

    // Order by status ASC so live (0) / dead (1) take precedence over pending (2) / rejected (3).
    let rows = sqlx::query(
        "SELECT id, tx_hash, cell_index, COALESCE(cell_type, 0) AS cell_type, \
                address_id::bigint AS address_id, COALESCE(capacity::bigint, 0) AS capacity, status \
         FROM cell_outputs \
         WHERE tx_hash = ANY($1) \
         ORDER BY status ASC, id ASC",
    )
    .bind(&unique_hashes)
    .fetch_all(&mut *tx)
    .await
    .context("failed to resolve referenced cell_outputs")?;

    let mut out = HashMap::new();
    for row in rows {
        let tx_hash: Vec<u8> = row.try_get("tx_hash")?;
        let cell_index: i32 = row.try_get("cell_index")?;
        let key = (tx_hash, cell_index);
        if !wanted.contains(&key) || out.contains_key(&key) {
            continue;
        }
        out.insert(
            key,
            ResolvedCellOutput {
                id: row.try_get("id")?,
                cell_type: row.try_get("cell_type")?,
                address_id: row.try_get("address_id").ok(),
                capacity: row.try_get("capacity")?,
            },
        );
    }
    Ok(out)
}

/// Mark a pending transaction and its pending cell_outputs as rejected and record its reject_reason.
/// Caller holds the `"CkbSyncer"` advisory lock.
pub async fn mark_tx_rejected(conn: &mut PgConnection, event: &RejectedTxEvent) -> Result<bool> {
    // Do not reject if already committed.
    let committed_exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM ckb_transactions_committed WHERE tx_hash = $1)",
    )
    .bind(&event.tx_hash_bytes)
    .fetch_one(&mut *conn)
    .await?;
    if committed_exists {
        return Ok(false);
    }

    let pending_id: Option<i64> = sqlx::query_scalar(
        "SELECT id FROM ckb_transactions_pending WHERE tx_hash = $1 LIMIT 1",
    )
    .bind(&event.tx_hash_bytes)
    .fetch_optional(&mut *conn)
    .await?;

    let Some(tx_id) = pending_id else {
        return Ok(false);
    };

    let mut db_tx = sqlx::Connection::begin(&mut *conn).await?;

    // If a rejected row with the same tx_hash already exists, delete the stale pending row cleanly.
    let already_rejected: Option<i64> = sqlx::query_scalar(
        "SELECT id FROM ckb_transactions_rejected WHERE tx_hash = $1 LIMIT 1",
    )
    .bind(&event.tx_hash_bytes)
    .fetch_optional(&mut *db_tx)
    .await?;

    let target_id = if let Some(existing_rej_id) = already_rejected {
        delete_tx_rows(&mut db_tx, &[tx_id], CELL_STATUS_PENDING, TX_STATUS_PENDING).await?;
        existing_rej_id
    } else {
        sqlx::query(
            "UPDATE ckb_transactions SET tx_status = $1, updated_at = NOW() \
             WHERE id = $2 AND tx_status = $3",
        )
        .bind(TX_STATUS_REJECTED)
        .bind(tx_id)
        .bind(TX_STATUS_PENDING)
        .execute(&mut *db_tx)
        .await?;

        sqlx::query(
            "UPDATE cell_outputs SET status = $1, updated_at = NOW() \
             WHERE ckb_transaction_id = $2 AND status = $3",
        )
        .bind(CELL_STATUS_REJECTED)
        .bind(tx_id)
        .bind(CELL_STATUS_PENDING)
        .execute(&mut *db_tx)
        .await?;

        tx_id
    };

    sqlx::query(
        "INSERT INTO reject_reasons (ckb_transaction_id, message) VALUES ($1, $2) \
         ON CONFLICT (ckb_transaction_id) DO UPDATE SET message = EXCLUDED.message",
    )
    .bind(target_id)
    .bind(&event.reason)
    .execute(&mut *db_tx)
    .await?;

    db_tx.commit().await?;
    Ok(true)
}

async fn delete_tx_rows(
    db_tx: &mut PgConnection,
    tx_ids: &[i64],
    cell_status: i16,
    tx_status: i32,
) -> Result<()> {
    if tx_ids.is_empty() {
        return Ok(());
    }
    let output_ids: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM cell_outputs WHERE ckb_transaction_id = ANY($1) AND status = $2",
    )
    .bind(tx_ids)
    .bind(cell_status)
    .fetch_all(&mut *db_tx)
    .await?;

    if !output_ids.is_empty() {
        sqlx::query("DELETE FROM cell_data WHERE cell_output_id = ANY($1)")
            .bind(&output_ids)
            .execute(&mut *db_tx)
            .await?;
        sqlx::query("DELETE FROM cell_outputs WHERE id = ANY($1) AND status = $2")
            .bind(&output_ids)
            .bind(cell_status)
            .execute(&mut *db_tx)
            .await?;
    }
    sqlx::query("DELETE FROM cell_inputs WHERE ckb_transaction_id = ANY($1)")
        .bind(tx_ids)
        .execute(&mut *db_tx)
        .await?;
    sqlx::query("DELETE FROM account_books WHERE ckb_transaction_id = ANY($1)")
        .bind(tx_ids)
        .execute(&mut *db_tx)
        .await?;
    sqlx::query("DELETE FROM cell_dependencies WHERE ckb_transaction_id = ANY($1)")
        .bind(tx_ids)
        .execute(&mut *db_tx)
        .await?;
    sqlx::query("DELETE FROM witnesses WHERE ckb_transaction_id = ANY($1)")
        .bind(tx_ids)
        .execute(&mut *db_tx)
        .await?;
    sqlx::query("DELETE FROM header_dependencies WHERE ckb_transaction_id = ANY($1)")
        .bind(tx_ids)
        .execute(&mut *db_tx)
        .await?;
    sqlx::query("DELETE FROM reject_reasons WHERE ckb_transaction_id = ANY($1)")
        .bind(tx_ids)
        .execute(&mut *db_tx)
        .await?;
    sqlx::query("DELETE FROM ckb_transactions WHERE id = ANY($1) AND tx_status = $2")
        .bind(tx_ids)
        .bind(tx_status)
        .execute(&mut *db_tx)
        .await?;
    Ok(())
}

/// Inline equivalent of `CleanRejectedTxWorker`: deletes rejected transactions older than
/// `retention_hours` (default 4h) and all dependent rows in batches of 100.
pub async fn clean_rejected_txs(conn: &mut PgConnection, retention_hours: i64) -> Result<usize> {
    let mut total_deleted = 0usize;
    loop {
        let rejected_ids: Vec<i64> = sqlx::query_scalar(
            "SELECT id FROM ckb_transactions_rejected \
             WHERE created_at < NOW() - make_interval(hours => $1::int) \
             ORDER BY id ASC LIMIT 100",
        )
        .bind(retention_hours as i32)
        .fetch_all(&mut *conn)
        .await
        .context("failed to select expired rejected transactions")?;

        if rejected_ids.is_empty() {
            break;
        }

        let batch_len = rejected_ids.len();
        let mut db_tx = sqlx::Connection::begin(&mut *conn).await?;
        delete_tx_rows(
            &mut db_tx,
            &rejected_ids,
            CELL_STATUS_REJECTED,
            TX_STATUS_REJECTED,
        )
        .await?;
        db_tx.commit().await?;
        total_deleted += batch_len;

        if batch_len < 100 {
            break;
        }
    }
    Ok(total_deleted)
}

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
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => tracing::info!("poolsyncer received SIGINT, shutting down"),
        _ = terminate => tracing::info!("poolsyncer received SIGTERM, shutting down"),
    }
}

/// Process a single WebSocket text frame, returning an optional `PoolEvent`.
pub fn decode_ws_notification(
    text: &str,
    sub_topics: &HashMap<String, String>,
) -> Option<PoolEvent> {
    let v: serde_json::Value = serde_json::from_str(text).ok()?;
    if v.get("method").and_then(|m| m.as_str()) != Some("subscribe") {
        return None;
    }
    let params = v.get("params")?;
    let sub_id = params.get("subscription").and_then(|s| s.as_str())?;
    let result_str = params.get("result").and_then(|r| r.as_str())?;
    let topic = sub_topics.get(sub_id).map(|s| s.as_str())?;

    match topic {
        "new_transaction" => match serde_json::from_str::<PoolTransactionEntry>(result_str) {
            Ok(entry) => Some(PoolEvent::NewTransaction(Box::new(entry))),
            Err(err) => {
                tracing::warn!(error = %err, "failed to parse new_transaction WS payload");
                None
            }
        },
        "rejected_transaction" => match parse_rejected_tx_event(result_str) {
            Ok(ev) => Some(PoolEvent::RejectedTransaction(ev)),
            Err(err) => {
                tracing::warn!(error = %err, "failed to parse rejected_transaction WS payload");
                None
            }
        },
        _ => None,
    }
}

async fn run_ws_loop(
    ws_url: String,
    tx: mpsc::Sender<PoolEvent>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut backoff_secs = 1u64;
    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        tracing::info!(ws_url = %ws_url, "connecting to CKB WebSocket");
        let conn_res = tokio::select! {
            res = connect_async(&ws_url) => res,
            _ = shutdown_rx.changed() => break,
        };
        let (mut ws_stream, _) = match conn_res {
            Ok(pair) => pair,
            Err(err) => {
                tracing::error!(ws_url = %ws_url, error = %err, retry_secs = backoff_secs, "CKB WebSocket connect failed");
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                    _ = shutdown_rx.changed() => break,
                }
                backoff_secs = (backoff_secs * 2).min(30);
                continue;
            }
        };

        // Subscribe to new_transaction (id=1) and rejected_transaction (id=2).
        let sub_new = serde_json::json!({
            "id": 1,
            "jsonrpc": "2.0",
            "method": "subscribe",
            "params": ["new_transaction"]
        });
        let sub_rej = serde_json::json!({
            "id": 2,
            "jsonrpc": "2.0",
            "method": "subscribe",
            "params": ["rejected_transaction"]
        });

        if let Err(err) = ws_stream.send(Message::Text(sub_new.to_string().into())).await {
            tracing::error!(error = %err, retry_secs = backoff_secs, "failed to send new_transaction subscribe");
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                _ = shutdown_rx.changed() => break,
            }
            backoff_secs = (backoff_secs * 2).min(30);
            continue;
        }
        if let Err(err) = ws_stream.send(Message::Text(sub_rej.to_string().into())).await {
            tracing::warn!(error = %err, "failed to send rejected_transaction subscribe");
        }

        let mut sub_topics: HashMap<String, String> = HashMap::new();
        let mut ping_interval = tokio::time::interval(Duration::from_secs(30));
        ping_interval.tick().await;

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    let _ = ws_stream.close(None).await;
                    return;
                }
                _ = ping_interval.tick() => {
                    if let Err(err) = ws_stream.send(Message::Ping(Vec::new().into())).await {
                        tracing::warn!(error = %err, "CKB WebSocket ping failed, reconnecting");
                        break;
                    }
                }
                maybe_msg = ws_stream.next() => {
                    let Some(msg_res) = maybe_msg else {
                        tracing::warn!("CKB WebSocket stream ended, reconnecting");
                        break;
                    };
                    let msg = match msg_res {
                        Ok(m) => m,
                        Err(err) => {
                            tracing::warn!(error = %err, "CKB WebSocket read error, reconnecting");
                            break;
                        }
                    };
                    match msg {
                        Message::Text(text) => {
                            backoff_secs = 1;
                            // Capture subscription IDs from JSON-RPC responses (id=1 / id=2).
                            if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) {
                                if let Some(id) = v.get("id").and_then(|i| i.as_u64()) {
                                    if let Some(sub_id) = v.get("result").and_then(|r| r.as_str()) {
                                        let topic = if id == 1 { "new_transaction" } else { "rejected_transaction" };
                                        sub_topics.insert(sub_id.to_string(), topic.to_string());
                                        tracing::info!(topic, subscription_id = sub_id, "subscribed to CKB WS topic");
                                    } else if let Some(err) = v.get("error") {
                                        tracing::warn!(rpc_id = id, error = %err, "CKB WS subscribe returned error");
                                    }
                                    continue;
                                }
                            }
                            if let Some(ev) = decode_ws_notification(&text, &sub_topics) {
                                if tx.send(ev).await.is_err() {
                                    return;
                                }
                            }
                        }
                        Message::Ping(payload) => {
                            let _ = ws_stream.send(Message::Pong(payload)).await;
                        }
                        Message::Close(frame) => {
                            tracing::warn!(?frame, "CKB WebSocket closed by remote, reconnecting");
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }

        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
            _ = shutdown_rx.changed() => break,
        }
        backoff_secs = (backoff_secs * 2).min(30);
    }
}

async fn flush_batch(
    pool: &PgPool,
    classifier: &Arc<RwLock<CellClassifier>>,
    event_buf: &mut Vec<PoolEvent>,
) {
    if event_buf.is_empty() {
        return;
    }
    let events = std::mem::take(event_buf);
    let cls_snapshot = classifier.read().await.clone();

    let res = with_advisory_lock(pool, CKB_SYNCER_LOCK_NAME, |mut conn| async move {
        let mut imported = 0usize;
        let mut rejected = 0usize;
        let outcome = async {
            // Preserve exact WS arrival order by batching only consecutive NewTransaction events
            // so `rejected -> new_transaction` within the same 100ms window is never inverted!
            let mut pending_run: Vec<PoolTransactionEntry> = Vec::new();
            for ev in events {
                match ev {
                    PoolEvent::NewTransaction(e) => pending_run.push(*e),
                    PoolEvent::RejectedTransaction(r) => {
                        if !pending_run.is_empty() {
                            imported +=
                                import_pending_entries(&mut conn, &pending_run, &cls_snapshot)
                                    .await?;
                            pending_run.clear();
                        }
                        if mark_tx_rejected(&mut conn, &r).await? {
                            rejected += 1;
                        }
                    }
                }
            }
            if !pending_run.is_empty() {
                imported +=
                    import_pending_entries(&mut conn, &pending_run, &cls_snapshot).await?;
            }
            Ok((imported, rejected))
        }
        .await;
        (conn, outcome)
    })
    .await;

    match res {
        Ok((imported, rejected)) => {
            if imported > 0 || rejected > 0 {
                tracing::info!(imported, rejected, "processed poolsyncer batch");
            }
        }
        Err(err) => {
            tracing::error!(error = %err, "poolsyncer batch failed");
        }
    }
}

pub async fn run_pool_syncer() -> Result<()> {
    init_tracing();
    let cfg = Config::default();
    let database_url = cfg
        .database_url
        .clone()
        .context("DATABASE_URL must be set for poolsyncer")?;
    let ws_url = normalize_ws_url(&cfg.ckb_ws_url);

    tracing::info!(
        net_mode = %cfg.net_mode,
        ws_url = %ws_url,
        db_max_connections = cfg.db_max_connections,
        "starting ckb-explorer-rust poolsyncer"
    );

    let pool = PgPoolOptions::new()
        .max_connections(cfg.db_max_connections.max(4))
        .acquire_timeout(Duration::from_secs(10))
        .after_connect(|conn, _meta| {
            Box::pin(async move {
                sqlx::Executor::execute(conn, "SET TIME ZONE 'UTC'; SET statement_timeout = 0;")
                    .await?;
                Ok(())
            })
        })
        .connect(&database_url)
        .await
        .context("failed to connect to PostgreSQL")?;

    let mut initial_classifier = CellClassifier::new(cfg.clone());
    initial_classifier.set_ssri_udt_code_hashes(load_ssri_udt_code_hashes(&pool).await);
    let classifier = Arc::new(RwLock::new(initial_classifier));

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (event_tx, mut event_rx) = mpsc::channel::<PoolEvent>(2048);

    // Spawn WebSocket listener task.
    let ws_handle = tokio::spawn(run_ws_loop(ws_url, event_tx, shutdown_rx.clone()));

    // Spawn hourly rejected-tx GC + periodic SSRI cache refresh.
    let gc_pool = pool.clone();
    let gc_classifier = classifier.clone();
    let mut gc_shutdown = shutdown_rx.clone();
    let gc_handle = tokio::spawn(async move {
        let mut gc_tick = tokio::time::interval(Duration::from_secs(REJECTED_GC_INTERVAL_SECS));
        let mut ssri_tick = tokio::time::interval(Duration::from_secs(SSRI_REFRESH_INTERVAL_SECS));
        gc_tick.tick().await;
        ssri_tick.tick().await;
        loop {
            tokio::select! {
                _ = gc_shutdown.changed() => break,
                _ = gc_tick.tick() => {
                    let res = with_advisory_lock(&gc_pool, CKB_SYNCER_LOCK_NAME, |mut conn| async move {
                        let out = clean_rejected_txs(&mut conn, REJECTED_RETENTION_HOURS).await;
                        (conn, out)
                    }).await;
                    match res {
                        Ok(n) if n > 0 => tracing::info!(deleted = n, "cleaned expired rejected transactions"),
                        Ok(_) => {}
                        Err(err) => tracing::error!(error = %err, "clean_rejected_txs failed"),
                    }
                }
                _ = ssri_tick.tick() => {
                    let updated = load_ssri_udt_code_hashes(&gc_pool).await;
                    gc_classifier.write().await.set_ssri_udt_code_hashes(updated);
                }
            }
        }
    });

    // Spawn OS signal handler.
    let sig_tx = shutdown_tx.clone();
    tokio::spawn(async move {
        shutdown_signal().await;
        let _ = sig_tx.send(true);
    });

    // Consumer loop: micro-batch events up to BATCH_SIZE or BATCH_FLUSH_MS while preserving arrival order.
    let mut event_buf: Vec<PoolEvent> = Vec::with_capacity(BATCH_SIZE);
    let mut flush_tick = tokio::time::interval(Duration::from_millis(BATCH_FLUSH_MS));
    let mut consumer_shutdown = shutdown_rx;

    loop {
        tokio::select! {
            _ = consumer_shutdown.changed() => {
                // Drain any already-queued events before exiting.
                while let Ok(ev) = event_rx.try_recv() {
                    event_buf.push(ev);
                }
                flush_batch(&pool, &classifier, &mut event_buf).await;
                break;
            }
            maybe_ev = event_rx.recv() => {
                match maybe_ev {
                    Some(ev) => {
                        event_buf.push(ev);
                        if event_buf.len() >= BATCH_SIZE {
                            flush_batch(&pool, &classifier, &mut event_buf).await;
                        }
                    }
                    None => {
                        flush_batch(&pool, &classifier, &mut event_buf).await;
                        break;
                    }
                }
            }
            _ = flush_tick.tick() => {
                if !event_buf.is_empty() {
                    flush_batch(&pool, &classifier, &mut event_buf).await;
                }
            }
        }
    }

    let _ = ws_handle.await;
    let _ = gc_handle.await;
    tracing::info!("ckb-explorer-rust poolsyncer shut down cleanly");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_http_ws_urls() {
        assert_eq!(
            normalize_ws_url("http://localhost:28114"),
            "ws://localhost:28114"
        );
        assert_eq!(
            normalize_ws_url("https://node.example.com/ws"),
            "wss://node.example.com/ws"
        );
        assert_eq!(
            normalize_ws_url("ws://127.0.0.1:28114"),
            "ws://127.0.0.1:28114"
        );
    }

    #[test]
    fn decodes_new_and_rejected_ws_notifications() {
        let mut topics = HashMap::new();
        topics.insert("0x1".to_string(), "new_transaction".to_string());
        topics.insert("0x2".to_string(), "rejected_transaction".to_string());

        let rej_frame = serde_json::json!({
            "jsonrpc": "2.0",
            "method": "subscribe",
            "params": {
                "subscription": "0x2",
                "result": r#"[{"transaction":{"hash":"0x74758da9a59938724839e442d6e2b10b5c69e8fa398d4bd4d9b64fd311801ac1"},"cycles":"0x0","size":"0x0","fee":"0x0","timestamp":"0x0"},{"type":"RBFRejected","description":"fee rate too low"}]"#
            }
        })
        .to_string();

        match decode_ws_notification(&rej_frame, &topics) {
            Some(PoolEvent::RejectedTransaction(ev)) => {
                assert_eq!(
                    ev.tx_hash_hex,
                    "0x74758da9a59938724839e442d6e2b10b5c69e8fa398d4bd4d9b64fd311801ac1"
                );
                assert_eq!(ev.reason, "RBFRejected: fee rate too low");
            }
            other => panic!("unexpected decode result: {other:?}"),
        }
    }
}

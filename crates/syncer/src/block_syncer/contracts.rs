use crate::block_syncer::delta::{
    apply_contract_counter_deltas, ConsumedCellInfo, ContractCounterDelta, CreatedCellInfo,
    Direction,
};
use crate::codecs::parse_dep_group_out_points;
use anyhow::{Context, Result};
use bigdecimal::BigDecimal;
use sqlx::{Postgres, Row, Transaction};
use std::collections::{HashMap, HashSet};

const ZERO_LOCK_CODE_HASH: &str =
    "0x0000000000000000000000000000000000000000000000000000000000000000";

/// Inline replacement for `AnalyzeContractFromCellDependencyWorker` + incremental `ContractStatisticWorker`.
/// 1. Discovers/upserts `cell_deps_out_points` & `contracts` from this block's `cell_dependencies`.
/// 2. Applies `+delta` to `contracts.{referring_cells_count, total_referring_cells_capacity, ckb_transactions_count}`.
pub async fn apply_contracts(
    db_tx: &mut Transaction<'_, Postgres>,
    tx_ids: &[i64],
    created_cells: &[CreatedCellInfo],
    consumed_cells: &[ConsumedCellInfo],
) -> Result<()> {
    if tx_ids.is_empty() {
        return Ok(());
    }

    // Build per-tx lock_scripts (from inputs only) and type_scripts (from inputs + outputs)
    // matching `AnalyzeContractFromCellDependencyWorker#analyze_scripts`.
    let mut tx_lock_scripts: HashMap<i64, HashMap<String, String>> = HashMap::new();
    let mut tx_type_scripts: HashMap<i64, HashMap<String, String>> = HashMap::new();

    for inp in consumed_cells {
        tx_lock_scripts
            .entry(inp.spending_tx_id)
            .or_default()
            .insert(inp.lock_code_hash_hex.clone(), inp.lock_hash_type.clone());
        if let (Some(ch), Some(ht)) = (&inp.type_code_hash_hex, &inp.type_hash_type) {
            tx_type_scripts
                .entry(inp.spending_tx_id)
                .or_default()
                .insert(ch.clone(), ht.clone());
        }
    }
    for out in created_cells {
        if let Some(ts) = &out.type_script {
            tx_type_scripts
                .entry(out.ckb_transaction_id)
                .or_default()
                .insert(ts.code_hash_hex.clone(), ts.hash_type.clone());
        }
    }

    // Load this block's cell_dependencies
    let deps = sqlx::query(
        "SELECT id, ckb_transaction_id, dep_type, contract_cell_id \
         FROM cell_dependencies \
         WHERE ckb_transaction_id = ANY($1)",
    )
    .bind(tx_ids)
    .fetch_all(&mut **db_tx)
    .await
    .context("failed to load cell_dependencies for contract analysis")?;

    let mut analyzed_dep_ids: Vec<(i64, bool)> = Vec::with_capacity(deps.len());

    for dep in &deps {
        let dep_id: i64 = dep.try_get("id")?;
        let tx_id: i64 = dep.try_get("ckb_transaction_id")?;
        let dep_type: i32 = dep.try_get("dep_type")?;
        let contract_cell_id: i64 = dep.try_get("contract_cell_id")?;

        let locks = tx_lock_scripts.get(&tx_id);
        let types = tx_type_scripts.get(&tx_id);

        let mut is_used = false;
        if dep_type == 0 {
            // dep_type == code
            if let Some(cell) = load_dep_cell_meta(db_tx, contract_cell_id).await? {
                upsert_cell_deps_out_point(
                    db_tx,
                    &cell.tx_hash_hex,
                    cell.cell_index,
                    cell.id,
                    contract_cell_id,
                )
                .await?;
                if discover_contract_if_referenced(db_tx, &cell, locks, types).await? {
                    is_used = true;
                }
            }
        } else if dep_type == 1 {
            // dep_type == dep_group: decode Molecule OutPointVec from mid_cell's cell_data
            let raw_data: Option<Vec<u8>> = sqlx::query_scalar(
                "SELECT data FROM cell_data WHERE cell_output_id = $1 LIMIT 1",
            )
            .bind(contract_cell_id)
            .fetch_optional(&mut **db_tx)
            .await?;

            if let Some(data) = raw_data {
                for (op_tx_hash_bytes, op_tx_hash_hex, op_index) in
                    parse_dep_group_out_points(&data)
                {
                    let inner_id: Option<i64> = sqlx::query_scalar(
                        "SELECT id FROM cell_outputs \
                         WHERE tx_hash = $1 AND cell_index = $2 AND status IN (0, 1) \
                         ORDER BY status ASC LIMIT 1",
                    )
                    .bind(&op_tx_hash_bytes)
                    .bind(op_index)
                    .fetch_optional(&mut **db_tx)
                    .await?;
                    if let Some(deployed_id) = inner_id {
                        upsert_cell_deps_out_point(
                            db_tx,
                            &op_tx_hash_hex,
                            op_index,
                            deployed_id,
                            contract_cell_id,
                        )
                        .await?;
                        if let Some(cell) = load_dep_cell_meta(db_tx, deployed_id).await? {
                            if discover_contract_if_referenced(db_tx, &cell, locks, types).await? {
                                is_used = true;
                            }
                        }
                    }
                }
            }
        }
        analyzed_dep_ids.push((dep_id, is_used));
    }

    for (dep_id, is_used) in analyzed_dep_ids {
        sqlx::query(
            "UPDATE cell_dependencies SET contract_analyzed = true, is_used = $2 WHERE id = $1",
        )
        .bind(dep_id)
        .bind(is_used)
        .execute(&mut **db_tx)
        .await?;
    }

    // Apply symmetric `+delta` to contract counters
    let deltas = compute_contract_counter_deltas(db_tx, tx_ids, created_cells, consumed_cells).await?;
    apply_contract_counter_deltas(db_tx, &deltas, Direction::Forward).await?;
    Ok(())
}

/// Apply symmetric `-delta` to `contracts` counters before deleting the reverted block's
/// `cell_dependencies` and `cell_outputs`.
pub async fn revert_contracts(
    db_tx: &mut Transaction<'_, Postgres>,
    tip_tx_ids: &[i64],
    created_cells: &[CreatedCellInfo],
    consumed_cells: &[ConsumedCellInfo],
) -> Result<()> {
    if tip_tx_ids.is_empty() {
        return Ok(());
    }
    let deltas =
        compute_contract_counter_deltas(db_tx, tip_tx_ids, created_cells, consumed_cells).await?;
    apply_contract_counter_deltas(db_tx, &deltas, Direction::Backward).await?;
    Ok(())
}

/// Compute exact contract counter deltas for a block (identical formula for Forward and Backward).
async fn compute_contract_counter_deltas(
    db_tx: &mut Transaction<'_, Postgres>,
    tx_ids: &[i64],
    created_cells: &[CreatedCellInfo],
    consumed_cells: &[ConsumedCellInfo],
) -> Result<HashMap<i64, ContractCounterDelta>> {
    let mut deltas: HashMap<i64, ContractCounterDelta> = HashMap::new();

    // 1. Referring live cell deltas: collect all code_hashes referenced by created/consumed cells.
    let mut code_hash_bytes_ascii: HashSet<Vec<u8>> = HashSet::new();
    for c in created_cells {
        code_hash_bytes_ascii.insert(c.lock_code_hash_hex.as_bytes().to_vec());
        if let Some(ts) = &c.type_script {
            code_hash_bytes_ascii.insert(ts.code_hash_hex.as_bytes().to_vec());
        }
    }
    for c in consumed_cells {
        code_hash_bytes_ascii.insert(c.lock_code_hash_hex.as_bytes().to_vec());
        if let Some(ch) = &c.type_code_hash_hex {
            code_hash_bytes_ascii.insert(ch.as_bytes().to_vec());
        }
    }

    if !code_hash_bytes_ascii.is_empty() {
        let hashes_vec: Vec<Vec<u8>> = code_hash_bytes_ascii.into_iter().collect();
        let contract_rows = sqlx::query(
            "SELECT id, type_hash, data_hash, COALESCE(is_lock_script, false) AS is_lock, \
                    COALESCE(is_type_script, false) AS is_type \
             FROM contracts \
             WHERE type_hash = ANY($1) OR data_hash = ANY($1)",
        )
        .bind(&hashes_vec)
        .fetch_all(&mut **db_tx)
        .await?;

        // Map code_hash_hex -> Vec<contract_id> for lock vs type (matching Contract.referring_cells_query:
        // if is_lock_script -> lock only; elsif is_type_script -> type only).
        let mut lock_contracts: HashMap<String, Vec<i64>> = HashMap::new();
        let mut type_contracts: HashMap<String, Vec<i64>> = HashMap::new();

        for r in contract_rows {
            let cid: i64 = r.try_get("id")?;
            let th: Option<Vec<u8>> = r.try_get("type_hash")?;
            let dh: Option<Vec<u8>> = r.try_get("data_hash")?;
            let is_lock: bool = r.try_get("is_lock")?;
            let is_type: bool = r.try_get("is_type")?;

            let target_map = if is_lock {
                Some(&mut lock_contracts)
            } else if is_type {
                Some(&mut type_contracts)
            } else {
                None
            };
            if let Some(m) = target_map {
                for raw in [th, dh].into_iter().flatten() {
                    if let Ok(hex_str) = String::from_utf8(raw) {
                        let list = m.entry(hex_str).or_default();
                        if !list.contains(&cid) {
                            list.push(cid);
                        }
                    }
                }
            }
        }

        for c in created_cells {
            if let Some(cids) = lock_contracts.get(&c.lock_code_hash_hex) {
                for &cid in cids {
                    let e = deltas.entry(cid).or_default();
                    e.referring_cells_count += 1;
                    e.total_referring_cells_capacity += c.capacity as i128;
                }
            }
            if let Some(ts) = &c.type_script {
                if let Some(cids) = type_contracts.get(&ts.code_hash_hex) {
                    for &cid in cids {
                        let e = deltas.entry(cid).or_default();
                        e.referring_cells_count += 1;
                        e.total_referring_cells_capacity += c.capacity as i128;
                    }
                }
            }
        }
        for c in consumed_cells {
            if let Some(cids) = lock_contracts.get(&c.lock_code_hash_hex) {
                for &cid in cids {
                    let e = deltas.entry(cid).or_default();
                    e.referring_cells_count -= 1;
                    e.total_referring_cells_capacity -= c.capacity as i128;
                }
            }
            if let Some(ch) = &c.type_code_hash_hex {
                if let Some(cids) = type_contracts.get(ch) {
                    for &cid in cids {
                        let e = deltas.entry(cid).or_default();
                        e.referring_cells_count -= 1;
                        e.total_referring_cells_capacity -= c.capacity as i128;
                    }
                }
            }
        }
    }

    // 2. Distinct (contract_id, ckb_transaction_id) count from this block's cell_dependencies.
    let dep_tx_rows = sqlx::query(
        "SELECT c.id AS contract_id, COUNT(DISTINCT cd.ckb_transaction_id)::bigint AS tx_cnt \
         FROM cell_dependencies cd \
         JOIN cell_deps_out_points cdop ON cdop.contract_cell_id = cd.contract_cell_id \
         JOIN contracts c ON c.deployed_cell_output_id = cdop.deployed_cell_output_id \
         WHERE cd.ckb_transaction_id = ANY($1) \
         GROUP BY c.id",
    )
    .bind(tx_ids)
    .fetch_all(&mut **db_tx)
    .await?;

    for r in dep_tx_rows {
        let cid: i64 = r.try_get("contract_id")?;
        let tx_cnt: i64 = r.try_get("tx_cnt")?;
        deltas.entry(cid).or_default().ckb_transactions_count += tx_cnt;
    }

    Ok(deltas)
}

struct DepCellMeta {
    id: i64,
    tx_hash_hex: String,
    cell_index: i32,
    block_timestamp: Option<i64>,
    data_hash_hex: Option<String>,
    type_hash_hex: Option<String>,
    type_args: Option<String>,
    lock_code_hash_hex: String,
}

async fn load_dep_cell_meta(
    db_tx: &mut Transaction<'_, Postgres>,
    cell_output_id: i64,
) -> Result<Option<DepCellMeta>> {
    let row = sqlx::query(
        "SELECT co.id, co.tx_hash, co.cell_index, co.block_timestamp::bigint AS block_timestamp, co.data_hash, \
                co.type_hash, ts.args AS type_args, ls.code_hash AS lock_code_hash \
         FROM cell_outputs co \
         LEFT JOIN type_scripts ts ON ts.id = co.type_script_id \
         LEFT JOIN lock_scripts ls ON ls.id = co.lock_script_id \
         WHERE co.id = $1 \
         LIMIT 1",
    )
    .bind(cell_output_id)
    .fetch_optional(&mut **db_tx)
    .await?;

    let Some(r) = row else {
        return Ok(None);
    };
    let tx_hash_bytes: Vec<u8> = r.try_get("tx_hash")?;
    let tx_hash_hex = format!("0x{}", hex::encode(&tx_hash_bytes));
    let data_hash_hex = r
        .try_get::<Option<Vec<u8>>, _>("data_hash")?
        .map(decode_hex_bytea);
    let lock_code_hash_hex = r
        .try_get::<Option<Vec<u8>>, _>("lock_code_hash")?
        .map(|b| format!("0x{}", hex::encode(&b)))
        .unwrap_or_default();

    Ok(Some(DepCellMeta {
        id: r.try_get("id")?,
        tx_hash_hex,
        cell_index: r.try_get("cell_index")?,
        block_timestamp: r.try_get("block_timestamp")?,
        data_hash_hex,
        type_hash_hex: r.try_get("type_hash")?,
        type_args: r.try_get("type_args")?,
        lock_code_hash_hex,
    }))
}

fn decode_hex_bytea(b: Vec<u8>) -> String {
    if b.starts_with(b"0x") {
        if let Ok(s) = String::from_utf8(b.clone()) {
            return s;
        }
    }
    format!("0x{}", hex::encode(&b))
}

async fn upsert_cell_deps_out_point(
    db_tx: &mut Transaction<'_, Postgres>,
    tx_hash_hex: &str,
    cell_index: i32,
    deployed_cell_output_id: i64,
    contract_cell_id: i64,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO cell_deps_out_points \
            (tx_hash, cell_index, deployed_cell_output_id, contract_cell_id, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, NOW(), NOW()) \
         ON CONFLICT (contract_cell_id, deployed_cell_output_id) DO NOTHING",
    )
    .bind(tx_hash_hex.as_bytes())
    .bind(cell_index)
    .bind(deployed_cell_output_id)
    .bind(contract_cell_id)
    .execute(&mut **db_tx)
    .await
    .context("failed to upsert cell_deps_out_point")?;
    Ok(())
}

async fn discover_contract_if_referenced(
    db_tx: &mut Transaction<'_, Postgres>,
    cell: &DepCellMeta,
    lock_scripts: Option<&HashMap<String, String>>,
    type_scripts: Option<&HashMap<String, String>>,
) -> Result<bool> {
    let lock_by_data = cell
        .data_hash_hex
        .as_deref()
        .and_then(|dh| lock_scripts.and_then(|m| m.get(dh)));
    let lock_by_type = cell
        .type_hash_hex
        .as_deref()
        .and_then(|th| lock_scripts.and_then(|m| m.get(th)));
    let type_by_data = cell
        .data_hash_hex
        .as_deref()
        .and_then(|dh| type_scripts.and_then(|m| m.get(dh)));
    let type_by_type = cell
        .type_hash_hex
        .as_deref()
        .and_then(|th| type_scripts.and_then(|m| m.get(th)));

    let is_lock_script = lock_by_data.is_some() || lock_by_type.is_some();
    let is_type_script = type_by_data.is_some() || type_by_type.is_some();

    if !is_lock_script && !is_type_script {
        return Ok(false);
    }

    let hash_type = lock_by_data.or(type_by_data).map(|s| s.as_str());
    let is_zero_lock = cell.lock_code_hash_hex == ZERO_LOCK_CODE_HASH;
    let deployed_ts = cell.block_timestamp.map(BigDecimal::from);

    sqlx::query(
        "INSERT INTO contracts \
            (deployed_cell_output_id, type_hash, data_hash, deployed_block_timestamp, \
             deployed_args, is_zero_lock, is_lock_script, is_type_script, hash_type, \
             verified, ckb_transactions_count, referring_cells_count, total_referring_cells_capacity, \
             created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, false, 0, 0, 0, NOW(), NOW()) \
         ON CONFLICT (deployed_cell_output_id) DO UPDATE SET \
            is_lock_script = COALESCE(contracts.is_lock_script, false) OR EXCLUDED.is_lock_script, \
            is_type_script = COALESCE(contracts.is_type_script, false) OR EXCLUDED.is_type_script, \
            hash_type = COALESCE(EXCLUDED.hash_type, contracts.hash_type), \
            updated_at = NOW()",
    )
    .bind(cell.id)
    .bind(cell.type_hash_hex.as_deref().map(|s| s.as_bytes()))
    .bind(cell.data_hash_hex.as_deref().map(|s| s.as_bytes()))
    .bind(&deployed_ts)
    .bind(cell.type_args.as_deref())
    .bind(is_zero_lock)
    .bind(is_lock_script)
    .bind(is_type_script)
    .bind(hash_type)
    .execute(&mut **db_tx)
    .await
    .context("failed to upsert contract")?;

    Ok(true)
}

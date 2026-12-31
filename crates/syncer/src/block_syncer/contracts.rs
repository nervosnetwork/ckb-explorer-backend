use crate::block_syncer::delta::{
    apply_contract_counter_deltas, ConsumedCellInfo, ContractCounterDelta, CreatedCellInfo,
    Direction,
};
use crate::codecs::{decode_hex_bytea, parse_dep_group_out_points};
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
    // Track contracts needing full counter initialization (brand-new) vs referring-cell-only
    // reinitialization (pre-existing contract whose lock/type role flipped; its `ckb_transactions_count`
    // is already maintained and only needs this block's `+delta`, avoiding a 30s+ historical scan
    // of `cell_dependencies` inside `"CkbSyncer"`).
    let mut newly_created_contract_ids: HashSet<i64> = HashSet::new();
    let mut role_flipped_contract_ids: HashSet<i64> = HashSet::new();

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
                if let Some((cid, reinit)) =
                    discover_contract_if_referenced(db_tx, &cell, locks, types).await?
                {
                    is_used = true;
                    match reinit {
                        ContractReinitKind::New => {
                            newly_created_contract_ids.insert(cid);
                        }
                        ContractReinitKind::RoleFlip => {
                            if !newly_created_contract_ids.contains(&cid) {
                                role_flipped_contract_ids.insert(cid);
                            }
                        }
                        ContractReinitKind::None => {}
                    }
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
                            if let Some((cid, reinit)) =
                                discover_contract_if_referenced(db_tx, &cell, locks, types).await?
                            {
                                is_used = true;
                                match reinit {
                                    ContractReinitKind::New => {
                                        newly_created_contract_ids.insert(cid);
                                    }
                                    ContractReinitKind::RoleFlip => {
                                        if !newly_created_contract_ids.contains(&cid) {
                                            role_flipped_contract_ids.insert(cid);
                                        }
                                    }
                                    ContractReinitKind::None => {}
                                }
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

    // Initialize newly created contracts from DB (including ckb_transactions_count) and role-flipped
    // pre-existing contracts (referring cells only; their ckb_transactions_count gets `+delta` below).
    if !newly_created_contract_ids.is_empty() {
        recompute_contract_counters_from_db(db_tx, &newly_created_contract_ids, true).await?;
    }
    if !role_flipped_contract_ids.is_empty() {
        recompute_contract_counters_from_db(db_tx, &role_flipped_contract_ids, false).await?;
    }

    // Apply symmetric `+delta` to already-existing contracts (skipping brand-new ones completely,
    // and zeroing only the referring-cell deltas for role-flipped ones whose referring counts were
    // just set from current DB state).
    let mut deltas =
        compute_contract_counter_deltas(db_tx, tx_ids, created_cells, consumed_cells).await?;
    for cid in &newly_created_contract_ids {
        deltas.remove(cid);
    }
    for cid in &role_flipped_contract_ids {
        if let Some(d) = deltas.get_mut(cid) {
            d.referring_cells_count = 0;
            d.total_referring_cells_capacity = 0;
        }
    }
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

    // 1. Referring live cell deltas: collect all code_hashes referenced by created/consumed cells
    //    in BOTH 66-byte ASCII `"0x..."` and 32-byte raw binary representations so legacy rows match too.
    let mut code_hash_variants: HashSet<Vec<u8>> = HashSet::new();
    let mut add_variants = |hex_str: &str| {
        code_hash_variants.insert(hex_str.as_bytes().to_vec());
        if let Ok(raw) = hex::decode(hex_str.trim_start_matches("0x")) {
            if raw.len() == 32 {
                code_hash_variants.insert(raw);
            }
        }
    };
    for c in created_cells {
        add_variants(&c.lock_code_hash_hex);
        if let Some(ts) = &c.type_script {
            add_variants(&ts.code_hash_hex);
        }
    }
    for c in consumed_cells {
        add_variants(&c.lock_code_hash_hex);
        if let Some(ch) = &c.type_code_hash_hex {
            add_variants(ch);
        }
    }

    if !code_hash_variants.is_empty() {
        let hashes_vec: Vec<Vec<u8>> = code_hash_variants.into_iter().collect();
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
                    let hex_str = decode_hex_bytea(&raw);
                    let list = m.entry(hex_str).or_default();
                    if !list.contains(&cid) {
                        list.push(cid);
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
        .map(|b| decode_hex_bytea(&b));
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

/// Reconcile pre-existing contracts (deployed in earlier blocks) that were referenced by a reverted
/// block's `cell_dependencies` AFTER the reverted block's `cell_dependencies` and `cell_outputs` have
/// been deleted and consumed cells resurrected:
///  1. Prunes orphaned `cell_deps_out_points` rows for any `contract_cell_id` referenced by the
///     reverted block's `cell_dependencies` that now has 0 remaining `cell_dependencies`.
///  2. For each pre-existing contract referenced by the reverted block:
///     - If it now has 0 remaining `cell_dependencies` OR neither lock nor type script usage remains
///       (e.g., earlier blocks only had an unused `cell_dep` or shared `dep_group` executing a sibling),
///       and `verified` is false, delete its `ssri_contracts`, `contracts`, and orphaned `cell_deps_out_points`.
///     - Otherwise if `is_lock_script` or `is_type_script` flipped back to `false`, update flags and
///       recompute counters from exact live DB state.
pub async fn reconcile_reverted_preexisting_contracts(
    db_tx: &mut Transaction<'_, Postgres>,
    contract_ids: &[i64],
    reverted_dep_contract_cell_ids: &[i64],
    reverted_script_code_hashes: &HashSet<Vec<u8>>,
) -> Result<()> {
    if !reverted_dep_contract_cell_ids.is_empty() {
        let mut dep_ids = reverted_dep_contract_cell_ids.to_vec();
        dep_ids.sort_unstable();
        dep_ids.dedup();
        sqlx::query(
            "DELETE FROM cell_deps_out_points cdop \
             WHERE cdop.contract_cell_id = ANY($1) \
               AND NOT EXISTS ( \
                   SELECT 1 FROM cell_dependencies cd \
                   WHERE cd.contract_cell_id = cdop.contract_cell_id \
                     AND cd.block_number IS NOT NULL \
               )",
        )
        .bind(&dep_ids)
        .execute(&mut **db_tx)
        .await?;
    }

    if contract_ids.is_empty() {
        return Ok(());
    }
    let mut ids = contract_ids.to_vec();
    ids.sort_unstable();
    ids.dedup();

    let contract_rows = sqlx::query(
        "SELECT id, deployed_cell_output_id, type_hash, data_hash, \
                COALESCE(is_lock_script, false) AS is_lock, \
                COALESCE(is_type_script, false) AS is_type, \
                COALESCE(verified, false) AS verified \
         FROM contracts WHERE id = ANY($1) ORDER BY id",
    )
    .bind(&ids)
    .fetch_all(&mut **db_tx)
    .await?;

    let mut deployed_ids: Vec<i64> = contract_rows
        .iter()
        .filter_map(|r| r.try_get::<Option<i64>, _>("deployed_cell_output_id").ok().flatten())
        .collect();
    deployed_ids.sort_unstable();
    deployed_ids.dedup();

    // Materialize `deployed_cell_output_id -> contract_cell_id[]` once up front so the EXISTS
    // checks below filter `cell_dependencies.contract_cell_id = ANY($1)` directly via
    // `index_on_cell_dependencies_contract_cell_block_tx` / `index_cell_dependencies_on_tx_id_and_cell_id_and_dep_type`,
    // avoiding PostgreSQL's EXISTS + Hash Join Seq Scan trap on `cell_dependencies` during reorgs.
    let mut dep_cells_by_deployed: HashMap<i64, Vec<i64>> = HashMap::new();
    if !deployed_ids.is_empty() {
        let cdop_rows = sqlx::query(
            "SELECT deployed_cell_output_id, contract_cell_id \
             FROM cell_deps_out_points \
             WHERE deployed_cell_output_id = ANY($1) AND contract_cell_id IS NOT NULL",
        )
        .bind(&deployed_ids)
        .fetch_all(&mut **db_tx)
        .await?;
        for r in cdop_rows {
            let did: i64 = r.try_get("deployed_cell_output_id")?;
            let ccid: i64 = r.try_get("contract_cell_id")?;
            dep_cells_by_deployed.entry(did).or_default().push(ccid);
        }
        for v in dep_cells_by_deployed.values_mut() {
            v.sort_unstable();
            v.dedup();
        }
    }

    let mut flipped_ids: HashSet<i64> = HashSet::new();

    for row in contract_rows {
        let cid: i64 = row.try_get("id")?;
        let deployed_id: Option<i64> = row.try_get("deployed_cell_output_id")?;
        let Some(did) = deployed_id else {
            continue;
        };
        let verified: bool = row.try_get("verified")?;
        let dep_cell_ids: &[i64] = dep_cells_by_deployed
            .get(&did)
            .map(Vec::as_slice)
            .unwrap_or(&[]);

        // Check only committed dependencies (`cd.block_number IS NOT NULL`) so pending/rejected
        // mempool rows (including reverted txs re-entering the mempool) never block cleanup.
        let still_referenced: bool = if dep_cell_ids.is_empty() {
            false
        } else {
            sqlx::query_scalar(
                "SELECT EXISTS( \
                    SELECT 1 FROM cell_dependencies cd \
                    WHERE cd.contract_cell_id = ANY($1) AND cd.block_number IS NOT NULL \
                 )",
            )
            .bind(dep_cell_ids)
            .fetch_one(&mut **db_tx)
            .await?
        };

        if !still_referenced {
            if !verified {
                sqlx::query("DELETE FROM ssri_contracts WHERE contract_id = $1")
                    .bind(cid)
                    .execute(&mut **db_tx)
                    .await?;
                sqlx::query("DELETE FROM contracts WHERE id = $1")
                    .bind(cid)
                    .execute(&mut **db_tx)
                    .await?;
            }
            if !dep_cell_ids.is_empty() {
                sqlx::query(
                    "DELETE FROM cell_deps_out_points cdop \
                     WHERE cdop.contract_cell_id = ANY($1) \
                       AND cdop.deployed_cell_output_id = $2 \
                       AND NOT EXISTS ( \
                           SELECT 1 FROM cell_dependencies cd \
                           WHERE cd.contract_cell_id = cdop.contract_cell_id \
                             AND cd.block_number IS NOT NULL \
                       )",
                )
                .bind(dep_cell_ids)
                .bind(did)
                .execute(&mut **db_tx)
                .await?;
            }
            continue;
        }

        // Verified contracts are never auto-deleted or un-roled by reorgs; skip expensive checks.
        if verified {
            continue;
        }

        let is_lock: bool = row.try_get("is_lock")?;
        let is_type: bool = row.try_get("is_type")?;
        let th: Option<Vec<u8>> = row.try_get("type_hash")?;
        let dh: Option<Vec<u8>> = row.try_get("data_hash")?;
        let mut raw_hashes: Vec<Vec<u8>> = Vec::new();
        for raw in [th, dh].into_iter().flatten() {
            let hex_str = decode_hex_bytea(&raw);
            if let Ok(bin) = hex::decode(hex_str.trim_start_matches("0x")) {
                if bin.len() == 32 && !raw_hashes.contains(&bin) {
                    raw_hashes.push(bin);
                }
            }
        }
        // Skip untouched sibling contracts inside shared `dep_group`s whose hashes were not even
        // referenced by any lock/type script in the reverted block's cells.
        if raw_hashes.is_empty()
            || !raw_hashes
                .iter()
                .any(|h| reverted_script_code_hashes.contains(h))
        {
            continue;
        }

        // Two-stage role check:
        // Stage 1 inspects the 50 most recent committed `cell_dependencies` per `contract_cell_id`
        // via a zero-sort scan of `index_on_cell_dependencies_contract_cell_block_tx`, materializing
        // `cell_inputs` (`index_cell_inputs_on_ckb_transaction_id_and_index`) so PostgreSQL can NEVER
        // start from `lock_scripts -> cell_outputs_dead` (which scanned 500k old dead cells and took
        // 139.25s on a Testnet reorg when a lock script code_hash had an older deployment).
        // When every `contract_cell_id` has < 50 rows, Stage 1 is exhaustive and Stage 2 is skipped.
        const RECENT_CD_LIMIT: i64 = 50;
        let mut recent_tx_ids: Vec<i64> = Vec::new();
        let mut recent_exhaustive = true;
        if is_lock || is_type {
            for &ccid in dep_cell_ids {
                let txs: Vec<i64> = sqlx::query_scalar(
                    "SELECT ckb_transaction_id \
                     FROM cell_dependencies \
                     WHERE contract_cell_id = $1 AND block_number IS NOT NULL \
                     ORDER BY block_number DESC, tx_index DESC \
                     LIMIT $2",
                )
                .bind(ccid)
                .bind(RECENT_CD_LIMIT)
                .fetch_all(&mut **db_tx)
                .await?;
                if (txs.len() as i64) >= RECENT_CD_LIMIT {
                    recent_exhaustive = false;
                }
                recent_tx_ids.extend(txs);
            }
            recent_tx_ids.sort_unstable();
            recent_tx_ids.dedup();
        }

        let still_lock: bool = if is_lock && !recent_tx_ids.is_empty() {
            let recent_hit: bool = sqlx::query_scalar(
                "WITH tx_prev_cells AS MATERIALIZED ( \
                    SELECT DISTINCT previous_cell_output_id \
                    FROM cell_inputs \
                    WHERE ckb_transaction_id = ANY($1) \
                      AND previous_cell_output_id IS NOT NULL \
                 ), \
                 tx_locks AS MATERIALIZED ( \
                    SELECT DISTINCT co.lock_script_id \
                    FROM tx_prev_cells p \
                    JOIN cell_outputs co ON co.id = p.previous_cell_output_id AND co.status = 1 \
                    WHERE co.lock_script_id IS NOT NULL \
                 ) \
                 SELECT EXISTS( \
                    SELECT 1 FROM tx_locks tl \
                    JOIN lock_scripts ls ON ls.id = tl.lock_script_id \
                    WHERE ls.code_hash = ANY($2) \
                 )",
            )
            .bind(&recent_tx_ids)
            .bind(&raw_hashes)
            .fetch_one(&mut **db_tx)
            .await?;

            if recent_hit {
                true
            } else if recent_exhaustive {
                false
            } else {
                // Stage 2 fallback: guard on whether any dead cell with these code_hashes exists at all.
                let any_dead_lock: bool = sqlx::query_scalar(
                    "SELECT EXISTS( \
                        SELECT 1 FROM lock_scripts ls \
                        JOIN cell_outputs co ON co.lock_script_id = ls.id AND co.status = 1 \
                        WHERE ls.code_hash = ANY($1) \
                     )",
                )
                .bind(&raw_hashes)
                .fetch_one(&mut **db_tx)
                .await?;
                if !any_dead_lock {
                    false
                } else {
                    sqlx::query_scalar(
                        "SELECT EXISTS( \
                            SELECT 1 FROM cell_dependencies cd \
                            JOIN cell_inputs ci ON ci.ckb_transaction_id = cd.ckb_transaction_id \
                            JOIN cell_outputs co ON co.id = ci.previous_cell_output_id AND co.status = 1 \
                            JOIN lock_scripts ls ON ls.id = co.lock_script_id \
                            WHERE cd.contract_cell_id = ANY($1) \
                              AND cd.block_number IS NOT NULL \
                              AND ls.code_hash = ANY($2) \
                         )",
                    )
                    .bind(dep_cell_ids)
                    .bind(&raw_hashes)
                    .fetch_one(&mut **db_tx)
                    .await?
                }
            }
        } else {
            false
        };
        let still_type: bool = if is_type && !recent_tx_ids.is_empty() {
            let recent_hit: bool = sqlx::query_scalar(
                "WITH tx_prev_cells AS MATERIALIZED ( \
                    SELECT DISTINCT previous_cell_output_id \
                    FROM cell_inputs \
                    WHERE ckb_transaction_id = ANY($1) \
                      AND previous_cell_output_id IS NOT NULL \
                 ), \
                 tx_types AS MATERIALIZED ( \
                    SELECT DISTINCT co.type_script_id \
                    FROM cell_outputs co \
                    WHERE co.ckb_transaction_id = ANY($1) \
                      AND co.status IN (0, 1) \
                      AND co.type_script_id IS NOT NULL \
                    UNION \
                    SELECT DISTINCT co.type_script_id \
                    FROM tx_prev_cells p \
                    JOIN cell_outputs co ON co.id = p.previous_cell_output_id AND co.status = 1 \
                    WHERE co.type_script_id IS NOT NULL \
                 ) \
                 SELECT EXISTS( \
                    SELECT 1 FROM tx_types tt \
                    JOIN type_scripts ts ON ts.id = tt.type_script_id \
                    WHERE ts.code_hash = ANY($2) \
                 )",
            )
            .bind(&recent_tx_ids)
            .bind(&raw_hashes)
            .fetch_one(&mut **db_tx)
            .await?;

            if recent_hit {
                true
            } else if recent_exhaustive {
                false
            } else {
                let any_type_cell: bool = sqlx::query_scalar(
                    "SELECT EXISTS( \
                        SELECT 1 FROM type_scripts ts \
                        JOIN cell_outputs co ON co.type_script_id = ts.id AND co.status IN (0, 1) \
                        WHERE ts.code_hash = ANY($1) \
                     )",
                )
                .bind(&raw_hashes)
                .fetch_one(&mut **db_tx)
                .await?;
                if !any_type_cell {
                    false
                } else {
                    sqlx::query_scalar(
                        "SELECT EXISTS( \
                            SELECT 1 FROM cell_dependencies cd \
                            JOIN cell_outputs co ON co.ckb_transaction_id = cd.ckb_transaction_id \
                                 AND co.status IN (0, 1) \
                            JOIN type_scripts ts ON ts.id = co.type_script_id \
                            WHERE cd.contract_cell_id = ANY($1) \
                              AND cd.block_number IS NOT NULL \
                              AND ts.code_hash = ANY($2) \
                         ) OR EXISTS( \
                            SELECT 1 FROM cell_dependencies cd \
                            JOIN cell_inputs ci ON ci.ckb_transaction_id = cd.ckb_transaction_id \
                            JOIN cell_outputs co ON co.id = ci.previous_cell_output_id AND co.status = 1 \
                            JOIN type_scripts ts ON ts.id = co.type_script_id \
                            WHERE cd.contract_cell_id = ANY($1) \
                              AND cd.block_number IS NOT NULL \
                              AND ts.code_hash = ANY($2) \
                         )",
                    )
                    .bind(dep_cell_ids)
                    .bind(&raw_hashes)
                    .fetch_one(&mut **db_tx)
                    .await?
                }
            }
        } else {
            false
        };

        if !still_lock && !still_type {
            sqlx::query("DELETE FROM ssri_contracts WHERE contract_id = $1")
                .bind(cid)
                .execute(&mut **db_tx)
                .await?;
            sqlx::query("DELETE FROM contracts WHERE id = $1")
                .bind(cid)
                .execute(&mut **db_tx)
                .await?;
        } else if still_lock != is_lock || still_type != is_type {
            sqlx::query(
                "UPDATE contracts SET is_lock_script = $2, is_type_script = $3, updated_at = NOW() \
                 WHERE id = $1",
            )
            .bind(cid)
            .bind(still_lock)
            .bind(still_type)
            .execute(&mut **db_tx)
            .await?;
            flipped_ids.insert(cid);
        }
    }

    if !flipped_ids.is_empty() {
        recompute_contract_counters_from_db(db_tx, &flipped_ids, false).await?;
    }
    Ok(())
}

async fn recompute_contract_counters_from_db(
    db_tx: &mut Transaction<'_, Postgres>,
    contract_ids: &HashSet<i64>,
    recompute_tx_count: bool,
) -> Result<()> {
    let mut ids: Vec<i64> = contract_ids.iter().copied().collect();
    ids.sort_unstable();

    for cid in ids {
        let Some(row) = sqlx::query(
            "SELECT deployed_cell_output_id, type_hash, data_hash, \
                    COALESCE(is_lock_script, false) AS is_lock, \
                    COALESCE(is_type_script, false) AS is_type \
             FROM contracts WHERE id = $1 LIMIT 1",
        )
        .bind(cid)
        .fetch_optional(&mut **db_tx)
        .await?
        else {
            continue;
        };

        let deployed_id: Option<i64> = row.try_get("deployed_cell_output_id")?;
        let th: Option<Vec<u8>> = row.try_get("type_hash")?;
        let dh: Option<Vec<u8>> = row.try_get("data_hash")?;
        let is_lock: bool = row.try_get("is_lock")?;
        let is_type: bool = row.try_get("is_type")?;

        let mut code_hash_raws: Vec<Vec<u8>> = Vec::new();
        for raw in [th, dh].into_iter().flatten() {
            let hex_str = decode_hex_bytea(&raw);
            if let Ok(decoded) = hex::decode(hex_str.trim_start_matches("0x")) {
                if !code_hash_raws.contains(&decoded) {
                    code_hash_raws.push(decoded);
                }
            }
        }

        const SMALL_SCRIPTS_LIMIT: i64 = 1000;

        let (ref_cells, ref_cap): (i64, BigDecimal) = if code_hash_raws.is_empty() {
            (0, BigDecimal::from(0u8))
        } else if is_lock {
            // Two-stage lock contract aggregation via `addresses` instead of scanning `cell_outputs_live`
            // (whose generic prepared plan full-scanned millions of rows for 1.5s–17.8s on Testnet).
            // Both `apply.rs` (Step 14 -> Step 17) and `revert.rs` (Step 6 -> Step 11) update
            // `addresses.{live_cells_count, balance}` before contract counter recomputation.
            let script_hashes: Vec<String> = sqlx::query_scalar(
                "SELECT script_hash \
                 FROM lock_scripts \
                 WHERE code_hash = ANY($1) \
                   AND script_hash IS NOT NULL \
                 LIMIT $2",
            )
            .bind(&code_hash_raws)
            .bind(SMALL_SCRIPTS_LIMIT + 1)
            .fetch_all(&mut **db_tx)
            .await?;

            if script_hashes.is_empty() {
                (0, BigDecimal::from(0u8))
            } else if (script_hashes.len() as i64) <= SMALL_SCRIPTS_LIMIT {
                // Stage 1 (common case: <= 1,000 lock_scripts): point-lookup `addresses` via
                // `unique_lock_hash` / `index_addresses_on_lock_hash` (<1ms).
                let mut lock_hash_variants: Vec<Vec<u8>> =
                    Vec::with_capacity(script_hashes.len() * 2);
                for sh in &script_hashes {
                    lock_hash_variants.push(sh.as_bytes().to_vec());
                    if let Ok(raw) = hex::decode(sh.trim_start_matches("0x")) {
                        if raw.len() == 32 {
                            lock_hash_variants.push(raw);
                        }
                    }
                }
                let r = sqlx::query(
                    "SELECT COALESCE(SUM(a.live_cells_count), 0)::bigint AS cnt, \
                            COALESCE(SUM(a.balance), 0)::numeric(40,0) AS cap \
                     FROM addresses a \
                     WHERE a.lock_hash = ANY($1)",
                )
                .bind(&lock_hash_variants)
                .fetch_one(&mut **db_tx)
                .await?;
                (r.try_get("cnt")?, r.try_get("cap")?)
            } else {
                // Stage 2 (mega lock script, e.g. re-deployed secp256k1/Omnilock/JoyID):
                // materialize live `addresses` once via `index_addresses_on_balance` (`balance > 0`),
                // join the 99.99% fast path on 8-byte `lock_script_id`, and probe rare legacy
                // `lock_script_id IS NULL` rows via `index_lock_scripts_on_script_hash` (`LATERAL LIMIT 1`).
                let r = sqlx::query(
                    "WITH live_addrs AS MATERIALIZED ( \
                        SELECT a.lock_script_id, a.live_cells_count, a.balance, \
                               CASE WHEN a.lock_script_id IS NULL AND octet_length(a.lock_hash) = 66 \
                                    THEN encode(a.lock_hash, 'escape') END AS script_hash \
                        FROM addresses a \
                        WHERE a.balance > 0 \
                     ) \
                     SELECT COALESCE(SUM(cnt), 0)::bigint AS cnt, \
                            COALESCE(SUM(cap), 0)::numeric(40,0) AS cap \
                     FROM ( \
                        SELECT COALESCE(SUM(a.live_cells_count), 0)::bigint AS cnt, \
                               COALESCE(SUM(a.balance), 0)::numeric(40,0) AS cap \
                        FROM live_addrs a \
                        JOIN lock_scripts ls ON ls.id = a.lock_script_id \
                        WHERE a.lock_script_id IS NOT NULL \
                          AND ls.code_hash = ANY($1) \
                        UNION ALL \
                        SELECT COALESCE(SUM(a.live_cells_count), 0)::bigint AS cnt, \
                               COALESCE(SUM(a.balance), 0)::numeric(40,0) AS cap \
                        FROM live_addrs a \
                        CROSS JOIN LATERAL ( \
                            SELECT 1 \
                            FROM lock_scripts ls \
                            WHERE ls.script_hash = a.script_hash \
                              AND ls.code_hash = ANY($1) \
                            LIMIT 1 \
                        ) ls \
                        WHERE a.lock_script_id IS NULL \
                          AND a.script_hash IS NOT NULL \
                     ) combined",
                )
                .bind(&code_hash_raws)
                .fetch_one(&mut **db_tx)
                .await?;
                (r.try_get("cnt")?, r.try_get("cap")?)
            }
        } else if is_type {
            let type_script_ids: Vec<i64> = sqlx::query_scalar(
                "SELECT id \
                 FROM type_scripts \
                 WHERE code_hash = ANY($1) \
                 LIMIT $2",
            )
            .bind(&code_hash_raws)
            .bind(SMALL_SCRIPTS_LIMIT + 1)
            .fetch_all(&mut **db_tx)
            .await?;

            if type_script_ids.is_empty() {
                (0, BigDecimal::from(0u8))
            } else if (type_script_ids.len() as i64) <= SMALL_SCRIPTS_LIMIT {
                // Stage 1 (common case: <= 1,000 type_scripts): probe `cell_outputs_live_type_script_id_idx`
                // directly without joining `type_scripts`, avoiding generic-plan full scans of `cell_outputs_live`.
                let r = sqlx::query(
                    "SELECT COUNT(*)::bigint AS cnt, COALESCE(SUM(co.capacity), 0)::numeric(40,0) AS cap \
                     FROM cell_outputs co \
                     WHERE co.status = 0 AND co.type_script_id = ANY($1)",
                )
                .bind(&type_script_ids)
                .fetch_one(&mut **db_tx)
                .await?;
                (r.try_get("cnt")?, r.try_get("cap")?)
            } else {
                let r = sqlx::query(
                    "SELECT COUNT(*)::bigint AS cnt, COALESCE(SUM(co.capacity), 0)::numeric(40,0) AS cap \
                     FROM cell_outputs co \
                     JOIN type_scripts ts ON ts.id = co.type_script_id \
                     WHERE co.status = 0 AND ts.code_hash = ANY($1)",
                )
                .bind(&code_hash_raws)
                .fetch_one(&mut **db_tx)
                .await?;
                (r.try_get("cnt")?, r.try_get("cap")?)
            }
        } else {
            (0, BigDecimal::from(0u8))
        };

        if recompute_tx_count {
            let tx_cnt: i64 = if let Some(did) = deployed_id {
                let dep_cell_ids: Vec<i64> = sqlx::query_scalar(
                    "SELECT contract_cell_id FROM cell_deps_out_points WHERE deployed_cell_output_id = $1",
                )
                .bind(did)
                .fetch_all(&mut **db_tx)
                .await?;
                if dep_cell_ids.is_empty() {
                    0
                } else {
                    sqlx::query_scalar(
                        "SELECT COUNT(DISTINCT ckb_transaction_id)::bigint \
                         FROM cell_dependencies \
                         WHERE contract_cell_id = ANY($1) AND block_number IS NOT NULL",
                    )
                    .bind(&dep_cell_ids)
                    .fetch_one(&mut **db_tx)
                    .await?
                }
            } else {
                0
            };

            sqlx::query(
                "UPDATE contracts SET \
                    referring_cells_count = $2, \
                    total_referring_cells_capacity = $3, \
                    ckb_transactions_count = $4, \
                    updated_at = NOW() \
                 WHERE id = $1",
            )
            .bind(cid)
            .bind(BigDecimal::from(ref_cells))
            .bind(&ref_cap)
            .bind(BigDecimal::from(tx_cnt))
            .execute(&mut **db_tx)
            .await?;
        } else {
            sqlx::query(
                "UPDATE contracts SET \
                    referring_cells_count = $2, \
                    total_referring_cells_capacity = $3, \
                    updated_at = NOW() \
                 WHERE id = $1",
            )
            .bind(cid)
            .bind(BigDecimal::from(ref_cells))
            .bind(&ref_cap)
            .execute(&mut **db_tx)
            .await?;
        }
    }
    Ok(())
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ContractReinitKind {
    None,
    New,
    RoleFlip,
}

async fn discover_contract_if_referenced(
    db_tx: &mut Transaction<'_, Postgres>,
    cell: &DepCellMeta,
    lock_scripts: Option<&HashMap<String, String>>,
    type_scripts: Option<&HashMap<String, String>>,
) -> Result<Option<(i64, ContractReinitKind)>> {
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
        return Ok(None);
    }

    let hash_type = lock_by_data.or(type_by_data).map(|s| s.as_str());
    let is_zero_lock = cell.lock_code_hash_hex == ZERO_LOCK_CODE_HASH;
    let deployed_ts = cell.block_timestamp.map(BigDecimal::from);

    let prev_state: Option<(i64, bool, bool)> = sqlx::query(
        "SELECT id, COALESCE(is_lock_script, false) AS is_lock, COALESCE(is_type_script, false) AS is_type \
         FROM contracts WHERE deployed_cell_output_id = $1 LIMIT 1",
    )
    .bind(cell.id)
    .fetch_optional(&mut **db_tx)
    .await?
    .map(|r| {
        Ok::<_, sqlx::Error>((
            r.try_get("id")?,
            r.try_get("is_lock")?,
            r.try_get("is_type")?,
        ))
    })
    .transpose()?;

    let cid: i64 = sqlx::query_scalar(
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
            updated_at = NOW() \
         RETURNING id",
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
    .fetch_one(&mut **db_tx)
    .await
    .context("failed to upsert contract")?;

    let reinit = match prev_state {
        None => ContractReinitKind::New,
        Some((_, old_lock, old_type)) => {
            if (!old_lock && is_lock_script) || (!old_type && is_type_script && !old_lock) {
                ContractReinitKind::RoleFlip
            } else {
                ContractReinitKind::None
            }
        }
    };

    Ok(Some((cid, reinit)))
}

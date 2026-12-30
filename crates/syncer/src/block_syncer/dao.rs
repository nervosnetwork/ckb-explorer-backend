use crate::block_syncer::delta::{
    AddressDelta, ConsumedCellInfo, CreatedCellInfo, DAO_EVENT_DEPOSIT, DAO_EVENT_ISSUE_INTEREST,
    DAO_EVENT_WITHDRAW, DAO_STATUS_PROCESSED,
};
use crate::cell_classifier::CellType;
use crate::codecs::{calc_dao_interest, parse_dao_header};
use anyhow::{Context, Result};
use bigdecimal::BigDecimal;
use sqlx::{Postgres, Row, Transaction};
use std::collections::{HashMap, HashSet};
use std::str::FromStr;

const DAO_CONTRACT_ID: i64 = 1;

/// Ensure singleton `dao_contracts` row (`id = 1`) exists.
pub async fn ensure_dao_contract(db_tx: &mut Transaction<'_, Postgres>) -> Result<i64> {
    let existing: Option<i64> = sqlx::query_scalar("SELECT id FROM dao_contracts WHERE id = $1")
        .bind(DAO_CONTRACT_ID)
        .fetch_optional(&mut **db_tx)
        .await?;
    if let Some(id) = existing {
        return Ok(id);
    }
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO dao_contracts (id, total_deposit, claimed_compensation, depositors_count, created_at, updated_at) \
         VALUES ($1, 0, 0, 0, NOW(), NOW()) \
         ON CONFLICT (id) DO UPDATE SET updated_at = NOW() \
         RETURNING id",
    )
    .bind(DAO_CONTRACT_ID)
    .fetch_one(&mut **db_tx)
    .await
    .context("failed to ensure dao_contracts singleton row")?;
    Ok(id)
}

/// Compute NervosDAO interest for a consumed `nervos_dao_withdrawing` cell.
/// Reads 8-byte LE deposit block number from `cell.data_bytes`, looks up `deposit_block.dao`
/// from PostgreSQL, and computes `calc_dao_interest` against `cell.dao` (withdraw block DAO).
pub async fn compute_withdrawing_cell_interest(
    db_tx: &mut Transaction<'_, Postgres>,
    cell: &ConsumedCellInfo,
) -> Result<i64> {
    let Some(data) = cell.data_bytes.as_deref() else {
        return Ok(0);
    };
    if data.len() < 8 {
        return Ok(0);
    }
    let deposit_block_num = u64::from_le_bytes(data[0..8].try_into().unwrap()) as i64;
    let deposit_dao: Option<String> =
        sqlx::query_scalar("SELECT dao FROM blocks WHERE number = $1 LIMIT 1")
            .bind(deposit_block_num)
            .fetch_optional(&mut **db_tx)
            .await?;
    let (Some(dep_hdr), Some(wd_hdr)) = (
        deposit_dao.as_deref().and_then(parse_dao_header),
        parse_dao_header(&cell.dao),
    ) else {
        return Ok(0);
    };
    Ok(calc_dao_interest(
        cell.capacity,
        cell.occupied_capacity,
        dep_hdr.ar_i,
        wd_hdr.ar_i,
    ))
}

/// Apply all NervosDAO events for a newly committed block and record `dao_deposit`/`interest`
/// deltas into `address_deltas`.
pub async fn apply_dao(
    db_tx: &mut Transaction<'_, Postgres>,
    block_id: i64,
    block_timestamp: i64,
    created_cells: &[CreatedCellInfo],
    consumed_cells: &[ConsumedCellInfo],
    address_deltas: &mut HashMap<i64, AddressDelta>,
) -> Result<()> {
    let has_dao_outputs = created_cells
        .iter()
        .any(|c| c.cell_type == CellType::NervosDaoDeposit);
    let has_dao_inputs = consumed_cells.iter().any(|c| {
        matches!(
            c.cell_type,
            CellType::NervosDaoDeposit | CellType::NervosDaoWithdrawing
        )
    });
    if !has_dao_outputs && !has_dao_inputs {
        return Ok(());
    }

    let contract_id = ensure_dao_contract(db_tx).await?;
    let ts_bd = BigDecimal::from(block_timestamp);
    let mut deposit_delta: i128 = 0;
    let mut claimed_delta: i128 = 0;

    // 1. Deposit events (`nervos_dao_deposit` outputs)
    for cell in created_cells
        .iter()
        .filter(|c| c.cell_type == CellType::NervosDaoDeposit)
    {
        address_deltas.entry(cell.address_id).or_default().dao_deposit += cell.capacity as i128;
        deposit_delta += cell.capacity as i128;

        let val_bd = BigDecimal::from(cell.capacity);
        sqlx::query(
            "INSERT INTO dao_events \
                (block_id, ckb_transaction_id, address_id, contract_id, event_type, value, \
                 status, block_timestamp, cell_index, cell_output_id, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NOW(), NOW()) \
             ON CONFLICT (block_id, ckb_transaction_id, cell_index, event_type) DO UPDATE SET \
                value = EXCLUDED.value, \
                status = EXCLUDED.status, \
                cell_output_id = EXCLUDED.cell_output_id, \
                updated_at = NOW()",
        )
        .bind(block_id)
        .bind(cell.ckb_transaction_id)
        .bind(cell.address_id)
        .bind(contract_id)
        .bind(DAO_EVENT_DEPOSIT)
        .bind(&val_bd)
        .bind(DAO_STATUS_PROCESSED)
        .bind(&ts_bd)
        .bind(cell.cell_index)
        .bind(cell.id)
        .execute(&mut **db_tx)
        .await
        .context("failed to insert deposit_to_dao event")?;
    }

    // 2. Phase-1 withdraw events (consuming `nervos_dao_deposit` inputs)
    // Preload `blocks.number` by `prev_block_id` so we can match withdrawing outputs accurately via
    // `data[0..8]` LE `deposit_block_number` and prevent assigning the same output to two inputs!
    let mut dep_block_ids: Vec<i64> = consumed_cells
        .iter()
        .filter(|c| c.cell_type == CellType::NervosDaoDeposit)
        .map(|c| c.prev_block_id)
        .collect();
    dep_block_ids.sort_unstable();
    dep_block_ids.dedup();
    let mut block_num_by_id: HashMap<i64, u64> = HashMap::new();
    if !dep_block_ids.is_empty() {
        let rows = sqlx::query("SELECT id, number FROM blocks WHERE id = ANY($1)")
            .bind(&dep_block_ids)
            .fetch_all(&mut **db_tx)
            .await?;
        for r in rows {
            let bid: i64 = r.try_get("id")?;
            let bnum: i64 = r.try_get("number")?;
            if bnum >= 0 {
                block_num_by_id.insert(bid, bnum as u64);
            }
        }
    }

    let mut used_withdrawing_output_ids: HashSet<i64> = HashSet::new();

    for cell in consumed_cells
        .iter()
        .filter(|c| c.cell_type == CellType::NervosDaoDeposit)
    {
        address_deltas.entry(cell.address_id).or_default().dao_deposit -= cell.capacity as i128;
        deposit_delta -= cell.capacity as i128;

        sqlx::query(
            "UPDATE dao_events \
             SET consumed_transaction_id = $1, consumed_block_timestamp = $2, updated_at = NOW() \
             WHERE block_id = $3 AND ckb_transaction_id = $4 AND cell_index = $5 AND event_type = $6",
        )
        .bind(cell.spending_tx_id)
        .bind(&ts_bd)
        .bind(cell.prev_block_id)
        .bind(cell.prev_tx_id)
        .bind(cell.prev_cell_index)
        .bind(DAO_EVENT_DEPOSIT)
        .execute(&mut **db_tx)
        .await
        .context("failed to mark deposit dao_event consumed")?;

        // Match an unclaimed Phase-1 `nervos_dao_withdrawing` output in the same tx by priority:
        //  1) exact `data[0..8] == deposit_block_num` + capacity (preferring same address or index),
        //  2) same cell_index == input_index + capacity,
        //  3) same capacity + same address,
        //  4) same capacity (cross-address shifted-index withdraw).
        let dep_bnum = block_num_by_id.get(&cell.prev_block_id).copied();
        let candidates: Vec<&CreatedCellInfo> = created_cells
            .iter()
            .filter(|o| {
                o.ckb_transaction_id == cell.spending_tx_id
                    && o.cell_type == CellType::NervosDaoWithdrawing
                    && !used_withdrawing_output_ids.contains(&o.id)
            })
            .collect();

        let output_dep_num = |o: &CreatedCellInfo| -> Option<u64> {
            let b = o.data_bytes.as_deref()?;
            if b.len() >= 8 {
                Some(u64::from_le_bytes(b[0..8].try_into().ok()?))
            } else {
                None
            }
        };

        let matched = dep_bnum
            .and_then(|bn| {
                candidates
                    .iter()
                    .find(|o| {
                        output_dep_num(o) == Some(bn)
                            && o.capacity == cell.capacity
                            && (o.cell_index == cell.input_index || o.address_id == cell.address_id)
                    })
                    .or_else(|| {
                        candidates
                            .iter()
                            .find(|o| output_dep_num(o) == Some(bn) && o.capacity == cell.capacity)
                    })
            })
            .or_else(|| {
                candidates
                    .iter()
                    .find(|o| o.cell_index == cell.input_index && o.capacity == cell.capacity)
            })
            .or_else(|| {
                candidates
                    .iter()
                    .find(|o| o.capacity == cell.capacity && o.address_id == cell.address_id)
            })
            .or_else(|| candidates.iter().find(|o| o.capacity == cell.capacity))
            .map(|o| o.id);

        if let Some(oid) = matched {
            used_withdrawing_output_ids.insert(oid);
        }

        let val_bd = BigDecimal::from(cell.capacity);
        sqlx::query(
            "INSERT INTO dao_events \
                (block_id, ckb_transaction_id, address_id, contract_id, event_type, value, \
                 status, block_timestamp, cell_index, cell_output_id, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NOW(), NOW()) \
             ON CONFLICT (block_id, ckb_transaction_id, cell_index, event_type) DO UPDATE SET \
                value = EXCLUDED.value, \
                status = EXCLUDED.status, \
                cell_output_id = COALESCE(EXCLUDED.cell_output_id, dao_events.cell_output_id), \
                updated_at = NOW()",
        )
        .bind(block_id)
        .bind(cell.spending_tx_id)
        .bind(cell.address_id)
        .bind(contract_id)
        .bind(DAO_EVENT_WITHDRAW)
        .bind(&val_bd)
        .bind(DAO_STATUS_PROCESSED)
        .bind(&ts_bd)
        .bind(cell.input_index)
        .bind(matched)
        .execute(&mut **db_tx)
        .await
        .context("failed to insert withdraw_from_dao event")?;
    }

    // 3. Phase-2 interest events (consuming `nervos_dao_withdrawing` inputs)
    let mut phase2_addr_ids: Vec<i64> = Vec::new();
    for cell in consumed_cells
        .iter()
        .filter(|c| c.cell_type == CellType::NervosDaoWithdrawing)
    {
        phase2_addr_ids.push(cell.address_id);
        let interest = compute_withdrawing_cell_interest(db_tx, cell).await?;
        address_deltas.entry(cell.address_id).or_default().interest += interest as i128;
        claimed_delta += interest as i128;

        let updated = sqlx::query(
            "UPDATE dao_events \
             SET consumed_transaction_id = $1, consumed_block_timestamp = $2, updated_at = NOW() \
             WHERE block_id = $3 AND ckb_transaction_id = $4 AND event_type = $6 \
               AND (cell_output_id = $7 OR ( \
                   cell_output_id IS NULL AND cell_index = $5 AND value = $8 AND consumed_transaction_id IS NULL \
               ))",
        )
        .bind(cell.spending_tx_id)
        .bind(&ts_bd)
        .bind(cell.prev_block_id)
        .bind(cell.prev_tx_id)
        .bind(cell.prev_cell_index)
        .bind(DAO_EVENT_WITHDRAW)
        .bind(cell.prev_cell_id)
        .bind(BigDecimal::from(cell.capacity))
        .execute(&mut **db_tx)
        .await
        .context("failed to mark withdraw dao_event consumed")?;

        if updated.rows_affected() == 0 {
            // Fallback for legacy Rails withdraw_from_dao rows where cell_output_id IS NULL and input_index != output_index.
            let fb1 = sqlx::query(
                "UPDATE dao_events \
                 SET consumed_transaction_id = $1, consumed_block_timestamp = $2, updated_at = NOW() \
                 WHERE id = ( \
                    SELECT id FROM dao_events \
                    WHERE block_id = $3 AND ckb_transaction_id = $4 AND event_type = $5 \
                      AND address_id = $6 AND value = $7 AND consumed_transaction_id IS NULL \
                    ORDER BY id ASC LIMIT 1 \
                 )",
            )
            .bind(cell.spending_tx_id)
            .bind(&ts_bd)
            .bind(cell.prev_block_id)
            .bind(cell.prev_tx_id)
            .bind(DAO_EVENT_WITHDRAW)
            .bind(cell.address_id)
            .bind(BigDecimal::from(cell.capacity))
            .execute(&mut **db_tx)
            .await
            .context("failed to fallback-mark legacy withdraw dao_event consumed")?;

            if fb1.rows_affected() == 0 {
                // Cross-address legacy Phase-1 withdrawal fallback (deposit addr != withdrawing addr)
                sqlx::query(
                    "UPDATE dao_events \
                     SET consumed_transaction_id = $1, consumed_block_timestamp = $2, updated_at = NOW() \
                     WHERE id = ( \
                        SELECT id FROM dao_events \
                        WHERE block_id = $3 AND ckb_transaction_id = $4 AND event_type = $5 \
                          AND value = $6 AND consumed_transaction_id IS NULL \
                        ORDER BY id ASC LIMIT 1 \
                     )",
                )
                .bind(cell.spending_tx_id)
                .bind(&ts_bd)
                .bind(cell.prev_block_id)
                .bind(cell.prev_tx_id)
                .bind(DAO_EVENT_WITHDRAW)
                .bind(BigDecimal::from(cell.capacity))
                .execute(&mut **db_tx)
                .await
                .context("failed to cross-address fallback-mark legacy withdraw dao_event consumed")?;
            }
        }

        let val_bd = BigDecimal::from(interest);
        sqlx::query(
            "INSERT INTO dao_events \
                (block_id, ckb_transaction_id, address_id, contract_id, event_type, value, \
                 status, block_timestamp, cell_index, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW(), NOW()) \
             ON CONFLICT (block_id, ckb_transaction_id, cell_index, event_type) DO UPDATE SET \
                value = EXCLUDED.value, \
                status = EXCLUDED.status, \
                updated_at = NOW()",
        )
        .bind(block_id)
        .bind(cell.spending_tx_id)
        .bind(cell.address_id)
        .bind(contract_id)
        .bind(DAO_EVENT_ISSUE_INTEREST)
        .bind(&val_bd)
        .bind(DAO_STATUS_PROCESSED)
        .bind(&ts_bd)
        .bind(cell.input_index)
        .execute(&mut **db_tx)
        .await
        .context("failed to insert issue_interest event")?;
    }

    // 4. Update dao_contracts totals and exact distinct depositors_count.
    let dep_bd = BigDecimal::from(deposit_delta);
    let claimed_bd = BigDecimal::from(claimed_delta);
    sqlx::query(
        "UPDATE dao_contracts SET \
            total_deposit = COALESCE(total_deposit, 0) + $2, \
            claimed_compensation = COALESCE(claimed_compensation, 0) + $3, \
            depositors_count = ( \
                SELECT COUNT(DISTINCT address_id)::integer FROM dao_events \
                WHERE status = $4 AND event_type = $5 AND consumed_transaction_id IS NULL \
            ), \
            updated_at = NOW() \
         WHERE id = $1",
    )
    .bind(contract_id)
    .bind(&dep_bd)
    .bind(&claimed_bd)
    .bind(DAO_STATUS_PROCESSED)
    .bind(DAO_EVENT_DEPOSIT)
    .execute(&mut **db_tx)
    .await
    .context("failed to update dao_contracts")?;

    // 5. Immediately zero `addresses.unclaimed_compensation` for Phase-2 withdrawers that now have
    //    0 remaining live DAO cells, so hourly `dao_metrics` never needs a full Seq Scan of `addresses`.
    if !phase2_addr_ids.is_empty() {
        phase2_addr_ids.sort_unstable();
        phase2_addr_ids.dedup();
        for aid in phase2_addr_ids {
            sqlx::query(
                "UPDATE addresses SET unclaimed_compensation = 0, updated_at = NOW() \
                 WHERE id = $1 \
                   AND COALESCE(unclaimed_compensation, 0) != 0 \
                   AND NOT EXISTS ( \
                       SELECT 1 FROM cell_outputs \
                       WHERE status = 0 AND address_id = $2 AND cell_type IN (1, 2) \
                   )",
            )
            .bind(aid)
            .bind(BigDecimal::from(aid))
            .execute(&mut **db_tx)
            .await?;
        }
    }

    Ok(())
}

/// Revert all NervosDAO events belonging to `tip_block_id`.
/// Populates `address_deltas` with the forward-signed values (caller applies them in `Direction::Backward`!).
pub async fn revert_dao(
    db_tx: &mut Transaction<'_, Postgres>,
    tip_block_id: i64,
    tip_tx_ids: &[i64],
    consumed_cells: &[ConsumedCellInfo],
    address_deltas: &mut HashMap<i64, AddressDelta>,
) -> Result<()> {
    let rows = sqlx::query(
        "SELECT address_id, event_type, value::text AS val_str \
         FROM dao_events \
         WHERE block_id = $1 AND status = $2",
    )
    .bind(tip_block_id)
    .bind(DAO_STATUS_PROCESSED)
    .fetch_all(&mut **db_tx)
    .await
    .context("failed to query block dao_events for revert")?;

    if rows.is_empty() {
        return Ok(());
    }

    let mut deposit_delta: i128 = 0;
    let mut claimed_delta: i128 = 0;

    for row in &rows {
        let address_id: i64 = row.try_get("address_id")?;
        let event_type: i16 = row.try_get("event_type")?;
        let val_str: String = row.try_get("val_str")?;
        let val: i128 = BigDecimal::from_str(&val_str)
            .ok()
            .and_then(|bd| bd.with_scale(0).to_string().parse::<i128>().ok())
            .unwrap_or(0);

        // Record forward-direction delta; caller applies in Direction::Backward (-delta).
        match event_type {
            DAO_EVENT_DEPOSIT => {
                address_deltas.entry(address_id).or_default().dao_deposit += val;
                deposit_delta += val;
            }
            DAO_EVENT_WITHDRAW => {
                address_deltas.entry(address_id).or_default().dao_deposit -= val;
                deposit_delta -= val;
            }
            DAO_EVENT_ISSUE_INTEREST => {
                address_deltas.entry(address_id).or_default().interest += val;
                claimed_delta += val;
            }
            _ => {}
        }
    }

    // Clear consumed markers on prior deposit/withdraw events consumed by this block's txs.
    // Scope by `prev_block_id`s from DAO `consumed_cells` so PG uses `index_dao_events_on_block_id`
    // instead of a full Seq Scan on `dao_events`.
    if !tip_tx_ids.is_empty() {
        let mut prev_block_ids: Vec<i64> = consumed_cells
            .iter()
            .filter(|c| {
                matches!(
                    c.cell_type,
                    CellType::NervosDaoDeposit | CellType::NervosDaoWithdrawing
                )
            })
            .map(|c| c.prev_block_id)
            .collect();
        prev_block_ids.push(tip_block_id);
        prev_block_ids.sort_unstable();
        prev_block_ids.dedup();

        sqlx::query(
            "UPDATE dao_events \
             SET consumed_transaction_id = NULL, consumed_block_timestamp = NULL, updated_at = NOW() \
             WHERE block_id = ANY($2) AND consumed_transaction_id = ANY($1)",
        )
        .bind(tip_tx_ids)
        .bind(&prev_block_ids)
        .execute(&mut **db_tx)
        .await
        .context("failed to clear consumed_transaction_id on reverted dao_events")?;
    }

    // Delete this block's dao_events cleanly so no orphan rows reference the deleted block_id.
    sqlx::query("DELETE FROM dao_events WHERE block_id = $1")
        .bind(tip_block_id)
        .execute(&mut **db_tx)
        .await
        .context("failed to delete reverted block dao_events")?;

    // Reverse dao_contracts totals and recompute exact depositors_count.
    let dep_bd = BigDecimal::from(-deposit_delta);
    let claimed_bd = BigDecimal::from(-claimed_delta);
    sqlx::query(
        "UPDATE dao_contracts SET \
            total_deposit = COALESCE(total_deposit, 0) + $2, \
            claimed_compensation = COALESCE(claimed_compensation, 0) + $3, \
            depositors_count = ( \
                SELECT COUNT(DISTINCT address_id)::integer FROM dao_events \
                WHERE status = $4 AND event_type = $5 AND consumed_transaction_id IS NULL \
            ), \
            updated_at = NOW() \
         WHERE id = $1",
    )
    .bind(DAO_CONTRACT_ID)
    .bind(&dep_bd)
    .bind(&claimed_bd)
    .bind(DAO_STATUS_PROCESSED)
    .bind(DAO_EVENT_DEPOSIT)
    .execute(&mut **db_tx)
    .await
    .context("failed to revert dao_contracts")?;

    Ok(())
}

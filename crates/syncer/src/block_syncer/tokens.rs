use crate::block_syncer::delta::{
    ConsumedCellInfo, CreatedCellInfo, CELL_STATUS_LIVE, TOKEN_ITEM_BURNT, TOKEN_ITEM_NORMAL,
    TOKEN_TRANSFER_DESTRUCTION, TOKEN_TRANSFER_MINT, TOKEN_TRANSFER_NORMAL,
};
use crate::cell_classifier::CellType;
use crate::codecs::{
    compute_token_collection_tags, hex_to_bigdecimal, parse_nrc_721_args,
    parse_nrc_721_factory_data, parse_spore_cell_data, parse_spore_cluster_data,
    parse_token_class_data, sanitize_string, script_hash_type_from_str,
};
use crate::tx_parser::parse_script;
use anyhow::{Context, Result};
use ckb_explorer_core::Config;
use ckb_jsonrpc_types::{JsonBytes, Script};
use ckb_types::H256;
use sqlx::{Postgres, Row, Transaction};
use std::collections::{BTreeMap, HashMap, HashSet};

fn checked_i32(val: i64, field: &str) -> Result<i32> {
    i32::try_from(val).with_context(|| format!("{field}={val} overflows i32"))
}

/// Inline replacement for `TokenTransferDetectWorker` + `TokenCollectionTagWorker`.
/// Processes NFT mints, transfers, and burns in exact transaction order.
pub async fn apply_tokens(
    db_tx: &mut Transaction<'_, Postgres>,
    cfg: &Config,
    created_cells: &[CreatedCellInfo],
    consumed_cells: &[ConsumedCellInfo],
) -> Result<()> {
    // Group NFT inputs and outputs by (tx_index, ckb_transaction_id) so we process in tx order.
    type TxNftBucket<'a> = (Vec<&'a ConsumedCellInfo>, Vec<&'a CreatedCellInfo>);
    let mut txs_with_nfts: BTreeMap<(i32, i64), TxNftBucket<'_>> = BTreeMap::new();

    for c in consumed_cells {
        if c.cell_type.is_nft_type() {
            txs_with_nfts
                .entry((c.spending_tx_index, c.spending_tx_id))
                .or_default()
                .0
                .push(c);
        }
    }
    for c in created_cells {
        if c.cell_type.is_nft_type() {
            txs_with_nfts
                .entry((c.tx_index, c.ckb_transaction_id))
                .or_default()
                .1
                .push(c);
        }
    }

    if txs_with_nfts.is_empty() {
        return Ok(());
    }

    let mut touched_collections: HashSet<i64> = HashSet::new();

    for ((_tx_index, tx_id), (inputs, outputs)) in txs_with_nfts {
        let mut source_tokens: HashMap<i64, &ConsumedCellInfo> = HashMap::new();
        for inp in inputs {
            if let Some(ts_id) = inp.type_script_id {
                source_tokens.insert(ts_id, inp);
            }
        }

        // Handle mints and transfers (outputs)
        for out in outputs {
            let Some(ts_id) = out.type_script_id else {
                continue;
            };
            let Some((item_id, collection_id)) =
                find_or_create_token_item(db_tx, cfg, out, ts_id).await?
            else {
                continue;
            };
            touched_collections.insert(collection_id);

            let (action, from_id) = if let Some(src) = source_tokens.remove(&ts_id) {
                (
                    TOKEN_TRANSFER_NORMAL,
                    Some(checked_i32(src.address_id, "token_transfers.from_id")?),
                )
            } else {
                (TOKEN_TRANSFER_MINT, None)
            };

            insert_token_transfer_if_absent(
                db_tx,
                checked_i32(item_id, "token_transfers.item_id")?,
                checked_i32(tx_id, "token_transfers.transaction_id")?,
                action,
                from_id,
                Some(checked_i32(out.address_id, "token_transfers.to_id")?),
            )
            .await?;
        }

        // Handle burns / destructions (remaining consumed inputs with no matching output)
        for (ts_id, src) in source_tokens {
            let item_row = sqlx::query(
                "SELECT id, collection_id FROM token_items WHERE type_script_id = $1 LIMIT 1",
            )
            .bind(checked_i32(ts_id, "token_items.type_script_id")?)
            .fetch_optional(&mut **db_tx)
            .await?;
            let Some(row) = item_row else {
                continue;
            };
            let item_id: i64 = row.try_get("id")?;
            let collection_id: i32 = row.try_get("collection_id")?;
            touched_collections.insert(collection_id as i64);

            insert_token_transfer_if_absent(
                db_tx,
                checked_i32(item_id, "token_transfers.item_id")?,
                checked_i32(tx_id, "token_transfers.transaction_id")?,
                TOKEN_TRANSFER_DESTRUCTION,
                Some(checked_i32(src.address_id, "token_transfers.from_id")?),
                None,
            )
            .await?;

            sqlx::query("UPDATE token_items SET status = $2, updated_at = NOW() WHERE id = $1")
                .bind(item_id)
                .bind(TOKEN_ITEM_BURNT)
                .execute(&mut **db_tx)
                .await?;
        }
    }

    refresh_token_collection_counts(db_tx, &touched_collections).await?;

    // Delete any touched collection that now has 0 items and no remaining committed backing cell.
    let mut coll_ids: Vec<i64> = touched_collections.into_iter().collect();
    coll_ids.sort_unstable();
    for cid in coll_ids {
        sqlx::query(
            "DELETE FROM token_collections tc \
             WHERE tc.id = $1 \
               AND COALESCE(tc.items_count, 0) = 0 \
               AND NOT EXISTS (SELECT 1 FROM token_items ti WHERE ti.collection_id = tc.id) \
               AND (tc.cell_id IS NULL OR NOT EXISTS ( \
                   SELECT 1 FROM cell_outputs co WHERE co.id = tc.cell_id AND co.status IN (0, 1) \
               ))",
        )
        .bind(cid)
        .execute(&mut **db_tx)
        .await?;
    }
    Ok(())
}

/// Lossless symmetric revert of `token_transfers`, `token_items`, and `token_collections` counters.
/// Runs AFTER `cell_outputs` from the reverted block have been deleted and prior consumed cells resurrected!
pub async fn revert_tokens(
    db_tx: &mut Transaction<'_, Postgres>,
    tip_tx_ids: &[i64],
) -> Result<()> {
    if tip_tx_ids.is_empty() {
        return Ok(());
    }
    let tx_ids_i32: Vec<i32> = tip_tx_ids
        .iter()
        .map(|&id| checked_i32(id, "token_transfers.transaction_id"))
        .collect::<Result<_>>()?;

    let rows = sqlx::query(
        "SELECT tt.item_id, ti.collection_id, ti.type_script_id \
         FROM token_transfers tt \
         JOIN token_items ti ON ti.id = tt.item_id \
         WHERE tt.transaction_id = ANY($1)",
    )
    .bind(&tx_ids_i32)
    .fetch_all(&mut **db_tx)
    .await
    .context("failed to load token_transfers for revert")?;

    if rows.is_empty() {
        return Ok(());
    }

    let mut affected_items: HashMap<i64, (i64, Option<i32>)> = HashMap::new();
    let mut touched_collections: HashSet<i64> = HashSet::new();

    for r in rows {
        let item_id: i32 = r.try_get("item_id")?;
        let collection_id: i32 = r.try_get("collection_id")?;
        let type_script_id: Option<i32> = r.try_get("type_script_id")?;
        affected_items.insert(item_id as i64, (collection_id as i64, type_script_id));
        touched_collections.insert(collection_id as i64);
    }

    // 1. Delete all token_transfers created by this block's transactions.
    sqlx::query("DELETE FROM token_transfers WHERE transaction_id = ANY($1)")
        .bind(&tx_ids_i32)
        .execute(&mut **db_tx)
        .await
        .context("failed to delete reverted token_transfers")?;

    // 2. For each affected item: restore from resurrected live cell, or delete if it was minted in this block.
    let mut item_ids: Vec<i64> = affected_items.keys().copied().collect();
    item_ids.sort_unstable();

    for item_id in item_ids {
        let (_collection_id, type_script_id) = affected_items[&item_id];
        let resurrected = if let Some(ts_id) = type_script_id {
            sqlx::query(
                "SELECT id, address_id::bigint AS addr_id \
                 FROM cell_outputs \
                 WHERE status = $1 AND type_script_id = $2 \
                 ORDER BY block_timestamp DESC NULLS LAST, id DESC LIMIT 1",
            )
            .bind(CELL_STATUS_LIVE)
            .bind(ts_id as i64)
            .fetch_optional(&mut **db_tx)
            .await?
        } else {
            None
        };

        if let Some(live) = resurrected {
            let live_cell_id: i64 = live.try_get("id")?;
            let live_owner_id: i64 = live.try_get("addr_id")?;
            sqlx::query(
                "UPDATE token_items \
                 SET cell_id = $2, owner_id = $3, status = $4, updated_at = NOW() \
                 WHERE id = $1",
            )
            .bind(item_id)
            .bind(checked_i32(live_cell_id, "token_items.cell_id")?)
            .bind(checked_i32(live_owner_id, "token_items.owner_id")?)
            .bind(TOKEN_ITEM_NORMAL)
            .execute(&mut **db_tx)
            .await?;
        } else {
            // No live cell remains after revert => either item was first minted in this block (delete it),
            // or this block re-minted a previously burned item (restore status = burnt).
            let has_prior_transfers: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM token_transfers WHERE item_id = $1)",
            )
            .bind(checked_i32(item_id, "token_transfers.item_id")?)
            .fetch_one(&mut **db_tx)
            .await?;
            if !has_prior_transfers {
                sqlx::query("DELETE FROM token_items WHERE id = $1")
                    .bind(item_id)
                    .execute(&mut **db_tx)
                    .await?;
            } else if type_script_id.is_none() {
                // Off-chain / CoTA NFT (`type_script_id IS NULL`): restore owner & status from the
                // latest remaining `token_transfers` row rather than erroneously marking it burnt!
                let last_transfer = sqlx::query(
                    "SELECT to_id, action FROM token_transfers \
                     WHERE item_id = $1 \
                     ORDER BY id DESC LIMIT 1",
                )
                .bind(checked_i32(item_id, "token_transfers.item_id")?)
                .fetch_optional(&mut **db_tx)
                .await?;
                if let Some(lt) = last_transfer {
                    let prev_owner: Option<i32> = lt.try_get("to_id")?;
                    let prev_action: i32 = lt.try_get("action")?;
                    let restored_status = if prev_action == TOKEN_TRANSFER_DESTRUCTION {
                        TOKEN_ITEM_BURNT
                    } else {
                        TOKEN_ITEM_NORMAL
                    };
                    sqlx::query(
                        "UPDATE token_items \
                         SET owner_id = COALESCE($2, owner_id), status = $3, updated_at = NOW() \
                         WHERE id = $1",
                    )
                    .bind(item_id)
                    .bind(prev_owner)
                    .bind(restored_status)
                    .execute(&mut **db_tx)
                    .await?;
                }
            } else {
                // Reverted a re-mint of a previously burnt on-chain item: restore `status = burnt`
                // AND restore `cell_id`/`owner_id` from the latest remaining dead cell if present.
                let prior_dead = if let Some(ts_id) = type_script_id {
                    sqlx::query(
                        "SELECT id, address_id::bigint AS addr_id \
                         FROM cell_outputs \
                         WHERE status = 1 AND type_script_id = $1 \
                         ORDER BY block_timestamp DESC NULLS LAST, id DESC LIMIT 1",
                    )
                    .bind(ts_id as i64)
                    .fetch_optional(&mut **db_tx)
                    .await?
                } else {
                    None
                };
                if let Some(dead) = prior_dead {
                    let dead_cell_id: i64 = dead.try_get("id")?;
                    let dead_owner_id: i64 = dead.try_get("addr_id")?;
                    sqlx::query(
                        "UPDATE token_items \
                         SET cell_id = $2, owner_id = $3, status = $4, updated_at = NOW() \
                         WHERE id = $1",
                    )
                    .bind(item_id)
                    .bind(checked_i32(dead_cell_id, "token_items.cell_id")?)
                    .bind(checked_i32(dead_owner_id, "token_items.owner_id")?)
                    .bind(TOKEN_ITEM_BURNT)
                    .execute(&mut **db_tx)
                    .await?;
                } else {
                    sqlx::query(
                        "UPDATE token_items SET status = $2, updated_at = NOW() WHERE id = $1",
                    )
                    .bind(item_id)
                    .bind(TOKEN_ITEM_BURNT)
                    .execute(&mut **db_tx)
                    .await?;
                }
            }
        }
    }

    refresh_token_collection_counts(db_tx, &touched_collections).await?;

    // Delete any touched collection that now has 0 items and no remaining committed backing cell.
    let mut coll_ids: Vec<i64> = touched_collections.into_iter().collect();
    coll_ids.sort_unstable();
    for cid in coll_ids {
        sqlx::query(
            "DELETE FROM token_collections tc \
             WHERE tc.id = $1 \
               AND COALESCE(tc.items_count, 0) = 0 \
               AND NOT EXISTS (SELECT 1 FROM token_items ti WHERE ti.collection_id = tc.id) \
               AND (tc.cell_id IS NULL OR NOT EXISTS ( \
                   SELECT 1 FROM cell_outputs co WHERE co.id = tc.cell_id AND co.status IN (0, 1) \
               ))",
        )
        .bind(cid)
        .execute(&mut **db_tx)
        .await?;
    }
    Ok(())
}

async fn insert_token_transfer_if_absent(
    db_tx: &mut Transaction<'_, Postgres>,
    item_id: i32,
    tx_id: i32,
    action: i32,
    from_id: Option<i32>,
    to_id: Option<i32>,
) -> Result<()> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM token_transfers WHERE item_id = $1 AND transaction_id = $2)",
    )
    .bind(item_id)
    .bind(tx_id)
    .fetch_one(&mut **db_tx)
    .await?;
    if !exists {
        sqlx::query(
            "INSERT INTO token_transfers (item_id, from_id, to_id, transaction_id, action, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, NOW(), NOW())",
        )
        .bind(item_id)
        .bind(from_id)
        .bind(to_id)
        .bind(tx_id)
        .bind(action)
        .execute(&mut **db_tx)
        .await
        .context("failed to insert token_transfer")?;
    }
    Ok(())
}

async fn refresh_token_collection_counts(
    db_tx: &mut Transaction<'_, Postgres>,
    collections: &HashSet<i64>,
) -> Result<()> {
    let mut ids: Vec<i64> = collections.iter().copied().collect();
    ids.sort_unstable();
    for cid in ids {
        sqlx::query(
            "UPDATE token_collections SET \
                items_count = (SELECT COUNT(*)::integer FROM token_items WHERE collection_id = $1 AND status = $2), \
                holders_count = (SELECT COUNT(DISTINCT owner_id)::integer FROM token_items WHERE collection_id = $1 AND status = $2), \
                updated_at = NOW() \
             WHERE id = $1",
        )
        .bind(cid)
        .bind(TOKEN_ITEM_NORMAL)
        .execute(&mut **db_tx)
        .await
        .context("failed to refresh token_collections counts")?;
    }
    Ok(())
}

async fn find_or_create_token_item(
    db_tx: &mut Transaction<'_, Postgres>,
    cfg: &Config,
    cell: &CreatedCellInfo,
    type_script_id: i64,
) -> Result<Option<(i64, i64)>> {
    let Some(ts) = &cell.type_script else {
        return Ok(None);
    };

    let (collection_id, token_id_bd) = match cell.cell_type {
        CellType::MNftToken => {
            if ts.args_hex.len() < 58 {
                return Ok(None);
            }
            let Some(cid) = find_or_create_mnft_collection(db_tx, cfg, &ts.args_hex[..50]).await?
            else {
                return Ok(None);
            };
            let Some(tid) = hex_to_bigdecimal(&ts.args_hex[50..]) else {
                return Ok(None);
            };
            (cid, tid)
        }
        CellType::Nrc721Token => {
            let Some(nrc) = parse_nrc_721_args(&ts.args_hex) else {
                return Ok(None);
            };
            let Some(cid) = find_or_create_nrc721_collection(db_tx, cfg, &nrc).await? else {
                return Ok(None);
            };
            let Some(tid) = hex_to_bigdecimal(&nrc.token_id_hex) else {
                return Ok(None);
            };
            (cid, tid)
        }
        CellType::SporeCell | CellType::DidCell => {
            let Some(cid) = find_or_create_spore_collection(db_tx, cfg, cell).await? else {
                return Ok(None);
            };
            let Some(tid) = hex_to_bigdecimal(&ts.args_hex) else {
                return Ok(None);
            };
            (cid, tid)
        }
        _ => return Ok(None),
    };

    let item_id: i64 = sqlx::query_scalar(
        "INSERT INTO token_items \
            (collection_id, token_id, owner_id, cell_id, type_script_id, status, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, $6, NOW(), NOW()) \
         ON CONFLICT (collection_id, token_id) DO UPDATE SET \
            owner_id = EXCLUDED.owner_id, \
            cell_id = EXCLUDED.cell_id, \
            type_script_id = EXCLUDED.type_script_id, \
            status = $6, \
            updated_at = NOW() \
         RETURNING id",
    )
    .bind(checked_i32(collection_id, "token_items.collection_id")?)
    .bind(&token_id_bd)
    .bind(checked_i32(cell.address_id, "token_items.owner_id")?)
    .bind(checked_i32(cell.id, "token_items.cell_id")?)
    .bind(checked_i32(type_script_id, "token_items.type_script_id")?)
    .bind(TOKEN_ITEM_NORMAL)
    .fetch_one(&mut **db_tx)
    .await
    .context("failed to upsert token_item")?;

    Ok(Some((item_id, collection_id)))
}

async fn find_or_create_mnft_collection(
    db_tx: &mut Transaction<'_, Postgres>,
    cfg: &Config,
    class_args_hex: &str,
) -> Result<Option<i64>> {
    let ts_id_and_hash = upsert_type_script_by_parts(
        db_tx,
        &cfg.token_class_script_code_hash,
        "type",
        Some(class_args_hex),
    )
    .await?;
    let Some((class_ts_id, class_script_hash)) = ts_id_and_hash else {
        return Ok(None);
    };

    // Look up latest live/dead class cell for metadata
    let class_cell = sqlx::query(
        "SELECT co.id, co.address_id::bigint AS addr_id, co.block_timestamp::bigint AS block_timestamp, cd.data \
         FROM cell_outputs co \
         LEFT JOIN cell_data cd ON cd.cell_output_id = co.id \
         WHERE co.type_script_id = $1 AND co.status IN (0, 1) \
         ORDER BY co.status ASC, co.id DESC LIMIT 1",
    )
    .bind(class_ts_id)
    .fetch_optional(&mut **db_tx)
    .await?;

    let (cell_id, creator_id, block_ts, name, desc, icon_url) = if let Some(row) = class_cell {
        let cid: i64 = row.try_get("id")?;
        let aid: i64 = row.try_get("addr_id")?;
        let bts: Option<i64> = row.try_get("block_timestamp")?;
        let data: Option<Vec<u8>> = row.try_get("data")?;
        let cid_i32 = checked_i32(cid, "token_collections.cell_id")?;
        let aid_i32 = checked_i32(aid, "token_collections.creator_id")?;
        if let Some(parsed) = data.as_deref().and_then(parse_token_class_data) {
            (
                Some(cid_i32),
                Some(aid_i32),
                bts,
                Some(parsed.name),
                Some(parsed.description),
                Some(parsed.renderer),
            )
        } else {
            (Some(cid_i32), Some(aid_i32), bts, None, None, None)
        }
    } else {
        (None, None, None, None, None, None)
    };

    let coll_id = upsert_token_collection(
        db_tx,
        cfg,
        "m_nft",
        &class_script_hash,
        Some(checked_i32(class_ts_id, "token_collections.type_script_id")?),
        cell_id,
        creator_id,
        block_ts,
        name.as_deref(),
        None,
        desc.as_deref(),
        icon_url.as_deref(),
    )
    .await?;
    Ok(Some(coll_id))
}

async fn find_or_create_nrc721_collection(
    db_tx: &mut Transaction<'_, Postgres>,
    cfg: &Config,
    nrc: &crate::codecs::Nrc721ArgsData,
) -> Result<Option<i64>> {
    let ts_id_and_hash =
        upsert_type_script_by_parts(db_tx, &nrc.code_hash, &nrc.hash_type, Some(&nrc.args))
            .await?;
    let Some((factory_ts_id, factory_script_hash)) = ts_id_and_hash else {
        return Ok(None);
    };

    let factory_row = sqlx::query(
        "SELECT id, name, symbol, base_token_uri FROM nrc_factory_cells \
         WHERE code_hash = $1 AND hash_type = $2 AND args = $3 LIMIT 1",
    )
    .bind(nrc.code_hash.as_bytes())
    .bind(&nrc.hash_type)
    .bind(&nrc.args)
    .fetch_optional(&mut **db_tx)
    .await?;

    let (mut name, mut symbol, mut icon_url, factory_id_opt) = if let Some(r) = factory_row {
        let fid: i64 = r.try_get("id")?;
        let n: Option<String> = r.try_get("name")?;
        let s: Option<String> = r
            .try_get::<Option<String>, _>("symbol")?
            .map(|x| sanitize_string(&x).chars().take(16).collect());
        let u: Option<String> = r.try_get("base_token_uri")?;
        (n, s, u, Some(fid))
    } else {
        (None, None, None, None)
    };

    // Match Ruby NrcFactoryCell#last_cell (cell_id, creator_id, block_timestamp) + `#parse_data`
    // fallback when an unparsed stub `nrc_factory_cells` row has blank name/symbol.
    let factory_cell = sqlx::query(
        "SELECT co.id AS cell_output_id, co.address_id::bigint AS addr_id, \
                co.block_timestamp::bigint AS block_timestamp, cd.data AS cell_data \
         FROM cell_outputs co \
         LEFT JOIN cell_data cd ON cd.cell_output_id = co.id \
         WHERE co.type_script_id = $1 AND co.status IN (0, 1) \
         ORDER BY co.status ASC, co.id DESC LIMIT 1",
    )
    .bind(factory_ts_id)
    .fetch_optional(&mut **db_tx)
    .await?;

    let (cell_id, creator_id, block_ts) = if let Some(fc) = factory_cell {
        let co_id: i64 = fc.try_get("cell_output_id")?;
        let aid: i64 = fc.try_get("addr_id")?;
        let bts: Option<i64> = fc.try_get("block_timestamp")?;
        let needs_parse = name.as_deref().unwrap_or("").is_empty()
            || symbol.as_deref().unwrap_or("").is_empty();
        if needs_parse {
            if let Some(raw_data) = fc.try_get::<Option<Vec<u8>>, _>("cell_data")? {
                if let Some(parsed) = parse_nrc_721_factory_data(
                    &raw_data,
                    &cfg.nrc_721_factory_output_data_header,
                ) {
                    let fid = if let Some(existing_fid) = factory_id_opt {
                        sqlx::query(
                            "UPDATE nrc_factory_cells \
                             SET name = $2, symbol = $3, base_token_uri = $4, extra_data = $5, updated_at = NOW() \
                             WHERE id = $1",
                        )
                        .bind(existing_fid)
                        .bind(&parsed.name)
                        .bind(&parsed.symbol)
                        .bind(&parsed.base_token_uri)
                        .bind(&parsed.extra_data)
                        .execute(&mut **db_tx)
                        .await?;
                        existing_fid
                    } else {
                        sqlx::query_scalar(
                            "INSERT INTO nrc_factory_cells \
                                (code_hash, hash_type, args, name, symbol, base_token_uri, extra_data, created_at, updated_at) \
                             VALUES ($1, $2, $3, $4, $5, $6, $7, NOW(), NOW()) \
                             ON CONFLICT (code_hash, hash_type, args) DO UPDATE SET \
                                name = EXCLUDED.name, symbol = EXCLUDED.symbol, \
                                base_token_uri = EXCLUDED.base_token_uri, extra_data = EXCLUDED.extra_data, \
                                updated_at = NOW() \
                             RETURNING id",
                        )
                        .bind(nrc.code_hash.as_bytes())
                        .bind(&nrc.hash_type)
                        .bind(&nrc.args)
                        .bind(&parsed.name)
                        .bind(&parsed.symbol)
                        .bind(&parsed.base_token_uri)
                        .bind(&parsed.extra_data)
                        .fetch_one(&mut **db_tx)
                        .await?
                    };
                    // Backfill existing udts & udt_accounts linked to this factory (matching NrcFactoryCell#parse_data).
                    sqlx::query(
                        "UPDATE udt_accounts ua SET full_name = $2, symbol = $3, updated_at = NOW() \
                         FROM udts u \
                         WHERE ua.udt_id = u.id AND u.nrc_factory_cell_id = $1 AND ua.udt_type = 2",
                    )
                    .bind(fid)
                    .bind(&parsed.name)
                    .bind(&parsed.symbol)
                    .execute(&mut **db_tx)
                    .await?;
                    sqlx::query(
                        "UPDATE udts u SET \
                            full_name = $2, \
                            symbol = $3, \
                            icon_file = COALESCE( \
                                (SELECT $4 || '/' || ua.nft_token_id FROM udt_accounts ua \
                                 WHERE ua.udt_id = u.id AND ua.udt_type = 2 AND ua.nft_token_id IS NOT NULL LIMIT 1), \
                                u.icon_file \
                            ), \
                            updated_at = NOW() \
                         WHERE u.nrc_factory_cell_id = $1",
                    )
                    .bind(fid)
                    .bind(&parsed.name)
                    .bind(&parsed.symbol)
                    .bind(&parsed.base_token_uri)
                    .execute(&mut **db_tx)
                    .await?;

                    name = Some(parsed.name);
                    symbol = Some(parsed.symbol.chars().take(16).collect());
                    icon_url = Some(parsed.base_token_uri);
                }
            }
        }
        (
            Some(checked_i32(co_id, "token_collections.cell_id")?),
            Some(checked_i32(aid, "token_collections.creator_id")?),
            bts,
        )
    } else {
        (None, None, None)
    };

    let coll_id = upsert_token_collection(
        db_tx,
        cfg,
        "nrc721",
        &factory_script_hash,
        Some(checked_i32(factory_ts_id, "token_collections.type_script_id")?),
        cell_id,
        creator_id,
        block_ts,
        name.as_deref(),
        symbol.as_deref(),
        None,
        icon_url.as_deref(),
    )
    .await?;
    Ok(Some(coll_id))
}

async fn find_or_create_spore_collection(
    db_tx: &mut Transaction<'_, Postgres>,
    cfg: &Config,
    cell: &CreatedCellInfo,
) -> Result<Option<i64>> {
    let cluster_id = cell
        .data_bytes
        .as_deref()
        .and_then(parse_spore_cell_data)
        .and_then(|s| s.cluster_id);

    if let Some(cid_hex) = cluster_id {
        let cluster_codes: Vec<Vec<u8>> = cfg
            .spore_cluster_code_hashes
            .iter()
            .filter_map(|h| hex::decode(h.trim_start_matches("0x")).ok())
            .collect();
        let cluster_row = sqlx::query(
            "SELECT co.id, co.type_script_id, co.type_hash, co.address_id::bigint AS addr_id, \
                    co.block_timestamp::bigint AS block_timestamp, cd.data \
             FROM type_scripts ts \
             JOIN cell_outputs co ON co.type_script_id = ts.id \
             LEFT JOIN cell_data cd ON cd.cell_output_id = co.id \
             WHERE ts.code_hash = ANY($1) AND ts.hash_type = 'data1' \
               AND ts.args = $2 AND co.status IN (0, 1) \
             ORDER BY co.status ASC, co.id DESC LIMIT 1",
        )
        .bind(&cluster_codes)
        .bind(&cid_hex)
        .fetch_optional(&mut **db_tx)
        .await?;

        if let Some(row) = cluster_row {
            let co_id: i64 = row.try_get("id")?;
            let co_ts_id: Option<i64> = row.try_get("type_script_id")?;
            let sn: String = row.try_get("type_hash")?;
            let creator_id: i64 = row.try_get("addr_id")?;
            let block_ts: Option<i64> = row.try_get("block_timestamp")?;
            let data: Option<Vec<u8>> = row.try_get("data")?;
            let (name, desc) = data
                .as_deref()
                .and_then(parse_spore_cluster_data)
                .map(|p| (p.name, p.description))
                .unwrap_or((None, None));
            let coll_id = upsert_token_collection(
                db_tx,
                cfg,
                "spore",
                &sn,
                co_ts_id
                    .map(|v| checked_i32(v, "token_collections.type_script_id"))
                    .transpose()?,
                Some(checked_i32(co_id, "token_collections.cell_id")?),
                Some(checked_i32(creator_id, "token_collections.creator_id")?),
                block_ts,
                name.as_deref(),
                None,
                desc.as_deref(),
                None,
            )
            .await?;
            return Ok(Some(coll_id));
        }
    }

    // No cluster or cluster not found on-chain: fallback to the default "no-cluster" spore collection
    // with `type_scripts.args = NULL` (matching Ruby `TokenTransferDetectWorker#find_or_create_spore_collection`).
    let Some(first_cluster_code) = cfg.spore_cluster_code_hashes.first() else {
        return Ok(None);
    };
    let Some((ts_id, sn)) =
        upsert_type_script_by_parts(db_tx, first_cluster_code, "data1", None).await?
    else {
        return Ok(None);
    };
    let coll_id = upsert_token_collection(
        db_tx,
        cfg,
        "spore",
        &sn,
        Some(checked_i32(ts_id, "token_collections.type_script_id")?),
        None,
        None,
        None,
        None,
        None,
        Some("Only for no cluster spore cell"),
        None,
    )
    .await?;
    Ok(Some(coll_id))
}

#[allow(clippy::too_many_arguments)]
pub async fn upsert_token_collection(
    db_tx: &mut Transaction<'_, Postgres>,
    cfg: &Config,
    standard: &str,
    sn: &str,
    type_script_id: Option<i32>,
    cell_id: Option<i32>,
    creator_id: Option<i32>,
    block_timestamp: Option<i64>,
    name: Option<&str>,
    symbol: Option<&str>,
    description: Option<&str>,
    icon_url: Option<&str>,
) -> Result<i64> {
    let tags: Vec<String> = if let Some(n) = name.filter(|s| !s.is_empty()) {
        let creator_addr: Option<String> = if let Some(cid) = creator_id {
            sqlx::query_scalar::<_, Vec<u8>>(
                "SELECT address_hash FROM addresses WHERE id = $1 LIMIT 1",
            )
            .bind(cid as i64)
            .fetch_optional(&mut **db_tx)
            .await?
            .and_then(|b| String::from_utf8(b).ok())
        } else {
            None
        };
        compute_token_collection_tags(n, creator_addr.as_deref(), cfg)
    } else {
        Vec::new()
    };

    let coll_id: i64 = sqlx::query_scalar(
        "INSERT INTO token_collections \
            (standard, sn, type_script_id, cell_id, creator_id, block_timestamp, \
             name, symbol, description, icon_url, items_count, holders_count, tags, \
             created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 0, 0, $11, NOW(), NOW()) \
         ON CONFLICT (sn) DO UPDATE SET \
            type_script_id = COALESCE(EXCLUDED.type_script_id, token_collections.type_script_id), \
            cell_id = COALESCE(EXCLUDED.cell_id, token_collections.cell_id), \
            creator_id = COALESCE(EXCLUDED.creator_id, token_collections.creator_id), \
            block_timestamp = COALESCE(EXCLUDED.block_timestamp, token_collections.block_timestamp), \
            name = COALESCE(NULLIF(EXCLUDED.name, ''), token_collections.name), \
            symbol = COALESCE(NULLIF(EXCLUDED.symbol, ''), token_collections.symbol), \
            description = COALESCE(NULLIF(EXCLUDED.description, ''), token_collections.description), \
            icon_url = COALESCE(NULLIF(EXCLUDED.icon_url, ''), token_collections.icon_url), \
            tags = CASE WHEN COALESCE(cardinality(token_collections.tags), 0) = 0 AND cardinality(EXCLUDED.tags) > 0 \
                        THEN EXCLUDED.tags ELSE token_collections.tags END, \
            updated_at = NOW() \
         RETURNING id",
    )
    .bind(standard)
    .bind(sn)
    .bind(type_script_id)
    .bind(cell_id)
    .bind(creator_id)
    .bind(block_timestamp)
    .bind(name)
    .bind(symbol)
    .bind(description)
    .bind(icon_url)
    .bind(&tags)
    .fetch_one(&mut **db_tx)
    .await
    .context("failed to upsert token_collection")?;

    Ok(coll_id)
}

async fn upsert_type_script_by_parts(
    db_tx: &mut Transaction<'_, Postgres>,
    code_hash_hex: &str,
    hash_type: &str,
    args_hex: Option<&str>,
) -> Result<Option<(i64, String)>> {
    let Ok(code_bytes) = hex::decode(code_hash_hex.trim_start_matches("0x")) else {
        return Ok(None);
    };
    if code_bytes.len() != 32 {
        return Ok(None);
    }
    let args_bytes = match args_hex {
        Some(a) => {
            let Ok(b) = hex::decode(a.trim_start_matches("0x")) else {
                return Ok(None);
            };
            b
        }
        None => Vec::new(),
    };
    let h256 = H256::from_slice(&code_bytes).ok();
    let Some(h256) = h256 else {
        return Ok(None);
    };
    let script = Script {
        code_hash: h256,
        hash_type: script_hash_type_from_str(hash_type),
        args: JsonBytes::from_vec(args_bytes),
    };
    let parsed = parse_script(&script);
    let stored_args: Option<&str> = args_hex.map(|_| parsed.args_hex.as_str());
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO type_scripts (args, code_hash, hash_type, script_hash, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, NOW(), NOW()) \
         ON CONFLICT (script_hash) DO UPDATE SET updated_at = NOW() \
         RETURNING id",
    )
    .bind(stored_args)
    .bind(&parsed.code_hash_bytes)
    .bind(&parsed.hash_type)
    .bind(&parsed.script_hash_hex)
    .fetch_one(&mut **db_tx)
    .await
    .context("failed to upsert synthetic type_script")?;

    Ok(Some((id, parsed.script_hash_hex)))
}

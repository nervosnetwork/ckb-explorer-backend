use crate::block_syncer::delta::{
    collect_affected_udt_keys, ConsumedCellInfo, CreatedCellInfo, Direction, CELL_STATUS_LIVE,
};
use crate::block_syncer::tokens::upsert_token_collection;
use crate::cell_classifier::CellType;
use crate::codecs::{
    compute_xudt_tags, hex_to_bigdecimal, parse_nrc_721_args, parse_nrc_721_factory_data,
    parse_omiga_inscription_info, parse_spore_cell_data, parse_spore_cluster_data,
    parse_token_class_data, parse_unique_cell, sanitize_string,
};
use anyhow::{Context, Result};
use bigdecimal::BigDecimal;
use ckb_explorer_core::Config;
use sqlx::{Postgres, Row, Transaction};
use std::collections::{HashMap, HashSet};

/// Upsert `omiga_inscription_infos` for any `omiga_inscription_info` outputs in the block
/// BEFORE cell classification runs, returning the set of newly created/known `udt_hash`es.
pub async fn preprocess_omiga_infos(
    db_tx: &mut Transaction<'_, Postgres>,
    cfg: &Config,
    block_outputs: &[(Option<&crate::tx_parser::ParsedScript>, &[u8])],
) -> Result<HashSet<String>> {
    let mut omiga_hashes = HashSet::new();
    for (type_script, data_bytes) in block_outputs {
        let Some(ts) = type_script else {
            continue;
        };
        if ts.hash_type != "type" || ts.code_hash_hex != cfg.omiga_inscription_info_code_hash {
            continue;
        }
        let Some(info) = parse_omiga_inscription_info(data_bytes) else {
            continue;
        };
        let info_type_hash_bytes = ts.script_hash_hex.as_bytes();
        let pre_closed: Option<(String, bool)> = sqlx::query(
            "SELECT udt_hash, COALESCE(is_repeated_symbol, false) AS is_rep \
             FROM omiga_inscription_infos \
             WHERE type_hash = $1 AND mint_status = 1 \
             LIMIT 1",
        )
        .bind(info_type_hash_bytes)
        .fetch_optional(&mut **db_tx)
        .await?
        .and_then(|r| Some((r.try_get("udt_hash").ok()?, r.try_get("is_rep").ok()?)));

        let (pre_udt_hash_opt, is_repeated_symbol) = if let Some((pre_hash, is_rep)) = pre_closed {
            (Some(pre_hash), is_rep)
        } else if let Some(sym) = info.symbol.as_deref() {
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM omiga_inscription_infos WHERE symbol = $1)",
            )
            .bind(sym)
            .fetch_one(&mut **db_tx)
            .await
            .unwrap_or(false);
            (None, exists)
        } else {
            (None, false)
        };

        let decimal_bd = BigDecimal::from(info.decimal);
        let expected_bd = BigDecimal::from(info.expected_supply);
        let limit_bd = BigDecimal::from(info.mint_limit);

        // Rails OmigaInscriptionInfo has NO `:ckb_hash`, so code_hash/type_hash/pre_udt_hash are ASCII "0x..." bytes.
        sqlx::query(
            "INSERT INTO omiga_inscription_infos \
                (code_hash, hash_type, args, decimal, name, symbol, udt_hash, expected_supply, \
                 mint_limit, mint_status, type_hash, pre_udt_hash, is_repeated_symbol, \
                 created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, NOW(), NOW()) \
             ON CONFLICT (udt_hash) DO UPDATE SET \
                mint_status = EXCLUDED.mint_status, \
                expected_supply = EXCLUDED.expected_supply, \
                mint_limit = EXCLUDED.mint_limit, \
                updated_at = NOW()",
        )
        .bind(ts.code_hash_hex.as_bytes())
        .bind(&ts.hash_type)
        .bind(&ts.args_hex)
        .bind(&decimal_bd)
        .bind(info.name.as_deref())
        .bind(info.symbol.as_deref())
        .bind(&info.udt_hash)
        .bind(&expected_bd)
        .bind(&limit_bd)
        .bind(info.mint_status)
        .bind(info_type_hash_bytes)
        .bind(pre_udt_hash_opt.as_deref().map(|s| s.as_bytes()))
        .bind(is_repeated_symbol)
        .execute(&mut **db_tx)
        .await
        .context("failed to upsert omiga_inscription_infos")?;

        omiga_hashes.insert(info.udt_hash);
    }
    Ok(omiga_hashes)
}

/// Upsert `nrc_factory_cells` AND immediately upsert the corresponding `token_collections` row
/// (with `creator_id = cell.address_id`), matching Ruby `NrcFactoryCell` `after_create`/`after_update`.
pub async fn process_nrc_factory_outputs(
    db_tx: &mut Transaction<'_, Postgres>,
    cfg: &Config,
    created_cells: &[CreatedCellInfo],
) -> Result<()> {
    for cell in created_cells
        .iter()
        .filter(|c| c.cell_type == CellType::Nrc721Factory)
    {
        let (Some(ts), Some(data)) = (&cell.type_script, cell.data_bytes.as_deref()) else {
            continue;
        };
        let Some(parsed) =
            parse_nrc_721_factory_data(data, &cfg.nrc_721_factory_output_data_header)
        else {
            continue;
        };
        // Rails NrcFactoryCell stores code_hash as ASCII "0x..." bytes in bytea.
        let factory_id: i64 = sqlx::query_scalar(
            "INSERT INTO nrc_factory_cells \
                (code_hash, hash_type, args, name, symbol, base_token_uri, extra_data, created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, NOW(), NOW()) \
             ON CONFLICT (code_hash, hash_type, args) DO UPDATE SET \
                name = EXCLUDED.name, \
                symbol = EXCLUDED.symbol, \
                base_token_uri = EXCLUDED.base_token_uri, \
                extra_data = EXCLUDED.extra_data, \
                updated_at = NOW() \
             RETURNING id",
        )
        .bind(ts.code_hash_hex.as_bytes())
        .bind(&ts.hash_type)
        .bind(&ts.args_hex)
        .bind(&parsed.name)
        .bind(&parsed.symbol)
        .bind(&parsed.base_token_uri)
        .bind(&parsed.extra_data)
        .fetch_one(&mut **db_tx)
        .await
        .context("failed to upsert nrc_factory_cells")?;

        let cell_id_i32 = i32::try_from(cell.id).context("cell_outputs.id overflows i32")?;
        let creator_id_i32 = i32::try_from(cell.address_id).context("addresses.id overflows i32")?;
        let ts_id_i32 = cell
            .type_script_id
            .map(|id| i32::try_from(id).context("type_scripts.id overflows i32"))
            .transpose()?;
        let sym_trunc: String = parsed.symbol.chars().take(16).collect();
        let _ = factory_id;

        let _ = upsert_token_collection(
            db_tx,
            cfg,
            "nrc721",
            &ts.script_hash_hex,
            ts_id_i32,
            Some(cell_id_i32),
            Some(creator_id_i32),
            Some(cell.block_timestamp),
            Some(&parsed.name),
            Some(&sym_trunc),
            None,
            Some(&parsed.base_token_uri),
        )
        .await?;
    }
    Ok(())
}

/// Create missing `udts` rows (plus inline `xudt_tags`) for all newly created cells in the block.
/// Returns a map `type_hash -> udt_id` for all UDTs touched in `created_cells` & `consumed_cells`.
pub async fn ensure_udts_for_block(
    db_tx: &mut Transaction<'_, Postgres>,
    cfg: &Config,
    block_timestamp: i64,
    created_cells: &[CreatedCellInfo],
    consumed_cells: &[ConsumedCellInfo],
) -> Result<HashMap<String, i64>> {
    // Index unique_cell outputs by ckb_transaction_id so xudt/xudt_compatible can extract metadata.
    let mut unique_cells_by_tx: HashMap<i64, Vec<&[u8]>> = HashMap::new();
    for cell in created_cells {
        if let Some(ts) = &cell.type_script {
            if ts.code_hash_hex == cfg.unique_cell_code_hash {
                if let Some(d) = cell.data_bytes.as_deref() {
                    unique_cells_by_tx
                        .entry(cell.ckb_transaction_id)
                        .or_default()
                        .push(d);
                }
            }
        }
    }

    // Process `OmigaInscriptionInfo` cells BEFORE `OmigaInscription` cells so that same-block
    // inscription mints always inherit metadata/udt_id from the info cell first.
    let ordered_cells: Vec<&CreatedCellInfo> = created_cells
        .iter()
        .filter(|c| c.cell_type == CellType::OmigaInscriptionInfo)
        .chain(
            created_cells
                .iter()
                .filter(|c| c.cell_type != CellType::OmigaInscriptionInfo),
        )
        .collect();

    let mut seen_type_hashes: HashSet<String> = HashSet::new();
    for cell in ordered_cells {
        if !cell.cell_type.creates_udt_row() {
            continue;
        }
        let Some(ts) = &cell.type_script else {
            continue;
        };

        // Determine target UDT type_hash & udt_type
        let (target_type_hash, udt_type, omiga_parsed) =
            if cell.cell_type == CellType::OmigaInscriptionInfo {
                let Some(d) = cell.data_bytes.as_deref() else {
                    continue;
                };
                let Some(info) = parse_omiga_inscription_info(d) else {
                    continue;
                };
                (info.udt_hash.clone(), 4i32, Some(info))
            } else {
                let Some(ut) = cell.cell_type.udt_type_i32() else {
                    continue;
                };
                (ts.script_hash_hex.clone(), ut, None)
            };

        // If this is an actual `omiga_inscription` cell, ensure the `udts` row has its real script fields.
        if cell.cell_type == CellType::OmigaInscription {
            sqlx::query(
                "UPDATE udts SET code_hash = $2, hash_type = $3, args = $4, updated_at = NOW() \
                 WHERE type_hash = $1",
            )
            .bind(&target_type_hash)
            .bind(&ts.code_hash_bytes)
            .bind(&ts.hash_type)
            .bind(&ts.args_hex)
            .execute(&mut **db_tx)
            .await?;
        }

        let has_unique_for_xudt = matches!(cell.cell_type, CellType::Xudt | CellType::XudtCompatible)
            && unique_cells_by_tx.contains_key(&cell.ckb_transaction_id);
        if !seen_type_hashes.insert(target_type_hash.clone()) && !has_unique_for_xudt {
            continue;
        }

        let existing_row: Option<(i64, bool, Option<Vec<u8>>)> = sqlx::query_as(
            "SELECT id, COALESCE(published, false), issuer_address FROM udts WHERE type_hash = $1 LIMIT 1",
        )
        .bind(&target_type_hash)
        .fetch_optional(&mut **db_tx)
        .await?;
        if let Some((uid, is_published, existing_issuer)) = existing_row {
            // If an unpublished xUDT (from an earlier tx in the same block or an orphaned block) now
            // sees a `unique_cell`, upgrade `udts`, existing `udt_accounts`, and `xudt_tags`.
            if !is_published && has_unique_for_xudt {
                if let Some(unique_datas) = unique_cells_by_tx.get(&cell.ckb_transaction_id) {
                    if let Some(u) = unique_datas.iter().find_map(|d| parse_unique_cell(d)) {
                        sqlx::query(
                            "UPDATE udts SET full_name = $2, symbol = $3, decimal = $4, \
                                published = true, updated_at = NOW() \
                             WHERE id = $1",
                        )
                        .bind(uid)
                        .bind(&u.name)
                        .bind(&u.symbol)
                        .bind(u.decimal)
                        .execute(&mut **db_tx)
                        .await?;
                        sqlx::query(
                            "UPDATE udt_accounts SET full_name = $2, symbol = $3, decimal = $4, \
                                published = true, updated_at = NOW() \
                             WHERE udt_id = $1",
                        )
                        .bind(uid)
                        .bind(&u.name)
                        .bind(&u.symbol)
                        .bind(u.decimal)
                        .execute(&mut **db_tx)
                        .await?;
                        let issuer_str = existing_issuer.and_then(|b| String::from_utf8(b).ok());
                        if issuer_str.is_some() {
                            let tags = compute_xudt_tags(
                                Some(&u.symbol),
                                &ts.args_hex,
                                issuer_str.as_deref(),
                                cell.cell_type == CellType::Xudt,
                                cfg,
                            );
                            let udt_id_i32 = i32::try_from(uid).context("udts.id overflows i32")?;
                            sqlx::query(
                                "INSERT INTO xudt_tags (udt_id, udt_type_hash, tags, created_at, updated_at) \
                                 VALUES ($1, $2, $3, NOW(), NOW()) \
                                 ON CONFLICT (udt_id) DO UPDATE SET tags = EXCLUDED.tags, updated_at = NOW()",
                            )
                            .bind(udt_id_i32)
                            .bind(&target_type_hash)
                            .bind(&tags)
                            .execute(&mut **db_tx)
                            .await?;
                        }
                    }
                }
            }
            continue;
        }

        let mut full_name = String::new();
        let mut symbol = String::new();
        let mut decimal: Option<i32> = None;
        let mut icon_file = String::new();
        let mut published = false;
        let mut nrc_factory_cell_id: Option<i64> = None;
        let mut issuer_address: Option<String> = Some(cell.address_hash.clone());

        match cell.cell_type {
            CellType::OmigaInscriptionInfo => {
                if let Some(info) = &omiga_parsed {
                    full_name = info.name.clone().unwrap_or_default();
                    symbol = info.symbol.clone().unwrap_or_default();
                    decimal = Some(info.decimal as i32);
                    published = true;
                }
            }
            CellType::Xudt | CellType::XudtCompatible => {
                if ts.args_hex.len() == 66 {
                    let lock_hash_prefix = &ts.args_hex[..66];
                    let found_addr: Option<Vec<u8>> = sqlx::query_scalar(
                        "SELECT address_hash FROM addresses WHERE lock_hash = $1 LIMIT 1",
                    )
                    .bind(lock_hash_prefix.as_bytes())
                    .fetch_optional(&mut **db_tx)
                    .await?;
                    issuer_address =
                        found_addr.and_then(|b| String::from_utf8(b).ok());
                }
                if let Some(unique_datas) = unique_cells_by_tx.get(&cell.ckb_transaction_id) {
                    if let Some(u) = unique_datas.iter().find_map(|d| parse_unique_cell(d)) {
                        full_name = u.name;
                        symbol = u.symbol;
                        decimal = Some(u.decimal);
                        published = true;
                    }
                }
            }
            CellType::MNftToken => {
                if ts.args_hex.len() >= 50 {
                    let class_args = &ts.args_hex[..50];
                    let class_code_bytes = hex::decode(
                        cfg.token_class_script_code_hash
                            .trim_start_matches("0x"),
                    )
                    .unwrap_or_default();
                    let class_data: Option<Vec<u8>> = sqlx::query_scalar(
                        "SELECT cd.data FROM type_scripts ts \
                         JOIN cell_outputs co ON co.type_script_id = ts.id \
                         JOIN cell_data cd ON cd.cell_output_id = co.id \
                         WHERE ts.code_hash = $1 AND ts.args = $2 AND co.status IN (0, 1) \
                         ORDER BY co.status ASC, co.id DESC LIMIT 1",
                    )
                    .bind(&class_code_bytes)
                    .bind(class_args)
                    .fetch_optional(&mut **db_tx)
                    .await?;
                    if let Some(raw) = class_data {
                        if let Some(parsed) = parse_token_class_data(&raw) {
                            full_name = parsed.name;
                            icon_file = parsed.renderer;
                            published = true;
                        }
                    }
                }
            }
            CellType::SporeCell | CellType::DidCell => {
                published = true;
                if let Some(raw) = cell.data_bytes.as_deref() {
                    if let Some(sp) = parse_spore_cell_data(raw) {
                        if let Some(cid) = sp.cluster_id {
                            let cluster_codes: Vec<Vec<u8>> = cfg
                                .spore_cluster_code_hashes
                                .iter()
                                .filter_map(|h| hex::decode(h.trim_start_matches("0x")).ok())
                                .collect();
                            let cluster_data: Option<Vec<u8>> = sqlx::query_scalar(
                                "SELECT cd.data FROM type_scripts ts \
                                 JOIN cell_outputs co ON co.type_script_id = ts.id \
                                 JOIN cell_data cd ON cd.cell_output_id = co.id \
                                 WHERE ts.code_hash = ANY($1) AND ts.hash_type = 'data1' \
                                   AND ts.args = $2 AND co.status IN (0, 1) \
                                 ORDER BY co.status ASC, co.id DESC LIMIT 1",
                            )
                            .bind(&cluster_codes)
                            .bind(&cid)
                            .fetch_optional(&mut **db_tx)
                            .await?;
                            if let Some(cdata) = cluster_data {
                                if let Some(parsed) = parse_spore_cluster_data(&cdata) {
                                    full_name = parsed.name.unwrap_or_default();
                                }
                            }
                        }
                    }
                }
            }
            CellType::Nrc721Token => {
                if let Some(nrc) = parse_nrc_721_args(&ts.args_hex) {
                    let row = sqlx::query(
                        "INSERT INTO nrc_factory_cells (code_hash, hash_type, args, created_at, updated_at) \
                         VALUES ($1, $2, $3, NOW(), NOW()) \
                         ON CONFLICT (code_hash, hash_type, args) DO UPDATE SET updated_at = NOW() \
                         RETURNING id, name, symbol, base_token_uri",
                    )
                    .bind(nrc.code_hash.as_bytes())
                    .bind(&nrc.hash_type)
                    .bind(&nrc.args)
                    .fetch_one(&mut **db_tx)
                    .await?;
                    let fid: i64 = row.try_get("id")?;
                    let fname: String = row.try_get::<Option<String>, _>("name")?.unwrap_or_default();
                    let fsym: String = row.try_get::<Option<String>, _>("symbol")?.unwrap_or_default();
                    let furi: String = row.try_get::<Option<String>, _>("base_token_uri")?.unwrap_or_default();
                    full_name = sanitize_string(&fname);
                    symbol = sanitize_string(&fsym).chars().take(16).collect();
                    icon_file = format!("{furi}/{}", nrc.token_id_hex);
                    nrc_factory_cell_id = Some(fid);
                    published = true;
                }
            }
            _ => {}
        }

        let udt_id: i64 = sqlx::query_scalar(
            "INSERT INTO udts \
                (type_hash, udt_type, block_timestamp, args, code_hash, hash_type, \
                 issuer_address, full_name, symbol, decimal, icon_file, published, \
                 nrc_factory_cell_id, addresses_count, total_amount, ckb_transactions_count, \
                 created_at, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, 0, 0, 0, NOW(), NOW()) \
             ON CONFLICT (type_hash) DO UPDATE SET updated_at = NOW() \
             RETURNING id",
        )
        .bind(&target_type_hash)
        .bind(udt_type)
        .bind(block_timestamp)
        .bind(&ts.args_hex)
        .bind(&ts.code_hash_bytes)
        .bind(&ts.hash_type)
        .bind(issuer_address.as_deref().map(|s| s.as_bytes()))
        .bind(&full_name)
        .bind(&symbol)
        .bind(decimal)
        .bind(&icon_file)
        .bind(published)
        .bind(nrc_factory_cell_id)
        .fetch_one(&mut **db_tx)
        .await
        .context("failed to insert udt row")?;

        if udt_type == 4 {
            sqlx::query(
                "UPDATE omiga_inscription_infos SET udt_id = $1, updated_at = NOW() WHERE udt_hash = $2",
            )
            .bind(udt_id)
            .bind(&target_type_hash)
            .execute(&mut **db_tx)
            .await?;
        }

        // Inline XudtTagWorker: tag newly published xudt / xudt_compatible with issuer_address.
        if matches!(cell.cell_type, CellType::Xudt | CellType::XudtCompatible)
            && published
            && issuer_address.is_some()
        {
            let tags = compute_xudt_tags(
                Some(&symbol),
                &ts.args_hex,
                issuer_address.as_deref(),
                cell.cell_type == CellType::Xudt,
                cfg,
            );
            let udt_id_i32 = i32::try_from(udt_id).context("udts.id overflows i32")?;
            sqlx::query(
                "INSERT INTO xudt_tags (udt_id, udt_type_hash, tags, created_at, updated_at) \
                 VALUES ($1, $2, $3, NOW(), NOW()) \
                 ON CONFLICT (udt_id) DO UPDATE SET tags = EXCLUDED.tags, updated_at = NOW()",
            )
            .bind(udt_id_i32)
            .bind(&target_type_hash)
            .bind(&tags)
            .execute(&mut **db_tx)
            .await?;
        }
    }

    // Load all touched udt_ids by type_hash
    let mut all_hashes: Vec<String> = created_cells
        .iter()
        .filter_map(|c| c.type_hash.clone())
        .chain(consumed_cells.iter().filter_map(|c| c.type_hash.clone()))
        .collect();
    all_hashes.sort();
    all_hashes.dedup();

    let mut map = HashMap::new();
    if !all_hashes.is_empty() {
        let rows = sqlx::query("SELECT id, type_hash FROM udts WHERE type_hash = ANY($1)")
            .bind(&all_hashes)
            .fetch_all(&mut **db_tx)
            .await?;
        for r in rows {
            let id: i64 = r.try_get("id")?;
            let th: String = r.try_get("type_hash")?;
            map.insert(th, id);
        }
    }
    Ok(map)
}

/// Synchronize `udt_accounts` and `udts.{total_amount, addresses_count, ckb_transactions_count}`
/// for all UDT keys touched by a block. Works identically for both `Direction::Forward` (after Apply)
/// and `Direction::Backward` (after Revert cell resurrection/deletion)!
pub async fn sync_udt_accounts_and_totals(
    db_tx: &mut Transaction<'_, Postgres>,
    created_cells: &[CreatedCellInfo],
    consumed_cells: &[ConsumedCellInfo],
    direction: Direction,
) -> Result<()> {
    let affected_keys = collect_affected_udt_keys(created_cells, consumed_cells);
    if affected_keys.is_empty() {
        return Ok(());
    }

    let mut touched_type_hashes: HashSet<String> = HashSet::new();

    // Sort keys deterministically to avoid deadlocks and guarantee repeatable order.
    let mut sorted_keys: Vec<(i64, String, i32)> = affected_keys.into_iter().collect();
    sorted_keys.sort();

    for (address_id, type_hash, cell_type_i32) in sorted_keys {
        touched_type_hashes.insert(type_hash.clone());
        let cell_type = CellType::from_i32(cell_type_i32);

        // Query live cell count & sum(udt_amount) for this (address_id, type_hash, cell_type).
        let live_row = sqlx::query(
            "SELECT COUNT(*)::bigint AS cnt, COALESCE(SUM(udt_amount), 0)::numeric(40,0) AS total \
             FROM cell_outputs \
             WHERE status = $1 AND address_id = $2 AND type_hash = $3 AND cell_type = $4",
        )
        .bind(CELL_STATUS_LIVE)
        .bind(BigDecimal::from(address_id))
        .bind(&type_hash)
        .bind(cell_type_i32)
        .fetch_one(&mut **db_tx)
        .await?;

        let live_cnt: i64 = live_row.try_get("cnt")?;
        let live_amount: BigDecimal = if cell_type == CellType::Nrc721Token {
            BigDecimal::from(0u8)
        } else {
            live_row.try_get("total")?
        };

        if cell_type.is_nft_type() {
            if live_cnt == 0 {
                sqlx::query(
                    "DELETE FROM udt_accounts WHERE address_id = $1 AND type_hash = $2",
                )
                .bind(address_id)
                .bind(&type_hash)
                .execute(&mut **db_tx)
                .await?;
            } else {
                upsert_udt_account(db_tx, address_id, &type_hash, cell_type, &live_amount).await?;
            }
        } else {
            // Fungible UDT:
            // On Forward: always upsert (keeping 0-balance accounts if already owned, matching Ruby).
            // On Backward: if live_cnt == 0 and no remaining committed cells exist for (address_id, type_hash),
            // delete the account so newly-created accounts from the reverted block vanish cleanly!
            if direction == Direction::Backward && live_cnt == 0 {
                let any_remaining: bool = sqlx::query_scalar(
                    "SELECT EXISTS( \
                        SELECT 1 FROM cell_outputs \
                        WHERE status IN (0, 1) AND address_id = $1 AND type_hash = $2 AND cell_type = $3 \
                     )",
                )
                .bind(BigDecimal::from(address_id))
                .bind(&type_hash)
                .bind(cell_type_i32)
                .fetch_one(&mut **db_tx)
                .await?;
                if !any_remaining {
                    sqlx::query(
                        "DELETE FROM udt_accounts WHERE address_id = $1 AND type_hash = $2",
                    )
                    .bind(address_id)
                    .bind(&type_hash)
                    .execute(&mut **db_tx)
                    .await?;
                    continue;
                }
            }
            upsert_udt_account(db_tx, address_id, &type_hash, cell_type, &live_amount).await?;
        }
    }

    // Recompute exact `udts` aggregate columns ONLY for fungible UDTs (udt_type IN (0, 4, 5, 6)),
    // matching Ruby `UpdateUdtInfoWorker` / `NewNodeDataProcessor` (NFTs use token_collections).
    let mut hashes: Vec<String> = touched_type_hashes.into_iter().collect();
    hashes.sort();
    for th in hashes {
        sqlx::query(
            "UPDATE udts u SET \
                total_amount = COALESCE((SELECT SUM(amount) FROM udt_accounts WHERE type_hash = u.type_hash), 0), \
                addresses_count = (SELECT COUNT(*)::bigint FROM udt_accounts WHERE type_hash = u.type_hash), \
                ckb_transactions_count = (SELECT COUNT(*)::bigint FROM udt_transactions WHERE udt_id = u.id), \
                updated_at = NOW() \
             WHERE u.type_hash = $1 AND u.udt_type IN (0, 4, 5, 6)",
        )
        .bind(&th)
        .execute(&mut **db_tx)
        .await
        .context("failed to refresh udts aggregates")?;
    }

    Ok(())
}

async fn upsert_udt_account(
    db_tx: &mut Transaction<'_, Postgres>,
    address_id: i64,
    type_hash: &str,
    cell_type: CellType,
    amount: &BigDecimal,
) -> Result<()> {
    let Some(udt_row) = sqlx::query(
        "SELECT id, udt_type, full_name, symbol, decimal, published, code_hash, args \
         FROM udts WHERE type_hash = $1 LIMIT 1",
    )
    .bind(type_hash)
    .fetch_optional(&mut **db_tx)
    .await?
    else {
        return Ok(());
    };

    let udt_id: i64 = udt_row.try_get("id")?;
    let udt_type: i32 = udt_row.try_get("udt_type")?;
    let full_name: Option<String> = udt_row.try_get("full_name")?;
    let symbol: Option<String> = udt_row.try_get("symbol")?;
    let decimal: Option<i32> = udt_row.try_get("decimal")?;
    let published: Option<bool> = udt_row.try_get("published")?;
    let code_hash: Vec<u8> = udt_row.try_get("code_hash")?;
    let args: Option<String> = udt_row.try_get("args")?;

    let nft_token_id: Option<String> = match cell_type {
        CellType::Nrc721Token => args
            .as_deref()
            .and_then(parse_nrc_721_args)
            .map(|a| a.token_id_hex),
        CellType::SporeCell | CellType::DidCell => args
            .as_deref()
            .and_then(hex_to_bigdecimal)
            .map(|bd| bd.with_scale(0).to_string()),
        _ => None,
    };

    sqlx::query(
        "INSERT INTO udt_accounts \
            (address_id, udt_type, full_name, symbol, decimal, published, code_hash, \
             type_hash, amount, udt_id, nft_token_id, created_at, updated_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, NOW(), NOW()) \
         ON CONFLICT (type_hash, address_id) DO UPDATE SET \
            amount = EXCLUDED.amount, \
            udt_id = EXCLUDED.udt_id, \
            nft_token_id = COALESCE(EXCLUDED.nft_token_id, udt_accounts.nft_token_id), \
            updated_at = NOW()",
    )
    .bind(address_id)
    .bind(udt_type)
    .bind(full_name.as_deref())
    .bind(symbol.as_deref())
    .bind(decimal)
    .bind(published.unwrap_or(false))
    .bind(&code_hash)
    .bind(type_hash)
    .bind(amount)
    .bind(udt_id)
    .bind(nft_token_id.as_deref())
    .execute(&mut **db_tx)
    .await
    .context("failed to upsert udt_accounts")?;

    Ok(())
}

/// Revert metadata rows (`omiga_inscription_infos`, newly created or `unique_cell`-upgraded
/// `udts` / `xudt_tags`, `nrc_factory_cells`, and `token_collections`) for cells created in a
/// reverted tip block. Must run AFTER tip's `cell_outputs` are deleted and prior consumed cells
/// are resurrected, and AFTER `sync_udt_accounts_and_totals(..., Direction::Backward)`.
pub async fn revert_udt_and_metadata_rows(
    db_tx: &mut Transaction<'_, Postgres>,
    cfg: &Config,
    created_cells: &[CreatedCellInfo],
) -> Result<()> {
    if created_cells.is_empty() {
        return Ok(());
    }

    let mut candidate_udt_hashes: HashSet<String> = HashSet::new();
    let mut unique_cell_tx_ids: HashSet<i64> = HashSet::new();
    for c in created_cells {
        if let Some(ts) = &c.type_script {
            if ts.code_hash_hex == cfg.unique_cell_code_hash {
                unique_cell_tx_ids.insert(c.ckb_transaction_id);
            }
        }
    }

    // 1. Revert `omiga_inscription_infos` touched by `OmigaInscriptionInfo` outputs in the reverted block.
    //    Group ALL reverted `udt_hash`es by `type_script_id` first so same-block close + rebase
    //    never misses deleting the rebased `udt_hash` regardless of PostgreSQL row scan order.
    let mut omiga_by_ts: HashMap<i64, (&crate::tx_parser::ParsedScript, HashSet<String>)> =
        HashMap::new();
    for cell in created_cells
        .iter()
        .filter(|c| c.cell_type == CellType::OmigaInscriptionInfo)
    {
        let (Some(ts_id), Some(ts)) = (cell.type_script_id, &cell.type_script) else {
            continue;
        };
        let entry = omiga_by_ts
            .entry(ts_id)
            .or_insert_with(|| (ts, HashSet::new()));
        if let Some(info) = cell
            .data_bytes
            .as_deref()
            .and_then(parse_omiga_inscription_info)
        {
            candidate_udt_hashes.insert(info.udt_hash.clone());
            entry.1.insert(info.udt_hash);
        }
    }

    let mut sorted_omiga_ts: Vec<i64> = omiga_by_ts.keys().copied().collect();
    sorted_omiga_ts.sort_unstable();
    for ts_id in sorted_omiga_ts {
        let (ts, reverted_hashes) = &omiga_by_ts[&ts_id];
        let prev_data: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT cd.data \
             FROM cell_outputs co \
             JOIN cell_data cd ON cd.cell_output_id = co.id \
             WHERE co.type_script_id = $1 AND co.status IN (0, 1) \
             ORDER BY co.status ASC, co.id DESC LIMIT 1",
        )
        .bind(ts_id)
        .fetch_optional(&mut **db_tx)
        .await?;

        if let Some(raw) = prev_data {
            if let Some(prev_info) = parse_omiga_inscription_info(&raw) {
                sqlx::query(
                    "UPDATE omiga_inscription_infos \
                     SET mint_status = $2, expected_supply = $3, mint_limit = $4, updated_at = NOW() \
                     WHERE udt_hash = $1",
                )
                .bind(&prev_info.udt_hash)
                .bind(prev_info.mint_status)
                .bind(BigDecimal::from(prev_info.expected_supply))
                .bind(BigDecimal::from(prev_info.mint_limit))
                .execute(&mut **db_tx)
                .await?;
                let mut extra_hashes: Vec<&String> = reverted_hashes
                    .iter()
                    .filter(|h| h.as_str() != prev_info.udt_hash.as_str())
                    .collect();
                extra_hashes.sort();
                for rev_uh in extra_hashes {
                    sqlx::query("DELETE FROM omiga_inscription_infos WHERE udt_hash = $1")
                        .bind(rev_uh)
                        .execute(&mut **db_tx)
                        .await?;
                }
            }
        } else {
            let deleted_hashes: Vec<String> = sqlx::query_scalar(
                "DELETE FROM omiga_inscription_infos WHERE type_hash = $1 RETURNING udt_hash",
            )
            .bind(ts.script_hash_hex.as_bytes())
            .fetch_all(&mut **db_tx)
            .await?;
            for uh in deleted_hashes {
                candidate_udt_hashes.insert(uh);
            }
        }
    }

    // 2. Revert newly created `udts` / `xudt_tags` and `unique_cell` upgrades.
    let mut xudt_in_unique_tx: HashSet<String> = HashSet::new();
    for c in created_cells {
        if let Some(th) = &c.type_hash {
            if c.cell_type.is_udt_account_type() {
                candidate_udt_hashes.insert(th.clone());
                if matches!(c.cell_type, CellType::Xudt | CellType::XudtCompatible)
                    && unique_cell_tx_ids.contains(&c.ckb_transaction_id)
                {
                    xudt_in_unique_tx.insert(th.clone());
                }
            }
        }
    }

    let unique_code_bytes =
        hex::decode(cfg.unique_cell_code_hash.trim_start_matches("0x")).unwrap_or_default();

    let mut sorted_udt_hashes: Vec<String> = candidate_udt_hashes.into_iter().collect();
    sorted_udt_hashes.sort();
    for th in sorted_udt_hashes {
        // Drive via `type_scripts.script_hash` (UNIQUE B-tree) -> `cell_outputs.type_script_id`
        // (indexed on BOTH live and dead partitions) so Reorg NEVER full-scans cell_outputs_dead!
        let has_cells: bool = sqlx::query_scalar(
            "SELECT EXISTS( \
                SELECT 1 FROM type_scripts ts \
                JOIN cell_outputs co ON co.type_script_id = ts.id \
                WHERE ts.script_hash = $1 AND co.status IN (0, 1) \
             )",
        )
        .bind(&th)
        .fetch_one(&mut **db_tx)
        .await?;
        let has_omiga: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM omiga_inscription_infos WHERE udt_hash = $1)",
        )
        .bind(&th)
        .fetch_one(&mut **db_tx)
        .await?;

        if !has_cells && !has_omiga {
            let deleted_udt_ids: Vec<i64> =
                sqlx::query_scalar("DELETE FROM udts WHERE type_hash = $1 RETURNING id")
                    .bind(&th)
                    .fetch_all(&mut **db_tx)
                    .await?;
            if !deleted_udt_ids.is_empty() {
                let deleted_udt_ids_i32: Vec<i32> = deleted_udt_ids
                    .iter()
                    .filter_map(|&id| i32::try_from(id).ok())
                    .collect();
                if !deleted_udt_ids_i32.is_empty() {
                    sqlx::query("DELETE FROM xudt_tags WHERE udt_id = ANY($1)")
                        .bind(&deleted_udt_ids_i32)
                        .execute(&mut **db_tx)
                        .await?;
                }
                sqlx::query("DELETE FROM udt_accounts WHERE udt_id = ANY($1)")
                    .bind(&deleted_udt_ids)
                    .execute(&mut **db_tx)
                    .await?;
                sqlx::query("DELETE FROM udt_holder_allocations WHERE udt_id = ANY($1)")
                    .bind(&deleted_udt_ids)
                    .execute(&mut **db_tx)
                    .await?;
                sqlx::query("DELETE FROM udt_hourly_statistics WHERE udt_id = ANY($1)")
                    .bind(&deleted_udt_ids)
                    .execute(&mut **db_tx)
                    .await?;
                sqlx::query("DELETE FROM udt_verifications WHERE udt_id = ANY($1)")
                    .bind(&deleted_udt_ids)
                    .execute(&mut **db_tx)
                    .await?;
            }
        } else if xudt_in_unique_tx.contains(&th) && !unique_code_bytes.is_empty() {
            let still_has_unique: bool = sqlx::query_scalar(
                "SELECT EXISTS( \
                    SELECT 1 FROM type_scripts ts1 \
                    JOIN cell_outputs co1 ON co1.type_script_id = ts1.id AND co1.status IN (0, 1) \
                    JOIN cell_outputs co2 ON co2.ckb_transaction_id = co1.ckb_transaction_id AND co2.status IN (0, 1) \
                    JOIN type_scripts ts2 ON ts2.id = co2.type_script_id \
                    WHERE ts1.script_hash = $1 AND ts2.code_hash = $2 \
                 )",
            )
            .bind(&th)
            .bind(&unique_code_bytes)
            .fetch_one(&mut **db_tx)
            .await?;
            if !still_has_unique {
                sqlx::query(
                    "UPDATE udts \
                     SET published = false, full_name = '', symbol = '', decimal = NULL, updated_at = NOW() \
                     WHERE type_hash = $1 AND udt_type IN (5, 6)",
                )
                .bind(&th)
                .execute(&mut **db_tx)
                .await?;
                sqlx::query(
                    "UPDATE udt_accounts \
                     SET published = false, full_name = '', symbol = '', decimal = NULL, updated_at = NOW() \
                     WHERE type_hash = $1",
                )
                .bind(&th)
                .execute(&mut **db_tx)
                .await?;
                sqlx::query("DELETE FROM xudt_tags WHERE udt_type_hash = $1")
                    .bind(&th)
                    .execute(&mut **db_tx)
                    .await?;
            }
        }
    }

    // 3. Revert `nrc_factory_cells` and `token_collections` backed by reverted factory/class/cluster cells.
    let mut seen_coll_ts: HashSet<i64> = HashSet::new();
    for cell in created_cells.iter().filter(|c| {
        matches!(
            c.cell_type,
            CellType::Nrc721Factory | CellType::MNftClass | CellType::SporeCluster
        )
    }) {
        let (Some(ts_id), Some(ts)) = (cell.type_script_id, &cell.type_script) else {
            continue;
        };
        if !seen_coll_ts.insert(ts_id) {
            continue;
        }

        let prev_row = sqlx::query(
            "SELECT co.id, co.address_id::bigint AS addr_id, \
                    co.block_timestamp::bigint AS block_timestamp, cd.data \
             FROM cell_outputs co \
             LEFT JOIN cell_data cd ON cd.cell_output_id = co.id \
             WHERE co.type_script_id = $1 AND co.status IN (0, 1) \
             ORDER BY co.status ASC, co.id DESC LIMIT 1",
        )
        .bind(ts_id)
        .fetch_optional(&mut **db_tx)
        .await?;

        if let Some(prev) = prev_row {
            let co_id: i64 = prev.try_get("id")?;
            let addr_id: i64 = prev.try_get("addr_id")?;
            let bts: Option<i64> = prev.try_get("block_timestamp")?;
            let data: Option<Vec<u8>> = prev.try_get("data")?;
            let co_id_i32 = i32::try_from(co_id).context("cell_outputs.id overflows i32")?;
            let addr_id_i32 = i32::try_from(addr_id).context("addresses.id overflows i32")?;

            match cell.cell_type {
                CellType::Nrc721Factory => {
                    if let Some(parsed) = data
                        .as_deref()
                        .and_then(|d| parse_nrc_721_factory_data(d, &cfg.nrc_721_factory_output_data_header))
                    {
                        sqlx::query(
                            "UPDATE nrc_factory_cells \
                             SET name = $4, symbol = $5, base_token_uri = $6, extra_data = $7, updated_at = NOW() \
                             WHERE code_hash = $1 AND hash_type = $2 AND args = $3",
                        )
                        .bind(ts.code_hash_hex.as_bytes())
                        .bind(&ts.hash_type)
                        .bind(&ts.args_hex)
                        .bind(&parsed.name)
                        .bind(&parsed.symbol)
                        .bind(&parsed.base_token_uri)
                        .bind(&parsed.extra_data)
                        .execute(&mut **db_tx)
                        .await?;
                        let sym_trunc: String = parsed.symbol.chars().take(16).collect();
                        sqlx::query(
                            "UPDATE token_collections \
                             SET cell_id = $2, creator_id = $3, block_timestamp = $4, \
                                 name = $5, symbol = $6, icon_url = $7, updated_at = NOW() \
                             WHERE sn = $1",
                        )
                        .bind(&ts.script_hash_hex)
                        .bind(co_id_i32)
                        .bind(addr_id_i32)
                        .bind(bts)
                        .bind(&parsed.name)
                        .bind(&sym_trunc)
                        .bind(&parsed.base_token_uri)
                        .execute(&mut **db_tx)
                        .await?;
                    }
                }
                CellType::MNftClass => {
                    let parsed = data.as_deref().and_then(parse_token_class_data);
                    sqlx::query(
                        "UPDATE token_collections \
                         SET cell_id = $2, creator_id = $3, block_timestamp = $4, \
                             name = COALESCE($5, name), description = COALESCE($6, description), \
                             icon_url = COALESCE($7, icon_url), updated_at = NOW() \
                         WHERE sn = $1",
                    )
                    .bind(&ts.script_hash_hex)
                    .bind(co_id_i32)
                    .bind(addr_id_i32)
                    .bind(bts)
                    .bind(parsed.as_ref().map(|p| p.name.as_str()))
                    .bind(parsed.as_ref().map(|p| p.description.as_str()))
                    .bind(parsed.as_ref().map(|p| p.renderer.as_str()))
                    .execute(&mut **db_tx)
                    .await?;
                }
                CellType::SporeCluster => {
                    let parsed = data.as_deref().and_then(parse_spore_cluster_data);
                    sqlx::query(
                        "UPDATE token_collections \
                         SET cell_id = $2, creator_id = $3, block_timestamp = $4, \
                             name = COALESCE($5, name), description = COALESCE($6, description), \
                             updated_at = NOW() \
                         WHERE sn = $1",
                    )
                    .bind(&ts.script_hash_hex)
                    .bind(co_id_i32)
                    .bind(addr_id_i32)
                    .bind(bts)
                    .bind(parsed.as_ref().and_then(|p| p.name.as_deref()))
                    .bind(parsed.as_ref().and_then(|p| p.description.as_deref()))
                    .execute(&mut **db_tx)
                    .await?;
                }
                _ => {}
            }
        } else {
            if cell.cell_type == CellType::Nrc721Factory {
                // Only delete `nrc_factory_cells` if no remaining `udts` row references it;
                // otherwise keep the stub row (with NULL metadata) so `udts.nrc_factory_cell_id` never dangles.
                let del_factory = sqlx::query(
                    "DELETE FROM nrc_factory_cells nfc \
                     WHERE nfc.code_hash = $1 AND nfc.hash_type = $2 AND nfc.args = $3 \
                       AND NOT EXISTS (SELECT 1 FROM udts u WHERE u.nrc_factory_cell_id = nfc.id)",
                )
                .bind(ts.code_hash_hex.as_bytes())
                .bind(&ts.hash_type)
                .bind(&ts.args_hex)
                .execute(&mut **db_tx)
                .await?;
                if del_factory.rows_affected() == 0 {
                    sqlx::query(
                        "UPDATE nrc_factory_cells \
                         SET name = NULL, symbol = NULL, base_token_uri = NULL, extra_data = NULL, \
                             updated_at = NOW() \
                         WHERE code_hash = $1 AND hash_type = $2 AND args = $3",
                    )
                    .bind(ts.code_hash_hex.as_bytes())
                    .bind(&ts.hash_type)
                    .bind(&ts.args_hex)
                    .execute(&mut **db_tx)
                    .await?;
                }
            }
            let deleted = sqlx::query(
                "DELETE FROM token_collections tc \
                 WHERE tc.sn = $1 \
                   AND COALESCE(tc.items_count, 0) = 0 \
                   AND NOT EXISTS (SELECT 1 FROM token_items ti WHERE ti.collection_id = tc.id)",
            )
            .bind(&ts.script_hash_hex)
            .execute(&mut **db_tx)
            .await?;
            if deleted.rows_affected() == 0 {
                sqlx::query(
                    "UPDATE token_collections \
                     SET cell_id = NULL, creator_id = NULL, block_timestamp = NULL, \
                         name = NULL, symbol = NULL, description = NULL, icon_url = NULL, \
                         tags = '{}', updated_at = NOW() \
                     WHERE sn = $1",
                )
                .bind(&ts.script_hash_hex)
                .execute(&mut **db_tx)
                .await?;
            }
        }
    }

    Ok(())
}

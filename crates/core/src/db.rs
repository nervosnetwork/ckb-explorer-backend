use serde_json::{Map, Value};
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use sqlx::{Column, Row, TypeInfo};
use std::str::FromStr;

/// Tables with a `deleted_at` (paranoia) column — legacy always filters these out.
pub const SOFT_DELETE_TABLES: &[&str] = &[
    "fiber_graph_channels",
    "fiber_graph_nodes",
    "fiber_udt_cfg_infos",
];

/// Large tables whose unfiltered total row counts are maintained in `table_record_counts`
/// by the legacy syncer (avoiding multi-second full-table `SELECT count(*)` scans).
pub const COUNTER_CACHE_TABLES: &[&str] = &["blocks", "ckb_transactions"];

/// `bytea` columns where Rails stores raw UTF-8 strings (bech32 addresses, txids, etc.)
/// rather than binary hashes (`attribute :..., :ckb_hash`).
const UTF8_TEXT_BYTEA_COLS: &[&str] = &[
    "address_hash",
    "issuer_address",
    "txid",
    "consumed_txid",
    "miner_hash",
];

/// `bytea` columns where legacy ActiveRecord does NOT declare `:ckb_hash`, so production
/// stores `"0x..."` ASCII bytes directly in `bytea` (while some fixtures store 32 raw bytes).
const ASCII_HEX_OR_BIN_BYTEA_COLS: &[&str] = &[
    "lock_hash",
    "miner_lock_hash",
    "largest_tx_hash",
    "previous_tx_hash",
    "data_hash",
    "type_hash",
    "pre_udt_hash",
    "code_hash",
    "tx_hash",
    "block_hash",
];

/// Build the candidate `bytea` representations of a `0x`-prefixed hex hash for legacy
/// non-`:ckb_hash` `bytea` columns (which store UTF-8 `"0x..."` in production Rails DBs
/// and raw 32 bytes in some test fixtures).
pub fn hash_bytea_variants(v: &str) -> Vec<Vec<u8>> {
    let hex_part = v.strip_prefix("0x").unwrap_or(v);
    let prefixed = format!("0x{hex_part}");
    let mut out = vec![prefixed.into_bytes()];
    if let Ok(raw) = hex::decode(hex_part) {
        out.push(raw);
    }
    out
}

pub fn soft_delete_clause(table: &str, existing_where: &str) -> String {
    if !SOFT_DELETE_TABLES.contains(&table) {
        return existing_where.to_string();
    }
    if existing_where.is_empty() {
        "deleted_at IS NULL".to_string()
    } else if existing_where.contains("deleted_at IS NULL") {
        existing_where.to_string()
    } else {
        format!("({existing_where}) AND deleted_at IS NULL")
    }
}

pub async fn connect(url: &Option<String>) -> Option<PgPool> {
    connect_with_options(url, 10, 15_000).await
}

pub async fn connect_with_options(
    url: &Option<String>,
    max_connections: u32,
    statement_timeout_ms: u64,
) -> Option<PgPool> {
    let url = url.as_ref()?;
    let mut opts = match PgConnectOptions::from_str(url) {
        Ok(o) => o,
        Err(e) => {
            tracing::warn!(error = %e, "invalid DATABASE_URL, continuing without DB");
            return None;
        }
    };
    if statement_timeout_ms > 0 {
        opts = opts.options([("statement_timeout", format!("{statement_timeout_ms}ms"))]);
    }
    match PgPoolOptions::new()
        .max_connections(max_connections.max(1))
        .connect_with(opts)
        .await
    {
        Ok(p) => Some(p),
        Err(e) => {
            tracing::warn!(error = %e, "postgres connect failed, continuing without DB");
            None
        }
    }
}

/// Decode Rails `CkbArrayHashType` binary format: 2-byte little-endian count (`S!`)
/// followed by `count` fixed-size raw hashes (`chunk_bytes` = 32 for `uncle_block_hashes`, 5 for `proposals`).
fn decode_ckb_array_hash(b: &[u8], chunk_bytes: usize) -> Value {
    if b.is_empty() {
        return Value::Array(vec![]);
    }
    if b.len() >= 2 {
        let count = u16::from_le_bytes([b[0], b[1]]) as usize;
        if b.len() == 2 + count * chunk_bytes {
            let mut arr = Vec::with_capacity(count);
            for i in 0..count {
                let start = 2 + i * chunk_bytes;
                let end = start + chunk_bytes;
                arr.push(Value::String(format!("0x{}", hex::encode(&b[start..end]))));
            }
            return Value::Array(arr);
        }
    }
    // Fallback for empty/non-packed fixture bytes
    Value::String(format!("0x{}", hex::encode(b)))
}

/// Decode Rails `CkbArrayHashType` binary format for `proposals`:
/// handles Ruby's 32-byte right-padded slots (`2 + 32*N` -> first 10 bytes per slot),
/// unpadded 10-byte `ProposalShortId` slots (`2 + 10*N`), and legacy 5-byte fixture slots (`2 + 5*N`).
fn decode_ckb_proposals(b: &[u8]) -> Value {
    if b.is_empty() {
        return Value::Array(vec![]);
    }
    if b.len() >= 2 {
        let count = u16::from_le_bytes([b[0], b[1]]) as usize;
        if b.len() == 2 + count * 32 {
            let mut arr = Vec::with_capacity(count);
            for i in 0..count {
                let start = 2 + i * 32;
                arr.push(Value::String(format!("0x{}", hex::encode(&b[start..start + 10]))));
            }
            return Value::Array(arr);
        }
        if b.len() == 2 + count * 10 {
            return decode_ckb_array_hash(b, 10);
        }
        if b.len() == 2 + count * 5 {
            return decode_ckb_array_hash(b, 5);
        }
    }
    Value::String(format!("0x{}", hex::encode(b)))
}

/// Decode a PG `bytea` column according to legacy Rails ActiveRecord conventions.
pub fn decode_bytea_col(name: &str, b: &[u8]) -> Value {
    if name == "uncle_block_hashes" {
        return decode_ckb_array_hash(b, 32);
    }
    if name == "proposals" {
        return decode_ckb_proposals(b);
    }
    if UTF8_TEXT_BYTEA_COLS.contains(&name) {
        return match std::str::from_utf8(b) {
            Ok(s) => Value::String(s.to_string()),
            Err(_) => Value::String(format!("0x{}", hex::encode(b))),
        };
    }
    if ASCII_HEX_OR_BIN_BYTEA_COLS.contains(&name) {
        if b.len() >= 2 && b.starts_with(b"0x") && b[2..].iter().all(|c| c.is_ascii_hexdigit()) {
            if let Ok(s) = std::str::from_utf8(b) {
                return Value::String(s.to_string());
            }
        }
        // Bitcoin tx_hash / block_hash / OP_RETURN data are stored as unprefixed ASCII hex in Rails.
        if matches!(name, "tx_hash" | "block_hash")
            && b.len() == 64
            && b.iter().all(|c| c.is_ascii_hexdigit())
        {
            if let Ok(s) = std::str::from_utf8(b) {
                return Value::String(s.to_string());
            }
        }
    }
    Value::String(format!("0x{}", hex::encode(b)))
}

/// Convert a PG row to a JSON map: bytea -> 0xhex string (or UTF-8 for legacy text-bytea cols),
/// bigint/numeric -> string, int -> number, bool/text/timestamp preserved.
pub fn row_to_map(row: &sqlx::postgres::PgRow) -> Map<String, Value> {
    let mut map = Map::new();
    for col in row.columns() {
        let name = col.name();
        let ti = col.type_info();
        let tn = ti.name();
        let v: Value = if name == "deleted_at" {
            match row.try_get::<Option<chrono::NaiveDateTime>, _>(name) {
                Ok(Some(t)) => Value::String(t.to_string()),
                Ok(None) => Value::Null,
                Err(_) => Value::Null,
            }
        } else if tn == "BYTEA" {
            match row.try_get::<Option<Vec<u8>>, _>(name) {
                Ok(Some(b)) => decode_bytea_col(name, &b),
                Ok(None) => Value::Null,
                Err(_) => Value::Null,
            }
        } else if tn == "INT8" {
            match row.try_get::<Option<i64>, _>(name) {
                Ok(Some(x)) => Value::String(x.to_string()),
                Ok(None) => Value::Null,
                Err(_) => Value::Null,
            }
        } else if tn == "NUMERIC" {
            match row.try_get::<Option<String>, _>(name) {
                Ok(Some(x)) => Value::String(x),
                Ok(None) => Value::Null,
                Err(_) => match row.try_get::<Option<bigdecimal::BigDecimal>, _>(name) {
                    Ok(Some(x)) => Value::String(x.to_plain_string()),
                    _ => Value::Null,
                },
            }
        } else if tn == "INT4" {
            match row.try_get::<Option<i32>, _>(name) {
                Ok(Some(x)) => Value::Number(x.into()),
                Ok(None) => Value::Null,
                Err(_) => Value::Null,
            }
        } else if tn == "INT2" {
            match row.try_get::<Option<i16>, _>(name) {
                Ok(Some(x)) => Value::Number((x as i32).into()),
                Ok(None) => Value::Null,
                Err(_) => Value::Null,
            }
        } else if tn == "BOOL" {
            match row.try_get::<Option<bool>, _>(name) {
                Ok(Some(x)) => Value::Bool(x),
                Ok(None) => Value::Null,
                Err(_) => Value::Null,
            }
        } else if tn == "FLOAT8" || tn == "FLOAT4" {
            match row.try_get::<Option<f64>, _>(name) {
                Ok(Some(x)) => serde_json::json!(x),
                Ok(None) => Value::Null,
                Err(_) => Value::Null,
            }
        } else if tn == "JSON" || tn == "JSONB" {
            match row.try_get::<Option<Value>, _>(name) {
                Ok(Some(x)) => x,
                Ok(None) => Value::Null,
                Err(_) => Value::Null,
            }
        } else if tn.contains("TEXT") || tn == "VARCHAR" || tn == "CHAR" || tn == "BPCHAR" {
            match row.try_get::<Option<String>, _>(name) {
                Ok(Some(x)) => Value::String(x),
                Ok(None) => Value::Null,
                Err(_) => Value::Null,
            }
        } else if tn.starts_with("TIMESTAMP") || tn == "DATE" {
            match row.try_get::<Option<chrono::NaiveDateTime>, _>(name) {
                Ok(Some(x)) => Value::String(x.to_string()),
                Ok(None) => Value::Null,
                Err(_) => Value::Null,
            }
        } else if tn.starts_with("_") || tn.ends_with("[]") {
            match row.try_get::<Option<Vec<String>>, _>(name) {
                Ok(Some(x)) => Value::Array(x.into_iter().map(Value::String).collect()),
                Ok(None) => Value::Null,
                Err(_) => Value::Null,
            }
        } else {
            Value::Null
        };
        map.insert(name.to_string(), v);
    }
    map
}

pub async fn list_rows(pool: &PgPool, sql: &str) -> Result<Vec<Map<String, Value>>, sqlx::Error> {
    let rows = sqlx::query(sql).fetch_all(pool).await?;
    Ok(rows.iter().map(row_to_map).collect())
}

/// Fast indexed count lookup from `table_record_counts` (matches legacy `TableRecordCount.find_by`).
pub async fn table_record_count(pool: &PgPool, table: &str) -> Result<Option<i64>, sqlx::Error> {
    sqlx::query_scalar::<_, Option<i64>>(
        "SELECT count FROM table_record_counts WHERE table_name = $1 LIMIT 1",
    )
    .bind(table)
    .fetch_optional(pool)
    .await
    .map(|opt| opt.flatten())
}

/// Page a table with validated (internal-constant) identifiers. `where_clause` must use ?-free
/// internal constants or already-bound literals from handler code (never raw user input).
/// For large tables in `COUNTER_CACHE_TABLES` with no filter, reads `table_record_counts`
/// instead of running an expensive full-table `SELECT count(*)`.
pub async fn page_table(
    pool: &PgPool,
    table: &str,
    order_col: &str,
    asc: bool,
    page: i64,
    per: i64,
    where_clause: &str,
) -> Result<(Vec<Map<String, Value>>, i64), sqlx::Error> {
    let where_clause_owned = soft_delete_clause(table, where_clause);
    let where_clause = where_clause_owned.as_str();
    let dir = if asc { "ASC" } else { "DESC" };
    let total: i64 = if where_clause.is_empty() && COUNTER_CACHE_TABLES.contains(&table) {
        if let Some(cached) = table_record_count(pool, table).await? {
            cached
        } else {
            sqlx::query_scalar(&format!("SELECT count(*) FROM {table}"))
                .fetch_one(pool)
                .await?
        }
    } else {
        let total_sql = if where_clause.is_empty() {
            format!("SELECT count(*) FROM {table}")
        } else {
            format!("SELECT count(*) FROM {table} WHERE {where_clause}")
        };
        sqlx::query_scalar(&total_sql).fetch_one(pool).await?
    };
    let offset = page.saturating_sub(1).max(0).saturating_mul(per);
    let sql = if where_clause.is_empty() {
        format!("SELECT * FROM {table} ORDER BY {order_col} {dir} LIMIT {per} OFFSET {offset}")
    } else {
        format!("SELECT * FROM {table} WHERE {where_clause} ORDER BY {order_col} {dir} LIMIT {per} OFFSET {offset}")
    };
    Ok((list_rows(pool, &sql).await?, total))
}

/// Rows-only pagination without running `SELECT count(*)`.
pub async fn page_table_rows(
    pool: &PgPool,
    table: &str,
    columns: &str,
    order_expr: &str,
    page: i64,
    per: i64,
    where_clause: &str,
) -> Result<Vec<Map<String, Value>>, sqlx::Error> {
    let where_clause_owned = soft_delete_clause(table, where_clause);
    let where_clause = where_clause_owned.as_str();
    let offset = page.saturating_sub(1).max(0).saturating_mul(per);
    let sql = if where_clause.is_empty() {
        format!("SELECT {columns} FROM {table} ORDER BY {order_expr} LIMIT {per} OFFSET {offset}")
    } else {
        format!("SELECT {columns} FROM {table} WHERE {where_clause} ORDER BY {order_expr} LIMIT {per} OFFSET {offset}")
    };
    list_rows(pool, &sql).await
}

/// Deferred-join pagination (legacy `fast_page` equivalent) to avoid scanning wide rows before OFFSET.
#[allow(clippy::too_many_arguments)]
pub async fn fast_page_table_rows(
    pool: &PgPool,
    table: &str,
    columns: &str,
    order_col: &str,
    asc: bool,
    page: i64,
    per: i64,
    where_clause: &str,
) -> Result<Vec<Map<String, Value>>, sqlx::Error> {
    let where_clause_owned = soft_delete_clause(table, where_clause);
    let where_clause = where_clause_owned.as_str();
    let dir = if asc { "ASC" } else { "DESC" };
    let offset = page.saturating_sub(1).max(0).saturating_mul(per);
    let inner_where = if where_clause.is_empty() {
        String::new()
    } else {
        format!(" WHERE {where_clause}")
    };
    let sql = format!(
        "SELECT {columns} FROM {table} t JOIN (SELECT id FROM {table}{inner_where} ORDER BY {order_col} {dir} LIMIT {per} OFFSET {offset}) fp ON fp.id = t.id ORDER BY t.{order_col} {dir}"
    );
    list_rows(pool, &sql).await
}

pub async fn one_where(
    pool: &PgPool,
    table: &str,
    col: &str,
    val: &str,
) -> Result<Option<Map<String, Value>>, sqlx::Error> {
    // col/table are internal constants; val is bound. Try i64 bind first for numeric cols.
    let sd = if SOFT_DELETE_TABLES.contains(&table) {
        " AND deleted_at IS NULL"
    } else {
        ""
    };
    let sql = format!("SELECT * FROM {table} WHERE {col} = $1{sd} LIMIT 1");
    if let Ok(n) = val.parse::<i64>() {
        if let Ok(row) = sqlx::query(&sql).bind(n).fetch_optional(pool).await {
            return Ok(row.map(|r| row_to_map(&r)));
        }
    }
    let row = sqlx::query(&sql).bind(val).fetch_optional(pool).await?;
    Ok(row.map(|r| row_to_map(&r)))
}

/// Generic bound-parameter list query.
#[derive(Clone)]
pub enum Bound {
    Text(String),
    Int(i64),
    Bytes(Vec<u8>),
    BytesList(Vec<Vec<u8>>),
    IntList(Vec<i64>),
    TextList(Vec<String>),
}

pub async fn list_bound(
    pool: &PgPool,
    sql: &str,
    params: &[Bound],
) -> Result<Vec<Map<String, Value>>, sqlx::Error> {
    let mut q = sqlx::query(sql);
    for p in params {
        q = match p {
            Bound::Text(s) => q.bind(s.clone()),
            Bound::Int(n) => q.bind(*n),
            Bound::Bytes(b) => q.bind(b.clone()),
            Bound::BytesList(v) => q.bind(v.clone()),
            Bound::IntList(v) => q.bind(v.clone()),
            Bound::TextList(v) => q.bind(v.clone()),
        };
    }
    let rows = q.fetch_all(pool).await?;
    Ok(rows.iter().map(row_to_map).collect())
}

#[cfg(test)]
mod tests {
    use super::decode_bytea_col;
    use serde_json::Value;

    #[test]
    fn decodes_miner_hash_as_utf8() {
        let addr = "ckt1qzda0cr08m85hc8jlnfp3zer7xulejywt49kt2rr0vthywaa50xwsqw6vjzy9kahx3lyvlgap8dp8ewd8g80pcgcexzrj";
        assert_eq!(
            decode_bytea_col("miner_hash", addr.as_bytes()),
            Value::String(addr.to_string())
        );
    }

    #[test]
    fn decodes_ascii_hex_and_binary_hash_columns() {
        let ascii_hash = "0x1111111111111111111111111111111111111111111111111111111111111111";
        assert_eq!(
            decode_bytea_col("lock_hash", ascii_hash.as_bytes()),
            Value::String(ascii_hash.to_string())
        );
        let raw_hash = vec![0x11u8; 32];
        assert_eq!(
            decode_bytea_col("lock_hash", &raw_hash),
            Value::String(ascii_hash.to_string())
        );
        assert_eq!(
            decode_bytea_col("block_hash", &raw_hash),
            Value::String(ascii_hash.to_string())
        );
        assert_eq!(
            decode_bytea_col("code_hash", ascii_hash.as_bytes()),
            Value::String(ascii_hash.to_string())
        );
        let btc_txid = "21fdb26d8724e10d3ff65d0cccc41127eff592947278b9dae5854365b3a8f51f";
        assert_eq!(
            decode_bytea_col("tx_hash", btc_txid.as_bytes()),
            Value::String(btc_txid.to_string())
        );
    }

    #[test]
    fn decodes_ckb_array_hash_columns() {
        let mut packed = vec![0x01, 0x00];
        packed.extend_from_slice(&[0xab; 32]);
        assert_eq!(
            decode_bytea_col("uncle_block_hashes", &packed),
            serde_json::json!([format!("0x{}", "ab".repeat(32))])
        );
        assert_eq!(
            decode_bytea_col("uncle_block_hashes", &[]),
            serde_json::json!([])
        );
        let mut prop = vec![0x02, 0x00];
        prop.extend_from_slice(&[0x11; 5]);
        prop.extend_from_slice(&[0x22; 5]);
        assert_eq!(
            decode_bytea_col("proposals", &prop),
            serde_json::json!(["0x1111111111", "0x2222222222"])
        );
        // Ruby CkbArrayHashType#serialize format: 32-byte right-padded slots for 10-byte ProposalShortIds
        let mut padded_prop = vec![0x02, 0x00];
        padded_prop.extend_from_slice(&[0xaa; 10]);
        padded_prop.extend_from_slice(&[0x00; 22]);
        padded_prop.extend_from_slice(&[0xbb; 10]);
        padded_prop.extend_from_slice(&[0x00; 22]);
        assert_eq!(
            decode_bytea_col("proposals", &padded_prop),
            serde_json::json!([
                format!("0x{}", "aa".repeat(10)),
                format!("0x{}", "bb".repeat(10)),
            ])
        );
    }
}

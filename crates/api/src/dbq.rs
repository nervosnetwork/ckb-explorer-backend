use crate::state::AppState;
use ckb_explorer_core::db;
use serde_json::{Map, Value};

pub async fn page_rows(
    s: &AppState,
    table: &str,
    order: &str,
    asc: bool,
    page: i64,
    per: i64,
    where_clause: &str,
) -> Result<(Vec<Map<String, Value>>, i64), sqlx::Error> {
    match &s.pool {
        Some(p) => db::page_table(p, table, order, asc, page, per, where_clause).await,
        None => Ok((vec![], 0)),
    }
}

pub async fn page_rows_no_count(
    s: &AppState,
    table: &str,
    columns: &str,
    order_expr: &str,
    page: i64,
    per: i64,
    where_clause: &str,
) -> Result<Vec<Map<String, Value>>, sqlx::Error> {
    match &s.pool {
        Some(p) => {
            db::page_table_rows(p, table, columns, order_expr, page, per, where_clause).await
        }
        None => Ok(vec![]),
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn fast_page_rows(
    s: &AppState,
    table: &str,
    columns: &str,
    order_col: &str,
    asc: bool,
    page: i64,
    per: i64,
    where_clause: &str,
) -> Result<Vec<Map<String, Value>>, sqlx::Error> {
    match &s.pool {
        Some(p) => {
            db::fast_page_table_rows(p, table, columns, order_col, asc, page, per, where_clause)
                .await
        }
        None => Ok(vec![]),
    }
}

/// Fast indexed count lookup from `table_record_counts`.
/// Falls back to `SELECT count(*)` only if `table_record_counts` has no row for `table`.
pub async fn table_record_count(s: &AppState, table: &str) -> i64 {
    let Some(p) = &s.pool else {
        return 0;
    };
    match db::table_record_count(p, table).await {
        Ok(Some(c)) => c,
        Ok(None) => count_sql(s, &format!("SELECT count(*) FROM {table}")).await,
        Err(e) => {
            tracing::warn!(table, error = %e, "table_record_counts lookup failed");
            0
        }
    }
}

pub async fn all(s: &AppState, sql: &str) -> Vec<Map<String, Value>> {
    match &s.pool {
        Some(p) => match db::list_rows(p, sql).await {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!("sql failed: {e} :: {sql}");
                vec![]
            }
        },
        None => vec![],
    }
}

pub async fn one(s: &AppState, table: &str, col: &str, val: &str) -> Option<Map<String, Value>> {
    match &s.pool {
        Some(p) => db::one_where(p, table, col, val).await.ok().flatten(),
        None => None,
    }
}

pub async fn one_sql(s: &AppState, sql: &str) -> Option<Map<String, Value>> {
    all(s, sql).await.into_iter().next()
}

/// count(*) helper returning 0 without DB
pub async fn count_sql(s: &AppState, sql: &str) -> i64 {
    match &s.pool {
        Some(p) => sqlx::query_scalar::<_, i64>(sql)
            .fetch_one(p)
            .await
            .unwrap_or(0),
        None => 0,
    }
}

pub fn row_id(m: &Map<String, Value>) -> Value {
    m.get("id").cloned().unwrap_or(Value::Null)
}

pub async fn try_all_bound(
    s: &AppState,
    sql: &str,
    params: &[ckb_explorer_core::db::Bound],
) -> Result<Vec<Map<String, Value>>, sqlx::Error> {
    match &s.pool {
        Some(p) => db::list_bound(p, sql, params).await,
        None => Ok(vec![]),
    }
}

pub async fn all_bound(
    s: &AppState,
    sql: &str,
    params: &[ckb_explorer_core::db::Bound],
) -> Vec<Map<String, Value>> {
    match try_all_bound(s, sql, params).await {
        Ok(r) => r,
        Err(e) => {
            tracing::warn!("sql failed: {e} :: {sql}");
            vec![]
        }
    }
}

pub async fn one_bound(
    s: &AppState,
    sql: &str,
    params: &[ckb_explorer_core::db::Bound],
) -> Option<Map<String, Value>> {
    all_bound(s, sql, params).await.into_iter().next()
}

pub fn txt(v: &str) -> ckb_explorer_core::db::Bound {
    ckb_explorer_core::db::Bound::Text(v.to_string())
}

pub fn int(v: i64) -> ckb_explorer_core::db::Bound {
    ckb_explorer_core::db::Bound::Int(v)
}

pub fn bytes(v: Vec<u8>) -> ckb_explorer_core::db::Bound {
    ckb_explorer_core::db::Bound::Bytes(v)
}

pub fn bytes_list(v: Vec<Vec<u8>>) -> ckb_explorer_core::db::Bound {
    ckb_explorer_core::db::Bound::BytesList(v)
}

/// Parse a `0x`-optional hex string into raw bytes for indexed `bytea` equality lookups.
pub fn hex_bytes(v: &str) -> Option<Vec<u8>> {
    hex::decode(v.strip_prefix("0x").unwrap_or(v)).ok()
}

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

pub async fn count_bound_opt(
    s: &AppState,
    sql: &str,
    params: &[ckb_explorer_core::db::Bound],
) -> Option<i64> {
    one_bound(s, sql, params)
        .await
        .and_then(|r| crate::http::get_str(&r, "c").parse().ok())
}

pub async fn count_bound(s: &AppState, sql: &str, params: &[ckb_explorer_core::db::Bound]) -> i64 {
    count_bound_opt(s, sql, params).await.unwrap_or(0)
}

pub fn int_list(v: &[String]) -> ckb_explorer_core::db::Bound {
    ckb_explorer_core::db::Bound::IntList(v.iter().map(|x| x.parse().unwrap_or(-1)).collect())
}

pub fn text_list(v: &[String]) -> ckb_explorer_core::db::Bound {
    ckb_explorer_core::db::Bound::TextList(v.to_vec())
}

/// Escape PostgreSQL `LIKE` wildcards (`\`, `%`, `_`) so user input is matched literally
/// when paired with `ESCAPE '\'`.
pub fn escape_like(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' | '%' | '_' => {
                out.push('\\');
                out.push(ch);
            }
            other => out.push(other),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::escape_like;

    #[test]
    fn escape_like_escapes_wildcards_and_backslash() {
        assert_eq!(escape_like("ckb"), "ckb");
        assert_eq!(escape_like("100%_test\\path"), r"100\%\_test\\path");
        assert_eq!(escape_like("%%%"), r"\%\%\%");
    }
}

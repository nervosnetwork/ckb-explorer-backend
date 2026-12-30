use anyhow::{Context, Result};
use ckb_explorer_syncer::advisory_lock::ruby_lock_keys;
use sqlx::{pool::PoolConnection, PgPool, Postgres};

pub const BEIJING_OFFSET_SECS: i64 = 8 * 3600;

/// Compute Beijing (UTC+8) `beginning_of_day` Unix timestamp (seconds), matching Rails `config.time_zone = "Beijing"`.
pub fn beijing_beginning_of_day(unix_secs: i64) -> i64 {
    let shifted = unix_secs + BEIJING_OFFSET_SECS;
    let day = shifted.div_euclid(86_400);
    day * 86_400 - BEIJING_OFFSET_SECS
}

/// Ensure the lightweight additive `sync_watermarks` metadata table exists.
/// Zero impact on legacy Rails tables; lets Group A/B workers resume durably without Redis queues.
pub async fn ensure_watermarks_table(pool: &PgPool) -> Result<()> {
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS sync_watermarks ( \
            task_name TEXT PRIMARY KEY, \
            last_block_number BIGINT NOT NULL DEFAULT 0, \
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW() \
         )",
    )
    .execute(pool)
    .await
    .context("failed to ensure sync_watermarks table")?;
    Ok(())
}

pub async fn get_watermark(pool: &PgPool, task_name: &str) -> Result<Option<i64>> {
    let val: Option<i64> =
        sqlx::query_scalar("SELECT last_block_number FROM sync_watermarks WHERE task_name = $1")
            .bind(task_name)
            .fetch_optional(pool)
            .await?;
    Ok(val)
}

pub async fn get_watermark_with_updated_at(
    pool: &PgPool,
    task_name: &str,
) -> Result<Option<(i64, chrono::DateTime<chrono::Utc>)>> {
    let row: Option<(i64, chrono::DateTime<chrono::Utc>)> = sqlx::query_as(
        "SELECT last_block_number, updated_at FROM sync_watermarks WHERE task_name = $1",
    )
    .bind(task_name)
    .fetch_optional(pool)
    .await?;
    Ok(row)
}

pub async fn set_watermark(pool: &PgPool, task_name: &str, value: i64) -> Result<()> {
    sqlx::query(
        "INSERT INTO sync_watermarks (task_name, last_block_number, updated_at) \
         VALUES ($1, $2, NOW()) \
         ON CONFLICT (task_name) DO UPDATE SET \
            last_block_number = EXCLUDED.last_block_number, \
            updated_at = NOW()",
    )
    .bind(task_name)
    .bind(value)
    .execute(pool)
    .await
    .with_context(|| format!("failed to persist watermark for {task_name}"))?;
    Ok(())
}

/// Persist watermark inside an active PostgreSQL transaction so row writes, block-hash
/// `FOR SHARE` checks, and watermark advancement commit atomically against concurrent reorgs.
pub async fn set_watermark_in_tx(
    db_tx: &mut sqlx::Transaction<'_, Postgres>,
    task_name: &str,
    value: i64,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO sync_watermarks (task_name, last_block_number, updated_at) \
         VALUES ($1, $2, NOW()) \
         ON CONFLICT (task_name) DO UPDATE SET \
            last_block_number = EXCLUDED.last_block_number, \
            updated_at = NOW()",
    )
    .bind(task_name)
    .bind(value)
    .execute(&mut **db_tx)
    .await
    .with_context(|| format!("failed to persist watermark for {task_name} in tx"))?;
    Ok(())
}

/// Guard ensuring a PostgreSQL session advisory lock connection is NEVER returned to the pool
/// still locked if the task panics or is cancelled/dropped before explicit unlock.
struct AdvisoryLockGuard(Option<PoolConnection<Postgres>>);

impl Drop for AdvisoryLockGuard {
    fn drop(&mut self) {
        if let Some(conn) = self.0.take() {
            // Detach closes the underlying PG backend TCP session on drop, immediately releasing
            // any held session-scoped advisory lock instead of returning a poisoned connection.
            let _ = conn.detach();
        }
    }
}

/// Non-blocking (`overlap: false`) per-task PostgreSQL session advisory lock.
/// Respects `WITH_ADVISORY_LOCK_PREFIX` (matching `syncer::advisory_lock`).
/// If another replica/instance already holds the lock for `task_name`, immediately returns `Ok(None)`.
pub async fn try_with_task_lock<F, Fut, T>(
    lock_pool: &PgPool,
    task_name: &str,
    f: F,
) -> Result<Option<T>>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let lock_key = format!("rust_worker:{task_name}");
    let prefix = std::env::var("WITH_ADVISORY_LOCK_PREFIX").ok();
    let (k1, k2) = ruby_lock_keys(&lock_key, prefix.as_deref());
    let mut conn = lock_pool
        .acquire()
        .await
        .context("failed to acquire DB connection for worker task lock")?;

    let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1, $2)")
        .bind(k1)
        .bind(k2)
        .fetch_one(&mut *conn)
        .await
        .context("pg_try_advisory_lock failed")?;

    if !acquired {
        tracing::debug!(task = task_name, "skipping overlapping worker execution");
        return Ok(None);
    }

    let mut guard = AdvisoryLockGuard(Some(conn));
    let res = f().await;

    // Keep `guard` armed across `pg_advisory_unlock` so cancellation mid-unlock still detaches
    // and closes the PG session instead of returning a locked connection to `lock_pool`.
    if let Some(conn_ref) = guard.0.as_mut() {
        let unlocked = sqlx::query_scalar::<_, bool>("SELECT pg_advisory_unlock($1, $2)")
            .bind(k1)
            .bind(k2)
            .fetch_one(&mut **conn_ref)
            .await;
        if matches!(unlocked, Ok(true)) {
            // Safe to return unlocked connection to pool.
            let _ = guard.0.take();
        } else {
            tracing::warn!(
                task = task_name,
                result = ?unlocked,
                "pg_advisory_unlock failed or returned false; closing PG session to release lock"
            );
            if let Some(conn) = guard.0.take() {
                let _ = sqlx::Connection::close(conn.detach()).await;
            }
        }
    }

    match res {
        Ok(v) => Ok(Some(v)),
        Err(e) => Err(e),
    }
}

/// Safely decode a `bytea` 32-byte hash column that may hold either 66-byte ASCII `"0x..."`
/// or 32 raw binary bytes into `"0x..."`. Requires exact 66-byte `"0x"` + 64 ASCII hex digits
/// so raw 32-byte hashes starting with `0x30 0x78` are never misdecoded.
pub fn decode_hex_bytea(b: &[u8]) -> String {
    if b.len() == 66
        && b.starts_with(b"0x")
        && b[2..].iter().all(|c| c.is_ascii_hexdigit())
    {
        if let Ok(s) = std::str::from_utf8(b) {
            return s.to_string();
        }
    }
    format!("0x{}", hex::encode(b))
}

/// Retry a short PostgreSQL write operation up to 3 times if PostgreSQL reports deadlock (`40P01`).
pub async fn retry_on_deadlock<F, Fut, T>(mut op: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let mut attempt = 0u32;
    loop {
        match op().await {
            Ok(v) => return Ok(v),
            Err(err) => {
                let is_deadlock = err
                    .chain()
                    .filter_map(|e| e.downcast_ref::<sqlx::Error>())
                    .any(|se| {
                        matches!(
                            se,
                            sqlx::Error::Database(db_err) if db_err.code().as_deref() == Some("40P01")
                        )
                    });
                if is_deadlock && attempt < 3 {
                    attempt += 1;
                    let delay_ms = 100u64 << (attempt - 1);
                    tracing::warn!(
                        attempt,
                        delay_ms,
                        error = %err,
                        "PostgreSQL deadlock (40P01) on periodic worker update; retrying"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                    continue;
                }
                return Err(err);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn computes_beijing_day_boundary() {
        // 2026-12-29 00:00:00 +08:00 == 2026-12-28 16:00:00 UTC
        let ts_midday_bjt = 1798502400; // 2026-12-29 00:00:00 UTC = 08:00:00 BJT
        let bod = beijing_beginning_of_day(ts_midday_bjt);
        assert_eq!(bod, ts_midday_bjt - 8 * 3600);
        // 1 second before midnight BJT (15:59:59 UTC) belongs to previous Beijing day
        assert_eq!(beijing_beginning_of_day(bod - 1), bod - 86_400);
    }
}

use anyhow::{Context, Result};
use sqlx::{pool::PoolConnection, PgPool, Postgres};
use std::time::Duration;

/// Exact advisory lock name shared with legacy Ruby `blocksyncer` and `poolsyncer`.
pub const CKB_SYNCER_LOCK_NAME: &str = "CkbSyncer";

/// Compute the exact 2-integer PostgreSQL advisory lock key used by Ruby's
/// `with_advisory_lock` v4.6.0 (`ClosureTree/with_advisory_lock`):
///
/// ```ruby
/// [Zlib.crc32(lock_name.to_s), ENV['WITH_ADVISORY_LOCK_PREFIX']].map do |ea|
///   ea.to_i & 0x7fffffff
/// end
/// ```
///
/// PostgreSQL keeps 1-arg `pg_advisory_lock(bigint)` and 2-arg
/// `pg_advisory_lock(int4, int4)` in separate lock namespaces, so callers MUST
/// use the 2-argument `pg_try_advisory_lock($1::int4, $2::int4)` /
/// `pg_advisory_unlock($1::int4, $2::int4)` functions to remain mutually
/// exclusive with Ruby `ApplicationRecord.with_advisory_lock("CkbSyncer")`.
pub fn ruby_lock_keys(lock_name: &str, prefix_env: Option<&str>) -> (i32, i32) {
    let key1 = (crc32fast::hash(lock_name.as_bytes()) & 0x7fff_ffff) as i32;
    let prefix_num = prefix_env.map(ruby_str_to_i).unwrap_or(0);
    let key2 = (prefix_num & 0x7fff_ffff) as i32;
    (key1, key2)
}

/// Match Ruby's `String#to_i`: skips leading whitespace, parses optional sign +
/// leading base-10 digits, returning 0 on non-numeric input.
fn ruby_str_to_i(s: &str) -> i64 {
    let trimmed = s.trim_start();
    let (neg, rest) = if let Some(r) = trimmed.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = trimmed.strip_prefix('+') {
        (false, r)
    } else {
        (false, trimmed)
    };
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    if digits.is_empty() {
        return 0;
    }
    let val = digits.parse::<i64>().unwrap_or(0);
    if neg {
        -val
    } else {
        val
    }
}

/// Guard wrapping a `PoolConnection<Postgres>` holding a session-level PostgreSQL advisory lock.
/// Automatically detaches (closing the underlying PG backend session and immediately releasing
/// the lock) if dropped due to a panic or cancelled future before explicit unlock succeeds.
pub struct LockedPgConnection(Option<PoolConnection<Postgres>>);

impl std::ops::Deref for LockedPgConnection {
    type Target = sqlx::PgConnection;

    fn deref(&self) -> &Self::Target {
        self.0
            .as_deref()
            .expect("LockedPgConnection accessed after disarm")
    }
}

impl std::ops::DerefMut for LockedPgConnection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.0
            .as_deref_mut()
            .expect("LockedPgConnection accessed after disarm")
    }
}

impl Drop for LockedPgConnection {
    fn drop(&mut self) {
        if let Some(conn) = self.0.take() {
            let _ = conn.detach();
        }
    }
}

/// Acquire the `"CkbSyncer"` PostgreSQL session-level advisory lock on a
/// dedicated pooled connection, run `f(conn)`, and always release the lock
/// before returning the connection to the pool (detaching on panic/cancellation/unlock error).
pub async fn with_advisory_lock<F, Fut, T>(pool: &PgPool, lock_name: &str, f: F) -> Result<T>
where
    F: FnOnce(LockedPgConnection) -> Fut,
    Fut: std::future::Future<Output = (LockedPgConnection, Result<T>)>,
{
    let prefix = std::env::var("WITH_ADVISORY_LOCK_PREFIX").ok();
    let (k1, k2) = ruby_lock_keys(lock_name, prefix.as_deref());

    let mut conn = pool
        .acquire()
        .await
        .context("failed to acquire DB connection for advisory lock")?;

    loop {
        let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1, $2)")
            .bind(k1)
            .bind(k2)
            .fetch_one(&mut *conn)
            .await
            .context("pg_try_advisory_lock failed")?;
        if acquired {
            break;
        }
        tokio::time::sleep(Duration::from_millis(75)).await;
    }

    let guard = LockedPgConnection(Some(conn));
    let (mut guard, result) = f(guard).await;

    if let Some(conn_ref) = guard.0.as_mut() {
        let unlocked = sqlx::query_scalar::<_, bool>("SELECT pg_advisory_unlock($1, $2)")
            .bind(k1)
            .bind(k2)
            .fetch_one(&mut **conn_ref)
            .await;
        if matches!(unlocked, Ok(true)) {
            // Safe to return unlocked connection to the pool.
            let _ = guard.0.take();
        } else {
            tracing::warn!(
                lock_name,
                key1 = k1,
                key2 = k2,
                result = ?unlocked,
                "pg_advisory_unlock failed or returned false; detaching and closing PG session"
            );
            if let Some(conn) = guard.0.take() {
                let _ = sqlx::Connection::close(conn.detach()).await;
            }
        }
    }

    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ckb_syncer_lock_keys_match_ruby_with_advisory_lock_4_6_0() {
        // Verified directly against Ruby:
        //   Zlib.crc32("CkbSyncer") => 3650045969 (0xd98f4811)
        //   Zlib.crc32("CkbSyncer") & 0x7fffffff => 1502562321 (0x598f4811)
        let expected_crc = crc32fast::hash(b"CkbSyncer");
        assert_eq!(expected_crc, 0xd98f_4811);
        assert_eq!(ruby_lock_keys("CkbSyncer", None), (1_502_562_321, 0));
        assert_eq!(ruby_lock_keys("CkbSyncer", Some("")), (1_502_562_321, 0));
        assert_eq!(
            ruby_lock_keys("CkbSyncer", Some("42")),
            (1_502_562_321, 42)
        );
        assert_eq!(
            ruby_lock_keys("CkbSyncer", Some("non_numeric")),
            (1_502_562_321, 0)
        );
    }

    #[test]
    fn high_bit_is_masked_to_31_bits() {
        // Ensure names whose CRC32 has bit 31 set are masked to positive 31-bit i32.
        let (k1, _) = ruby_lock_keys("test_high_bit_key_1", None);
        assert!(k1 >= 0);
    }
}

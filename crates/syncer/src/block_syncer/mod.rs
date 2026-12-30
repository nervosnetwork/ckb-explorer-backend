pub mod apply;
pub mod contracts;
pub mod dao;
pub mod delta;
pub mod revert;
pub mod stats;
pub mod tokens;
pub mod udt;

use crate::advisory_lock::{with_advisory_lock, CKB_SYNCER_LOCK_NAME};
use crate::block_syncer::apply::{apply_block, prefetch_block_data};
use crate::block_syncer::delta::{BlockSyncOutcome, Direction, LocalBlockTip};
use crate::block_syncer::revert::revert_tip_block;
use crate::block_syncer::stats::{maybe_upsert_epoch_statistic, refresh_light_statistic_infos};
use crate::cell_classifier::CellClassifier;
use crate::ckb_rpc::{CkbSyncRpc, HttpCkbRpc};
use crate::pool_syncer::load_ssri_udt_code_hashes;
use anyhow::{anyhow, Context, Result};
use ckb_explorer_core::Config;
use ckb_jsonrpc_types::BlockView;
use sqlx::{postgres::PgPoolOptions, PgConnection, PgPool, Row};
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{watch, RwLock};
use tracing_subscriber::EnvFilter;

const POLL_IDLE_MS: u64 = 500;
const PREFETCH_WINDOW: usize = 4;
const SSRI_REFRESH_INTERVAL_SECS: u64 = 60;
const STATS_REFRESH_EVERY_BLOCKS: u64 = 10;
const STATS_REFRESH_INTERVAL_SECS: u64 = 30;

/// Load the highest-numbered block currently stored in `blocks`.
pub async fn load_local_tip(conn: &mut PgConnection) -> Result<Option<LocalBlockTip>> {
    let row = sqlx::query(
        "SELECT id, number, block_hash, parent_hash, timestamp, epoch, \
                COALESCE(start_number, 0)::bigint AS start_number, \
                COALESCE(length, 0)::bigint AS length, \
                COALESCE(dao, '') AS dao, \
                miner_lock_hash, \
                COALESCE(ckb_transactions_count, 0)::bigint AS tx_cnt \
         FROM blocks \
         ORDER BY number DESC LIMIT 1",
    )
    .fetch_optional(&mut *conn)
    .await
    .context("failed to load local tip block")?;

    let Some(r) = row else {
        return Ok(None);
    };
    let block_hash_bytes: Vec<u8> = r.try_get("block_hash")?;
    let parent_hash_bytes: Vec<u8> = r.try_get("parent_hash")?;
    let miner_lock_hash = r
        .try_get::<Option<Vec<u8>>, _>("miner_lock_hash")?
        .and_then(|b| String::from_utf8(b).ok());

    Ok(Some(LocalBlockTip {
        id: r.try_get("id")?,
        number: r.try_get("number")?,
        block_hash_hex: format!("0x{}", hex::encode(&block_hash_bytes)),
        block_hash_bytes,
        parent_hash_hex: format!("0x{}", hex::encode(&parent_hash_bytes)),
        parent_hash_bytes,
        timestamp: r.try_get("timestamp")?,
        epoch: r.try_get("epoch")?,
        start_number: r.try_get("start_number")?,
        length: r.try_get("length")?,
        dao: r.try_get("dao")?,
        miner_lock_hash,
        ckb_transactions_count: r.try_get("tx_cnt")?,
    }))
}

/// Core `BlockSyncer` orchestrator parameterized over `CkbSyncRpc` for easy mocking & testing.
pub struct BlockSyncer<R: CkbSyncRpc> {
    pub pool: PgPool,
    pub rpc: Arc<R>,
    pub cfg: Config,
    pub classifier: Arc<RwLock<CellClassifier>>,
}

impl<R: CkbSyncRpc + 'static> BlockSyncer<R> {
    pub fn new(pool: PgPool, rpc: Arc<R>, cfg: Config) -> Self {
        let classifier = Arc::new(RwLock::new(CellClassifier::new(cfg.clone())));
        Self {
            pool,
            rpc,
            cfg,
            classifier,
        }
    }

    pub async fn refresh_ssri_code_hashes(&self) {
        let set = load_ssri_udt_code_hashes(&self.pool).await;
        let mut guard = self.classifier.write().await;
        guard.set_ssri_udt_code_hashes(set);
    }

    /// Backfill any completed epochs (> 0) missing an `epoch_statistics` row (runs once at startup).
    /// Scans only epochs strictly greater than the current `MAX(epoch_number)` to avoid full-table
    /// scans over 15M+ historical blocks.
    pub async fn backfill_missing_epoch_statistics(&self) -> Result<usize> {
        let max_epoch: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(epoch_number), 0)::bigint FROM epoch_statistics",
        )
        .fetch_one(&self.pool)
        .await?;

        let rows = sqlx::query(
            "SELECT b.epoch, MAX(COALESCE(b.length, 0))::bigint AS len \
             FROM blocks b \
             LEFT JOIN epoch_statistics es ON es.epoch_number = b.epoch \
             WHERE b.epoch > $1 AND b.epoch > 0 AND es.id IS NULL AND COALESCE(b.length, 0) > 0 \
             GROUP BY b.epoch \
             HAVING COUNT(*) = MAX(COALESCE(b.length, 0)) \
             ORDER BY b.epoch ASC",
        )
        .bind(max_epoch)
        .fetch_all(&self.pool)
        .await?;

        if rows.is_empty() {
            return Ok(0);
        }
        let mut count = 0usize;
        let mut conn = self.pool.acquire().await?;
        for r in rows {
            let epoch: i64 = r.try_get("epoch")?;
            let len: i64 = r.try_get("len")?;
            let mut db_tx = sqlx::Connection::begin(&mut *conn).await?;
            if maybe_upsert_epoch_statistic(&mut db_tx, epoch, len).await? {
                count += 1;
            }
            db_tx.commit().await?;
        }
        Ok(count)
    }

    /// Execute one sync step against `target_block` (either reverts local tip on fork or applies `target_block`),
    /// acquiring the Ruby-compatible `"CkbSyncer"` PostgreSQL advisory lock.
    pub async fn sync_block_step(&self, target_block: BlockView) -> Result<BlockSyncOutcome> {
        let rpc = Arc::clone(&self.rpc);
        let cfg = self.cfg.clone();
        let classifier = self.classifier.read().await.clone();

        with_advisory_lock(&self.pool, CKB_SYNCER_LOCK_NAME, move |mut conn| async move {
            let res = async {
                let local_tip = load_local_tip(&mut conn).await?;
                let target_num = u64::from(target_block.header.inner.number) as i64;
                let expected_num = local_tip.as_ref().map(|t| t.number + 1).unwrap_or(0);
                if target_num != expected_num {
                    return Err(anyhow!(
                        "block height mismatch under CkbSyncer lock: target={target_num}, expected={expected_num}"
                    ));
                }
                if let Some(tip) = &local_tip {
                    let target_parent = target_block.header.inner.parent_hash.as_bytes();
                    // Fork detected: parent_hash of next block does not match our local tip!
                    if target_parent != tip.block_hash_bytes.as_slice() {
                        tracing::warn!(
                            tip_number = tip.number,
                            tip_hash = %tip.block_hash_hex,
                            expected_parent = %format!("0x{}", hex::encode(target_parent)),
                            "chain reorg detected; reverting tip block"
                        );
                        return revert_tip_block(&mut conn, &cfg, tip).await;
                    }
                }
                let prefetched = prefetch_block_data(rpc.as_ref(), &mut conn, &cfg, target_block).await?;
                apply_block(&mut conn, &cfg, &classifier, &prefetched).await
            }
            .await;
            (conn, res)
        })
        .await
    }

    /// Explicitly revert the current local tip block under `"CkbSyncer"` advisory lock.
    pub async fn revert_current_tip(&self) -> Result<Option<BlockSyncOutcome>> {
        let cfg = self.cfg.clone();
        with_advisory_lock(&self.pool, CKB_SYNCER_LOCK_NAME, move |mut conn| async move {
            let res = async {
                let Some(tip) = load_local_tip(&mut conn).await? else {
                    return Ok(None);
                };
                let outcome = revert_tip_block(&mut conn, &cfg, &tip).await?;
                Ok(Some(outcome))
            }
            .await;
            (conn, res)
        })
        .await
    }

    /// Sync continuously until caught up with `node_tip - block_offset` or shutdown is signaled.
    /// Uses a small concurrent prefetch queue when lagging behind tip.
    pub async fn run_loop(&self, mut shutdown_rx: watch::Receiver<bool>) -> Result<()> {
        let mut last_ssri_refresh = Instant::now();
        let mut last_stats_refresh = Instant::now();
        let mut blocks_since_stats: u64 = 0;

        self.refresh_ssri_code_hashes().await;
        match self.backfill_missing_epoch_statistics().await {
            Ok(n) if n > 0 => tracing::info!(epochs = n, "backfilled missing epoch_statistics"),
            Ok(_) => {}
            Err(err) => tracing::warn!(error = %err, "startup epoch_statistics backfill failed"),
        }

        struct AbortOnDrop<T>(Option<tokio::task::JoinHandle<T>>);
        impl<T> AbortOnDrop<T> {
            fn into_inner(mut self) -> tokio::task::JoinHandle<T> {
                self.0.take().expect("AbortOnDrop already taken")
            }
        }
        impl<T> Drop for AbortOnDrop<T> {
            fn drop(&mut self) {
                if let Some(h) = self.0.take() {
                    h.abort();
                }
            }
        }

        let mut prefetch_queue: VecDeque<(u64, AbortOnDrop<Result<Option<BlockView>>>)> =
            VecDeque::new();

        loop {
            if *shutdown_rx.borrow() {
                tracing::info!("blocksyncer shutdown requested; exiting cleanly");
                break;
            }

            if last_ssri_refresh.elapsed() >= Duration::from_secs(SSRI_REFRESH_INTERVAL_SECS) {
                self.refresh_ssri_code_hashes().await;
                last_ssri_refresh = Instant::now();
            }

            let tip_number = match self.rpc.get_tip_block_number().await {
                Ok(n) => n.saturating_sub(self.cfg.block_offset),
                Err(err) => {
                    tracing::warn!(error = %err, "get_tip_block_number failed; retrying");
                    tokio::select! {
                        _ = shutdown_rx.changed() => break,
                        _ = tokio::time::sleep(Duration::from_secs(2)) => continue,
                    }
                }
            };

            let mut conn = match self.pool.acquire().await {
                Ok(c) => c,
                Err(err) => {
                    tracing::warn!(error = %err, "failed to acquire PG connection for load_local_tip; retrying");
                    prefetch_queue.clear();
                    tokio::select! {
                        _ = shutdown_rx.changed() => break,
                        _ = tokio::time::sleep(Duration::from_secs(2)) => continue,
                    }
                }
            };
            let local_tip = match load_local_tip(&mut conn).await {
                Ok(tip) => tip,
                Err(err) => {
                    tracing::warn!(error = %err, "load_local_tip failed; retrying");
                    drop(conn);
                    prefetch_queue.clear();
                    tokio::select! {
                        _ = shutdown_rx.changed() => break,
                        _ = tokio::time::sleep(Duration::from_secs(2)) => continue,
                    }
                }
            };
            drop(conn);

            let next_number: u64 = local_tip.as_ref().map(|b| (b.number + 1) as u64).unwrap_or(0);
            if next_number > tip_number {
                // Caught up! Drop any stale prefetched heights and wait briefly.
                prefetch_queue.clear();
                if blocks_since_stats > 0
                    && last_stats_refresh.elapsed() >= Duration::from_secs(STATS_REFRESH_INTERVAL_SECS)
                {
                    if let Ok(mut c) = self.pool.acquire().await {
                        let _ = refresh_light_statistic_infos(&mut c, &self.cfg).await;
                    }
                    blocks_since_stats = 0;
                    last_stats_refresh = Instant::now();
                }
                tokio::select! {
                    _ = shutdown_rx.changed() => break,
                    _ = tokio::time::sleep(Duration::from_millis(POLL_IDLE_MS)) => continue,
                }
            }

            // Fill prefetch pipeline up to PREFETCH_WINDOW blocks ahead of `next_number`.
            // Drop any queued items whose height does not match `next_number`.
            while let Some((h, _)) = prefetch_queue.front() {
                if *h != next_number {
                    prefetch_queue.pop_front();
                } else {
                    break;
                }
            }
            let mut next_to_prefetch = prefetch_queue
                .back()
                .map(|(h, _)| h + 1)
                .unwrap_or(next_number);
            while prefetch_queue.len() < PREFETCH_WINDOW && next_to_prefetch <= tip_number {
                let rpc = Arc::clone(&self.rpc);
                let h = next_to_prefetch;
                let handle = AbortOnDrop(Some(tokio::spawn(async move {
                    rpc.get_block_by_number(h).await
                })));
                prefetch_queue.push_back((h, handle));
                next_to_prefetch += 1;
            }

            let Some((expected_h, handle)) = prefetch_queue.pop_front() else {
                continue;
            };
            let target_block = match handle.into_inner().await {
                Ok(Ok(Some(b))) => b,
                Ok(Ok(None)) => {
                    tracing::warn!(height = expected_h, "CKB node returned null block; retrying");
                    prefetch_queue.clear();
                    tokio::time::sleep(Duration::from_millis(POLL_IDLE_MS)).await;
                    continue;
                }
                Ok(Err(err)) => {
                    tracing::warn!(height = expected_h, error = %err, "get_block_by_number failed; retrying");
                    prefetch_queue.clear();
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
                Err(join_err) => {
                    tracing::warn!(height = expected_h, error = %join_err, "prefetch task failed");
                    prefetch_queue.clear();
                    continue;
                }
            };

            let outcome = match self.sync_block_step(target_block).await {
                Ok(o) => o,
                Err(err) => {
                    tracing::error!(height = expected_h, error = %err, "block sync step failed; retrying");
                    prefetch_queue.clear();
                    tokio::select! {
                        _ = shutdown_rx.changed() => break,
                        _ = tokio::time::sleep(Duration::from_secs(2)) => continue,
                    }
                }
            };

            match outcome.direction {
                Direction::Backward => {
                    // Reorg occurred: clear prefetched blocks and immediately re-check new tip.
                    prefetch_queue.clear();
                    tracing::warn!(
                        reverted_block = outcome.block_number,
                        block_hash = %outcome.block_hash,
                        tx_count = outcome.tx_count,
                        "reverted tip block"
                    );
                }
                Direction::Forward => {
                    blocks_since_stats += 1;
                    tracing::info!(
                        block_number = outcome.block_number,
                        block_hash = %outcome.block_hash,
                        tx_count = outcome.tx_count,
                        created_cells = outcome.created_cells,
                        consumed_cells = outcome.consumed_cells,
                        tip_number,
                        "synced block"
                    );

                    if blocks_since_stats >= STATS_REFRESH_EVERY_BLOCKS
                        || last_stats_refresh.elapsed()
                            >= Duration::from_secs(STATS_REFRESH_INTERVAL_SECS)
                    {
                        if let Ok(mut c) = self.pool.acquire().await {
                            if let Err(err) = refresh_light_statistic_infos(&mut c, &self.cfg).await {
                                tracing::warn!(error = %err, "refresh_light_statistic_infos failed");
                            }
                        }
                        blocks_since_stats = 0;
                        last_stats_refresh = Instant::now();
                    }
                }
            }
        }

        Ok(())
    }
}

/// Entrypoint for `ckb-explorer-rust blocksyncer`.
pub async fn run_block_syncer() -> Result<()> {
    init_tracing();

    let cfg = Config::default();
    let db_url = cfg
        .database_url
        .clone()
        .ok_or_else(|| anyhow!("DATABASE_URL is required for blocksyncer"))?;

    let pool = PgPoolOptions::new()
        .max_connections(cfg.db_max_connections.max(4))
        .after_connect(|conn, _meta| {
            Box::pin(async move {
                sqlx::Executor::execute(conn, "SET TIME ZONE 'UTC'; SET statement_timeout = 0;")
                    .await?;
                Ok(())
            })
        })
        .connect(&db_url)
        .await
        .context("failed to connect blocksyncer to PostgreSQL")?;

    tracing::info!(
        net_mode = %cfg.net_mode,
        ckb_node_url = %cfg.ckb_node_url,
        block_offset = cfg.block_offset,
        proposal_window = cfg.proposal_window,
        "starting ckb-explorer-rust blocksyncer"
    );

    let rpc = Arc::new(HttpCkbRpc::new(cfg.ckb_node_url.clone()));
    let syncer = BlockSyncer::new(pool, rpc, cfg);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(async move {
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
            _ = ctrl_c => tracing::info!("received SIGINT"),
            _ = terminate => tracing::info!("received SIGTERM"),
        }
        let _ = shutdown_tx.send(true);
    });

    syncer.run_loop(shutdown_rx).await
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,sqlx::query=warn"));
    let log_format = std::env::var("LOG_FORMAT").unwrap_or_else(|_| "json".into());
    if log_format.eq_ignore_ascii_case("text") {
        let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
    } else {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .json()
            .try_init();
    }
}

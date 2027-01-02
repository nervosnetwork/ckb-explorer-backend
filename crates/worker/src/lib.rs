pub mod bitcoin;
pub mod cota;
pub mod daily_snapshots;
pub mod dao_metrics;
pub mod fiber;
pub mod periodic_stats;
pub mod quantum;
pub mod sliding_windows;
pub mod ssri;
pub mod watermarks;

use crate::bitcoin::{
    run_bitcoin_detect_step, run_bitcoin_vout_spent_checker, HttpBitcoinClient,
};
use crate::cota::{run_cota_step, CotaStepOutcome, HttpCotaClient};
use crate::daily_snapshots::{
    run_daily_statistics_and_fork_repair, run_rgbpp_assets_statistics, run_udt_hourly_statistics,
};
use crate::dao_metrics::{refresh_average_deposit_time, refresh_unclaimed_compensation};
use crate::fiber::{run_fiber_graph_detect, run_update_fiber_channels, HttpFiberClient};
use crate::periodic_stats::{
    refresh_average_block_time_views, refresh_bitcoin_statistics, refresh_statistic_info_4h,
    refresh_statistic_info_hourly, refresh_udt_holder_allocations,
};
use crate::sliding_windows::{
    refresh_contracts_stats, refresh_missing_tags, refresh_token_collections_h24, refresh_udts_h24,
};
use crate::ssri::{run_ssri_probe_step, HttpSsriProbeClient};
use crate::watermarks::{ensure_watermarks_table, try_with_task_lock};
use anyhow::{anyhow, Context, Result};
use ckb_explorer_core::Config;
use sqlx::{postgres::PgPoolOptions, Executor, PgPool};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{watch, Semaphore};
use tracing_subscriber::EnvFilter;

/// Entrypoint for `ckb-explorer-rust worker`.
/// Runs all 4 Group A external-RPC loops and all 4 Group B periodic aggregation schedules
/// inside one lightweight Tokio supervisor with per-task PostgreSQL advisory locks (`overlap: false`)
/// and graceful `SIGTERM`/`SIGINT` shutdown.
pub async fn run_worker() -> Result<()> {
    init_tracing();

    let cfg = Config::default();
    let db_url = cfg
        .database_url
        .clone()
        .ok_or_else(|| anyhow!("DATABASE_URL is required for worker"))?;

    // Work pool with UTC timezone & disabled statement_timeout (matching legacy Rails workers).
    let pool = PgPoolOptions::new()
        .max_connections(cfg.db_max_connections.max(16))
        .after_connect(|conn, _meta| {
            Box::pin(async move {
                conn.execute("SET TIME ZONE 'UTC'; SET statement_timeout = 0;")
                    .await?;
                Ok(())
            })
        })
        .connect(&db_url)
        .await
        .context("failed to connect worker to PostgreSQL")?;

    // Dedicated advisory-lock pool so holding per-task session locks can NEVER exhaust or deadlock
    // the main work query pool.
    let lock_pool = PgPoolOptions::new()
        .max_connections(16)
        .connect(&db_url)
        .await
        .context("failed to connect worker advisory-lock pool to PostgreSQL")?;

    ensure_watermarks_table(&pool).await?;

    tracing::info!(
        net_mode = %cfg.net_mode,
        bitcoin_enabled = cfg.bitcoin_node_url.as_deref().map(str::trim).is_some_and(|s| !s.is_empty())
            || cfg.bitcoin_signet_node_url.as_deref().map(str::trim).is_some_and(|s| !s.is_empty()),
        cota_enabled = cfg.cota_aggregator_url.as_deref().map(str::trim).is_some_and(|s| !s.is_empty()),
        fiber_enabled = cfg.fiber_node_url.as_deref().map(str::trim).is_some_and(|s| !s.is_empty()),
        ssri_enabled = cfg.ssri_url.as_deref().map(str::trim).is_some_and(|s| !s.is_empty()),
        "starting ckb-explorer-rust worker"
    );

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
            _ = ctrl_c => tracing::info!("worker received SIGINT"),
            _ = terminate => tracing::info!("worker received SIGTERM"),
        }
        let _ = shutdown_tx.send(true);
    });

    let mut handles = Vec::new();
    // Serialize heavy Group B / Fiber DB aggregation tasks (concurrency = 1) so startup bursts and
    // aligned periodic ticks never pile up concurrent multi-second scans against RDS ReadLatency.
    // Lightweight real-time Group A loops (`bitcoin_detect`, `cota_fetch`, `ssri_contract_probe`)
    // stay unblocked on their own schedule.
    let heavy_db_sem = Arc::new(Semaphore::new(1));

    // --- Group A-1: Bitcoin / RGB++ block cursor (every 3s) + vout spent checker (every 2h) ---
    if let Some(btc_client) = HttpBitcoinClient::from_config(&cfg) {
        let btc = Arc::new(btc_client);
        {
            let pool = pool.clone();
            let lock_pool = lock_pool.clone();
            let cfg = cfg.clone();
            let btc = Arc::clone(&btc);
            let mut rx = shutdown_rx.clone();
            handles.push(tokio::spawn(async move {
                loop {
                    if *rx.borrow() {
                        break;
                    }
                    let step_res = try_with_task_lock(&lock_pool, "bitcoin_detect", || {
                        let pool = pool.clone();
                        let cfg = cfg.clone();
                        let btc = Arc::clone(&btc);
                        async move { run_bitcoin_detect_step(&pool, &cfg, btc.as_ref(), 10).await }
                    })
                    .await;
                    let sleep_secs = match step_res {
                        Ok(Some(n)) if n > 0 => {
                            tracing::info!(blocks = n, "bitcoin_detect scanned blocks");
                            1
                        }
                        Ok(_) => 3,
                        Err(err) => {
                            tracing::warn!(error = %format!("{err:#}"), "bitcoin_detect failed");
                            10
                        }
                    };
                    tokio::select! {
                        _ = rx.changed() => break,
                        _ = tokio::time::sleep(Duration::from_secs(sleep_secs)) => {}
                    }
                }
            }));
        }
        {
            let pool = pool.clone();
            let cfg = cfg.clone();
            let btc = Arc::clone(&btc);
            let rx = shutdown_rx.clone();
            handles.push(spawn_periodic(
                "bitcoin_vout_spent_checker",
                "bitcoin_vout_spent_checker",
                Duration::from_secs(60),
                Duration::from_secs(2 * 3600),
                rx,
                lock_pool.clone(),
                None,
                move || {
                    let pool = pool.clone();
                    let cfg = cfg.clone();
                    let btc = Arc::clone(&btc);
                    async move {
                        let n = run_bitcoin_vout_spent_checker(&pool, &cfg, btc.as_ref()).await?;
                        tracing::info!(updated = n, "bitcoin_vout_spent_checker completed");
                        Ok(())
                    }
                },
            ));
        }
    }

    // --- Group A-2: CoTA Aggregator block cursor (every 5s, backs off 60s when aggregator lags) ---
    if let Some(cota_client) = HttpCotaClient::from_config(&cfg) {
        let cota = Arc::new(cota_client);
        let pool = pool.clone();
        let lock_pool = lock_pool.clone();
        let cfg = cfg.clone();
        let mut rx = shutdown_rx.clone();
        handles.push(tokio::spawn(async move {
            loop {
                if *rx.borrow() {
                    break;
                }
                let step_res = try_with_task_lock(&lock_pool, "cota_fetch", || {
                    let pool = pool.clone();
                    let cfg = cfg.clone();
                    let cota = Arc::clone(&cota);
                    async move { run_cota_step(&pool, &cfg, cota.as_ref(), 10).await }
                })
                .await;
                let sleep_secs = match step_res {
                    Ok(Some(CotaStepOutcome::Processed(n))) if n > 0 => {
                        tracing::info!(blocks = n, "cota_fetch scanned blocks");
                        1
                    }
                    Ok(Some(CotaStepOutcome::AggregatorLagging)) => 60,
                    Ok(_) => 5,
                    Err(err) => {
                        tracing::warn!(error = %format!("{err:#}"), "cota_fetch failed");
                        30
                    }
                };
                tokio::select! {
                    _ = rx.changed() => break,
                    _ = tokio::time::sleep(Duration::from_secs(sleep_secs)) => {}
                }
            }
        }));
    }

    // --- Group A-3: Fiber Graph Detect (every 4h) + UpdateFiberChannel (every 1h) ---
    // Both tasks are gated on `FIBER_NODE_URL` (unset = fully disabled) and share the single
    // `rust_worker:fiber_graph` PG advisory lock + `heavy_db_sem` so they can never deadlock on
    // `fiber_graph_channels`.
    if let Some(fiber_client) = HttpFiberClient::from_config(&cfg) {
        let fiber = Arc::new(fiber_client);
        {
            let p = pool.clone();
            handles.push(spawn_periodic(
                "fiber_graph_detect",
                "fiber_graph",
                Duration::from_secs(3 * 60),
                Duration::from_secs(4 * 3600),
                shutdown_rx.clone(),
                lock_pool.clone(),
                Some(Arc::clone(&heavy_db_sem)),
                move || {
                    let p = p.clone();
                    let fiber = Arc::clone(&fiber);
                    async move {
                        let (nodes, chs) = run_fiber_graph_detect(&p, fiber.as_ref()).await?;
                        tracing::info!(nodes, channels = chs, "fiber_graph_detect completed");
                        Ok(())
                    }
                },
            ));
        }
        {
            let p = pool.clone();
            handles.push(spawn_periodic(
                "update_fiber_channels",
                "fiber_graph",
                Duration::from_secs(9 * 60),
                Duration::from_secs(3600),
                shutdown_rx.clone(),
                lock_pool.clone(),
                Some(Arc::clone(&heavy_db_sem)),
                move || {
                    let p = p.clone();
                    async move {
                        let n = run_update_fiber_channels(&p).await?;
                        if n > 0 {
                            tracing::info!(closed = n, "update_fiber_channels reconciled");
                        }
                        Ok(())
                    }
                },
            ));
        }
    }

    // --- Group A-4: SSRI Contract Probe (every 30s) ---
    if let Some(ssri_client) = HttpSsriProbeClient::from_config(&cfg) {
        let ssri = Arc::new(ssri_client);
        let p = pool.clone();
        handles.push(spawn_periodic(
            "ssri_contract_probe",
            "ssri_contract_probe",
            Duration::from_secs(10),
            Duration::from_secs(30),
            shutdown_rx.clone(),
            lock_pool.clone(),
            None,
            move || {
                let p = p.clone();
                let ssri = Arc::clone(&ssri);
                async move {
                    let n = run_ssri_probe_step(&p, ssri.as_ref(), 20).await?;
                    if n > 0 {
                        tracing::info!(probed = n, "ssri_contract_probe completed");
                    }
                    Ok(())
                }
            },
        ));
    }

    // --- Group B-5: Unified 24h sliding windows (every 1h) + contract stats (every 6h) ---
    {
        let p = pool.clone();
        let c = cfg.clone();
        handles.push(spawn_periodic(
            "sliding_windows_h24",
            "sliding_windows_h24",
            Duration::from_secs(2 * 60),
            Duration::from_secs(3600),
            shutdown_rx.clone(),
            lock_pool.clone(),
            Some(Arc::clone(&heavy_db_sem)),
            move || {
                let p = p.clone();
                let c = c.clone();
                async move {
                    let u = refresh_udts_h24(&p).await?;
                    let tc = refresh_token_collections_h24(&p).await?;
                    let (tu, tcol) = refresh_missing_tags(&p, &c).await?;
                    tracing::info!(
                        udts_updated = u,
                        collections_updated = tc,
                        tagged_udts = tu,
                        tagged_collections = tcol,
                        "sliding_windows_h24 completed"
                    );
                    Ok(())
                }
            },
        ));
    }
    {
        let p = pool.clone();
        handles.push(spawn_periodic(
            "contracts_stats",
            "contracts_stats",
            Duration::from_secs(10 * 60),
            Duration::from_secs(6 * 3600),
            shutdown_rx.clone(),
            lock_pool.clone(),
            Some(Arc::clone(&heavy_db_sem)),
            move || {
                let p = p.clone();
                async move {
                    let c = refresh_contracts_stats(&p).await?;
                    tracing::info!(contracts_updated = c, "contracts_stats completed");
                    Ok(())
                }
            },
        ));
    }

    // --- Group B-6: DAO unclaimed compensation (1h) + average deposit time (6h) ---
    {
        let p = pool.clone();
        let c = cfg.clone();
        handles.push(spawn_periodic(
            "dao_unclaimed_compensation",
            "dao_unclaimed_compensation",
            Duration::from_secs(4 * 60),
            Duration::from_secs(3600),
            shutdown_rx.clone(),
            lock_pool.clone(),
            Some(Arc::clone(&heavy_db_sem)),
            move || {
                let p = p.clone();
                let c = c.clone();
                async move {
                    let (total, addrs) = refresh_unclaimed_compensation(&p, &c).await?;
                    tracing::info!(
                        total_unclaimed = %total,
                        depositors_updated = addrs,
                        "dao_unclaimed_compensation completed"
                    );
                    Ok(())
                }
            },
        ));
    }
    {
        let p = pool.clone();
        let c = cfg.clone();
        handles.push(spawn_periodic(
            "dao_average_deposit_time",
            "dao_average_deposit_time",
            Duration::from_secs(12 * 60),
            Duration::from_secs(6 * 3600),
            shutdown_rx.clone(),
            lock_pool.clone(),
            Some(Arc::clone(&heavy_db_sem)),
            move || {
                let p = p.clone();
                let c = c.clone();
                async move {
                    let n = refresh_average_deposit_time(&p, &c).await?;
                    tracing::info!(depositors_updated = n, "dao_average_deposit_time completed");
                    Ok(())
                }
            },
        ));
    }

    // --- Group B-7: Daily snapshots + cross-day forked_events repair (checked every 30m; idempotent per day!) ---
    {
        let p = pool.clone();
        let cfg = cfg.clone();
        handles.push(spawn_periodic(
            "daily_snapshots",
            "daily_snapshots",
            Duration::from_secs(6 * 60),
            Duration::from_secs(1800),
            shutdown_rx.clone(),
            lock_pool.clone(),
            Some(Arc::clone(&heavy_db_sem)),
            move || {
                let p = p.clone();
                let cfg = cfg.clone();
                async move {
                    let ds = run_daily_statistics_and_fork_repair(&p, &cfg).await?;
                    // A missing quantum migration must not block UDT or RGB++ snapshots.
                    let today = ckb_explorer_core::quantum::today();
                    match quantum::sync(&p, &cfg.net_mode, today, None).await {
                        Ok(0) => {}
                        Ok(saved) => tracing::info!(saved, "quantum snapshots completed"),
                        Err(err) => tracing::error!(error = ?err, "quantum snapshots failed"),
                    }
                    let uh = run_udt_hourly_statistics(&p).await?;
                    let rg = run_rgbpp_assets_statistics(&p).await?;
                    if ds > 0 || uh > 0 || rg > 0 {
                        tracing::info!(
                            daily_statistics = ds,
                            udt_hourly_statistics = uh,
                            rgbpp_assets_statistics = rg,
                            "daily_snapshots completed"
                        );
                    }
                    Ok(())
                }
            },
        ));
    }

    // Current adoption is served exclusively from Redis. Warm it at startup.
    if cfg
        .redis_url
        .as_deref()
        .is_some_and(|url| !url.trim().is_empty())
    {
        let p = pool.clone();
        let cfg = cfg.clone();
        handles.push(spawn_periodic(
            "quantum_current",
            "quantum_current",
            Duration::ZERO,
            Duration::from_secs(quantum::CURRENT_INTERVAL_SECS),
            shutdown_rx.clone(),
            lock_pool.clone(),
            Some(Arc::clone(&heavy_db_sem)),
            move || {
                let p = p.clone();
                let cfg = cfg.clone();
                async move {
                    let cache = ckb_explorer_core::cache::Cache::connect(&cfg.redis_url).await?;
                    quantum::refresh_current(&p, &cfg.net_mode, &cache).await
                }
            },
        ));
    } else {
        tracing::warn!("quantum_current disabled: REDIS_URL is unset");
    }

    // --- Group B-8: UDT holder allocations (10m), Bitcoin stats (30m aligned to :00/:30), MatViews & StatisticInfo (1h/4h) ---
    {
        let p = pool.clone();
        let cfg = cfg.clone();
        handles.push(spawn_periodic(
            "udt_holder_allocations",
            "udt_holder_allocations",
            Duration::from_secs(45),
            Duration::from_secs(600),
            shutdown_rx.clone(),
            lock_pool.clone(),
            Some(Arc::clone(&heavy_db_sem)),
            move || {
                let p = p.clone();
                let cfg = cfg.clone();
                async move {
                    let n = refresh_udt_holder_allocations(&p, &cfg).await?;
                    if n > 0 {
                        tracing::info!(updated = n, "udt_holder_allocations completed");
                    }
                    Ok(())
                }
            },
        ));
    }
    {
        let p = pool.clone();
        let now_secs = chrono::Utc::now().timestamp();
        let rem = now_secs.rem_euclid(1800) as u64;
        let aligned_delay = Duration::from_secs(if rem == 0 { 0 } else { 1800 - rem });
        handles.push(spawn_periodic(
            "bitcoin_statistics",
            "bitcoin_statistics",
            aligned_delay,
            Duration::from_secs(1800),
            shutdown_rx.clone(),
            lock_pool.clone(),
            Some(Arc::clone(&heavy_db_sem)),
            move || {
                let p = p.clone();
                async move {
                    refresh_bitcoin_statistics(&p).await?;
                    Ok(())
                }
            },
        ));
    }
    {
        let p = pool.clone();
        let cfg = cfg.clone();
        handles.push(spawn_periodic(
            "hourly_views_and_stats",
            "hourly_views_and_stats",
            Duration::from_secs(8 * 60),
            Duration::from_secs(3600),
            shutdown_rx.clone(),
            lock_pool.clone(),
            Some(Arc::clone(&heavy_db_sem)),
            move || {
                let p = p.clone();
                let cfg = cfg.clone();
                async move {
                    refresh_average_block_time_views(&p).await?;
                    refresh_statistic_info_hourly(&p, &cfg).await?;
                    tracing::info!("hourly_views_and_stats completed");
                    Ok(())
                }
            },
        ));
    }
    {
        let p = pool.clone();
        handles.push(spawn_periodic(
            "statistic_info_4h",
            "statistic_info_4h",
            Duration::from_secs(14 * 60),
            Duration::from_secs(4 * 3600),
            shutdown_rx.clone(),
            lock_pool.clone(),
            Some(Arc::clone(&heavy_db_sem)),
            move || {
                let p = p.clone();
                async move {
                    refresh_statistic_info_4h(&p).await?;
                    tracing::info!("statistic_info_4h completed");
                    Ok(())
                }
            },
        ));
    }

    // Wait for SIGINT/SIGTERM before starting the graceful shutdown drain deadline!
    let mut main_shutdown_rx = shutdown_rx;
    let _ = main_shutdown_rx.wait_for(|&v| v).await;

    // Wait up to 20s for in-flight tasks to finish cleanly, then abort stragglers
    // (dropping AdvisoryLockGuard detaches and closes any held PG lock sessions safely).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    for h in handles {
        let abort_handle = h.abort_handle();
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() || tokio::time::timeout(remaining, h).await.is_err() {
            abort_handle.abort();
        }
    }
    tracing::info!("ckb-explorer-rust worker exited cleanly");
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn spawn_periodic<F, Fut>(
    task_name: &'static str,
    lock_name: &'static str,
    initial_delay: Duration,
    period: Duration,
    mut shutdown_rx: watch::Receiver<bool>,
    lock_pool: PgPool,
    heavy_sem: Option<Arc<Semaphore>>,
    f: F,
) -> tokio::task::JoinHandle<()>
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<()>> + Send,
{
    tokio::spawn(async move {
        let start = tokio::time::Instant::now() + initial_delay;
        let mut interval = tokio::time::interval_at(start, period);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            if *shutdown_rx.borrow() {
                break;
            }
            tokio::select! {
                _ = shutdown_rx.changed() => break,
                _ = interval.tick() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                    let _permit = if let Some(ref sem) = heavy_sem {
                        tokio::select! {
                            _ = shutdown_rx.changed() => break,
                            p = sem.acquire() => match p {
                                Ok(permit) => Some(permit),
                                Err(_) => break,
                            },
                        }
                    } else {
                        None
                    };
                    let res = try_with_task_lock(&lock_pool, lock_name, &f).await;
                    if let Err(err) = res {
                        tracing::error!(task = task_name, error = %format!("{err:#}"), "periodic worker task failed");
                    }
                }
            }
        }
    })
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

use anyhow::Context;
use ckb_explorer_core::{db, quantum, Config};
use std::env;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut args = env::args().skip(1);
    let cmd = args.next().unwrap_or_else(|| "api".into());
    match cmd.as_str() {
        "api" => ckb_explorer_api::serve().await,
        "quantum-backfill" => {
            let days = args
                .next()
                .map(|n| n.parse::<u32>())
                .transpose()
                .context("days must be a positive integer")?
                .unwrap_or(30);
            anyhow::ensure!(days > 0 && args.next().is_none(), "usage: quantum-backfill [positive days]");
            let cfg = Config::default();
            let pool = db::connect_with_options(
                &cfg.database_url,
                cfg.db_max_connections,
                cfg.db_statement_timeout_ms,
            )
            .await
            .context("cannot connect to DATABASE_URL")?;
            let today = quantum::today();
            let saved =
                ckb_explorer_worker::quantum::sync(&pool, &cfg.net_mode, today, Some(days)).await?;
            println!(
                "{}: stored {saved} quantum snapshots before {today} (UTC+8)",
                cfg.net_mode
            );
            if saved < days as usize {
                eprintln!("Skipped {} days without daily supply or complete indexing", days as usize - saved);
            }
            Ok(())
        }
        "poolsyncer" => ckb_explorer_syncer::run_pool_syncer().await,
        "blocksyncer" => ckb_explorer_syncer::run_block_syncer().await,
        "worker" => ckb_explorer_worker::run_worker().await,
        other => anyhow::bail!(
            "unknown command {other:?}; supported commands: api, poolsyncer, blocksyncer, worker, quantum-backfill"
        ),
    }
}

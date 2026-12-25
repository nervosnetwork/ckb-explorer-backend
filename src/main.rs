use anyhow::Context;
use ckb_explorer_core::{db, quantum, Config};
use std::env;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut args = env::args().skip(1);
    let cmd = args.next().unwrap_or_else(|| "api".into());
    match cmd.as_str() {
        "api" => ckb_explorer_api::serve().await,
        "quantum-snapshot" | "quantum-backfill" => {
            let backfill = if cmd == "quantum-backfill" {
                let days = args
                    .next()
                    .map(|n| n.parse::<u32>())
                    .transpose()
                    .context("days must be a positive integer")?
                    .unwrap_or(30);
                anyhow::ensure!(days > 0, "days must be positive");
                Some(days)
            } else {
                None
            };
            anyhow::ensure!(
                args.next().is_none(),
                "usage: quantum-snapshot | quantum-backfill [days]"
            );
            let cfg = Config::default();
            let pool = db::connect_with_options(
                &cfg.database_url,
                cfg.db_max_connections,
                cfg.db_statement_timeout_ms,
            )
            .await
            .context("cannot connect to DATABASE_URL")?;
            let today = quantum::today();
            let saved = quantum::sync(&pool, &cfg.net_mode, today, backfill).await?;
            println!(
                "{}: stored {saved} quantum snapshots before {today} (UTC+8)",
                cfg.net_mode
            );
            if let Some(days) = backfill {
                let skipped = days as usize - saved;
                if skipped > 0 {
                    eprintln!("Skipped {skipped} days without daily circulating supply");
                }
            }
            Ok(())
        }
        other => anyhow::bail!(
            "unknown command {other:?}, expected api, quantum-snapshot or quantum-backfill"
        ),
    }
}

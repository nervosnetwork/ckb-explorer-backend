use std::env;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cmd = env::args().nth(1).unwrap_or_else(|| "api".into());
    match cmd.as_str() {
        "api" => ckb_explorer_api::serve().await,
        "poolsyncer" => ckb_explorer_syncer::run_pool_syncer().await,
        "blocksyncer" => ckb_explorer_syncer::run_block_syncer().await,
        "worker" => ckb_explorer_worker::run_worker().await,
        other => anyhow::bail!(
            "unknown command {other:?}; supported commands: api, poolsyncer, blocksyncer, worker"
        ),
    }
}

# ckb-explorer-rust

A Rust rewrite of [ckb-explorer](https://github.com/nervosnetwork/ckb-explorer) with
**100% external API and PostgreSQL schema compatibility** (Phase 0–2 complete, Phase 3/4 pending).

## Layout

```text
Cargo.toml                     # workspace (root binary: ckb-explorer-rust)
src/main.rs                    # CLI: api, poolsyncer, blocksyncer, worker, quantum-backfill
config/                        # Bundled mainnet/testnet network settings
crates/core/                   # Config, PG row mapping, Redis/memory cache, external-service traits/clients
crates/api/                    # Axum V1/V2 API (see docs/route-inventory.md)
tests/parity/                  # Parity diff runner, Nginx shadow sidecar, seed.sql, cases.txt
scripts/setup-test-db.sh       # throwaway PG cluster + structure.sql + seed.sql
docs/
  2026-12-11-rust-rewrite-plan.md
  route-inventory.md
  deployment.md
```

## Run

```bash
REDIS_URL='redis://127.0.0.1:6379/1' \
DATABASE_URL='postgres://postgres@127.0.0.1:55432/ckb_explorer_test?host=/tmp' \
  cargo run --bin ckb-explorer-rust -- api
# listens on $PORT (default 3000)
```

Set the same `REDIS_URL` for the API and worker. The quantum backfill only needs PostgreSQL.

## Quantum adoption

Both networks expose current adoption at `/api/v2/quantum_stats`, daily snapshots at
`/api/v2/quantum_stats/history` and address details at `/api/v2/quantum_stats/address/{address}`.
The worker refreshes current adoption on startup and every 10 minutes. The API
reads the cached result and returns 503 until it is available.
See the [database setup and worker schedule](docs/deployment.md#quantum-adoption)
before enabling historical queries. Each indexed network uses its own database.

## Test

```bash
cargo test --workspace

# PG-backed contract tests (needs scripts/setup-test-db.sh first):
scripts/setup-test-db.sh
TEST_DATABASE_URL='postgres://postgres@127.0.0.1:55432/ckb_explorer_test?host=/tmp' \
  cargo test -p ckb-explorer-api --test pg_contract -- --ignored
TEST_DATABASE_URL='postgres://postgres@127.0.0.1:55432/ckb_explorer_test?host=/tmp' \
  cargo test -p ckb-explorer-api --test quantum -- --include-ignored
```

## Live parity diff vs Rails (optional, needs a running Rails)

```bash
cargo run -p parity --bin parity-diff -- --rails http://127.0.0.1:3000 --rust http://127.0.0.1:3001 --cases tests/parity/cases.txt
cargo run -p parity --bin diff-sidecar -- --rails http://127.0.0.1:3000 --rust http://127.0.0.1:3001 --port 4000
```

The sidecar never replays DB-writing requests (portfolio sessions/addresses/user,
Fiber peers, UDT/UDT-verification updates): those are only logged as
`{"write_only":true,...}` JSON lines on stdout (e.g. pipe collected logs to `jq -r 'select(.write_only) | "\(.method) \(.path)"' | sort | uniq -c`
shows which write endpoints real traffic actually uses), so mirrored write traffic
cannot cause duplicate side effects.

The sidecar binds to `127.0.0.1` by default; use `--bind 0.0.0.0` for a
standalone Kubernetes Pod. Container images are built from the `api` and
`diff-sidecar` targets of `Dockerfile` and published to GHCR by GitHub Actions.
The API image includes both network settings files; select the network using
`CKB_NET_MODE=mainnet` or `CKB_NET_MODE=testnet` without mounting a settings volume.

See `docs/deployment.md` for the full deployment guide (build, configuration, systemd, Nginx shadow mirroring, rollout/rollback), and `docs/2026-12-11-rust-rewrite-plan.md` for the Nginx `mirror` configuration.

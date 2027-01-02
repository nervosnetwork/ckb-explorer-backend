# Deployment Guide

This guide covers deploying the Rust API (`ckb-explorer-rust api`) next to the
existing Rails service for shadow comparison, and later cutover. Both read and
write the shared PostgreSQL schema and Redis instance. For installations without
the Rails #2964 table, [create it before serving quantum history](#quantum-adoption).

## Architecture during shadow deployment

```text
client ──▶ Nginx ──primary──▶ Rails (serves the user)
              │
              └── mirror (sampled, async) ──▶ diff-sidecar
                                                ├─▶ replays to Rails +
                                                │   Rust and compares
                                                └─▶ write requests:
                                                    log only, never replayed
```

User traffic is always served by Rails during the shadow phase. Write
requests mirrored to the sidecar are only recorded (as `write_only` JSON lines
on stdout); they are never replayed to either backend, so mirroring them
cannot cause duplicate side effects (DB writes, verification emails).

## 1. Build

```bash
cargo build --release                                   # API binary: target/release/ckb-explorer-rust
cargo build --release -p parity --bin diff-sidecar      # shadow comparison sidecar
```

For containers, the multi-stage `Dockerfile` provides two independent runtime
images:

```bash
docker build --target api -t ckb-explorer-rust:local .
docker build --target diff-sidecar -t ckb-explorer-diff-sidecar:local .
```

The GitHub Actions workflow builds both images for `linux/amd64` and
`linux/arm64`, validates pull requests without publishing, and publishes to
GHCR on pushes to `main` and version tags. Image names in this repository:

- `ghcr.io/nervosnetwork/ckb-explorer-backend`
- `ghcr.io/nervosnetwork/ckb-explorer-backend-diff-sidecar`

Use a `sha-<commit>` tag or a digest for deployments; `latest` follows `main`.
Package visibility is controlled in GHCR. The API image uses `/app` as its
working directory and includes `config/settings.mainnet.yml` and
`config/settings.testnet.yml`. Set `CKB_NET_MODE` to `mainnet` or `testnet`;
no settings volume is required for the bundled configuration. Inject deployment
configuration and secrets as environment variables. If custom settings are
needed to match the deployed Rails version, mount the corresponding file at
`/app/config/settings.<CKB_NET_MODE>.yml`. The API listens on port 3001 by
default in the image. The sidecar
image binds to `0.0.0.0:4000` by default; both images run as a non-root user.
For binary deployments, the systemd example below still applies.

## 2. Server layout

```
/opt/ckb-explorer-rust/
├── ckb-explorer-rust            # release binary
├── .env                         # secrets, chmod 600, never commit
└── config/
    └── settings.mainnet.yml     # or settings.testnet.yml, from this repo
```

The settings file is **required**. The binary loads legacy settings from
relative paths (`config/settings.yml`, `config/settings/<RAILS_ENV>.yml`,
`config/settings.<CKB_NET_MODE>.yml`, falling back to `../ckb-explorer/...`).
For standalone binary deployments, copy the appropriate bundled network file
from this repository into the working directory (and any additional settings
files required by the deployed Rails instance). Missing files do not crash the
process, but settings-derived behaviour (special addresses, lock-script tags)
will silently fall back to empty values.

The bundled network files are copied from the [Rails Explorer reference
commit](https://github.com/nervosnetwork/ckb-explorer/tree/11b81330ef97a6f72c784a70dc8ce156ad565b9d/config).
Keep them in sync with the Rails configuration used for parity testing.

Do **not** run `tests/parity/seed.sql` or `scripts/setup-test-db.sh` in
production — those are for local test databases only.

## 3. Environment variables

See [`.env.example`](../.env.example) for the complete template of all supported variables.

```bash
# Database (same PostgreSQL as Rails; use a read-only user during shadow phase)
DATABASE_URL=postgres://user:pass@db-host:5432/ckb_explorer
# Optional DB guardrails (defaults: 10 connections, 15000ms statement timeout; 0 disables timeout)
# DB_MAX_CONNECTIONS=10
# DB_STATEMENT_TIMEOUT_MS=15000

# Required. Startup fails if REDIS_URL is missing or Redis is unreachable
# (in-process memory cache is disabled). All keys are prefixed with `ckb_explorer_rust:`.
REDIS_URL=redis://redis-host:6379/1

# Logging (defaults: LOG_FORMAT=json, ANSI disabled; set LOG_FORMAT=text for plain text)
# LOG_FORMAT=json
# LOG_ANSI=false
# RUST_LOG=info,sqlx::query=warn

PORT=3001                        # internal only; Nginx proxies to it
CKB_NET_MODE=mainnet
RAILS_ENV=production
# Optional extra CORS origins (comma-separated exact origins or /regex/, matching Rails)
# PARTNER_DOMAINS="/localhost:\d*/"

# External services used by read/write endpoints
CKB_NODE_URL=http://localhost:8114
# CKB_WS_URL=http://localhost:28114        # poolsyncer (Phase 3), not needed for the API
DAS_INDEXER_URL=https://indexer-basic.da.systems/v1/
COTA_AGGREGATOR_URL=<production value>
BITCOIN_NODE_URL=<production value>
FIBER_NODE_URL=<production value>
SSRI_URL=<production value>

# Only needed to actually deliver UDT verification emails
# SMTP_ADDRESS=...  SMTP_PORT=587  SMTP_USER=...  SMTP_PASSWORD=...  SMTP_FROM=noreply@nervos.org
```

Notes:

- If the PostgreSQL connection fails at startup, the process logs a warning
  and continues **without a database** (endpoints return empty/404). Check the
  journal right after startup if responses look empty.

## 4. Run with systemd

```ini
# /etc/systemd/system/ckb-explorer-rust.service
[Unit]
Description=CKB Explorer Rust API
After=network.target

[Service]
WorkingDirectory=/opt/ckb-explorer-rust
EnvironmentFile=/opt/ckb-explorer-rust/.env
Environment=RUST_LOG=info
ExecStart=/opt/ckb-explorer-rust/ckb-explorer-rust api
Restart=always
RestartSec=3
User=ckb-explorer

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now ckb-explorer-rust
sudo journalctl -u ckb-explorer-rust -f
```

### Quantum adoption

Use a separate database per network. Set `CKB_NET_MODE` to `mainnet` or
`testnet` and use the matching `DATABASE_URL` for both the API and the worker.
The job reads indexed blocks, cells and chart data from the existing Explorer
database. The indexer and the producer of `daily_statistics` must keep running.

From the repository root, apply the idempotent equivalent of the
[Rails migration](https://github.com/nervosnetwork/ckb-explorer/blob/5474c0ed8d8252c24d97900a78be7ef293c734f4/db/migrate/20261210120000_create_quantum_statistics.rb)
with a database owner account. Then run the backfill with the job account,
which needs read access, write access to `quantum_statistics` and permission
to use its ID sequence. The API can serve these endpoints with read access.

```bash
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -1 -f scripts/quantum-statistics.sql
ckb-explorer-rust quantum-backfill 90
ckb-explorer-rust worker
```

`quantum-backfill [days]` rebuilds the last N completed UTC+8 days (default 30).
It skips dates without a daily circulating supply or a fully indexed day. Each upsert uses a single
database transaction and the date is unique. A cell spent exactly at midnight
counts towards the previous day. A cell created at midnight counts from the new day.

Configure the worker and API with the same Redis database (`REDIS_URL`) and
`CKB_NET_MODE`. Start the worker first. Its `quantum_current` task runs at startup
and every 10 minutes, even without API traffic. It reads the indexed tip, supply
and live cells in one PostgreSQL snapshot and publishes the JSON response to
`ckb_explorer_rust:quantum_stats/current/v3/<network>`. Without `REDIS_URL` the
worker skips this task and logs a warning.

The worker checks quantum history every 30 minutes in `daily_snapshots`,
after daily supply generation and fork repair. Run one worker per network.
No separate timer is needed. The first run fills gaps from the earliest snapshot
or the last 30 days, whichever covers more time. Later runs also recompute dates
affected by changes in supply or newer `forked_events`. Missing supply and days
beyond the indexed tip are retried on the next pass. Use `quantum-backfill` to
force a rebuild even when the source supply has not changed.

Verify the three GET endpoints under `/api/v2/quantum_stats` on each network.

- The current response includes the indexed block number and a timestamp.
  The API only reads Redis. A failed refresh or an empty block table leaves
  the last successful value in place until its 30-minute TTL expires. If the
  key is missing or Redis cannot be read, the endpoint returns HTTP 503.
- `/history?range=30d` returns ascending daily snapshots, cached for five
  minutes. The server cache key changes when backfills update the rows.
- `/address/{address}` checks that network's address and reads live cells
  directly. Its DAO deposit excludes withdrawing cells. Both phases contribute
  to adoption. Only distinct addresses with positive capacity count.

Amounts are decimal strings in shannons and the ratio is a fraction rounded
to 12 decimal places. For comparison with the Rails PR use the parity runner
with `--cases tests/parity/quantum-cases.txt`. The contract test in
`crates/api/tests/quantum.rs` also covers the current response, whose timestamp
depends on when the cache was populated.

## 5. Run the diff sidecar

```bash
/opt/ckb-explorer-rust/diff-sidecar \
  --rails http://127.0.0.1:3000 \
  --rust  http://127.0.0.1:3001 \
  --port 4000 \
  --timeout-ms 15000 \
  --summary-secs 60
```

- On startup, emits a JSON line (`"event": "startup"`) with listen address,
  upstream URLs, timeout, and summary interval.
- Mirrored read requests are replayed concurrently to Rails and Rust;
  mismatches (`"event": "diff"`) and upstream failures/timeouts
  (`"event": "replay_error"`) are emitted as JSON lines on stdout.
- Every `--summary-secs` seconds (default `60`), emits an `"event": "summary"`
  JSON line with window and cumulative counts (`total`, `replayed`, `matched`,
  `diffed`, `failed`, `write_skipped`, `match_rate_pct`) plus Rails/Rust avg and
  max latencies.
- Mirrored **write** requests are never replayed; a single
  `{"method": "...", "path": "...", "write_only": true}` JSON line is emitted
  instead. For Kubernetes, deploy the sidecar independently with a ClusterIP
  Service on port 4000. The bare binary accepts `--bind 0.0.0.0`; the container
  entrypoint already supplies it. Set `--rails` and `--rust` to the respective
  internal Service URLs (not localhost for separate Pods).

  Example container arguments for separate Kubernetes Services:

  ```yaml
  args:
    - --rails
    - http://ckb-explorer-api:3000
    - --rust
    - http://ckb-explorer-rust-api:3001
    - --port
    - "4000"
  ```

- Collect stdout with the existing Kubernetes logging pipeline (e.g. Vector).
  No persistent volume is required for the sidecar. Restrict access to the
  internal Service and to the logs, which can include request paths and
  response differences. Example log queries (replace the Deployment name):

  ```bash
  kubectl logs deploy/ckb-explorer-diff-sidecar | jq -r 'select(.write_only) | "\(.method) \(.path)"' | sort | uniq -c | sort -nr
  kubectl logs deploy/ckb-explorer-diff-sidecar | jq -r 'select(.diffs) | .path' | sort | uniq -c | sort -nr
  kubectl logs -f deploy/ckb-explorer-diff-sidecar
  ```

## 6. Nginx shadow configuration (excerpt)

```nginx
http {
    upstream rails_backend { server 127.0.0.1:3000; }
    upstream rust_backend  { server 127.0.0.1:3001; }
    upstream diff_sidecar  { server 127.0.0.1:4000; }

    # Start at 1%, ramp to 5% -> 100% per route batch once clean.
    split_clients "${request_id}" $mirror_enabled {
        1%      1;
        *       0;
    }

    server {
        listen 80;

        location /api/ {
            mirror /_mirror;
            mirror_request_body on;   # needed so POST bodies reach the sidecar
            proxy_pass http://rails_backend;
            proxy_set_header Host $host;
        }

        location = /_mirror {
            internal;
            if ($mirror_enabled = 0) { return 204; }

            proxy_pass http://diff_sidecar$request_uri;
            proxy_pass_request_headers on;
            proxy_set_header Host $host;
            proxy_connect_timeout 500ms;
            proxy_read_timeout 5s;
        }

        location / {
            proxy_pass http://rails_backend;
            proxy_set_header Host $host;
        }
    }
}
```

No write-path exclusions are needed in Nginx: the sidecar itself decides
(replay for reads, log-only for writes).

## 7. Verification checklist

```bash
curl http://127.0.0.1:3001/
# {"message":"Please read more API info at https://github.com/nervosnetwork/ckb-explorer/"}

curl -H 'Content-Type: application/vnd.api+json' \
     -H 'Accept: application/vnd.api+json' \
     'http://127.0.0.1:3001/api/v1/blocks?page=1&page_size=10'

curl -H 'Content-Type: application/vnd.api+json' \
     -H 'Accept: application/vnd.api+json' \
     'http://127.0.0.1:3001/api/v1/blocks/download_csv' | head -3
```

Then inspect the collected sidecar logs for sustained real differences over 24h per
route batch (absence of differences alone does not prove successful replay) before cutting that batch over by changing its `proxy_pass` to
`rust_backend` (rollback: revert the line and `nginx -s reload`). For progressive percentage-based read traffic cutover while keeping continuous 1% shadow diffing active (and keeping write endpoints on Rails), see [canary-traffic-migration.md](canary-traffic-migration.md).

Off-line spot checks against a running Rails instance are also available:

```bash
cargo run -p parity --bin parity-diff -- \
  --rails http://127.0.0.1:3000 --rust http://127.0.0.1:3001 \
  --cases tests/parity/cases.txt
```

## 8. Updates and rollback

- Update: rebuild (`cargo build --release`), replace the binary,
  `sudo systemctl restart ckb-explorer-rust`.
- Rollback (shadow): remove/raise the mirror sample to 0%
  (`$mirror_enabled`), stop the Rust service and sidecar. No data rollback is
  needed because shadow traffic never writes through Rust.
- Rollback (after cutover of a route batch): point that location back to
  `rails_backend` and reload Nginx.

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| `415`/`406` errors from Rust | Client did not send `Content-Type`/`Accept: application/vnd.api+json` (required for all V1 endpoints except `market_data` and `external/stats`) |
| Empty lists / unexpected 404s everywhere | PostgreSQL unreachable at startup (process continues without DB — check journal for `postgres connect failed`) |
| `is_special` always false, missing lock-script tags | `config/settings.*.yml` not found from the working directory |
| Sidecar process exits immediately with a routing panic | Old binary built before the wildcard-route fix — rebuild from current `main` |

# Worker & Scheduler Migration Guide (Ruby Sidekiq + Rufus → Rust)

This guide explains how to retire the legacy Ruby `worker` (Sidekiq) and `scheduler` (`rufus-scheduler`) processes and cut over to the single Rust `worker` process (`ckb-explorer-rust worker`), completing full Ruby retirement on Testnet and Mainnet.

---

## 1. Overview & Architecture

The Rust `worker` runs inside the **same Docker image** (`ghcr.io/nervosnetwork/ckb-explorer-backend`) via `args: ["worker"]` and replaces **both** `ckb-explorer-worker` and `ckb-explorer-scheduler` with:

- **Zero Sidekiq & zero Redis job queue dependency**: External RPC loops track durable block/ID cursors in an additive PostgreSQL table (`sync_watermarks`, auto-created on startup with zero impact on legacy Rails tables).
- **Per-task non-blocking PostgreSQL advisory locks (`overlap: false`)**: Every periodic/polling task acquires its own `rust_worker:<task_name>` advisory lock so concurrent runs never overlap.
- **8 Focused Task Groups**:
  - **Group A — External Slow-RPC Async Loops** (auto-enabled when their respective URL env var is set):
    1. **Bitcoin / RGB++**: Block cursor loop (every 3s, 10 blocks/batch; Mainnet Bitcoin RPC + Testnet Signet fallback) + `BitcoinVoutSpentChecker` (every 2h via Unisat API, durable PG cursor).
    2. **CoTA**: Block cursor loop (every 5s; backs off 60s when `COTA_AGGREGATOR_URL` lags behind tip).
    3. **Fiber Graph**: `FiberGraphDetect` (every 4h with `paranoia` soft-delete + `fiber_statistics`) + `UpdateFiberChannel` (every 1h SQL reconciliation against `cell_outputs_dead`).
    4. **SSRI Contract Probe**: Polls newly discovered `contracts` every 30s (`SSRI_URL`) + retroactive `udts`/`udt_accounts`/`cell_outputs` backfill.
  - **Group B — Periodic Aggregations & Reports**:
    5. **24h Sliding Windows & Contract Stats**: `sliding_windows_h24` (every 1h: `udts.h24_ckb_transactions_count`, `token_collections.h24_ckb_transactions_count`) + `contracts_stats` (every 6h: `contracts.{h24_ckb_transactions_count, addresses_count, referring_cells_count, total_referring_cells_capacity, ckb_transactions_count}`).
    6. **DAO Time-Accruing Metrics**: `dao_contracts.unclaimed_compensation` & `addresses.unclaimed_compensation` (every 1h), `addresses.average_deposit_time` (every 6h).
    7. **Daily Snapshots & Cross-Day Fork Repair** (checked every 30m, idempotent per Beijing UTC+8 day): `daily_statistics` (all 34 active columns + pending `forked_events` repair), [`quantum_statistics`](deployment.md#quantum-adoption), `udt_hourly_statistics`, `rgbpp_assets_statistics`.
    8. **Materialized Views & Remaining Caches**: [`quantum_current`](deployment.md#quantum-adoption) (on startup and every 10m), `udt_holder_allocations` (every 10m; PG-driven + optional Redis drain), `bitcoin_statistics` (every 30m), `average_block_time_by_hour` & `rolling_avg_block_time` materialized views (every 1h), `statistic_infos` (`blockchain_info` & `transaction_fee_rates` every 1h; `address_balance_ranking` & `last_n_days_transaction_fee_rates` every 4h).

---

## 2. Required & Optional Environment Variables

| Variable | Required | Notes |
|---|---|---|
| `DATABASE_URL` | **Yes** | Read-write PostgreSQL URL |
| `CKB_NODE_URL` | **Yes** | Used for `statistic_infos.blockchain_info` |
| `CKB_NET_MODE` | **Yes** | `mainnet` or `testnet` |
| `BITCOIN_NODE_URL` | Optional | Enables Bitcoin/RGB++ detection |
| `BITCOIN_SIGNET_NODE_URL` / `BITCOIN_SIGNET_USER` / `BITCOIN_SIGNET_PASS` | Optional | Testnet Signet fallback before `BITCOIN_NODE_URL` |
| `UNISAT_MAINNET_HOST` / `UNISAT_MAINNET_TOKEN` | Optional | Enables Mainnet `BitcoinVoutSpentChecker` |
| `UNISAT_TESTNET_HOST` / `UNISAT_TESTNET_TOKEN` / `UNISAT_SIGNET_HOST` / `UNISAT_SIGNET_TOKEN` | Optional | Enables Testnet4 (`https://open-api-testnet4.unisat.io`) / Signet `BitcoinVoutSpentChecker` |
| `BITCOIN_VOUT_SPENT_MIN_ID` | Optional | Default `0`. Floor for `BitcoinVoutSpentChecker` (`bitcoin_vouts.id > min_id`, including cursor wrap-around) so testnet can permanently skip retired Bitcoin Testnet3 vouts while preserving historical DB rows |
| `COTA_AGGREGATOR_URL` | Optional | Enables CoTA block cursor loop |
| `FIBER_NODE_URL` | Optional | Enables both Fiber Graph tasks (`fiber_graph_detect` + `update_fiber_channels`); omit to disable Fiber graph collection completely while keeping on-chain Fiber tx tags |
| `SSRI_URL` | Optional | Enables SSRI contract probe & backfill |
| `REDIS_URL` | Required for current quantum statistics | Use the same Redis database as the API. Also used to drain the legacy `udt_holder_allocation` set. |
| `DB_MAX_CONNECTIONS` | Optional | Work pool size (clamped to min `16`), plus a dedicated `16`-connection advisory-lock pool (up to `32` total PG connections by default) |

---

## 3. Kubernetes Deployment Manifest

Run **1 replica** with `strategy.type: Recreate`:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: ckb-explorer-rust-worker
  namespace: explorer-testnet # or explorer-mainnet
spec:
  replicas: 1
  strategy:
    type: Recreate
  selector:
    matchLabels:
      app: ckb-explorer-rust-worker
  template:
    metadata:
      labels:
        app: ckb-explorer-rust-worker
    spec:
      terminationGracePeriodSeconds: 60
      containers:
        - name: ckb-explorer-rust-worker
          image: ghcr.io/nervosnetwork/ckb-explorer-backend:sha-<commit>
          args: ["worker"]
          envFrom:
            - configMapRef:
                name: ckb-explorer-config
            - secretRef:
                name: ckb-explorer-secrets
          env:
            - name: CKB_NET_MODE
              value: "testnet" # or "mainnet"
            - name: RAILS_ENV
              value: "production"
            - name: LOG_FORMAT
              value: "json"
            - name: RUST_LOG
              value: "info,sqlx::query=warn"
            - name: DB_MAX_CONNECTIONS
              value: "16"
          resources:
            requests:
              cpu: "100m"
              memory: "128Mi"
            limits:
              cpu: "1000m"
              memory: "512Mi"
```

---

## 4. Full Cutover Procedure (Testnet → Mainnet → Ruby Retirement)

### Step 1: Stop Remaining Legacy Ruby Deployments

```bash
kubectl -n explorer-testnet scale deployment/ckb-explorer-blocksyncer --replicas=0
kubectl -n explorer-testnet scale deployment/ckb-explorer-worker --replicas=0
kubectl -n explorer-testnet scale deployment/ckb-explorer-scheduler --replicas=0
```

### Step 2: Start Rust `blocksyncer` & `worker`

```bash
kubectl apply -f k8s/ckb-explorer-rust-blocksyncer.yaml
kubectl apply -f k8s/ckb-explorer-rust-worker.yaml
```

> On first startup, `sync_watermarks` automatically initializes `bitcoin_transaction_detect` and `cota_fetch` from the latest already-imported block in PostgreSQL so no historical re-scan occurs.

### Step 3: Verify Health & Data Freshness (3–7 Days Testnet Soak)

1. Confirm `ckb-explorer-rust-blocksyncer` advances blocks smoothly and updates `epoch_statistics` on epoch boundaries.
2. Confirm `ckb-explorer-rust-worker` logs clean completions for:
   - `sliding_windows_h24`, `contracts_stats`, `dao_unclaimed_compensation`, `hourly_views_and_stats`, `statistic_info_4h`
   - `daily_snapshots` (next day's `daily_statistics`, `udt_hourly_statistics`, `rgbpp_assets_statistics` on `/charts`)
   - `bitcoin_detect`, `cota_fetch`, `fiber_graph_detect`, `ssri_contract_probe`
3. Verify `/charts`, `/nervosdao`, `/tokens`, `/scripts`, and RGB++/Fiber pages show fresh live data.

### Step 4: Cut Over Mainnet & Decommission Legacy Ruby + Persistent Redis

After Testnet soaks cleanly:
1. Repeat Steps 1–3 in `explorer-mainnet`.
2. After 7 days of clean Mainnet soak:
   - Delete legacy Ruby Deployments (`ckb-explorer-blocksyncer`, `ckb-explorer-worker`, `ckb-explorer-scheduler`) and remove the `/sidekiq` ingress route.
   - Reconfigure Redis as a pure ephemeral cache (`maxmemory-policy allkeys-lru`, disable AOF/RDB persistence) — zero job queues remain in Redis.

---

## 5. Rollback Procedure (< 1 Minute, Zero Data Loss)

```bash
kubectl -n explorer-mainnet scale deployment/ckb-explorer-rust-blocksyncer --replicas=0
kubectl -n explorer-mainnet scale deployment/ckb-explorer-rust-worker --replicas=0
kubectl -n explorer-mainnet scale deployment/ckb-explorer-blocksyncer --replicas=1
kubectl -n explorer-mainnet scale deployment/ckb-explorer-worker --replicas=1
kubectl -n explorer-mainnet scale deployment/ckb-explorer-scheduler --replicas=1
```

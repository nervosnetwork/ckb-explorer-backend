# PoolSyncer Deployment & Migration Guide (Optional)

> **Production Note**: Legacy Ruby `poolsyncer` (`lib/websocket.rb`) was already decommissioned in production (`explorer-mainnet` and `explorer-testnet`). Deploying Rust `poolsyncer` is **optional** — enable it only if you want to re-enable mempool pending/rejected transaction indexing (`/api/v2/pending_transactions`, `/api/v1/address_pending_transactions`, and `confirmation_time` tracking).

This guide explains how to deploy the Rust `poolsyncer` (`ckb-explorer-rust poolsyncer`) — and, if any legacy Ruby `poolsyncer` instance is still running in a custom environment, how to replace it cleanly.

---

## 1. Overview & Compatibility Guarantees

The Rust `poolsyncer` is bundled in the **same Docker image** as the Rust API (`ghcr.io/nervosnetwork/ckb-explorer-backend`), invoked with the `poolsyncer` subcommand (`args: ["poolsyncer"]`).

Key guarantees during transition alongside the legacy Ruby `blocksyncer`:

- **1:1 PostgreSQL schema compatibility**: Writes to the exact same tables and partitions (`ckb_transactions_pending`, `ckb_transactions_rejected`, `cell_outputs_pending`, `cell_outputs_rejected`, `cell_data`, `cell_inputs`, `cell_dependencies`, `witnesses`, `header_dependencies`, `lock_scripts`, `type_scripts`, `addresses`, `account_books`, `reject_reasons`). No database migration is required.
- **Exact `"CkbSyncer"` advisory lock parity**: Acquires the same 2-argument PostgreSQL session advisory lock (`pg_try_advisory_lock(1502562321, prefix)`) used by Ruby `with_advisory_lock 4.6.0`, keeping `poolsyncer` mutually exclusive with Ruby `blocksyncer`.
- **No Redis dependency**: `poolsyncer` does not require `REDIS_URL` (SSRI contract code hashes are refreshed directly from the `ssri_contracts` PostgreSQL table every 5 minutes).
- **Drop-in `CKB_WS_URL` support**: Legacy `http://` and `https://` URLs used by Ruby's `Async::HTTP` client are automatically normalized to `ws://` and `wss://`.
- **Improvements over Ruby `poolsyncer`**:
  - Automatic exponential-backoff reconnect (`1s → 30s`) + 30s WebSocket `Ping` keepalive.
  - Subscribes to both `new_transaction` and `rejected_transaction` (real-time rejection marking + `reject_reasons` persistence).
  - Micro-batched ingestion (up to 100 txs or 100ms) and graceful `SIGTERM` drain.
  - Built-in hourly garbage collection of `rejected` transactions older than 4 hours (replacing `CleanRejectedTxWorker`).

---

## 2. Required Environment Variables

| Variable | Required | Default | Notes |
|---|---|---|---|
| `DATABASE_URL` | **Yes** | — | Read-write PostgreSQL URL (same DB as `blocksyncer` and `api`) |
| `CKB_WS_URL` | **Yes** | `http://localhost:28114` | CKB node WebSocket endpoint (`ws://`, `wss://`, `http://`, or `https://`) |
| `CKB_NET_MODE` | **Yes** | `mainnet` | `mainnet` or `testnet` (selects bundled `/app/config/settings.<mode>.yml` and bech32m address HRP `ckb`/`ckt`) |
| `WITH_ADVISORY_LOCK_PREFIX` | No | `0` | Only set if your legacy Ruby deployment sets `WITH_ADVISORY_LOCK_PREFIX` (must match Ruby so both lock the same key) |
| `DB_MAX_CONNECTIONS` | No | `10` | Minimum 4 connections recommended (`poolsyncer` uses at most 2 concurrently) |
| `RUST_LOG` | No | `info,sqlx::query=warn` | Tracing filter |
| `LOG_FORMAT` | No | `json` | `json` (for OpenObserve) or `text` |

> `REDIS_URL`, `PORT`, `CKB_NODE_URL`, and SMTP/external service env vars are **not** used by `poolsyncer`.

---

## 3. Kubernetes Deployment Manifest

Run **exactly 1 replica** with `strategy.type: Recreate` so only one `poolsyncer` WebSocket consumer is active at a time.

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: ckb-explorer-rust-poolsyncer
  namespace: explorer-testnet # or explorer-mainnet
spec:
  replicas: 1
  strategy:
    type: Recreate
  selector:
    matchLabels:
      app: ckb-explorer-rust-poolsyncer
  template:
    metadata:
      labels:
        app: ckb-explorer-rust-poolsyncer
    spec:
      terminationGracePeriodSeconds: 30
      containers:
        - name: ckb-explorer-rust-poolsyncer
          image: ghcr.io/nervosnetwork/ckb-explorer-backend:sha-<commit> # pin to release tag / commit sha
          args: ["poolsyncer"]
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
              value: "4"
            - name: DATABASE_URL
              valueFrom:
                secretKeyRef:
                  name: ckb-explorer-secrets
                  key: DATABASE_URL
            - name: CKB_WS_URL
              valueFrom:
                configMapKeyRef:
                  name: ckb-explorer-config
                  key: CKB_WS_URL
            # Uncomment ONLY if legacy Ruby blocksyncer sets WITH_ADVISORY_LOCK_PREFIX:
            # - name: WITH_ADVISORY_LOCK_PREFIX
            #   value: "<same-prefix-as-ruby>"
          resources:
            requests:
              cpu: "50m"
              memory: "64Mi"
            limits:
              cpu: "500m"
              memory: "256Mi"
```

### Standalone Binary / systemd Alternative

If deploying outside Kubernetes (see [deployment.md](./deployment.md) for binary layout):

```ini
[Unit]
Description=CKB Explorer Rust PoolSyncer
After=network-online.target postgresql.service

[Service]
Type=simple
User=ckb-explorer
WorkingDirectory=/opt/ckb-explorer-rust
EnvironmentFile=/opt/ckb-explorer-rust/.env
ExecStart=/opt/ckb-explorer-rust/ckb-explorer-rust poolsyncer
Restart=always
RestartSec=3
TimeoutStopSec=30

[Install]
WantedBy=multi-user.target
```

---

## 4. Cutover Procedure (Testnet First, Then Mainnet)

### Step 1: Stop Legacy Ruby `poolsyncer`

Scale the Ruby `poolsyncer` Deployment to `0` first so two WebSocket consumers do not duplicate work (even though `"CkbSyncer"` prevents corruption):

```bash
kubectl -n explorer-testnet scale deployment/ckb-explorer-poolsyncer --replicas=0
kubectl -n explorer-testnet rollout status deployment/ckb-explorer-poolsyncer
```

Verify no Ruby `websocket.rb` pods remain:

```bash
kubectl -n explorer-testnet get pods -l app=ckb-explorer-poolsyncer
```

### Step 2: Start Rust `poolsyncer`

Apply the Kubernetes Deployment from Section 3 (or start the systemd unit):

```bash
kubectl apply -f k8s/ckb-explorer-rust-poolsyncer.yaml
kubectl -n explorer-testnet rollout status deployment/ckb-explorer-rust-poolsyncer
```

### Step 3: Verify Health & Data Parity

1. **Check startup & subscription logs** (via `kubectl logs` or OpenObserve):
   ```bash
   kubectl -n explorer-testnet logs -f deployment/ckb-explorer-rust-poolsyncer
   ```
   Expected log sequence:
   - `"starting ckb-explorer-rust poolsyncer"`
   - `"connecting to CKB WebSocket"`
   - `"subscribed to CKB WS topic"` for both `new_transaction` and `rejected_transaction`
   - `"processed poolsyncer batch"` (`imported > 0`) whenever new mempool transactions arrive

2. **Check live API responses**:
   ```bash
   # Pending transactions list & count
   curl -sS https://testnet-api.explorer.nervos.org/api/v2/pending_transactions/count
   curl -sS 'https://testnet-api.explorer.nervos.org/api/v2/pending_transactions?page=1&page_size=5'

   # Inspect a pending tx detail (V1)
   curl -sS -H 'Accept: application/vnd.api+json' -H 'Content-Type: application/vnd.api+json' \
     https://testnet-api.explorer.nervos.org/api/v1/transactions/<pending_tx_hash>
   ```
   Confirm:
   - New transactions appear promptly in `/api/v2/pending_transactions` and `/api/v1/address_pending_transactions/<addr>`.
   - Once mined into a block by `blocksyncer`, the transaction transitions cleanly to `committed` (no duplicate pending rows stuck behind).
   - Rejected transactions appear with `tx_status = rejected` + `reject_reason`, and rows older than 4 hours are cleaned up hourly (`"cleaned expired rejected transactions"`).

3. **Check `blocksyncer` health**:
   Confirm Ruby `blocksyncer` continues advancing tip blocks smoothly with no lock timeout or duplicate-key errors.

### Step 4: Cut Over Mainnet & Remove Legacy Ruby `poolsyncer`

After soaking cleanly on Testnet (recommended: 24h):

1. Repeat Steps 1–3 in the `explorer-mainnet` namespace (`CKB_NET_MODE=mainnet`).
2. After Mainnet soaks cleanly for 24–48h:
   - Delete the legacy Ruby `poolsyncer` Kubernetes Deployment / Helm chart entry:
     ```bash
     kubectl -n explorer-testnet delete deployment ckb-explorer-poolsyncer
     kubectl -n explorer-mainnet delete deployment ckb-explorer-poolsyncer
     ```
   - Note on `CleanRejectedTxWorker`: Rust `poolsyncer` already runs the equivalent 4-hour rejected-tx cleanup every hour. Leaving `CleanRejectedTxWorker` in legacy `scheduler.rb` is harmless (both deletions are idempotent) until legacy `scheduler` is retired in M4.

---

## 5. Rollback Procedure

Because the PostgreSQL schema and `"CkbSyncer"` lock are 100% shared, rollback takes less than 1 minute with zero data loss:

```bash
# 1. Stop Rust poolsyncer
kubectl -n explorer-mainnet scale deployment/ckb-explorer-rust-poolsyncer --replicas=0

# 2. Restore Ruby poolsyncer
kubectl -n explorer-mainnet scale deployment/ckb-explorer-poolsyncer --replicas=1
```

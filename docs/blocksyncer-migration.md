# BlockSyncer Migration Guide (Ruby → Rust)

This guide explains how to retire the legacy Ruby `blocksyncer` (`lib/ckb_block_node_processor.rb`) and cut over to the Rust `blocksyncer` (`ckb-explorer-rust blocksyncer`) on Testnet and Mainnet.

---

## 1. Overview & Improvements over Ruby `blocksyncer`

The Rust `blocksyncer` is bundled in the **same Docker image** as the Rust API and `poolsyncer` (`ghcr.io/nervosnetwork/ckb-explorer-backend`), invoked with `args: ["blocksyncer"]`.

Key compatibility guarantees and architectural improvements:

- **1:1 PostgreSQL schema compatibility**: Uses the exact same schema, partitions (`cell_outputs_{live,dead,pending,rejected}`, `ckb_transactions_{committed,pending,proposed,rejected}`), `bytea` column encodings, and `table_record_counts`. Zero schema migrations required.
- **Exact `"CkbSyncer"` advisory lock parity**: Uses the identical 2-argument PostgreSQL session lock (`pg_try_advisory_lock(1502562321, prefix)`) as Ruby `with_advisory_lock 4.6.0`, remaining mutually exclusive with Rust `poolsyncer` and any legacy Ruby syncer during cutover/rollback.
- **Zero Redis / Zero Sidekiq dependency**: All deterministic per-block state updates run inline inside the block's single PostgreSQL transaction (SSRI contract code hashes are refreshed directly from `ssri_contracts` every 60s).
- **Symmetric Apply / Revert State Machine**: Reorg rollback reconstructs exact forward deltas directly from PostgreSQL and applies `-delta` via the exact same SQL projections (`revert(apply(DB, Block)) == DB`), fixing Ruby's historical reorg drift (orphan `cell_data`, un-reverted `addresses`/`udts`/`contracts`/`token_items` counters, delayed epoch chart repair).
- **10 Legacy Workers Folded Inline**:
  1. `RevertBlockJob` (lossless symmetric revert + `forked_blocks` / `forked_events`)
  2. `GenerateStatisticsDataWorker` (exact Molecule `block_size` computed inline)
  3. `CalculateAddressInfoWorker` (`addresses.{balance, balance_occupied, live_cells_count, ckb_transactions_count, dao_deposit, interest, mined_blocks_count, is_depositor}` updated atomically per block)
  4. `UpdateUdtInfoWorker` (`udts.{total_amount, addresses_count, ckb_transactions_count}` refreshed per block)
  5. `TokenTransferDetectWorker` (inline mNFT / NRC-721 / Spore / DID collections, items, transfers & burn/revert)
  6. `AnalyzeContractFromCellDependencyWorker` (+ incremental `contracts` counters)
  7. `XudtTagWorker` (inline tagging on newly published xUDT / xUDT-compatible tokens)
  8. `TokenCollectionTagWorker` (inline tagging on named token collections)
  9. `Charts::EpochStatistic` (computed immediately upon epoch completion + startup backfill)
  10. `StatisticInfo` light chain metrics (`transactions_last_24hrs`, `transactions_count_per_minute`, `average_block_time`, `hash_rate` refreshed every 10 blocks / 30s)

> **Note**: Pair `ckb-explorer-rust blocksyncer` with `ckb-explorer-rust worker` (see [worker-migration.md](worker-migration.md)) to retire the remaining legacy Ruby `worker` and `scheduler` deployments (Bitcoin/RGB++, CoTA, Fiber graph, SSRI probe, DailyStatistic, DAO unclaimed compensation).

---

## 2. Required Environment Variables

| Variable | Required | Default | Notes |
|---|---|---|---|
| `DATABASE_URL` | **Yes** | — | Read-write PostgreSQL URL |
| `CKB_NODE_URL` | **Yes** | `http://localhost:8114` | CKB HTTP JSON-RPC endpoint |
| `CKB_NET_MODE` | **Yes** | `mainnet` | `mainnet` or `testnet` |
| `BLOCK_OFFSET` | No | `0` | Lag behind node tip by N blocks (matches Ruby `BLOCK_OFFSET`) |
| `WITH_ADVISORY_LOCK_PREFIX` | No | `0` | Set ONLY if legacy Ruby syncers set `WITH_ADVISORY_LOCK_PREFIX` |
| `DB_MAX_CONNECTIONS` | No | `10` | Minimum 4 connections recommended |
| `RUST_LOG` | No | `info,sqlx::query=warn` | Tracing filter |
| `LOG_FORMAT` | No | `json` | `json` (OpenObserve) or `text` |

---

## 3. Kubernetes Deployment Manifest

Run **exactly 1 replica** with `strategy.type: Recreate`:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: ckb-explorer-rust-blocksyncer
  namespace: explorer-testnet # or explorer-mainnet
spec:
  replicas: 1
  strategy:
    type: Recreate
  selector:
    matchLabels:
      app: ckb-explorer-rust-blocksyncer
  template:
    metadata:
      labels:
        app: ckb-explorer-rust-blocksyncer
    spec:
      terminationGracePeriodSeconds: 60
      containers:
        - name: ckb-explorer-rust-blocksyncer
          image: ghcr.io/nervosnetwork/ckb-explorer-backend:sha-<commit>
          args: ["blocksyncer"]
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
              value: "6"
            - name: BLOCK_OFFSET
              value: "0"
            - name: DATABASE_URL
              valueFrom:
                secretKeyRef:
                  name: ckb-explorer-secrets
                  key: DATABASE_URL
            - name: CKB_NODE_URL
              valueFrom:
                configMapKeyRef:
                  name: ckb-explorer-config
                  key: CKB_NODE_URL
          resources:
            requests:
              cpu: "100m"
              memory: "128Mi"
            limits:
              cpu: "1000m"
              memory: "512Mi"
```

---

## 4. Cutover Procedure (Testnet First, Then Mainnet)

### Step 1: Stop Legacy Ruby `blocksyncer`

```bash
kubectl -n explorer-testnet scale deployment/ckb-explorer-blocksyncer --replicas=0
kubectl -n explorer-testnet rollout status deployment/ckb-explorer-blocksyncer
```

Verify the pod terminated cleanly and released `"CkbSyncer"`.

### Step 2: Start Rust `blocksyncer`

```bash
kubectl apply -f k8s/ckb-explorer-rust-blocksyncer.yaml
kubectl -n explorer-testnet rollout status deployment/ckb-explorer-rust-blocksyncer
```

### Step 3: Verify Sync & Data Integrity

1. **Check logs**:
   ```bash
   kubectl -n explorer-testnet logs -f deployment/ckb-explorer-rust-blocksyncer
   ```
   Confirm `"starting ckb-explorer-rust blocksyncer"` followed by steady `"synced block"` entries matching chain tip.
2. **Verify API & SQL invariants**:
   - Check `/api/v1/blocks` tip height advances smoothly with non-zero `size` (`block_size`) and `reward_status` transitioning to `issued` after 11 confirmations.
   - Check pending transactions ingested by Rust `poolsyncer` transition cleanly to `committed` with populated `confirmation_time`.
   - Confirm no address balance / live-cell drift against `cell_outputs_live`.
   - Verify `epoch_statistics` inserts automatically when an epoch completes.

### Step 4: Cut Over Mainnet & Retire Ruby `blocksyncer`

After soaking cleanly on Testnet (recommended: 48–72h including at least one epoch boundary):
1. Repeat Steps 1–3 in `explorer-mainnet` (`CKB_NET_MODE=mainnet`).
2. After clean Mainnet soak, delete the legacy Ruby `blocksyncer` Deployment.

---

## 5. Rollback Procedure (< 1 Minute, Zero Data Loss)

```bash
# 1. Stop Rust blocksyncer cleanly (finishes current block transaction on SIGTERM)
kubectl -n explorer-mainnet scale deployment/ckb-explorer-rust-blocksyncer --replicas=0

# 2. Restore Ruby blocksyncer
kubectl -n explorer-mainnet scale deployment/ckb-explorer-blocksyncer --replicas=1
```

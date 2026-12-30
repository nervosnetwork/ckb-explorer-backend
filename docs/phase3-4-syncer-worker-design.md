# Phase 3 & 4 Architecture Design: Unified Syncer State Machine & Minimal Worker

Date: 2026-12-29  
Status: Proposed  
Scope: `crates/syncer`, `crates/worker`, `src/main.rs` — replacing Ruby `blocksyncer`, `poolsyncer`, `worker` (Sidekiq), and `scheduler` (`rufus-scheduler`) so the legacy Rails runtime can be retired completely.

---

## 1. Motivation & Design Principles

In the legacy Ruby codebase (`../ckb-explorer`), block ingestion (`CkbSync::NewNodeDataProcessor`) and reorg rollback (`RevertBlockJob` + `Block#invalid!`) evolved into two separate hand-maintained paths with significant drift:

1. **Asymmetric Apply vs. Revert**:
   - `RevertBlockJob` does not revert `addresses.{balance, balance_occupied, live_cells_count, ckb_transactions_count}` (forcing a 10-hour `CalculateAddressInfoWorker` sweep).
   - `RevertBlockJob` only collects `udt` and `m_nft_token` type hashes when recalculating `udt_accounts` (missing `xudt`, `xudt_compatible`, `omiga_inscription`, `spore_cell`, `did_cell`) and omits `udts.total_amount` and `udts.addresses_count`.
   - `RevertBlockJob` / `Block#invalid!` deletes `token_transfers` without restoring `token_items` owner/status, never reverts `contracts` counters, leaves orphan `cell_data` rows, and defers `epoch_statistics`/`daily_statistics` repair to a next-day 00:30 cron (`Charts::ForkedEventProcessor`).
2. **Batch "Cleanup" Workers Compensating for Incomplete Ingestion**:
   - Over a dozen Sidekiq workers and scheduled sweeps (`CalculateAddressInfoWorker`, `UpdateUdtInfoWorker`, `GenerateStatisticsDataWorker`, `UpdateBlockSizeWorker`, `UpdateTxBytesWorker`, `TokenTransferDetectWorker`, `AnalyzeContractFromCellDependencyWorker`, `XudtTagWorker`, `TokenCollectionTagWorker`, `Charts::EpochStatistic`, `Charts::ForkedEventProcessor`, `ContractStatisticWorker`) exist mainly because Ruby deferred deterministic per-block state updates out of the block commit path.
3. **Fragile Coupling to Persistent Redis**:
   - Sidekiq queues and `Rails.cache` watermarks (e.g. `:last_block_for_update_addresses_info_worker`) made Redis a single point of failure for sync progress and data correctness.

### Core Principles for Rust Phase 3 & 4

1. **100% PostgreSQL Schema Compatibility**: Reuse `../ckb-explorer/db/structure.sql` 1:1 (including partitioned `cell_outputs_{live,dead,pending,rejected}`, `ckb_transactions_{committed,pending,proposed,rejected}`, `bytea` hashes, materialized views, and `paranoia` soft deletes). No destructive schema changes while legacy components can still roll back.
2. **Single Source of Truth = PostgreSQL**: Eliminate Sidekiq and all Redis job queues. External async tasks resume via PostgreSQL watermarks / column state. Once Ruby is retired, Redis serves **only** as an ephemeral cache (`allkeys-lru`, no AOF/RDB required).
3. **Symmetric Apply / Revert State Machine**: `blocksyncer` computes a deterministic `BlockDelta` for every block and applies the **same projector logic** in `Direction::Forward` (`+delta`) and `Direction::Backward` (`-delta`). Enforced by an automated identity invariant test: `revert(apply(DB, Block)) == DB`.
4. **Mutual Exclusion with Legacy Ruby Syncers**: Acquire the exact PostgreSQL advisory lock key used by Ruby `with_advisory_lock 4.6.0` for `"CkbSyncer"` so Rust and Ruby syncers can never write concurrently during cutover or rollback.

---

## 2. Target Process & Workspace Layout

Collapse the 5 legacy Ruby processes (`web`, `blocksyncer`, `poolsyncer`, `worker`, `scheduler`) into **4 subcommands** of the single `ckb-explorer-rust` binary:

```text
ckb-explorer-rust/
├── crates/
│   ├── core/       # Config, PG/Redis pools, CKB RPC client, CKB/BTC/Molecule codecs, advisory locks
│   ├── api/        # Axum HTTP API (Phase 1–2, already serving 100% production traffic)
│   ├── syncer/     # BlockSyncer (symmetric Apply/Revert) + PoolSyncer (WS + rejected tx GC)
│   └── worker/     # Minimal async daemon: 4 external-RPC loops + 4 periodic aggregation groups
└── src/main.rs     # CLI: `ckb-explorer-rust api | poolsyncer | blocksyncer | worker`
```

| Subcommand | Replaces | Concurrency Model |
|---|---|---|
| `api` | `web` (Puma) | Stateless, horizontally scalable |
| `poolsyncer` | `poolsyncer` (`lib/websocket.rb`) + `CleanRejectedTxWorker` | Single active instance (uses `"CkbSyncer"` PG advisory lock per batch) |
| `blocksyncer` | `blocksyncer` (`lib/ckb_block_node_processor.rb`) + `RevertBlockJob` + 10 folded workers | Single active instance (holds `"CkbSyncer"` PG advisory lock per block/reorg step) |
| `worker` | `worker` (Sidekiq) + `scheduler` (`lib/scheduler.rb`) | Single active instance (per-task PG advisory lock for `overlap: false`) |

---

## 3. Advisory Lock Compatibility (`"CkbSyncer"`)

Ruby `with_advisory_lock` (v4.6.0) maps string lock names to PostgreSQL `bigint` keys using:
- `Zlib.crc32(lock_name)` (unsigned 32-bit CRC32, optionally combined with `lock_id` namespace; for default `with_advisory_lock("CkbSyncer")` in PostgreSQL, verify the exact two-arg or one-arg `pg_advisory_lock` SQL generated by `with_advisory_lock 4.6.0` during M1 and unit-test against Ruby).
- Both `blocksyncer` and `poolsyncer` acquire this exact lock around DB mutations.
- `worker` uses distinct named advisory locks per periodic job (e.g. `"rust_worker:daily_statistic"`, `"rust_worker:bitcoin_detect"`, etc.) to guarantee non-overlapping execution even across restarts or accidental multi-replica deploys.

---

## 4. Milestone 1: `poolsyncer` Design

Replaces `lib/websocket.rb`, `ImportPendingTxWorker`, `CkbSync::Transactions`, `CkbSync::TransactionParser`, and `CleanRejectedTxWorker`.

### 4.1 WebSocket Subscription & Reconnect
- Connect to `CKB_WS_URL` via `tokio-tungstenite`.
- Subscribe to `new_transaction` (and optionally `rejected_transaction` so evicted/rejected mempool txs are marked immediately instead of waiting indefinitely).
- Exponential backoff reconnect (`1s -> 2s -> ... -> 30s`) with WebSocket ping/pong liveness checks and graceful `SIGTERM` drain.
- Buffer incoming notifications in a bounded Tokio `mpsc` channel and drain in micro-batches (up to 100 txs or 200ms flush window) under the `"CkbSyncer"` advisory lock.

### 4.2 Pending Transaction Ingestion
Inside a single PG transaction per batch:
1. Skip transactions already present in `ckb_transactions_committed`.
2. Parse transaction with `ckb-types` / `ckb-jsonrpc-types`: compute `bytes` (from WS `size` or molecule `serialized_size_in_block`), `cycles`, `transaction_fee`, `is_cellbase = false`, `tx_status = 0` (`pending`), `created_at` / `updated_at`.
3. Upsert `ckb_transactions` (`ON CONFLICT (tx_status, tx_hash)`), `lock_scripts`, `type_scripts`, `addresses` (new addresses start with `balance = 0`), `cell_outputs` (`status = 2` pending), `cell_data`, `witnesses`, `header_dependencies`, `cell_dependencies` (resolving `contract_cell_id` from live/dead `cell_outputs`), `cell_inputs` (resolving `previous_cell_output_id`, `cell_type`, `address_id`, `capacity`), and `account_books` (net `income = out_cap - in_cap`).
4. When a `rejected_transaction` event arrives: update matching pending `ckb_transactions` (`tx_status = 3` rejected) and its `cell_outputs` (`status = 3` rejected) and upsert `reject_reasons`.

### 4.3 Inline Rejected TX GC (`CleanRejectedTxWorker`)
- Run an internal hourly Tokio interval inside `poolsyncer` deleting rejected transactions (`tx_status = 3` older than 4 hours) and their dependent rows (`cell_data`, `cell_outputs`, `cell_inputs`, `account_books`, `cell_dependencies`, `witnesses`, `header_dependencies`, `reject_reasons`, `ckb_transactions`).

---

## 5. Milestone 2: `blocksyncer` Symmetric Apply / Revert State Machine

Replaces `CkbSync::NewNodeDataProcessor`, `RevertBlockJob`, `Block#invalid!`, and **10 folded workers**.

### 5.1 Sync Loop & Reorg Detection
1. Poll CKB RPC `get_tip_block_number` (respecting `BLOCK_OFFSET` env var, default `0`).
2. Compare `local_tip = SELECT * FROM blocks ORDER BY number DESC LIMIT 1`:
   - `next_number = local_tip.map(|b| b.number + 1).unwrap_or(0)`.
   - Fetch `target_block = get_block_by_number(next_number)` (plus `get_block_economic_state` / `get_block_median_time` as needed, pipelined ahead with a small prefetch window when catching up!).
3. Under `"CkbSyncer"` advisory lock:
   - **Fork check**: If `local_tip` exists and `target_block.header.parent_hash != local_tip.block_hash`:
     - Execute `revert_tip_block(&mut tx, &local_tip)` in a single PG transaction.
     - Loop immediately to re-check against the new local tip until common ancestor is reached.
   - **Normal tip advance**:
     - Execute `apply_block(&mut tx, &target_block)` in a single PG transaction.
4. Graceful shutdown on `SIGINT`/`SIGTERM`: finish the current block transaction cleanly before exiting.

### 5.2 Unified `BlockDelta` Structure

Every state transition—whether **Apply** (built from RPC `BlockView` + DB lookup of referenced input cells) or **Revert** (reconstructed from DB rows belonging to `local_tip`)—produces the exact same `BlockDelta`:

```rust
pub struct BlockDelta {
    pub block: BlockHeaderRow,                 // incl. molecule block_size, epoch, dao, median_timestamp, reward, etc.
    pub uncles: Vec<UncleBlockRow>,
    pub txs: Vec<TxDelta>,                     // ordered by tx_index; incl. bytes, fee, cycles, tags, inputs, outputs
    pub created_cells: Vec<CellRecord>,        // all outputs created in this block
    pub consumed_cells: Vec<ConsumedCellRecord>, // all non-cellbase inputs consumed in this block (with full prev cell fields)
    pub address_deltas: HashMap<AddressId, AddressDelta>,
    pub udt_account_deltas: HashMap<(AddressId, TypeHash), UdtAccountDelta>,
    pub udt_deltas: HashMap<UdtId, UdtDelta>,
    pub dao_events: Vec<DaoEventRecord>,
    pub dao_contract_delta: DaoContractDelta,  // total_deposit, claimed_compensation, depositors_count delta
    pub token_ops: Vec<TokenOp>,               // Spore / mNFT / NRC721 / DID collection/item/transfer transitions
    pub contract_deltas: HashMap<ContractId, ContractDelta>,
    pub reward_target: Option<RewardTargetDelta>, // target_block at number - PROPOSAL_WINDOW (11)
    pub mining_info: Option<MiningInfoRecord>,
    pub epoch_completed: bool,                 // number == start_number + length - 1
    pub ckb_node_version: Option<String>,      // parsed from cellbase witness[0]
}
```

> **Key Insight for Revert**: Because every consumed cell remains stored in `cell_outputs_dead` with `consumed_by_id = tx.id` and `consumed_timestamp = block.timestamp`, and every created cell is stored in `cell_outputs_live`/`cell_outputs_dead` with `block_id = block.id`, **reconstructing the exact `BlockDelta` of `local_tip` from PostgreSQL is 100% lossless**—no separate undo log table is needed.

### 5.3 Complete Apply vs. Revert Projection Matrix

Every table mutated by `blocksyncer` obeys strict symmetry inside one PostgreSQL transaction:

| Domain / Table | `Apply` (`Direction::Forward`) | `Revert` (`Direction::Backward`) |
|---|---|---|
| **`blocks` & `forked_blocks`** | `INSERT INTO blocks` (with exact `block_size`, `ckb_transactions_count`, `live_cell_changes`, `total_transaction_fee`, `received_tx_fee`, `reward`, `primary_reward`, `secondary_reward`, `proposal_reward`, `commit_reward`, `median_timestamp`, `ckb_node_version`) | Copy row to `forked_blocks`; `DELETE FROM blocks WHERE id = tip.id`; insert `forked_events` record if crossing a past UTC day |
| **`uncle_blocks`** | `INSERT INTO uncle_blocks` | `DELETE FROM uncle_blocks WHERE block_id = tip.id` |
| **`ckb_transactions`** | Delete matching `pending`/`proposed` rows (if promoted from mempool) and `INSERT INTO ckb_transactions` (`tx_status = 2` committed, with exact `bytes`, `confirmation_time`, `tags`, `contained_address_ids`, `contained_udt_ids`, `display_inputs`/`outputs` metadata) | `DELETE FROM ckb_transactions WHERE block_id = tip.id` |
| **`cell_outputs` (partitioned `live`/`dead`)** | 1. Delete matching `pending` outputs for promoted txs.<br>2. `INSERT` created outputs into `cell_outputs` (`status = 0` live).<br>3. `UPDATE cell_outputs SET status = 1, consumed_by_id = ..., consumed_timestamp = ...` for consumed inputs (PG automatically routes row from `live` → `dead` partition; handles intra-block spend where a cell is created and consumed in the same block!) | 1. `UPDATE cell_outputs SET status = 0, consumed_by_id = NULL, consumed_timestamp = NULL` for cells where `consumed_by_id IN (tip.tx_ids)` AND `block_id != tip.id` (PG routes `dead` → `live`).<br>2. `DELETE FROM cell_outputs WHERE block_id = tip.id` |
| **`cell_data`** | `INSERT INTO cell_data` for created cells with non-empty data | `DELETE FROM cell_data WHERE cell_output_id IN (tip.created_cell_ids)` *(fixes Ruby orphan leak!)* |
| **`cell_inputs`, `witnesses`, `header_dependencies`, `cell_dependencies`, `account_books`, `address_udt_transactions`, `udt_transactions`** | Bulk `INSERT` for all txs in block | `DELETE WHERE ckb_transaction_id IN (tip.tx_ids)` |
| **`addresses`** | Upsert new addresses (`lock_script_id`), then apply `+delta`: `balance`, `balance_occupied`, `live_cells_count`, `ckb_transactions_count`, `dao_deposit`, `interest`, `mined_blocks_count`, `is_depositor` (`dao_deposit > 0`) | Apply `-delta` using the **exact same SQL update**; set `is_depositor = (dao_deposit > 0)` *(eliminates 10h `CalculateAddressInfoWorker`!)* |
| **`udts` & `xudt_tags`** | Upsert newly discovered UDTs (sUDT, xUDT, xUDT-compatible, Omiga, Spore, mNFT, NRC721, DID); inline-tag new xUDTs (`xudt_tags`); apply `+delta`: `total_amount`, `addresses_count`, `ckb_transactions_count` | Apply `-delta`: `total_amount`, `addresses_count`, `ckb_transactions_count` *(fixes Ruby reorg drift & eliminates `UpdateUdtInfoWorker` + `XudtTagWorker`!)* |
| **`udt_accounts`** | Upsert fungible balances (`amount += delta`, maintaining `addresses_count` transition `0 ↔ >0`); create/delete NFT `udt_accounts` rows | Apply `-delta` on fungible balances (maintaining `addresses_count` transition `>0 ↔ 0`); delete created NFT `udt_accounts` & recreate consumed NFT `udt_accounts` from resurrected cells |
| **`dao_events` & `dao_contracts`** | Insert `dao_events` (`deposit_to_dao`, `withdraw_from_dao`, `issue_interest`, `new_dao_depositor`, `take_away_all_deposit`), mark consumed deposit events (`consumed_transaction_id`); update `dao_contracts` (`total_deposit`, `claimed_compensation`, `depositors_count`, `ckb_transactions_count`) | Mark/delete block's `dao_events`, clear `consumed_transaction_id` on reverted withdrawals; apply `-delta` to `dao_contracts` |
| **`token_collections`, `token_items`, `token_transfers` (Spore / mNFT / NRC721 / DID)** | Inline parse & upsert collections (with inline `token_collection_tags`), items, and transfers in tx order *(eliminates `TokenTransferDetectWorker` + `TokenCollectionTagWorker`)* | Delete block's `token_transfers`; for each affected `token_item`: if minted in this block, delete item (and decrement collection `items_count`); if transferred/burned in this block, restore `owner_id`, `cell_id`, `status` directly from the resurrected input cell! |
| **`contracts` & `cell_deps_out_points`** | Inline discover new `contracts` from `cell_deps` + `type_scripts` (`AnalyzeContractFromCellDependencyWorker` folded inline); apply `+delta` to `referring_cells_count`, `total_referring_cells_capacity`, `ckb_transactions_count` | Apply `-delta` to `referring_cells_count`, `total_referring_cells_capacity`, `ckb_transactions_count` |
| **Target Block Reward (`number - 11`)** | Update `target_block` (`reward_status = issued`, `received_tx_fee_status = calculated`, `received_tx_fee`) | Reset `target_block` (`reward_status = pending`, `received_tx_fee_status = pending`, `received_tx_fee = 0`) |
| **`mining_infos`** | Insert `mining_infos` (`status = 0` active) | Mark `status = 1` reverted (or delete to match Ruby `reverted!`) |
| **`table_record_counts`** | Increment `blocks` (+1) and `ckb_transactions` (+normal tx count) | Decrement `blocks` (-1) and `ckb_transactions` (-normal tx count) |
| **`epoch_statistics`** | If `epoch_completed`: compute & upsert `epoch_statistics` for `block.epoch` immediately (plus startup catch-up for any missing completed epochs) | If reverting an epoch's last block: `DELETE FROM epoch_statistics WHERE epoch_number = tip.epoch` *(eliminates 30m `Charts::EpochStatistic` + `ForkedEventProcessor` epoch repair!)* |
| **`statistic_infos` (light chain metrics)** | Throttled every N blocks (e.g. every 10 blocks or 30s): refresh `transactions_count_per_minute`, `average_block_time`, `transactions_last_24hrs`, `hash_rate` | Same throttled refresh on next apply |

#### Special Subtlety: Intra-Block Cell Spends & `cell_type` Classification
1. **Intra-block spend**: Transaction B in block `N` can spend a cell created by Transaction A in the **same** block `N`. `BlockDelta` must process transactions in `tx_index` order so outputs of A are visible to B; when applying, cell A starts as `dead` (`status = 1`, `block_id = N`, `consumed_by_id = B.id`); when reverting, cell A is simply deleted (`block_id = N`) and never resurrected into `live`.
2. **SSRI cell classification**: `cell_type` classification needs the set of SSRI UDT `code_hash`es maintained by the async `SsriContract` worker (read from `ssri_contracts` table, cached in-memory in `blocksyncer` and refreshed periodically every ~60s from PG—no Redis cache dependency required).

---

## 6. Milestone 3: Minimal `worker` & Built-in Scheduler Design

After folding 10 deterministic workers into `blocksyncer` and deleting 11 dead/obsolete workers, **all remaining background work fits into 8 focused modules** inside `crates/worker`:

### 6.1 Complete Legacy Worker Disposition Table

| Category | Count | Legacy Ruby Workers / Scheduler Jobs |
|---|---|---|
| **Deleted (not ported)** | 11 | `UpdateAddressInfoWorker`, `CleanAddressBlockSnapshotWorker`, `FiberDetectWorker`, `Charts::BlockStatistic`, `StatisticInfo#miner_ranking`, `StatisticInfo#pending_transaction_fee_rates`, `PoolTransactionCheckWorker`, `FlushInputsOutputsCacheWorker`, `UpdateBlockSizeWorker`, `UpdateTxBytesWorker`, `app/jobs/csv_exportable/*` |
| **Folded into `poolsyncer`** | 1 | `CleanRejectedTxWorker` |
| **Folded into `blocksyncer`** | 10 | `RevertBlockJob`, `GenerateStatisticsDataWorker`, `CalculateAddressInfoWorker`, `UpdateUdtInfoWorker`, `TokenTransferDetectWorker`, `AnalyzeContractFromCellDependencyWorker`, `XudtTagWorker`, `TokenCollectionTagWorker`, `Charts::EpochStatistic`, `Charts::ForkedEventProcessor` *(+ 4 light `StatisticInfo` metrics)* |
| **Retained in `crates/worker`** | 8 groups | See Section 6.2 & 6.3 below |

### 6.2 Group A — External Slow-RPC Async Loops (4 Modules, PG-Watermark Driven)

These depend on third-party RPCs/APIs with multi-second latency, rate limits, or upstream sync lag, so they **must** stay off `blocksyncer`'s critical path. Instead of Sidekiq Redis queues, each loop tracks its cursor durably in PostgreSQL (using either existing data state or a tiny self-managed metadata table `sync_watermarks (task_name TEXT PRIMARY KEY, last_block_number BIGINT NOT NULL, updated_at TIMESTAMPTZ NOT NULL)`—additive only, zero impact on legacy Rails).

1. **Bitcoin / RGB++ (`BitcoinTransactionDetect` + `BitcoinVoutSpentChecker`)**:
   - **Block cursor loop** (polls every 3s when caught up): scans committed blocks `(last_block_number, tip]` for transactions containing RGB++ / BTC time lock scripts; calls Bitcoin RPC (`getrawtransaction`), inlines `ImportRgbppCells` + `ImportBtcTimeCells`, upserts `bitcoin_transactions`, `bitcoin_vins`, `bitcoin_vouts`, `bitcoin_transfers`, `bitcoin_addresses`, `bitcoin_address_mappings`, `bitcoin_time_locks`, `bitcoin_annotations`, `btc_account_books`.
   - **Spent checker** (every 2h): rate-limited check via Unisat / Bitcoin RPC for unspent `bitcoin_vouts`.
   - **Reorg safety**: if a previously processed `block_number` was forked (detected via `forked_events` or missing `block_hash`), re-scan from `forked_block_number - 1`.
2. **CoTA (`FetchCota`)**:
   - Enabled only when `COTA_AGGREGATOR_URL` is configured.
   - **Block cursor loop**: scans committed blocks `(last_block_number, tip]` containing `cota_registry` / `cota_regular` cells; queries CoTA Aggregator RPC; if Aggregator's synced tip `< block_number`, backs off (e.g. 30s–5m) without advancing cursor—naturally retry-safe and zero lost jobs.
3. **Fiber Graph (`FiberGraphDetect` + `UpdateFiberChannel`)**:
   - Every 4h: calls Fiber RPC (`graph_nodes`, `graph_channels`) and upserts `fiber_graph_nodes`, `fiber_graph_channels`, `fiber_udt_cfg_infos`, `fiber_statistics`.
   - Every 1h: single SQL `UPDATE` reconciling open/closed `fiber_graph_channels` against `cell_outputs_dead`.
4. **SSRI Contract Probe (`SsriContract`)**:
   - Polls every 30s for newly discovered `contracts` not yet recorded in `ssri_contracts`; calls SSRI RPC, upserts `ssri_contracts` + retroactive cell/UDT backfill.

### 6.3 Group B — Periodic Aggregations & Time-Window Reports (4 Modules)

These depend on wall-clock sliding windows, continuously accruing DAO time/interest, or full-history scans/materialized views:

5. **Unified 24h Sliding Window + Contract Distinct Addresses (every 1h)**:
   - Single SQL `GROUP BY UPDATE` for `udts.h24_ckb_transactions_count`.
   - Single SQL `GROUP BY UPDATE` for `token_collections.h24_ckb_transactions_count` *(also fixes Ruby's bug that zeroed collections idle between 1h and 24h)*.
   - Single SQL `GROUP BY UPDATE` for `contracts.h24_ckb_transactions_count` and `contracts.addresses_count` (`COUNT(DISTINCT address_id)`).
6. **DAO Time-Accruing Metrics (every 1h & 6h)**:
   - Every 1h: single-pass scan of live DAO deposit + phase-1 withdrawing cells computing both `dao_contracts.unclaimed_compensation` and per-address `addresses.unclaimed_compensation` (merging `DaoContractUnclaimedCompensationGenerator` + `AddressUnclaimedCompensationGenerator`).
   - Every 6h: `AddressAverageDepositTime` (`addresses.average_deposit_time`).
7. **Daily UTC Snapshots (daily cron `0 8 * * *` / UTC 00:00 + cross-day reorg repair)**:
   - `DailyStatistic` (full-day metrics, HODL wave, balance/block-time/epoch-time distributions, active address contract distribution; also checks `forked_events` with `status = pending` to recalculate affected historical days and marks them `processed`).
   - `UdtHourlyStatistic` (daily per-UDT snapshot; optimized SQL replacing Ruby's N+1 batch loops).
   - `RgbppAssetsStatistic` (daily RGB++ snapshot).
8. **Materialized Views & Remaining Snapshot Caches**:
   - Every 10m: `GenerateUdtHolderAllocation` (recompute dirty UDTs via 2 `GROUP BY` SQL queries instead of Ruby 500-row loops; dirty set tracked in PG or Redis).
   - Every 30m: `BitcoinStatistic.refresh` (SQL aggregation).
   - Every 1h: `REFRESH MATERIALIZED VIEW CONCURRENTLY average_block_time_by_hour` + `rolling_avg_block_time` (dropping legacy static file export); `StatisticInfo` `blockchain_info` (CKB RPC, filtering `v0.105.*` alert) and `transaction_fee_rates` (last 10k committed txs).
   - Every 4h: `StatisticInfo` `address_balance_ranking` (fast indexed `ORDER BY balance DESC LIMIT 50`) and `last_n_days_transaction_fee_rates` (20-day daily aggregation).

---

## 7. Phased Rollout, Verification & Cutover Plan

### Milestone 1: `poolsyncer`
- **Build**: `crates/syncer` crate, `"CkbSyncer"` advisory lock helper (verified byte-for-byte against Ruby `with_advisory_lock 4.6.0`), CKB WS client, pending/rejected tx ingestion, inline hourly rejected tx GC, CLI `poolsyncer` subcommand.
- **Verify**:
  1. Unit + integration tests against local PG initialized from `../ckb-explorer/db/structure.sql`.
  2. Stop Ruby `poolsyncer` on Testnet, start Rust `poolsyncer`; verify pending txs appear in `/api/v2/pending_transactions` & `/api/v1/address_pending_transactions`, disappear cleanly on block commit, and rejected txs are GC'd after 4h.
  3. Cut over Mainnet `poolsyncer` → **retire Ruby `poolsyncer`**.

### Milestone 2: `blocksyncer`
- **Build**: `BlockDelta` builder (RPC forward + DB backward), symmetric Apply/Revert projectors for all tables in Section 5.3, prefetch pipeline, CLI `blocksyncer` subcommand.
- **Verify (3 Hard Gates)**:
  1. **Apply/Revert Identity Property Test**: For test blocks containing DAO deposit/withdraw/interest, sUDT/xUDT/Omiga, Spore/mNFT/NRC721/DID mint/transfer/burn, intra-block spends, contract deps, and epoch completion: assert `snapshot(DB after apply(N) -> revert(N)) == snapshot(DB at N-1)` across **every** table.
  2. **Offline VCR Parity Diff (Blocks 0..34)**: Run Ruby `blocksyncer` and Rust `blocksyncer` from genesis against mock RPC serving `../ckb-explorer/vcr_fixtures/vcr_cassettes/` into two fresh PG databases; diff every table row-by-row.
  3. **Real Testnet Shadow-Sync Diff**: Clone a recent Testnet DB slice and sync 5,000+ real blocks (covering live DAO, xUDT, Spore, contracts, and an induced reorg) with both Ruby stack and Rust `blocksyncer`; verify SQL parity across all tables.

### Milestone 3: `worker`
- **Build**: `crates/worker` crate with Tokio supervisor, per-task PG advisory locks, graceful `SIGTERM` shutdown, structured JSON logs, all 8 task groups from Section 6, CLI `worker` subcommand.
- **Verify**: Run each Rust worker against a cloned DB snapshot alongside its legacy Ruby equivalent and diff output rows (`daily_statistics`, `udt_hourly_statistics`, `rgbpp_assets_statistics`, `udt_holder_allocations`, `contracts`, `dao_contracts`, `addresses`, `statistic_infos`, `bitcoin_*`, `fiber_*`, `ssri_contracts`).

### Milestone 4: Testnet Soak → Mainnet Cutover → Ruby Retirement
1. **Testnet full cutover (3–7 days soak)**: Stop all remaining Testnet Ruby deployments (`blocksyncer`, `worker`, `scheduler`); run pure Rust (`api` + `poolsyncer` + `blocksyncer` + `worker`). Monitor OpenObserve logs, chain lag, daily chart generation, DAO/RGB++/CoTA/Fiber updates.
2. **Mainnet cutover (seconds of pause, instant rollback)**:
   - Scale down Mainnet Ruby `blocksyncer`, `scheduler`, `worker` cleanly (waits for current block commit & releases `"CkbSyncer"`).
   - Start Rust `blocksyncer` and `worker` (resumes automatically from `tip_block + 1`).
   - Rollback path if any issue appears: stop Rust `blocksyncer`/`worker` and scale Ruby back up (1:1 schema + shared lock ensures zero data corruption).
3. **Final Ruby Decommissioning** (after 1 week clean Mainnet soak):
   - Delete legacy Ruby K8s Deployments/CronJobs and remove `/sidekiq` ingress route.
   - Reconfigure Redis as pure ephemeral cache (`maxmemory-policy allkeys-lru`, disable AOF/RDB persistence).
   - Optionally evaluate post-Ruby schema/index optimizations once rollback to Ruby is no longer needed.

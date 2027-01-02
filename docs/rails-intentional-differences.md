# Intentional Differences from Legacy Rails (`ckb-explorer`)

This document records every deliberate behavioral or wire-format difference between `ckb-explorer-rust` and the legacy Ruby on Rails implementation (`../ckb-explorer`).

During shadow-traffic verification (`diff-sidecar`), these items will legitimately show up as diffs against Rails and should **not** be treated as regressions.

---

## 1. UTC Timestamps Instead of Server Local Timezone (`+0800`)

- **Legacy Rails**: Serializes timestamps in the server's local timezone (`+0800` / `+08:00`, e.g., `"2024-04-16 14:59:32 +0800"` in V1 and `"2025-01-07T18:44:54.329+08:00"` in V2).
- **Rust**: Always serializes timestamps in **UTC**:
  - V1 `created_at` ([shaping.rs](../crates/api/src/shaping.rs)): `"YYYY-MM-DD HH:MM:SS UTC"` (e.g., `"2024-04-16 06:59:32 UTC"`).
  - V2 `created_at` / `updated_at` (NFT collections/items/transfers, scripts deployed cells): UTC timestamps directly from PostgreSQL (`"YYYY-MM-DD HH:MM:SS.ffffff"`).
- **Rationale**: API timestamps should be timezone-independent UTC rather than coupled to the deployment host's local timezone.

---

## 2. Exact Integer Milliseconds for `create_timestamp`

- **Legacy Rails**: Computes `(object.created_at.to_f * 1000).to_i.to_s`. Because CRuby converts nanosecond timestamps into 64-bit IEEE-754 floats before multiplying by `1000`, certain sub-second values lose precision and truncate 1 ms low (e.g., `.378` becomes `...377`).
- **Rust** ([shaping.rs](../crates/api/src/shaping.rs)): Uses exact integer milliseconds (`utc.timestamp_millis().to_string()`).
- **Rationale**: Avoids replicating a floating-point precision bug from CRuby `Time#to_f`.

---

## 3. Clean Integer / Decimal Formatting (No Spurious `.0` Suffixes)

- **Legacy Rails**: PostgreSQL `numeric` columns (such as `capacity` in shannons, integer counts, and computed diffs) are mapped by ActiveRecord to Ruby `BigDecimal` or `Float`, whose `.to_s` appends a spurious `".0"` to whole integers (e.g., `"7000000000.0"`, `"0.0"`, `"-389995000161096.0"`).
- **Rust**: Emits clean integer strings when the fractional part is zero (e.g., `"7000000000"`, `"0"`, `"-389995000161096"`), while keeping real fractional digits intact (e.g., `"50094734869.34246764"`).
- **Affected endpoints / fields**:
  - V1 `display_inputs` / `display_outputs` / `address_live_cells`: `capacity` ([v1.rs](../crates/api/src/v1.rs))
  - V1 `omiga_inscription_info`: `decimal` ([v1.rs](../crates/api/src/v1.rs))
  - V1 `/api/v1/contracts/nervos_dao`: `deposit_changes`, `depositor_changes`, `unclaimed_compensation_changes`, `claimed_compensation_changes` ([v1.rs](../crates/api/src/v1.rs))
  - V1 `/api/v1/daily_statistics/:id` & `/api/v1/epoch_statistics/:id`: `liquidity`, `avg_difficulty`, `avg_hash_rate`, `circulation_ratio`, etc. when exact integers ([v1.rs](../crates/api/src/v1.rs))
  - V1 `/api/v1/market_data` (`total_supply`, `circulating_supply`): whole-CKB values omit `.0` ([v1.rs](../crates/api/src/v1.rs))
  - V1 `/api/v1/udts/:id` (Omiga inscription): `mint_limit`, `expected_supply` ([v1.rs](../crates/api/src/v1.rs))
  - V2 `/api/v2/ckb_transactions/:id/rgb_digest` & `/details`: `transfers[*].capacity` ([v2.rs](../crates/api/src/v2.rs))
  - V2 `/api/v2/scripts/general_info` & `/deployed_cells`: `capacity_of_deployed_cells`, `capacity` ([v2.rs](../crates/api/src/v2.rs))
- **Related numeric text difference**:
  - V1 `/api/v1/distribution_data/average_block_time`: `avg_block_time_daily` / `avg_block_time_weekly` emit the PostgreSQL `numeric` text directly (may include trailing zeros such as `"89247.629549549550"` vs Rails `"89247.62954954955"`). The numeric values are identical.
- **Rationale**: Shannon amounts and counts are integers; emitting `".0"` breaks integer parsers such as JavaScript `BigInt(...)` and reflects an ActiveRecord artifact rather than domain semantics. Similarly, client-supplied token amount filters such as `min_token_amount` / `max_token_amount` on `GET /api/v2/fiber/graph_nodes/:node_id/{graph_channels,transactions}` intentionally parse strict `u128` integers only (supporting 18-decimal UDTs beyond `i64::MAX`) and do not accept `.00` decimal inputs.

### Temporary Legacy-DB Workaround: `daily_statistics.treasury_amount` (`#53-3`)

- **Background**: Legacy Rails wrote 14 historical 2020 rows on **Testnet** (`daily_statistics.id` `46..59`, `created_at_unixtimestamp` `1593964800..1595088000`) with a trailing `.0` suffix in the `varchar` column `treasury_amount` (e.g., `'14076060494389688.0'`). **Mainnet** has `0` such rows, and the Rust worker (`crates/worker/src/daily_snapshots.rs`) always writes clean integer strings.
- **Current Workaround**: In `crates/api/src/v1.rs` (`daily_statistics` `"burnt"` arm), `treasury_amount` tries `.parse::<i128>()` first and falls back to `BigDecimal` truncated to integer `i128` so those 14 Testnet rows do not silently collapse to `840_000_000_000_000_000`. The API response itself always emits a clean integer string without `.0`.
- **How to Clean Up & Remove the Workaround**:
  1. Normalize the legacy rows in PostgreSQL (and verify 0 rows remain on both Testnet and Mainnet):
     ```sql
     -- Preview affected rows (expected: 14 rows on Testnet, 0 on Mainnet)
     SELECT id, created_at_unixtimestamp, treasury_amount
     FROM daily_statistics
     WHERE treasury_amount LIKE '%.%';

     -- Normalize decimal strings to plain integer strings
     UPDATE daily_statistics
     SET treasury_amount = trunc(treasury_amount::numeric)::text,
         updated_at = NOW()
     WHERE treasury_amount LIKE '%.%';
     ```
  2. Once 0 rows match in both environments, remove the `BigDecimal` fallback in `crates/api/src/v1.rs` (`"burnt"` arm) and revert it to plain `.parse::<i128>()` (and update the corresponding test case in `crates/api/tests/pg_contract.rs`).

---

## 4. JSON `null` Instead of Legacy Empty-Value Sentinels

- **`/api/v2/das_accounts`** ([v2.rs](../crates/api/src/v2.rs)):
  - **Legacy Rails**: Returns empty string `""` for addresses without a DAS reverse record.
  - **Rust**: Returns `null` when an address has no DAS reverse record. Addresses whose lock args do not start with `0x05` (the only algorithm supported by DAS reverse lookup) are short-circuited without reading or writing Redis, preventing unbounded negative-cache growth.
- **`/api/v2/scripts/general_info`** ([v2.rs](../crates/api/src/v2.rs)):
  - **Legacy Rails**: Interpolates `"#{contract.contract_cell&.tx_hash}-#{contract.contract_cell&.cell_index}"`, yielding `"-"` when `contract_cell` is `nil`.
  - **Rust**: Returns `null` for `script_out_point` when `contract_cell` is absent.
- **Rationale**: `null` is the proper JSON representation of absent values; `"-"` was an accidental Ruby string-interpolation artifact.

---

## 5. Mega-Address Transaction Count Fast Path (`>= 100,000` txs)

- **Affected endpoints**: `/api/v1/addresses/:id`, `/api/v1/address_transactions/:id` ([v1.rs](../crates/api/src/v1.rs), `count_address_txs`).
- **Legacy Rails**: Runs `SELECT count(*) FROM account_books WHERE address_id = $1` for every address. For whale/exchange addresses with 1M–2M+ rows in `account_books`, this query takes 7–15s and frequently times out.
- **Rust**:
  - If `addresses.ckb_transactions_count >= 100_000`, returns the background-worker-maintained `addresses.ckb_transactions_count` directly (0 ms, zero RDS scan).
  - Below `100_000`, executes an Index-Only Scan (`SELECT count(*) FROM account_books WHERE address_id = $1`) cached in Redis for 15s, falling back to `addresses.ckb_transactions_count` on DB error/timeout.
- **Trade-off**: For mega-addresses (`>= 100,000` txs), `transactions_count` / `meta.total` reflects the worker counter rather than a live full count, eliminating 15s RDS timeouts under production load.

---

## 6. Cache Architecture (Redis Required, No Memcached / In-Process Fallback)

- **Legacy Rails**: Uses `Rails.cache` backed by the shared `ckb-explorer-redis` instance (also used by Sidekiq) plus per-pod `Rack::Cache` HTTP caching (which can serve stale 30-minute responses on endpoints like `/api/v1/market_data`).
- **Rust** ([cache.rs](../crates/core/src/cache.rs)):
  - Requires a valid, reachable `REDIS_URL` at startup (fail-fast; no silent in-process memory cache fallback and no Memcached client).
  - Runs against an isolated Redis instance (`ckb-explorer-rust-redis`) in production so API caching cannot trigger OOM on Sidekiq's Redis.
  - Does not embed per-pod `Rack::Cache`, so `/api/v1/market_data` always reflects current chain state (with `unmade_dao_interests` cached in Redis for 24h).
  - Short-TTL Redis caching is used on expensive NervosDAO aggregate endpoints to protect RDS under production traffic: `GET /api/v1/dao_depositors` (60s), `GET /api/v1/contract_transactions/nervos_dao` (10s for unfiltered pages `<= 5` + 24h incremental anchor count; DB errors are never cached).

---

## 7. Non-Bug Ordering Differences on Underspecified Rails Queries

Several legacy Rails queries sort by a non-unique column without a secondary tie-breaker, so PostgreSQL may return equal-key rows in a different order across executions or plans:

- `/api/v1/address_live_cells/:id?sort=capacity.desc` (ties on `capacity`)
- `/api/v2/nft/transfers` (ties on `transaction_id`)
- `/api/v2/nft/collections?sort=transactions.desc` (ties on `transfers_count`)
- `/api/v1/transactions/:id` `cell_deps[*].script` when a single `dep_group` cell matches multiple `contracts` rows with `is_primary = true` (Rails `has_one` runs an unordered `LIMIT 1`, whereas Rust orders deterministically by `ct.id ASC`)

---

## 8. Removed Legacy / Unused Endpoints

The following endpoints from legacy `ckb-explorer` are intentionally **not served** by `ckb-explorer-backend` (requests return standard `404 {"message":"Not Found"}`):

### 8.1 Legacy Fiber Peers & Channels
- **Removed routes**:
  - `GET /api/v2/fiber/peers`
  - `POST /api/v2/fiber/peers`
  - `GET /api/v2/fiber/peers/:peer_id`
  - `GET /api/v2/fiber/channels/:channel_id`
- **Rationale**: Superseded by the Fiber Gossip Graph endpoints (`/api/v2/fiber/graph_nodes*`, `/api/v2/fiber/graph_channels`, `/api/v2/fiber/statistics*`). Also removes an unauthenticated SSRF vector where `POST /api/v2/fiber/peers` probed arbitrary user-supplied RPC URLs.
- **Cross-repo cleanup**: Removed in parallel from legacy Rails (`nervosnetwork/ckb-explorer#2974`) and frontend (`nervosnetwork/ckb-explorer-frontend#2179`). Existing database tables (`fiber_peers`, `fiber_channels`) are left untouched.

### 8.2 Portfolio Endpoints
- **Removed routes**:
  - `POST /api/v2/portfolio/sessions`
  - `PUT /api/v2/portfolio/user` (`PATCH`)
  - `POST /api/v2/portfolio/addresses`
  - `GET /api/v2/portfolio/statistics`
  - `GET /api/v2/portfolio/udt_accounts`
  - `GET /api/v2/portfolio/ckb_transactions`
  - `GET /api/v2/portfolio/ckb_transactions/download_csv`
- **Rationale**: Never integrated into `ckb-explorer-frontend` (0 references across codebase and history) and receives 0 production traffic on Mainnet and Testnet. Removing Portfolio eliminates JWT/`SECRET_KEY_BASE` coupling between Rails and Rust. Existing database tables (`users`, `portfolios`) are left untouched.

---

## 9. Legacy Rails Pagination & Query Bugs Intentionally Fixed in Rust

- **`GET /api/v2/ckb_transactions/:id/display_inputs` (cellbase pagination)**:
  - **Legacy Rails**: `CkbTransactionsController#display_inputs` returns `cellbase_display_inputs` unpaginated, repeating the sole synthetic input on `page=2&page_size=1` even though `meta.total == 1`.
  - **Rust**: Properly paginates the single synthetic cellbase input, returning `[]` for `page > 1`.
- **`GET /api/v1/address_transactions/download_csv` (UDT cell types)**:
  - **Legacy Rails**: `output.udt?` only checks `cell_type = 3` (`sudt`), omitting xUDT / Omiga / SSRI cells from CSV exports.
  - **Rust**: Recognizes all fungible UDT cell types (`udt`, `omiga_inscription`, `xudt`, `xudt_compatible`, `ssri`).
- **`GET /api/v1/contract_transactions/download_csv` (newest-first slice)**:
  - **Legacy Rails**: ActiveRecord `find_in_batches` overrides `.order("block_timestamp desc")` to `id ASC`, accidentally exporting the oldest 500 DAO transactions.
  - **Rust**: Exports the newest `query_default_limit` committed DAO transactions in descending timestamp order.
- **`GET /api/v2/nft/collections/:collection_id/items/:item_id/transfers` & unindexed address filter**:
  - **Legacy Rails**: Ignores `:item_id` when listing item transfers, and matches `WHERE from_id IS NULL` (leaking all mints/burns) when filtering by an unindexed CKB address.
  - **Rust**: Filters strictly by `:item_id` and returns an empty list for unindexed addresses.
- **No implicit Rails `(.:format)` suffix stripping on integer `:id` routes** (`cell_{input,output}_{data,lock_scripts,type_scripts}/:id`):
  - **Legacy Rails**: `resources ..., only: :show` implicitly generates `/:id(.:format)`, so a non-integer decimal path such as `/api/v1/cell_output_data/132446500.5` is split into `id = "132446500"` and `format = "5"`, returning `200 OK` for id `132446500` despite the validator requiring an integer.
  - **Rust**: Parses the full `:id` path segment strictly as an integer and returns `422` (`1013` / `1015`, `"URI parameters should be a integer"`) for values like `132446500.5`.

---

## 10. Framework-Level & Low-Impact Audit Non-Goals (Issue #41)

The following Rails/Rack framework quirks and unused edges from the full source audit (`#41`) are intentionally left as standard Axum/Rust behavior rather than emulated:

- **Unsupported HTTP methods**: Axum returns standard HTTP `405 Method Not Allowed` (rather than Rails' catch-all `404 {"message":"Not Found"}`).
- **Framework-specific headers**: Rails/Rack headers (`X-Request-Id`, `X-Runtime`, Rails 7 default HTML security headers, `Content-Transfer-Encoding: binary` on CSVs, `Last-Modified`/`If-Modified-Since` alongside weak SHA-256 `ETag`) are omitted; edge security headers and rate limiting (`Rack::Attack`) are handled at the Nginx/Ingress layer.
- **Unused `GET /api/v1/block_statistics/:id`**: Not used by `ckb-explorer-frontend` or active API clients.
- **Rails `NullAddress` & `AddressHashInvalidError` edge cases on non-UDT address lookups**: Unindexed/invalid addresses on general V1 address endpoints return `404` (`1010`), while `address_udt_transactions` enforces `422` (`1009`/`1025`).
- **V1/V2 `numeric(N,0)` JSON string vs integer & repeated `foo[]=a&foo[]=b` array query params**: Multi-value list filters use comma-separated query parameters (`tags=a,b`, `notes=a,b`, `indicators=a,b`) rather than Rails `foo[]=` bracket syntax; PostgreSQL `numeric` columns (including V1 `daily_statistics/:id.knowledge_size` and V2 `numeric(N,0)` fields) are emitted as JSON strings.

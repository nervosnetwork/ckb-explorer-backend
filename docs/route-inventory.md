# Route Inventory (Phase 0–2)

Source of truth: `../ckb-explorer/config/routes.rb` + `../ckb-explorer/config/routes/v2.rb`.
Excluded (per goal confirmation): `api/v1/block_statistics` (marked `TODO: unused route` upstream),
top-level `token_transfers`/`token_items`, and Rails-only `/sidekiq`. Everything else below is
implemented in Rust (`crates/api/src/v1.rs`, `crates/api/src/v2.rs`, `crates/api/src/quantum.rs`, `crates/api/src/lib.rs`).

## Root & static (no V1 header check)
| Method | Path | Handler |
|---|---|---|
| GET | `/` | `homepage` — `{"message":"Please read more API info at https://github.com/nervosnetwork/ckb-explorer/"}` |
| GET | `/api_doc.html`, `/robots.txt`, `/maintenance.json` | embedded legacy `public/*` contents (byte-exact) |
| ALL | `/:anything` (catch-all) | `404 {"message":"Not Found"}` |

## V1 — strict `application/vnd.api+json` Content-Type+Accept (except rows marked *)
| Method | Path |
|---|---|
| GET | `/api/v1/blocks`, `/api/v1/blocks/:id` (hash or number), `/api/v1/blocks/download_csv` |
| GET/POST | `/api/v1/transactions`, `/api/v1/transactions/:id`, `/api/v1/transactions/query` |
| GET | `/api/v1/block_transactions/:id` |
| GET | `/api/v1/addresses/:id` (address or lock hash) |
| GET | `/api/v1/address_transactions/:id` (+ `download_csv`), `/api/v1/address_dao_transactions/:id`, `/api/v1/address_udt_transactions/:id`, `/api/v1/address_pending_transactions/:id`, `/api/v1/address_live_cells/:id`, `/api/v1/address_deployed_cells/:id` |
| GET | `/api/v1/cell_input_lock_scripts/:id`, `/api/v1/cell_input_type_scripts/:id`, `/api/v1/cell_output_lock_scripts/:id`, `/api/v1/cell_output_type_scripts/:id`, `/api/v1/cell_input_data/:id`, `/api/v1/cell_output_data/:id` (64 KB limit, code 1022) |
| GET | `/api/v1/suggest_queries?q=`, `/api/v1/udt_queries?q=` |
| GET | `/api/v1/statistics`, `/api/v1/statistics/:info_name`, `/api/v1/statistic_info_charts`, `/api/v1/nets`, `/api/v1/nets/:info_name` |
| GET * | `/api/v1/market_data`, `/api/v1/market_data/:indicator`, `/api/v1/external/stats/:id` |
| GET | `/api/v1/contracts/:id` (`Nervos DAO` only), `/api/v1/contract_transactions/:id` (+ `download_csv`), `/api/v1/dao_contract_transactions/:id`, `/api/v1/dao_depositors` (+ `download_csv`) |
| GET | `/api/v1/daily_statistics/:id`, `/api/v1/epoch_statistics/:id`, `/api/v1/distribution_data/:id`, `/api/v1/monetary_data/:id` |
| GET/PUT+PATCH | `/api/v1/udts`, `/api/v1/udts/:type_hash`, `/api/v1/udts/:id/holder_allocation`, `/api/v1/udts/download_csv` |
| GET | `/api/v1/xudts`, `/api/v1/xudts/:type_hash`, `/api/v1/xudts/download_csv`, `/api/v1/xudts/snapshot`, `/api/v1/fungible_tokens` (+ `:id`, `download_csv`), `/api/v1/omiga_inscriptions` (+ `:id`, `download_csv`), `/api/v1/udt_transactions/:type_hash` |
| PUT+PATCH | `/api/v1/udt_verifications/:type_hash` (sends mail via mockable `Mailer`) |

## V2 — no media-type check
| Method | Path |
|---|---|
| POST | `/api/v2/das_accounts`, `/api/v2/bitcoin_transactions` (10 min cache via `CacheStore`) |
| GET | `/api/v2/quantum_stats` (current), `/api/v2/quantum_stats/history?range=30d` (30d, 90d or all, default all), `/api/v2/quantum_stats/address/:address` |
| GET | `/api/v2/ckb_transactions` (+ `:id`, `:id/details`, `:id/display_inputs`, `:id/display_outputs`, `:id/rgb_digest`), `/api/v2/transactions` (+ `:id`, `:id/raw`, `:id/details`) |
| GET | `/api/v2/pending_transactions`, `/api/v2/pending_transactions/count`, `/api/v2/monitors/daily_statistics`, `/api/v2/dao_events` |
| GET | `/api/v2/scripts` (+ collection `ckb_transactions`, `deployed_cells`, `referring_cells`, `general_info`), `/api/v2/blocks/ckb_node_versions`, `/api/v2/blocks/by_epoch`, `/api/v2/statistics/transaction_fees`, `/api/v2/statistics/contract_resource_distributed` |
| GET | `/api/v2/nft/collections` (+ `:id`, `:id/holders`, `:id/transfers`, `:id/items`, `:id/items/:id/transfers[/:tid]`), `/api/v2/nft/items` (+ `:id`, `:id/transfers[/:tid]`), `/api/v2/nft/transfers` (+ `:id`, `download_csv`) |
| GET | `/api/v2/nft/cota/nft_classes`, `.../nft_classes/:id/tokens` (+ `:token_id/claimed`, `:token_id/sender`), `/api/v2/nft/cota/transactions`, `/api/v2/nft/cota/issuers/:id` (+ `:id/minted`) — CoTA Aggregator via mockable `CotaClient` |
| GET | `/api/v2/rgb_transactions`, `/api/v2/rgb_live_cells`, `/api/v2/rgb_assets_statistics`, `/api/v2/rgb_top_holders/:id`, `/api/v2/udt_hourly_statistics` (+ `:id`) |
| GET | `/api/v2/bitcoin_statistics`, `/api/v2/bitcoin_addresses/:id` (+ `:id/rgb_cells`, `:id/udt_accounts`) — Bitcoin RPC via mockable `RpcClient` |
| GET/POST | `/api/v2/fiber/peers`, `/api/v2/fiber/peers/:peer_id`, `/api/v2/fiber/channels/:channel_id`, `/api/v2/fiber/graph_nodes` (+ `/addresses`, `:node_id`, `:node_id/graph_channels`, `:node_id/transactions`), `/api/v2/fiber/graph_channels`, `/api/v2/fiber/statistics` (+ `:id`) — Fiber RPC via mockable `RpcClient` |
| POST/PUT/GET | `/api/v2/portfolio/sessions` (create JWT), `/api/v2/portfolio/user` (PUT/PATCH, JWT), `/api/v2/portfolio/statistics`, `/api/v2/portfolio/addresses` (POST, JWT), `/api/v2/portfolio/udt_accounts`, `/api/v2/portfolio/ckb_transactions` (+ `download_csv`) — JWT HS256 with `SECRET_KEY_BASE`, signature via mockable `SignatureVerifier` |

## CSV downloads (9 legacy `download_csv` + xUDT snapshot + portfolio)
`blocks.csv`, `ckb_transactions.csv` (address), `contract_transactions.csv`, `dao_depositors.csv`,
`udt_transactions.csv` (udts & fungible_tokens), `xudt_transactions.csv`, `xudt_snapshot.csv`,
`inscription_transactions.csv`, `token_transfers.csv`, `portfolio_ckb_transactions.csv` —
all `text/csv; charset=utf-8; header=present` + `attachment;filename=...`, matching legacy names.

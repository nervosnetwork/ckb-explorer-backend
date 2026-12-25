-- Deterministic seed for ckb-explorer-rust parity/contract tests.
-- Load after ../ckb-explorer/db/structure.sql. Idempotent-ish: run on a fresh DB.
BEGIN;
TRUNCATE account_books, address_udt_transactions, udt_transactions, cell_data, cell_inputs,
  cell_dependencies, witnesses, header_dependencies, dao_events, udt_holder_allocations,
  udt_verifications, portfolios, users, token_transfers, token_items, token_collections,
  udt_accounts, cell_deps_out_points, cell_outputs, ckb_transactions, blocks, addresses,
  lock_scripts, type_scripts, udts, contracts, dao_contracts, daily_statistics,
  epoch_statistics, statistic_infos, table_record_counts, mining_infos,
  fiber_peers, fiber_graph_nodes, fiber_channels, fiber_graph_channels, fiber_statistics,
  bitcoin_addresses, bitcoin_transactions, bitcoin_statistics, rgbpp_assets_statistics,
  udt_hourly_statistics, omiga_inscription_infos,
  bitcoin_address_mappings, bitcoin_annotations, bitcoin_vouts, bitcoin_transfers, fiber_transactions, ssri_contracts, fiber_udt_cfg_infos CASCADE;

INSERT INTO lock_scripts (id, args, code_hash, hash_type, script_hash, created_at, updated_at)
VALUES (1, decode('aabb','hex'), decode('0101010101010101010101010101010101010101010101010101010101010101','hex'), 'type', '0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee', now(), now());
INSERT INTO type_scripts (id, args, code_hash, hash_type, script_hash, created_at, updated_at)
VALUES (1, decode('ccdd','hex'), decode('0202020202020202020202020202020202020202020202020202020202020202','hex'), 'type', '0x1111111111111111111111111111111111111111111111111111111111111111', now(), now()),
       (2, decode('eeff','hex'), decode('0202020202020202020202020202020202020202020202020202020202020202','hex'), 'type', '0x2222222222222222222222222222222222222222222222222222222222222222', now(), now());

INSERT INTO addresses (id, balance, address_hash, ckb_transactions_count, lock_hash, dao_deposit, interest, live_cells_count, mined_blocks_count, average_deposit_time, unclaimed_compensation, lock_script_id, balance_occupied, created_at, updated_at)
VALUES (1, 10000000000, 'ckb1qzda0cr08m85hc8jlnfp3zer7xulejywt49kt2rr0vthywaa50xwsqwpjry5z4tur6f5t7rq0s3g72aup40k9qy0h', 1, decode('eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee','hex'), 500000000, 1000, 1, 1, 100, 100, 1, 6100000000, now(), now());

INSERT INTO blocks (id, block_hash, number, parent_hash, timestamp, transactions_root, uncles_count, version, proposals_count, cell_consumed, miner_hash, reward, total_transaction_fee, ckb_transactions_count, total_cell_capacity, epoch, reward_status, received_tx_fee_status, received_tx_fee, nonce, start_number, length, live_cell_changes, block_size, cycles, difficulty, created_at, updated_at)
VALUES (1, decode('abababababababababababababababababababababababababababababababab','hex'), 1, decode('0000000000000000000000000000000000000000000000000000000000000000','hex'), 1700000000000, decode('2222222222222222222222222222222222222222222222222222222222222222','hex'), 0, 0, 0, 1000, '0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee', 100000000, 1000, 1, 20000000000, 0, 0, 0, 1000, 0, 0, 100, 0, 800, 1000, 1000, now(), now());

-- Seed a valid DAO header for the indexed circulating supply in quantum_stats.
UPDATE blocks SET dao = '0xe70348f00ed90b5140420f00000000006c030000000000000000000000000000' WHERE id = 1;

INSERT INTO ckb_transactions (id, tx_hash, block_id, block_number, block_timestamp, tx_status, version, is_cellbase, transaction_fee, live_cell_changes, capacity_involved, bytes, cycles, tx_index)
VALUES (1, decode('cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd','hex'), 1, 1, 1700000000000, 2, 0, false, 1000, 0, 10000000000, 200, 500, 0),
       (2, decode('efefefefefefefefefefefefefefefefefefefefefefefefefefefefefefefef','hex'), 1, 1, 1700000000000, 0, 0, false, 2000, 0, 500000000, 150, 300, 1);

INSERT INTO cell_outputs (id, capacity, ckb_transaction_id, status, address_id, block_id, tx_hash, cell_index, cell_type, data_size, occupied_capacity, block_timestamp, type_hash, lock_script_id, type_script_id, created_at, updated_at)
VALUES (1, 7000000000, 1, 0, 1, 1, decode('cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd','hex'), 1, 0, 4, 6100000000, 1700000000000, '0x1111111111111111111111111111111111111111111111111111111111111111', 1, 1, now(), now());
INSERT INTO cell_inputs (id, ckb_transaction_id, previous_cell_output_id, from_cell_base, block_id, cell_type, "index", previous_tx_hash, previous_index, created_at, updated_at)
VALUES (1, 1, 1, false, 1, 0, 0, decode('cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd','hex'), 0, now(), now());
INSERT INTO cell_data (cell_output_id, data) VALUES (1, decode('deadbeef','hex'));
INSERT INTO account_books (id, address_id, ckb_transaction_id, income, block_number, tx_index) VALUES (1, 1, 1, 100, 1, 0);
INSERT INTO witnesses (id, data, ckb_transaction_id, "index") VALUES (1, decode('00','hex'), 1, 0);
INSERT INTO header_dependencies (id, header_hash, ckb_transaction_id, "index") VALUES (1, decode('3333333333333333333333333333333333333333333333333333333333333333','hex'), 1, 0);
INSERT INTO cell_dependencies (id, ckb_transaction_id, contract_cell_id) VALUES (1, 1, 1);

INSERT INTO udts (id, code_hash, hash_type, args, type_hash, full_name, symbol, decimal, description, icon_file, operator_website, addresses_count, total_amount, udt_type, published, block_timestamp, issuer_address, ckb_transactions_count, email, created_at, updated_at)
VALUES (1, decode('0202020202020202020202020202020202020202020202020202020202020202','hex'), 'type', decode('ccdd','hex'), '0x1111111111111111111111111111111111111111111111111111111111111111', 'Test Token', 'TT', 8, 'test udt', '', '', 1, 1000000, 0, true, 1700000000000, 'ckb1qzda0cr08m85hc8jlnfp3zer7xulejywt49kt2rr0vthywaa50xwsqwpjry5z4tur6f5t7rq0s3g72aup40k9qy0h', 1, 'owner@example.com', now(), now()),
       (2, decode('0202020202020202020202020202020202020202020202020202020202020202','hex'), 'type', decode('eeff','hex'), '0x2222222222222222222222222222222222222222222222222222222222222222', 'Test XUDT', 'TX', 8, 'test xudt', '', '', 1, 2000000, 5, true, 1700000000000, 'ckb1qzda0cr08m85hc8jlnfp3zer7xulejywt49kt2rr0vthywaa50xwsqwpjry5z4tur6f5t7rq0s3g72aup40k9qy0h', 1, 'owner@example.com', now(), now());
INSERT INTO udt_transactions (udt_id, ckb_transaction_id) VALUES (1, 1);
INSERT INTO address_udt_transactions (ckb_transaction_id, address_id) VALUES (1, 1);
INSERT INTO udt_accounts (id, udt_type, full_name, symbol, decimal, amount, published, code_hash, type_hash, address_id, udt_id, created_at, updated_at)
VALUES (1, 0, 'Test Token', 'TT', 8, 1000000, true, decode('0202020202020202020202020202020202020202020202020202020202020202','hex'), '0x1111111111111111111111111111111111111111111111111111111111111111', 1, 1, now(), now());
INSERT INTO udt_verifications (id, udt_id, token, sent_at, created_at, updated_at) VALUES (1, 1, 123456, now() - interval '2 minutes', now(), now());
INSERT INTO udt_hourly_statistics (id, udt_id, ckb_transactions_count, amount, holders_count, created_at, updated_at) VALUES (1, 1, 1, 100, 1, now(), now());
INSERT INTO udt_holder_allocations (id, udt_id, btc_holder_count, ckb_holder_count, created_at, updated_at) VALUES (1, 1, 0, 1, now(), now());
INSERT INTO omiga_inscription_infos (id, code_hash, hash_type, args, decimal, name, symbol, udt_hash, mint_status, udt_id, created_at, updated_at)
VALUES (1, decode('0303030303030303030303030303030303030303030303030303030303030303','hex'), 'type', decode('99','hex'), 0, 'Omiga', 'OMG', decode('4444444444444444444444444444444444444444444444444444444444444444','hex'), 0, 1, now(), now());

INSERT INTO contracts (id, hash_type, name, description, verified, deprecated, ckb_transactions_count, referring_cells_count, total_referring_cells_capacity, addresses_count, type_hash, data_hash, deployed_cell_output_id, is_type_script, is_lock_script, deployed_block_timestamp, contract_cell_id, created_at, updated_at)
VALUES (1, 'type', 'Test Contract', 'test', true, false, 1, 1, 7000000000, 1, decode('1111111111111111111111111111111111111111111111111111111111111111','hex'), decode('5555555555555555555555555555555555555555555555555555555555555555','hex'), 1, true, false, 1700000000000, 1, now(), now());
INSERT INTO cell_deps_out_points (id, tx_hash, cell_index, deployed_cell_output_id, contract_cell_id, created_at, updated_at)
VALUES (1, decode('cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd','hex'), 1, 1, 1, now(), now());
INSERT INTO dao_contracts (id, total_deposit, depositors_count, created_at, updated_at) VALUES (1, 500000000, 1, now(), now());
INSERT INTO dao_events (id, block_id, ckb_transaction_id, address_id, contract_id, event_type, value, status, block_timestamp, cell_index, cell_output_id, created_at, updated_at)
VALUES (1, 1, 1, 1, 1, 0, 500000000, 0, 1700000000000, 1, 1, now(), now());

INSERT INTO daily_statistics (id, transactions_count, addresses_count, total_dao_deposit, created_at_unixtimestamp, total_supply, circulating_supply, created_at, updated_at)
VALUES (1, 1, 1, 500000000, 1700000000, 3360000000000000000, 3000000000000000000, now(), now());
INSERT INTO epoch_statistics (id, difficulty, uncle_rate, epoch_number, hash_rate, epoch_time, epoch_length, largest_block_number, largest_block_size, largest_tx_hash, largest_tx_bytes, max_block_cycles, max_tx_cycles, created_at, updated_at)
VALUES (1, 1000, 0, 0, 1000, 100000, 100, 1, 800, '0xcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd', 200, 1000, 900, now(), now());
INSERT INTO statistic_infos (id, transactions_last_24hrs, transactions_count_per_minute, average_block_time, hash_rate, created_at, updated_at)
VALUES (1, 1, 0, 8, 1000, now(), now());
INSERT INTO table_record_counts (id, table_name, count, created_at, updated_at) VALUES (1, 'blocks', 1, now(), now()), (2, 'ckb_transactions', 2, now(), now());
INSERT INTO mining_infos (id, created_at, updated_at) VALUES (1, now(), now());

INSERT INTO token_collections (id, standard, name, description, icon_url, items_count, holders_count, symbol, verified, type_script_id, sn, tags, created_at, updated_at)
VALUES (1, 'm_nft', 'Test Collection', 'desc', '', 1, 1, 'TC', true, 1, 'TC', '{}', now(), now());
INSERT INTO token_items (id, collection_id, token_id, name, icon_url, owner_id, metadata_url, status, type_script_id, created_at, updated_at)
VALUES (1, 1, 1, 'Item 1', '', 1, '', 1, 1, now(), now());
INSERT INTO token_transfers (id, item_id, from_id, to_id, transaction_id, action, created_at, updated_at) VALUES (1, 1, 1, 1, 1, 1, now(), now());

INSERT INTO users (id, uuid, identifier, name, created_at, updated_at) VALUES (1, '11111111-2222-3333-4444-555555555555', 'ckb1qzda0cr08m85hc8jlnfp3zer7xulejywt49kt2rr0vthywaa50xwsqwpjry5z4tur6f5t7rq0s3g72aup40k9qy0h', 'Seed User', now(), now());
INSERT INTO portfolios (id, user_id, address_id) VALUES (1, 1, 1);

INSERT INTO fiber_peers (id, name, peer_id, rpc_listening_addr, chain_hash, created_at, updated_at) VALUES (1, 'seed-peer', 'peer-seed-1', ARRAY['127.0.0.1:8227'], '0x00', now(), now());
INSERT INTO fiber_graph_nodes (id, node_name, node_id, addresses, "timestamp", chain_hash, created_at, updated_at) VALUES (1, 'seed-node', 'node-seed-1', ARRAY[]::varchar[], 1700000000, '0x00', now(), now());
INSERT INTO fiber_channels (id, peer_id, channel_id, state_name, state_flags, local_balance, remote_balance, fiber_peer_id, created_at, updated_at) VALUES (1, 'peer-seed-1', 'channel-seed-1', 'operational', ARRAY['active'], 100, 100, 1, now(), now());
INSERT INTO fiber_graph_channels (id, created_at, updated_at) VALUES (1, now(), now());
INSERT INTO fiber_statistics (id, total_nodes, total_channels, total_capacity, created_at, updated_at) VALUES (1, 1, 1, 100, now(), now());

INSERT INTO bitcoin_addresses (id, address_hash, created_at, updated_at) VALUES (1, 'bc1qseedaddress000000000000000000000000', now(), now());
INSERT INTO bitcoin_transactions (id, txid, tx_hash, created_at, updated_at) VALUES (1, 'seedtxid000000000000000000000000000000000000000000000000000001', decode('6666666666666666666666666666666666666666666666666666666666666666','hex'), now(), now());
INSERT INTO bitcoin_statistics (id, "timestamp", transactions_count, addresses_count) VALUES (1, 1700000000, 1, 1);
INSERT INTO rgbpp_assets_statistics (id, indicator, value, network, created_at, updated_at) VALUES (1, 2, 1, 0, now(), now());

INSERT INTO bitcoin_address_mappings (id, bitcoin_address_id, ckb_address_id, created_at, updated_at) VALUES (1, 1, 1, now(), now());
INSERT INTO bitcoin_annotations (id, ckb_transaction_id, leap_direction, transfer_step, tags, created_at, updated_at) VALUES (1, 1, 0, 0, ARRAY['rgbpp','btc_time'], now(), now());
INSERT INTO bitcoin_vouts (id, bitcoin_transaction_id, bitcoin_address_id, data, "index", op_return, ckb_transaction_id, cell_output_id, address_id, status, created_at, updated_at)
VALUES (1, 1, 1, decode('aabbcc','hex'), 0, true, 1, 1, 1, 0, now(), now());
INSERT INTO fiber_transactions (id, fiber_peer_id, fiber_channel_id, ckb_transaction_id, created_at, updated_at) VALUES (1, 1, 1, 1, now(), now());
INSERT INTO ssri_contracts (id, contract_id, methods, is_udt, code_hash, hash_type, created_at, updated_at)
VALUES (1, 1, ARRAY['udt_name'], true, decode('0202020202020202020202020202020202020202020202020202020202020202','hex'), 'type', now(), now());
UPDATE fiber_graph_channels SET channel_outpoint = 'outpoint-seed-1', node1 = 'node-seed-1', node2 = 'node-seed-2', chain_hash = '0x00', capacity = 100, created_timestamp = 1700000000 WHERE id = 1;
INSERT INTO fiber_udt_cfg_infos (id, fiber_graph_node_id, udt_id, auto_accept_amount, created_at, updated_at) VALUES (1, 1, 1, 100, now(), now());
INSERT INTO bitcoin_transfers (id, bitcoin_transaction_id, ckb_transaction_id, cell_output_id, lock_type, created_at, updated_at) VALUES (1, 1, 1, 1, 0, now(), now());

SELECT setval('fiber_peers_id_seq', (SELECT max(id) FROM fiber_peers));
SELECT setval('users_id_seq', (SELECT max(id) FROM users));
SELECT setval('portfolios_id_seq', (SELECT max(id) FROM portfolios));
SELECT setval('udt_verifications_id_seq', (SELECT max(id) FROM udt_verifications));
SELECT setval('addresses_id_seq', (SELECT max(id) FROM addresses));
SELECT setval('blocks_id_seq', (SELECT max(id) FROM blocks));
SELECT setval('ckb_transactions_id_seq', (SELECT max(id) FROM ckb_transactions));
SELECT setval('cell_outputs_id_seq', (SELECT max(id) FROM cell_outputs));
SELECT setval('cell_inputs_id_seq', (SELECT max(id) FROM cell_inputs));
SELECT setval('lock_scripts_id_seq', (SELECT max(id) FROM lock_scripts));
SELECT setval('type_scripts_id_seq', (SELECT max(id) FROM type_scripts));
SELECT setval('udts_id_seq', (SELECT max(id) FROM udts));
SELECT setval('contracts_id_seq', (SELECT max(id) FROM contracts));
SELECT setval('token_collections_id_seq', (SELECT max(id) FROM token_collections));
SELECT setval('token_items_id_seq', (SELECT max(id) FROM token_items));
COMMIT;

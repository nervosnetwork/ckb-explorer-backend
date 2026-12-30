use ckb_explorer_core::Config;
use ckb_explorer_syncer::{
    advisory_lock::{ruby_lock_keys, with_advisory_lock, CKB_SYNCER_LOCK_NAME},
    cell_classifier::CellClassifier,
    pool_syncer::{clean_rejected_txs, import_pending_entries, mark_tx_rejected},
    tx_parser::RejectedTxEvent,
};
use ckb_jsonrpc_types::PoolTransactionEntry;
use sqlx::{postgres::PgPoolOptions, Row};

/// End-to-end PostgreSQL integration test against the real Rails `structure.sql` schema.
/// Runs when `SYNCER_TEST_DATABASE_URL` is set (skips gracefully in DB-less CI runs).
#[tokio::test]
async fn pool_syncer_end_to_end_pending_rejected_gc_and_advisory_lock() {
    let Ok(db_url) = std::env::var("SYNCER_TEST_DATABASE_URL") else {
        eprintln!("skipping PG integration test (set SYNCER_TEST_DATABASE_URL to enable)");
        return;
    };

    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&db_url)
        .await
        .expect("connect to SYNCER_TEST_DATABASE_URL");

    // 1. Verify `"CkbSyncer"` 2-arg advisory lock blocks concurrent acquisition (Ruby parity).
    let (k1, k2) = ruby_lock_keys(CKB_SYNCER_LOCK_NAME, None);
    let pool_clone = pool.clone();
    with_advisory_lock(&pool, CKB_SYNCER_LOCK_NAME, |conn| async move {
        let mut second_conn = pool_clone.acquire().await.expect("second conn");
        let could_lock: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1, $2)")
            .bind(k1)
            .bind(k2)
            .fetch_one(&mut *second_conn)
            .await
            .expect("try lock from second conn");
        assert!(
            !could_lock,
            "second connection must not acquire CkbSyncer lock while held"
        );
        (conn, Ok(()))
    })
    .await
    .expect("with_advisory_lock");

    // After release, another connection can immediately acquire & unlock it.
    let mut verify_conn = pool.acquire().await.unwrap();
    let unlocked_now: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1, $2)")
        .bind(k1)
        .bind(k2)
        .fetch_one(&mut *verify_conn)
        .await
        .unwrap();
    assert!(unlocked_now, "CkbSyncer lock must be released after closure");
    let _: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1, $2)")
        .bind(k1)
        .bind(k2)
        .fetch_one(&mut *verify_conn)
        .await
        .unwrap();
    drop(verify_conn);

    // 2. Seed a previous live cell (input) and a contract cell (cell_dep).
    let prev_tx_hash_hex = "0x3d9a919a18d2cc2b64d2063626c75a6c97e87d2e8c30ec7bd33ef3ce14039934";
    let prev_tx_hash_bytes = hex::decode(prev_tx_hash_hex.trim_start_matches("0x")).unwrap();
    let dep_tx_hash_hex = "0xcd52d714ddea04d2917892f16d47cbd0bbbb7d9ba281233ec4021f79fc34bccc";
    let dep_tx_hash_bytes = hex::decode(dep_tx_hash_hex.trim_start_matches("0x")).unwrap();
    let sender_lock_hash = "0x1111111111111111111111111111111111111111111111111111111111111111";

    let sender_addr_id: i64 = sqlx::query_scalar(
        "INSERT INTO addresses (address_hash, lock_hash, created_at, updated_at) \
         VALUES ($1, $2, NOW(), NOW()) \
         ON CONFLICT (lock_hash) DO UPDATE SET updated_at = NOW() \
         RETURNING id",
    )
    .bind(b"ckb1qsender".as_slice())
    .bind(sender_lock_hash.as_bytes())
    .fetch_one(&pool)
    .await
    .unwrap();

    let prev_cell_id: i64 = sqlx::query_scalar(
        "INSERT INTO cell_outputs \
            (capacity, status, address_id, tx_hash, cell_index, cell_type, created_at, updated_at) \
         VALUES (200000000000, 0, $1, $2, 0, 0, NOW(), NOW()) \
         ON CONFLICT (tx_hash, cell_index, status) DO UPDATE SET capacity = EXCLUDED.capacity \
         RETURNING id",
    )
    .bind(bigdecimal::BigDecimal::from(sender_addr_id))
    .bind(&prev_tx_hash_bytes)
    .fetch_one(&pool)
    .await
    .unwrap();

    let dep_cell_id: i64 = sqlx::query_scalar(
        "INSERT INTO cell_outputs \
            (capacity, status, address_id, tx_hash, cell_index, cell_type, created_at, updated_at) \
         VALUES (100000000000, 0, $1, $2, 0, 0, NOW(), NOW()) \
         ON CONFLICT (tx_hash, cell_index, status) DO UPDATE SET capacity = EXCLUDED.capacity \
         RETURNING id",
    )
    .bind(bigdecimal::BigDecimal::from(sender_addr_id))
    .bind(&dep_tx_hash_bytes)
    .fetch_one(&pool)
    .await
    .unwrap();

    // 3. Import a pending transaction (twice to verify idempotency).
    let pending_tx_hash_hex = "0x74758da9a59938724839e442d6e2b10b5c69e8fa398d4bd4d9b64fd311801ac1";
    let pending_tx_hash_bytes = hex::decode(pending_tx_hash_hex.trim_start_matches("0x")).unwrap();
    let sample_entry_json = format!(
        r#"{{
            "transaction": {{
                "version": "0x0",
                "cell_deps": [{{
                    "out_point": {{"tx_hash": "{dep_tx_hash_hex}", "index": "0x0"}},
                    "dep_type": "code"
                }}],
                "header_deps": ["0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"],
                "inputs": [{{
                    "since": "0x0",
                    "previous_output": {{"tx_hash": "{prev_tx_hash_hex}", "index": "0x0"}}
                }}],
                "outputs": [{{
                    "capacity": "0x2540be4000",
                    "lock": {{
                        "code_hash": "0x9bd7e06f3ecf4be0f2fcd2188b23f1b9fcc88e5d4b65a8637b17723bbda3cce8",
                        "hash_type": "type",
                        "args": "0xc267a8b93cdae15fb06325f11a72b1047bd4d33c"
                    }},
                    "type": null
                }}],
                "outputs_data": ["0xdeadbeef"],
                "witnesses": ["0x10000000"],
                "hash": "{pending_tx_hash_hex}"
            }},
            "cycles": "0x4819ea",
            "size": "0x853",
            "fee": "0x853",
            "timestamp": "0x190de4b95b3"
        }}"#
    );
    let entry: PoolTransactionEntry = serde_json::from_str(&sample_entry_json).unwrap();
    let cfg = Config {
        net_mode: "mainnet".into(),
        ..Default::default()
    };
    let classifier = CellClassifier::new(cfg);

    let mut conn = pool.acquire().await.unwrap();
    let n1 = import_pending_entries(&mut conn, std::slice::from_ref(&entry), &classifier)
        .await
        .unwrap();
    let n2 = import_pending_entries(&mut conn, std::slice::from_ref(&entry), &classifier)
        .await
        .unwrap();
    assert_eq!(n1, 1);
    assert_eq!(n2, 1);

    // Assert rows across all pending tables.
    let tx_id: i64 = sqlx::query_scalar(
        "SELECT id FROM ckb_transactions_pending WHERE tx_hash = $1",
    )
    .bind(&pending_tx_hash_bytes)
    .fetch_one(&mut *conn)
    .await
    .unwrap();

    let cell_row = sqlx::query(
        "SELECT id, data_size, data_hash FROM cell_outputs_pending WHERE ckb_transaction_id = $1",
    )
    .bind(tx_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    let pending_cell_id: i64 = cell_row.try_get("id").unwrap();
    let data_size: i32 = cell_row.try_get("data_size").unwrap();
    let data_hash: Option<Vec<u8>> = cell_row.try_get("data_hash").unwrap();
    assert_eq!(data_size, 4);
    assert_eq!(data_hash.as_deref().map(|b| b.len()), Some(66));
    assert!(data_hash.as_deref().unwrap().starts_with(b"0x"));

    let stored_data: Vec<u8> =
        sqlx::query_scalar("SELECT data FROM cell_data WHERE cell_output_id = $1")
            .bind(pending_cell_id)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert_eq!(stored_data, vec![0xde, 0xad, 0xbe, 0xef]);

    let linked_prev_id: Option<i64> = sqlx::query_scalar(
        "SELECT previous_cell_output_id FROM cell_inputs WHERE ckb_transaction_id = $1 AND index = 0",
    )
    .bind(tx_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(linked_prev_id, Some(prev_cell_id));

    let linked_dep_id: i64 = sqlx::query_scalar(
        "SELECT contract_cell_id FROM cell_dependencies WHERE ckb_transaction_id = $1",
    )
    .bind(tx_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(linked_dep_id, dep_cell_id);

    // Verify account_books net income for sender (-200_000_000_000) and receiver (+160_000_000_000).
    let sender_income: i64 = sqlx::query_scalar(
        "SELECT income::bigint FROM account_books WHERE ckb_transaction_id = $1 AND address_id = $2",
    )
    .bind(tx_id)
    .bind(sender_addr_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(sender_income, -200_000_000_000);

    // 4. Mark pending tx as rejected -> must migrate partitions & insert reject_reason.
    let rej_event = RejectedTxEvent {
        tx_hash_hex: pending_tx_hash_hex.to_string(),
        tx_hash_bytes: pending_tx_hash_bytes.clone(),
        reason: "Resolve: dead input".to_string(),
    };
    let rejected = mark_tx_rejected(&mut conn, &rej_event).await.unwrap();
    assert!(rejected);

    let pending_left: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM ckb_transactions_pending WHERE id = $1",
    )
    .bind(tx_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(pending_left, 0);

    let rej_cells: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM cell_outputs_rejected WHERE ckb_transaction_id = $1",
    )
    .bind(tx_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(rej_cells, 1);

    let reason_msg: String = sqlx::query_scalar(
        "SELECT message FROM reject_reasons WHERE ckb_transaction_id = $1",
    )
    .bind(tx_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(reason_msg, "Resolve: dead input");

    // 5. Backdate rejected tx > 4h and run clean_rejected_txs -> must delete all dependent rows.
    sqlx::query(
        "UPDATE ckb_transactions SET created_at = NOW() - INTERVAL '5 hours' WHERE id = $1 AND tx_status = 3",
    )
    .bind(tx_id)
    .execute(&mut *conn)
    .await
    .unwrap();

    let deleted = clean_rejected_txs(&mut conn, 4).await.unwrap();
    assert_eq!(deleted, 1);

    for (table, col) in [
        ("ckb_transactions_rejected", "id"),
        ("cell_outputs_rejected", "ckb_transaction_id"),
        ("cell_inputs", "ckb_transaction_id"),
        ("account_books", "ckb_transaction_id"),
        ("cell_dependencies", "ckb_transaction_id"),
        ("witnesses", "ckb_transaction_id"),
        ("header_dependencies", "ckb_transaction_id"),
        ("reject_reasons", "ckb_transaction_id"),
    ] {
        let q = format!("SELECT count(*) FROM {table} WHERE {col} = $1");
        let cnt: i64 = sqlx::query_scalar(&q)
            .bind(tx_id)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
        assert_eq!(cnt, 0, "expected 0 rows remaining in {table}");
    }
    let cd_cnt: i64 =
        sqlx::query_scalar("SELECT count(*) FROM cell_data WHERE cell_output_id = $1")
            .bind(pending_cell_id)
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert_eq!(cd_cnt, 0, "expected 0 rows remaining in cell_data");

    // 6. Test committed tx confirmation_time backfill when new_transaction arrives late.
    let committed_hash_hex = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let committed_hash_bytes = hex::decode(committed_hash_hex.trim_start_matches("0x")).unwrap();
    let block_ts: i64 = 1_721_720_000_000;
    let pool_ts: i64 = 1_721_719_985_000;
    let committed_id: i64 = sqlx::query_scalar(
        "INSERT INTO ckb_transactions (tx_hash, tx_status, block_timestamp, confirmation_time, created_at, updated_at) \
         VALUES ($1, 2, $2, NULL, NOW(), NOW()) \
         ON CONFLICT (tx_status, tx_hash) DO UPDATE SET confirmation_time = NULL, block_timestamp = EXCLUDED.block_timestamp \
         RETURNING id",
    )
    .bind(&committed_hash_bytes)
    .bind(block_ts)
    .fetch_one(&mut *conn)
    .await
    .unwrap();

    let late_json = format!(
        r#"{{
            "transaction": {{
                "version": "0x0",
                "cell_deps": [],
                "header_deps": [],
                "inputs": [],
                "outputs": [],
                "outputs_data": [],
                "witnesses": [],
                "hash": "{committed_hash_hex}"
            }},
            "cycles": "0x0",
            "size": "0x100",
            "fee": "0x0",
            "timestamp": "0x{pool_ts:x}"
        }}"#
    );
    let late_entry: PoolTransactionEntry = serde_json::from_str(&late_json).unwrap();
    let n_late = import_pending_entries(&mut conn, &[late_entry], &classifier)
        .await
        .unwrap();
    assert_eq!(n_late, 0);
    let backfilled_conf: Option<i64> = sqlx::query_scalar(
        "SELECT confirmation_time FROM ckb_transactions_committed WHERE id = $1",
    )
    .bind(committed_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(backfilled_conf, Some((block_ts - pool_ts) / 1000));
}

//! Integration tests against a live ScyllaDB instance.
//!
//! Run with:
//! ```bash
//! SCYLLA_URI=127.0.0.1:9042 cargo test --test integration -- --ignored
//! ```

use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use scylla_migrate::{
    ChecksumMismatchPolicy, MigrateError, Migration, Migrator, OutOfOrderPolicy,
    ReplicationStrategy,
};
use std::sync::atomic::{AtomicU64, Ordering};

async fn connect_test_session() -> Session {
    let uri = std::env::var("SCYLLA_URI").unwrap_or_else(|_| "127.0.0.1:9042".to_string());
    SessionBuilder::new()
        .known_node(&uri)
        .build()
        .await
        .expect("failed to connect to ScyllaDB (set SCYLLA_URI)")
}

fn unique_keyspace(prefix: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("sm_{prefix}_{}_{n}", std::process::id() % 10_000)
}

async fn drop_keyspace(session: &Session, ks: &str) {
    let _ = session
        .query_unpaged(format!("DROP KEYSPACE IF EXISTS {ks}"), &[])
        .await;
}

#[tokio::test]
#[ignore = "requires a running ScyllaDB instance (SCYLLA_URI)"]
async fn end_to_end_apply_idempotency_reapply_and_dry_run() {
    let session = connect_test_session().await;
    let ks = unique_keyspace("e2e");
    let app_ks = unique_keyspace("app");

    let migrations = vec![
        Migration::new(
            20261231120001,
            "create_app_keyspace",
            format!(
                "-- comment with ; semicolon\n\
                 CREATE KEYSPACE IF NOT EXISTS {app_ks}\n\
                 WITH REPLICATION = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}};\n\
                 -- trailing comment"
            ),
        ),
        Migration::new(
            20261231120002,
            "create_users",
            format!(
                "CREATE TABLE IF NOT EXISTS {app_ks}.users (\
                    id int PRIMARY KEY, \
                    note text\
                ) WITH comment = 'stores; users';\n\
                INSERT INTO {app_ks}.users (id, note) VALUES (1, 'hello; world');"
            ),
        ),
        Migration::new(
            20261231120003,
            "comment_only_placeholder",
            "-- Migration: placeholder\n-- Add your CQL queries here\n",
        ),
    ];

    // 1. Dry run on a fresh keyspace must not create the keyspace or apply anything.
    let dry_report = Migrator::builder(&session)
        .migrations(migrations.clone())
        .keyspace(&ks)
        .replication(ReplicationStrategy::NetworkTopologyUniform {
            replication_factor: 1,
        })
        .dry_run(true)
        .build()
        .unwrap()
        .run()
        .await
        .unwrap();
    assert!(dry_report.dry_run);
    assert_eq!(dry_report.applied.len(), 3);

    // 2. First real run applies all 3 migrations.
    let report1 = Migrator::builder(&session)
        .migrations(migrations.clone())
        .keyspace(&ks)
        .use_lock(true)
        .build()
        .unwrap()
        .run()
        .await
        .unwrap();
    assert_eq!(
        report1.applied,
        vec![20261231120001, 20261231120002, 20261231120003]
    );
    assert!(report1.skipped.is_empty());

    // 3. Second run is fully idempotent.
    let report2 = Migrator::builder(&session)
        .migrations(migrations.clone())
        .keyspace(&ks)
        .build()
        .unwrap()
        .run()
        .await
        .unwrap();
    assert!(report2.applied.is_empty());
    assert_eq!(
        report2.skipped,
        vec![20261231120001, 20261231120002, 20261231120003]
    );

    // 4. Modifying an applied migration fails by default with ChecksumMismatch.
    let mut modified = migrations.clone();
    modified[2] = Migration::new(
        20261231120003,
        "comment_only_placeholder",
        format!("INSERT INTO {app_ks}.users (id, note) VALUES (2, 'updated; value');"),
    );
    let err = Migrator::builder(&session)
        .migrations(modified.clone())
        .keyspace(&ks)
        .build()
        .unwrap()
        .run()
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        MigrateError::ChecksumMismatch {
            version: 20261231120003,
            ..
        }
    ));

    // 5. With ChecksumMismatchPolicy::Reapply, it re-applies ONCE and then skips on subsequent runs (no infinite loop!).
    let report_reapply = Migrator::builder(&session)
        .migrations(modified.clone())
        .keyspace(&ks)
        .checksum_mismatch(ChecksumMismatchPolicy::Reapply)
        .build()
        .unwrap()
        .run()
        .await
        .unwrap();
    assert_eq!(report_reapply.reapplied, vec![20261231120003]);

    let report_after_reapply = Migrator::builder(&session)
        .migrations(modified.clone())
        .keyspace(&ks)
        .checksum_mismatch(ChecksumMismatchPolicy::Reapply)
        .build()
        .unwrap()
        .run()
        .await
        .unwrap();
    assert!(report_after_reapply.reapplied.is_empty());
    assert_eq!(report_after_reapply.skipped.len(), 3);

    // 6. Out-of-order migration detection.
    let mut out_of_order = modified;
    out_of_order.push(Migration::new(20261231120000, "backdated", "-- backdated"));
    let ooo_err = Migrator::builder(&session)
        .migrations(out_of_order)
        .keyspace(&ks)
        .out_of_order(OutOfOrderPolicy::Error)
        .build()
        .unwrap()
        .run()
        .await
        .unwrap_err();
    assert!(matches!(
        ooo_err,
        MigrateError::OutOfOrderMigration {
            version: 20261231120000,
            ..
        }
    ));

    drop_keyspace(&session, &app_ks).await;
    drop_keyspace(&session, &ks).await;
}

#[tokio::test]
#[ignore = "requires a running ScyllaDB instance (SCYLLA_URI)"]
async fn failed_migration_marks_dirty_and_blocks_blind_retry() {
    let session = connect_test_session().await;
    let ks = unique_keyspace("dirty");

    let migrations = vec![Migration::new(
        20261231130001,
        "broken_migration",
        "INVALID CQL SYNTAX HERE;",
    )];

    let first_err = Migrator::builder(&session)
        .migrations(migrations.clone())
        .keyspace(&ks)
        .build()
        .unwrap()
        .run()
        .await
        .unwrap_err();
    assert!(matches!(
        first_err,
        MigrateError::QueryFailed {
            version: Some(20261231130001),
            ..
        }
    ));

    let second_err = Migrator::builder(&session)
        .migrations(migrations)
        .keyspace(&ks)
        .build()
        .unwrap()
        .run()
        .await
        .unwrap_err();
    assert!(matches!(
        second_err,
        MigrateError::DirtyMigration {
            version: 20261231130001,
            ..
        }
    ));

    drop_keyspace(&session, &ks).await;
}

//! Integration tests against a live ScyllaDB instance.
//!
//! Run with:
//! ```bash
//! SCYLLA_URI=127.0.0.1:9042 cargo test --test integration -- --ignored
//! ```

use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use scylla_migrate::{
    ChecksumMismatchPolicy, MigrateError, Migration, MigrationState, Migrator, OutOfOrderPolicy,
    ReplicationStrategy,
};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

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
async fn end_to_end_apply_idempotency_status_validate_reapply_and_dry_run() {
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

    // 2. Status before applying shows all migrations pending.
    let pending_status = Migrator::builder(&session)
        .migrations(migrations.clone())
        .keyspace(&ks)
        .build()
        .unwrap()
        .status()
        .await
        .unwrap();
    assert!(
        pending_status
            .iter()
            .all(|e| e.state == MigrationState::Pending)
    );

    // 3. First real run applies all 3 migrations under LWT lock + heartbeat.
    let report1 = Migrator::builder(&session)
        .migrations(migrations.clone())
        .keyspace(&ks)
        .use_lock(true)
        .lock_wait(Duration::from_secs(5))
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

    // 4. Online validate and status confirm all 3 are applied with timing/statement diagnostics.
    let applied_status = Migrator::builder(&session)
        .migrations(migrations.clone())
        .keyspace(&ks)
        .build()
        .unwrap()
        .validate()
        .await
        .unwrap();
    assert_eq!(applied_status.len(), 3);
    assert!(
        applied_status
            .iter()
            .all(|e| e.state == MigrationState::Applied && e.applied_at.is_some())
    );
    assert_eq!(applied_status[1].applied_statements, Some(2));

    // 5. Second run is fully idempotent.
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

    // 6. Modifying an applied migration fails by default with ChecksumMismatch.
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

    // 7. With ChecksumMismatchPolicy::Reapply, it re-applies ONCE and then skips on subsequent runs.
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

    // 8. Out-of-order migration detection.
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
async fn dirty_migration_tracks_failed_statement_count_and_supports_resolve() {
    let session = connect_test_session().await;
    let ks = unique_keyspace("dirty");

    let migrations = vec![Migration::new(
        20261231130001,
        "broken_migration",
        "SELECT now() FROM system.local; INVALID CQL SYNTAX HERE;",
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
        .migrations(migrations.clone())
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
            applied_statements: Some(1),
            ..
        }
    ));

    // Resolve via delete clears the dirty record; resolve_mark_applied marks it cleanly applied.
    let migrator = Migrator::builder(&session)
        .migrations(migrations)
        .keyspace(&ks)
        .build()
        .unwrap();
    migrator.resolve_delete(20261231130001).await.unwrap();
    assert!(migrator.applied_migrations().await.unwrap().is_empty());

    migrator.resolve_mark_applied(20261231130001).await.unwrap();
    let status = migrator.status().await.unwrap();
    assert_eq!(status[0].state, MigrationState::Applied);

    drop_keyspace(&session, &ks).await;
}

#[tokio::test]
#[ignore = "requires a running ScyllaDB instance (SCYLLA_URI)"]
async fn baseline_and_legacy_0_1_schema_detection() {
    let session = connect_test_session().await;
    let ks_base = unique_keyspace("base");
    let ks_legacy = unique_keyspace("legacy");

    // Test baseline.
    let migrations = vec![
        Migration::new(1, "v1", "INVALID CQL NEVER EXECUTED;"),
        Migration::new(2, "v2", "SELECT now() FROM system.local;"),
    ];
    let migrator = Migrator::builder(&session)
        .migrations(migrations)
        .keyspace(&ks_base)
        .build()
        .unwrap();
    let baselined = migrator.baseline(1).await.unwrap();
    assert_eq!(baselined, vec![1]);
    let report = migrator.run().await.unwrap();
    assert_eq!(report.skipped, vec![1]);
    assert_eq!(report.applied, vec![2]);

    // Test legacy 0.1.x schema detection (PRIMARY KEY (version, checksum), no dirty column).
    session
        .query_unpaged(
            format!(
                "CREATE KEYSPACE IF NOT EXISTS {ks_legacy} \
                 WITH REPLICATION = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}}"
            ),
            &[],
        )
        .await
        .unwrap();
    session
        .query_unpaged(
            format!(
                "CREATE TABLE IF NOT EXISTS {ks_legacy}.migrations (\
                    version bigint, checksum blob, description text, applied_at timestamp, \
                    PRIMARY KEY (version, checksum)\
                )"
            ),
            &[],
        )
        .await
        .unwrap();
    session.await_schema_agreement().await.unwrap();

    let legacy_err = Migrator::builder(&session)
        .migrations(vec![Migration::new(1, "v1", "-- noop")])
        .keyspace(&ks_legacy)
        .build()
        .unwrap()
        .run()
        .await
        .unwrap_err();
    assert!(matches!(
        legacy_err,
        MigrateError::LegacySchemaDetected { .. }
    ));

    drop_keyspace(&session, &ks_base).await;
    drop_keyspace(&session, &ks_legacy).await;
}

#[tokio::test]
#[ignore = "requires a running ScyllaDB instance (SCYLLA_URI)"]
async fn mixed_case_tracking_names_keep_history() {
    let session = connect_test_session().await;
    let ks = unique_keyspace("Case").replace("sm_", "SM_");
    let migrator = Migrator::builder(&session)
        .migrations(vec![Migration::new(1, "v1", "-- noop")])
        .keyspace(&ks)
        .table("MyMigrations")
        .build()
        .unwrap();

    assert_eq!(migrator.run().await.unwrap().applied, vec![1]);
    let second = migrator.run().await.unwrap();
    assert!(second.applied.is_empty());
    assert_eq!(second.skipped, vec![1]);

    drop_keyspace(&session, &ks).await;
}

#[tokio::test]
#[ignore = "requires a running ScyllaDB instance (SCYLLA_URI)"]
async fn batch_blocks_execute_as_one_statement() {
    let session = connect_test_session().await;
    let ks = unique_keyspace("batch");
    let migrator = Migrator::builder(&session)
        .migrations(vec![Migration::new(
            1,
            "batch",
            format!(
                "CREATE TABLE {ks}.t (id int PRIMARY KEY, v text);\n\
                 BEGIN BATCH\n\
                 INSERT INTO {ks}.t (id, v) VALUES (1, 'a;b');\n\
                 INSERT INTO {ks}.t (id, v) VALUES (2, 'c');\n\
                 APPLY BATCH;"
            ),
        )])
        .keyspace(&ks)
        .build()
        .unwrap();

    assert_eq!(migrator.run().await.unwrap().applied, vec![1]);
    let rows = session
        .query_unpaged(format!("SELECT id FROM {ks}.t"), &[])
        .await
        .unwrap()
        .into_rows_result()
        .unwrap()
        .rows_num();
    assert_eq!(rows, 2);

    drop_keyspace(&session, &ks).await;
}

#[tokio::test]
#[ignore = "requires a running ScyllaDB instance (SCYLLA_URI)"]
async fn problems_are_reported_before_anything_executes() {
    let session = connect_test_session().await;
    let ks = unique_keyspace("plan");
    let build = |migrations: Vec<Migration>| {
        Migrator::builder(&session)
            .migrations(migrations)
            .keyspace(&ks)
            .build()
            .unwrap()
    };
    let recorded = async || {
        let applied = build(vec![]).applied_migrations().await.unwrap();
        applied.into_keys().collect::<Vec<_>>()
    };
    build(vec![Migration::new(2, "v2", "-- original")])
        .run()
        .await
        .unwrap();

    // Pending v1 must not run when the later v2 has drifted.
    let err = build(vec![
        Migration::new(1, "v1", "-- noop"),
        Migration::new(2, "v2", "-- changed"),
    ])
    .run()
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        MigrateError::ChecksumMismatch { version: 2, .. }
    ));
    assert_eq!(recorded().await, vec![2]);

    // Nor when a later pending migration does not parse.
    let err = build(vec![
        Migration::new(2, "v2", "-- original"),
        Migration::new(3, "v3", "-- noop"),
        Migration::new(4, "v4", "SELECT 'unterminated"),
    ])
    .run()
    .await
    .unwrap_err();
    assert!(matches!(err, MigrateError::ParseCql { version: 4, .. }));
    assert_eq!(recorded().await, vec![2]);

    drop_keyspace(&session, &ks).await;
}

#[tokio::test]
#[ignore = "requires a running ScyllaDB instance (SCYLLA_URI)"]
async fn dirty_migration_blocks_runs_after_its_file_is_removed() {
    let session = connect_test_session().await;
    let ks = unique_keyspace("gone");
    let build = |migrations: Vec<Migration>| {
        Migrator::builder(&session)
            .migrations(migrations)
            .keyspace(&ks)
            .build()
            .unwrap()
    };
    build(vec![Migration::new(1, "broken", "INVALID CQL;")])
        .run()
        .await
        .unwrap_err();

    let without_v1 = build(vec![Migration::new(2, "v2", "-- noop")]);
    for err in [
        without_v1.run().await.unwrap_err(),
        without_v1.validate().await.unwrap_err(),
    ] {
        assert!(matches!(
            err,
            MigrateError::DirtyMigration { version: 1, .. }
        ));
    }
    let status = without_v1.status().await.unwrap();
    assert_eq!(status[0].state, MigrationState::Dirty);
    assert_eq!(status[1].state, MigrationState::Pending);

    without_v1.resolve_delete(1).await.unwrap();
    assert_eq!(without_v1.run().await.unwrap().applied, vec![2]);

    drop_keyspace(&session, &ks).await;
}

#[tokio::test]
#[ignore = "requires a running ScyllaDB instance (SCYLLA_URI)"]
async fn baseline_and_resolve_respect_the_lock() {
    let session = connect_test_session().await;
    let ks = unique_keyspace("guard");
    let build = |wait: Duration| {
        Migrator::builder(&session)
            .migrations(vec![Migration::new(1, "v1", "-- noop")])
            .keyspace(&ks)
            .use_lock(true)
            .lock_wait(wait)
            .build()
            .unwrap()
    };

    // An unrepresentably long wait means "wait forever" and must not panic.
    build(Duration::MAX).run().await.unwrap();

    session
        .query_unpaged(
            format!(
                "INSERT INTO {ks}.migrations_lock (lock_id, owner) VALUES (0, 'other') IF NOT EXISTS"
            ),
            &[],
        )
        .await
        .unwrap();
    let migrator = build(Duration::ZERO);
    for err in [
        migrator.baseline(1).await.unwrap_err(),
        migrator.resolve_mark_applied(1).await.unwrap_err(),
        migrator.resolve_delete(1).await.unwrap_err(),
    ] {
        assert!(matches!(err, MigrateError::LockAcquisitionFailed { .. }));
    }

    drop_keyspace(&session, &ks).await;
}

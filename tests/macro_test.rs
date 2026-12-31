#![cfg(feature = "macros")]

use scylla_migrate::migrate;

#[test]
fn migrate_macro_embeds_and_sorts_migrations_at_compile_time() {
    let migrations = migrate!("tests/fixtures/migrations");
    assert_eq!(migrations.len(), 2);

    assert_eq!(migrations[0].version, 20261231120001);
    assert_eq!(migrations[0].description, "create_keyspace");
    assert_eq!(migrations[0].statements().unwrap().len(), 1);

    assert_eq!(migrations[1].version, 20261231120002);
    assert_eq!(migrations[1].description, "create_items");
    let stmts = migrations[1].statements().unwrap();
    assert_eq!(stmts.len(), 1);
    assert!(stmts[0].contains("'contains; semicolon'"));
}

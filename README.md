# scylla-migrate

A Rust library and CLI tool for managing ScyllaDB schema migrations. Provides both a programmatic API for Rust applications and a command-line interface for creating and applying CQL migrations.

## Features

- Timestamped `.cql` migration files (`YYYYMMDDHHMMSS_description.cql`) with duplicate-version detection
- Lexical CQL statement splitting (handles `--`, `//`, `/* ... */` comments, `'...'` / `''` literals, `"..."` identifiers, and `$$...$$` dollar-quoted strings)
- SHA-384 checksum verification (line-ending normalized) with configurable drift policy (`Error` by default)
- Dirty-state tracking to surface partially applied non-transactional migrations
- Configurable metadata keyspace, table, replication strategy (including multi-DC `NetworkTopologyStrategy`), and consistency level
- Optional LWT-based distributed locking (`--lock` / `.use_lock(true)`)
- Read-only dry-run mode (`--dry-run` / `.dry_run(true)`)
- Support for both filesystem directories (following symlinks, including Kubernetes ConfigMaps) and in-memory / embedded migrations
- CLI TLS / mTLS support via `rustls` and environment variable configuration

## Installation

### As a CLI Tool

```bash
cargo install scylla-migrate
```

### As a Library

Add `scylla-migrate` to your `Cargo.toml` (disable default features to omit CLI/TLS dependencies):

```toml
[dependencies]
scylla-migrate = { version = "0.2.0", default-features = false }
```

## Usage

### Command Line Interface

#### Creating a New Migration

```bash
# Create a migration in the default directory (./migrations)
scylla-migrate add create_users

# Create a migration in a custom directory
scylla-migrate add create_users --path ./my-migrations
```

This creates a file such as `20261231120000_create_users.cql`:

```sql
-- Migration: create_users
-- Timestamp: 20261231120000

-- Add your CQL queries here
```

#### Running Migrations

`--uri` accepts raw `host:port` contact points, comma-separated node lists, or `scylla://`, `scyllas://`, and `cql://` URIs. Credentials and connection settings can also be supplied via environment variables (`SCYLLA_URI`, `SCYLLA_USER`, `SCYLLA_PASSWORD`, `SCYLLA_KEYSPACE`, `SCYLLA_TLS`, `SCYLLA_CA_CERT`).

```bash
# Run migrations against a local node
scylla-migrate run --uri "127.0.0.1:9042"

# Also supports scylla:// URIs and multiple contact points
scylla-migrate run --path ./my-migrations --uri "scylla://node1:9042,node2:9042"

# Production example: multi-DC replication, TLS, distributed lock, and env-var credentials
export SCYLLA_USER=migrator
export SCYLLA_PASSWORD=secret
scylla-migrate run \
    --uri "scyllas://node1.example.com:9042,node2.example.com:9042" \
    --ca-cert /etc/scylla/ca.pem \
    --keyspace my_app \
    --dc datacenter1:3 \
    --dc datacenter2:3 \
    --lock

# Preview pending migrations without modifying the database
scylla-migrate run --uri "127.0.0.1:9042" --dry-run
```

### Library Usage

```rust
use scylla::client::session_builder::SessionBuilder;
use scylla_migrate::{Migrator, ReplicationStrategy};

async fn migrate_database() -> Result<(), Box<dyn std::error::Error>> {
    let session = SessionBuilder::new()
        .known_node("127.0.0.1:9042")
        .user("username", "password") // Optional authentication
        .build()
        .await?;

    let report = Migrator::builder(&session)
        .migrations_dir("migrations")
        .keyspace("my_app")
        .replication(ReplicationStrategy::NetworkTopology(vec![
            ("datacenter1".to_string(), 3),
        ]))
        .use_lock(true)
        .build()?
        .run()
        .await?;

    println!("Applied {} migration(s)", report.applied.len());
    Ok(())
}
```

You can also run compile-time or in-memory migrations via `Migrator::from_migrations(&session, vec![Migration::new(...)])` or `Migrator::builder(&session).migrations(...)`.

## Migration Files

Migration files are `.cql` files containing one or more CQL statements separated by semicolons. Always use fully-qualified `keyspace.table` names rather than `USE <keyspace>;` so the shared driver `Session` is not mutated:

```sql
-- Migration: create_users
-- Timestamp: 20261231120000

CREATE KEYSPACE IF NOT EXISTS my_app
WITH REPLICATION = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3};

CREATE TYPE IF NOT EXISTS my_app.user_status (
    value text
);

CREATE TABLE IF NOT EXISTS my_app.users (
    user_id uuid,
    email text,
    status frozen<my_app.user_status>,
    created_at timestamp,
    PRIMARY KEY (user_id)
);

CREATE INDEX IF NOT EXISTS idx_users_email ON my_app.users(email);
```

## Migration Tracking

By default, migrations are tracked in `public.migrations` (configurable via `--keyspace` / `--table` or `MigratorBuilder`):

```sql
CREATE TABLE IF NOT EXISTS public.migrations (
    version bigint PRIMARY KEY,
    checksum blob,
    description text,
    applied_at timestamp,
    dirty boolean
);
```

- Each migration version is stored as a single row keyed by `version`.
- Before executing a migration's statements, `dirty` is set to `true`; once all statements complete, `dirty` is cleared to `false`. If a multi-statement migration fails midway (ScyllaDB DDL is non-transactional), subsequent runs stop with `MigrateError::DirtyMigration` until manually resolved.
- If a previously applied migration file is modified, subsequent runs fail with `MigrateError::ChecksumMismatch` unless `--reapply-on-mismatch` / `ChecksumMismatchPolicy::Reapply` is explicitly configured.
- When `--lock` / `.use_lock(true)` is enabled, a lightweight-transaction lease is acquired in `<keyspace>.<table>_lock` before applying migrations. (On tablet-enabled keyspaces, LWTs require ScyllaDB 2025.4+ or `tablets = {'enabled': false}`.)

## Upgrading from `0.1.x`

Version `0.2.0` changes the tracking table primary key from `PRIMARY KEY (version, checksum)` to `PRIMARY KEY (version)` and adds the `dirty boolean` column to fix checksum-drift re-execution bugs. If upgrading an existing `0.1.x` database, migrate or recreate the `public.migrations` table before running `0.2.0`.

## Contributing

Contributions are welcome! Please feel free to submit a Pull Request. For major changes, please open an issue first to discuss what you would like to change.

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## Known Limitations

- No automatic migration rollbacks (ScyllaDB does not support transactional DDL)

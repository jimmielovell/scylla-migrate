# scylla-migrate

A Rust library and CLI tool for managing ScyllaDB schema migrations. Provides a programmatic API, an optional compile-time `migrate!()` embedding macro, and a full-featured CLI for creating, validating, inspecting, applying, baselining, and resolving CQL migrations.

## Features

- Timestamped `.cql` migration files (`YYYYMMDDHHMMSS_description.cql`) with duplicate-version detection
- Lexical CQL statement splitting (keeps `BEGIN BATCH ... APPLY BATCH` blocks whole and handles `--`, `//`, `/* ... */` comments, `'...'` / `''` literals, `"..."` identifiers, and `$$...$$` dollar-quoted strings)
- SHA-384 checksum verification (line-ending normalized) with configurable drift policy (`Error` by default)
- Dirty-state tracking with execution timing (`execution_time_ms`) and `applied_statements` diagnostics, plus safe `resolve` recovery (`--mark-applied` / `--delete`)
- Automatic detection of incompatible `0.1.x` tracking tables (`MigrateError::LegacySchemaDetected`)
- Configurable metadata keyspace, table, replication strategy (including multi-DC `NetworkTopologyStrategy`), consistency level, and connection/request/schema-agreement timeouts
- Optional LWT-based distributed locking (`--lock`) with jittered retry backoff (`--lock-wait`) and automatic background TTL heartbeats
- Operational CLI subcommands: `add`, `run`, `status` (table or `--json`), `validate` (offline or online), `resolve`, and `baseline`
- Both filesystem directories (following symlinks, including Kubernetes ConfigMaps) and compile-time embedded migrations via `migrate!("./migrations")` (`macros` feature)
- CLI TLS / mTLS support via `rustls` and `SCYLLA_*` environment variables
- Lean library builds via `default-features = false` (no `clap`, `anyhow`, `serde_json`, or `rustls` required)

## Installation

### As a CLI Tool

```bash
cargo install --locked scylla-migrate
```

### As a Library

Add `scylla-migrate` to your `Cargo.toml` (disable default features to omit CLI/TLS dependencies, and optionally enable `macros` and/or `serde`):

```toml
[dependencies]
scylla-migrate = { version = "0.2.2", default-features = false, features = ["macros"] }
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

`--uri` accepts raw `host:port` contact points, comma-separated node lists, or `scylla://`, `scyllas://`, and `cql://` URIs. Connection settings can also be supplied via environment variables (`SCYLLA_URI`, `SCYLLA_USER`, `SCYLLA_PASSWORD`, `SCYLLA_KEYSPACE`, `SCYLLA_DEFAULT_KEYSPACE`, `SCYLLA_TLS`, `SCYLLA_CA_CERT`, `SCYLLA_CLIENT_CERT`, `SCYLLA_CLIENT_KEY`). Logs go to stderr, so stdout holds only command output.

```bash
# Run migrations against a local node
scylla-migrate run --uri "127.0.0.1:9042"

# Also supports scylla:// URIs and multiple contact points
scylla-migrate run --path ./my-migrations --uri "scylla://node1:9042,node2:9042"

# Production example: multi-DC replication, TLS, distributed lock with backoff, timeouts, and env-var auth
export SCYLLA_USER=migrator
export SCYLLA_PASSWORD=secret
scylla-migrate run \
    --uri "scyllas://node1.example.com:9042,node2.example.com:9042" \
    --ca-cert /etc/scylla/ca.pem \
    --keyspace my_app \
    --dc datacenter1:3 \
    --dc datacenter2:3 \
    --connect-timeout 15 \
    --request-timeout 120 \
    --schema-agreement-timeout 120 \
    --lock \
    --lock-wait 60

# Preview pending migrations without modifying the database
scylla-migrate run --uri "127.0.0.1:9042" --dry-run
```

#### Inspecting Status, Validating, Resolving, and Baselining

```bash
# Inspect migration status (human-readable table or JSON for scripts/CI)
scylla-migrate status --uri "127.0.0.1:9042"
scylla-migrate status --uri "127.0.0.1:9042" --json

# Offline pre-flight validation in PR CI (no ScyllaDB connection needed)
scylla-migrate validate --path ./migrations

# Online validation against ScyllaDB (checks dirty rows, checksums, out-of-order, missing)
scylla-migrate validate --uri "127.0.0.1:9042" --fail-on-out-of-order

# Recover after manually fixing or reverting a dirty migration
scylla-migrate resolve --uri "127.0.0.1:9042" --version 20261231120001 --mark-applied
scylla-migrate resolve --uri "127.0.0.1:9042" --version 20261231120001 --delete

# Adopt scylla-migrate on an existing database without re-running historical files
scylla-migrate baseline --uri "127.0.0.1:9042" --version 20261231120000
```

### Library Usage

```rust
use scylla::client::session_builder::SessionBuilder;
use scylla_migrate::{Migrator, ReplicationStrategy};
use std::time::Duration;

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
        .lock_wait(Duration::from_secs(30))
        .build()?
        .run()
        .await?;

    println!("Applied {} migration(s)", report.applied.len());
    
    Ok(())
}
```

#### Compile-Time Embedded Migrations (`macros` feature)

For single-binary deployments where `.cql` files are not shipped alongside the executable:

```rust
use scylla_migrate::{Migrator, migrate};

let migrations = migrate!("./migrations"); // validated & embedded at compile time
let report = Migrator::from_migrations(&session, migrations).run().await?;
```

Cargo cannot tell that a file was *added* to the directory, so without a build script a new migration is silently left out until something else recompiles your crate. Add this `build.rs`:

```rust
fn main() {
    println!("cargo:rerun-if-changed=migrations");
}
```

Compiler caches set as `rustc-wrapper` may still serve a stale build, because they cannot see the new file either. Bypass the cache (e.g. `RUSTC_WRAPPER= cargo build`) for release builds.

## Migration Files

Migration files are `.cql` files containing one or more CQL statements separated by semicolons. Prefer fully-qualified `keyspace.table` names (or pass `--default-keyspace` to the CLI) rather than `USE <keyspace>;` so the shared driver `Session` is not mutated mid-migration:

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
    dirty boolean,
    execution_time_ms bigint,
    applied_statements int
);
```

- Each migration version is stored as a single row keyed by `version`.
- Keyspace and table names are folded to lowercase, as ScyllaDB does for unquoted identifiers.
- Every migration is checked (dirty records, checksums, ordering, CQL lexing) before the first one executes, so these problems never leave a run half-applied. A dirty record blocks further runs even if its file has been removed.
- Before executing a migration's statements, `dirty` is set to `true`; on failure, `applied_statements` records how many statements succeeded before the error so operators know where execution stopped. Once resolved manually, run `scylla-migrate resolve --version <V> --mark-applied` or `--delete`.
- If a previously applied migration file is modified, subsequent runs fail with `MigrateError::ChecksumMismatch` unless `--reapply-on-mismatch` / `ChecksumMismatchPolicy::Reapply` is explicitly configured.
- When `--lock` / `.use_lock(true)` is enabled, a lightweight-transaction lease is acquired in `<keyspace>.<table>_lock` (with optional `--lock-wait` retry backoff and automatic TTL refresh every `ttl / 3` seconds). `resolve` and `baseline` accept the same flags. If the lease is lost anyway, no further statement is started and the run fails with `MigrateError::LockLost`.
- The lock is exclusive across all datacenters: it uses `SERIAL` consistency, and tracking reads and writes default to `QUORUM` while locking is enabled. Both need a quorum of all replicas of the tracking keyspace.
- On tablet-enabled keyspaces, LWTs require ScyllaDB 2025.4+. On older versions, create the tracking keyspace with `--tablets false` / `.tablets(false)`.

## Upgrading from `0.1.x`

Version `0.2.0` changes the tracking table primary key from `PRIMARY KEY (version, checksum)` to `PRIMARY KEY (version)` and adds `dirty`, `execution_time_ms`, and `applied_statements`. If `scylla-migrate` detects an existing `0.1.x` table, it fails fast with `MigrateError::LegacySchemaDetected` rather than surfacing a low-level deserialization error. Migrate or recreate the tracking table before running `0.2.0`.

## Contributing

Contributions are welcome! Please feel free to submit a Pull Request. For major changes, please open an issue first to discuss what you would like to change.

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## Known Limitations

- No automatic migration rollbacks (ScyllaDB does not support transactional DDL)

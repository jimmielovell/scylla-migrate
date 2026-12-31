# Changelog

## [0.2.2] - 2026-12-31

### Added

- `MigrateError::LockLost`, returned when the distributed lock is lost during a run. Exhaustive matches on `MigrateError` need a new arm.
- `--tablets <BOOL>` for `run`, `resolve`, and `baseline`, and `--lock` / `--lock-ttl` / `--lock-wait` for `resolve` and `baseline`.

### Changed

- All migrations are checked before the first one executes; previously, earlier pending migrations were applied before a later checksum mismatch, dirty record, or parse error was reported.
- A dirty record now blocks `run` and `validate`, and shows as `dirty` in `status`, even if its migration file is missing.
- Tracking table consistency defaults to `QUORUM` when locking is enabled.
- `baseline` and `resolve` hold the lock when `use_lock` is enabled.
- CLI logs go to stderr instead of stdout.

### Fixed

- Mixed-case tracking keyspace or table names caused every migration to be re-executed on every run. Names are now folded to lowercase.
- The lock heartbeat did not renew the `owner` column, so the lock expired during runs longer than its TTL.
- The lock used `LOCAL_SERIAL` consistency, so each datacenter could acquire it independently.
- `BEGIN BATCH ... APPLY BATCH` blocks were split at their inner semicolons.
- `SCYLLA_TLS` accepts `1`, `yes`, `on`, and similar values, not only `true` and `false`.
- An extremely long `lock_wait` caused a panic.
- A transient error while acquiring the lock, such as a timeout during concurrent schema changes, failed the run immediately. It is now retried.
- The release workflow runs CI and verifies both crates before publishing.

## [0.2.1] - 2026-12-31

### Added

- Operational CLI subcommands and matching library methods on `Migrator`:
  - `status` (human-readable table and `--json` output via the optional `serde` feature)
  - `validate` (offline directory validation via `validate_directory`, or online DB integrity validation when `--uri` is supplied)
  - `resolve` (`--mark-applied` and `--delete`) for safe recovery from dirty migrations
  - `baseline` to record migrations up to a target version without executing their CQL
- Companion `scylla-migrate-macros` crate providing compile-time validated `migrate!("./migrations")` embedding behind the `macros` Cargo feature.
- Smarter LWT distributed locking: configurable `--lock-wait` / `.lock_wait(Duration)` retry with jittered exponential backoff and automatic background TTL refresh heartbeats while migrations execute.
- Richer tracking metadata (`applied_at`, `execution_time_ms`, `applied_statements`) automatically added to existing `0.2.0` tables via `ALTER TABLE`, surfacing how many statements succeeded prior to a dirty failure.
- Automatic detection of incompatible `0.1.x` tracking tables (`MigrateError::LegacySchemaDetected`) via `system_schema.columns`.
- CLI connection timeout flags (`--connect-timeout`, `--request-timeout`, `--schema-agreement-timeout`) and `--default-keyspace` (`SCYLLA_DEFAULT_KEYSPACE`).
- Property tests (`proptest`), black-box CLI tests, compile-time `migrate!` macro tests, `deny.toml`, MSRV (`1.94`) & `cargo-deny` CI jobs, tag-triggered GitHub Release workflow, and tracked `Cargo.lock` for reproducible `cargo install --locked`.

## [0.2.0] - 2026-12-31

### Breaking Changes

- Changed migration tracking table schema to `PRIMARY KEY (version)` with a `dirty boolean` column (fixes infinite re-execution when modifying applied migrations).
- Failing on checksum mismatch is now the default (`ChecksumMismatchPolicy::Error`); pass `--reapply-on-mismatch` or `ChecksumMismatchPolicy::Reapply` to re-run modified migrations.
- Replaced `anyhow::Result` in the public library API with typed `MigrateError` and `MigrationReport`.
- Changed `Migrator::new` to accept `impl AsRef<Path>` instead of `&str`.
- Gated CLI and TLS dependencies behind `cli` and `tls` Cargo features (enabled by default; use `default-features = false` for minimal library builds).

### Added

- `MigratorBuilder` supporting custom keyspace, table, replication strategy (including multi-DC `NetworkTopologyStrategy`), optional `tablets` setting, `--no-create-keyspace`, consistency level, out-of-order and missing-migration policies, dry-run mode, in-memory migrations, and optional LWT distributed locking (`--lock`).
- Lexical CQL statement splitter handling `--`, `//`, and `/* ... */` comments, `'...'` / `''` literals, `"..."` identifiers, and `$$...$$` dollar-quoted strings.
- CLI support for `scylla://`, `scyllas://`, `cql://`, and multi-node contact lists, environment variables (`SCYLLA_URI`, `SCYLLA_USER`, `SCYLLA_PASSWORD`, `SCYLLA_KEYSPACE`, `SCYLLA_TLS`, `SCYLLA_CA_CERT`), and TLS/mTLS via `rustls`.
- Unit tests, ScyllaDB integration tests, GitHub Actions CI workflow, and MIT `LICENSE` file.

### Fixed

- Generated migration filenames now use 14-digit UTC timestamps (`YYYYMMDDHHMMSS`) instead of date-only prefixes (`YYYYMMDD`), preventing same-day version collisions.
- `create_migration` validates migration names and refuses to overwrite existing files.
- `load_migrations` follows symlinks (fixing Kubernetes ConfigMap mounts), surfaces I/O errors with file path context, and rejects duplicate version numbers.
- CLI enforces `--user` and `--password` pairing instead of silently dropping partial credentials.
- Normalized `\r\n` / `\n` line endings before computing SHA-384 checksums.
- Replaced `println!` in library code with `tracing` events.
- Removed unused `num-bigint-04` feature on `scylla`, bumped minimum `time` version to `0.3.47` (`RUSTSEC-2026-0009`), and excluded `.idea/` and `.scripts/` from published `.crate` packages.
- Fixed `.scripts/init_scylla.sh` port binding, container scoping, image pinning, and startup timeout.

## [0.1.2] - 2026-06-13

- Upgrade dependencies and fix dev ScyllaDB init script.

## [0.1.1] - 2025-05-01

- Upgrade dependencies.

## [0.1.0] - 2025-01-19

- Initial release.

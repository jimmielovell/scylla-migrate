# Changelog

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

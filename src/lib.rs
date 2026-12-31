//! ScyllaDB migration runner library.
//!
//! Provides filesystem-backed and compile-time embedded database migrations for ScyllaDB,
//! with comment- and quote-aware CQL splitting, checksum drift detection, dirty-state tracking,
//! configurable keyspace/replication/consistency settings, dry-run/status/validate/resolve/baseline
//! workflows, and LWT-based distributed locking with retry backoff and TTL heartbeats.
//!
//! # Example
//! ```no_run
//! use scylla::client::session_builder::SessionBuilder;
//! use scylla_migrate::{Migrator, ReplicationStrategy};
//!
//! async fn migrate() -> Result<(), Box<dyn std::error::Error>> {
//!     let session = SessionBuilder::new()
//!         .known_node("127.0.0.1:9042")
//!         .build()
//!         .await?;
//!
//!     let report = Migrator::builder(&session)
//!         .migrations_dir("migrations")
//!         .keyspace("my_app")
//!         .replication(ReplicationStrategy::NetworkTopology(vec![
//!             ("datacenter1".to_string(), 3),
//!         ]))
//!         .build()?
//!         .run()
//!         .await?;
//!
//!     println!("Applied {} migration(s)", report.applied.len());
//!     Ok(())
//! }
//! ```

mod cql;
mod error;
mod filename;
mod migration;

pub use crate::cql::split_cql_statements;
pub use crate::error::{MigrateError, Result};
pub use crate::filename::parse_migration_filename;
pub use crate::migration::{AppliedMigration, Migration};
#[cfg(feature = "macros")]
pub use scylla_migrate_macros::migrate;

use crate::cql::{validate_cql_identifier, validate_datacenter_name};
use futures::future::{Either, select};
use futures::{TryStreamExt, pin_mut};
use scylla::client::session::Session;
use scylla::errors::{DbError, ExecutionError, RequestAttemptError};
use scylla::response::query_result::QueryResult;
use scylla::statement::{Consistency, SerialConsistency, Statement};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tokio::fs;
use tracing::{debug, info, warn};

const DEFAULT_KEYSPACE: &str = "public";
const DEFAULT_TABLE: &str = "migrations";
const DEFAULT_LOCK_TTL_SECONDS: i32 = 300;
const MAX_LOCK_ERROR_RETRIES: u32 = 5;

/// Replication strategy used when creating the migration tracking keyspace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplicationStrategy {
    /// `SimpleStrategy` with the specified replication factor (suitable for local development).
    SimpleStrategy { replication_factor: u32 },
    /// `NetworkTopologyStrategy` with ScyllaDB's uniform `'replication_factor'` shorthand.
    NetworkTopologyUniform { replication_factor: u32 },
    /// `NetworkTopologyStrategy` with explicit per-datacenter replication factors (recommended for production).
    NetworkTopology(Vec<(String, u32)>),
}

impl Default for ReplicationStrategy {
    fn default() -> Self {
        Self::NetworkTopologyUniform {
            replication_factor: 1,
        }
    }
}

impl ReplicationStrategy {
    fn validate(&self) -> Result<()> {
        match self {
            Self::SimpleStrategy { replication_factor }
            | Self::NetworkTopologyUniform { replication_factor } => {
                if *replication_factor == 0 {
                    return Err(MigrateError::InvalidConfiguration {
                        kind: "replication_factor",
                        value: "0".to_string(),
                        reason: "replication factor must be at least 1".to_string(),
                    });
                }
                Ok(())
            }
            Self::NetworkTopology(dcs) => {
                if dcs.is_empty() {
                    return Err(MigrateError::InvalidConfiguration {
                        kind: "replication",
                        value: "[]".to_string(),
                        reason: "NetworkTopology requires at least one datacenter".to_string(),
                    });
                }
                for (dc, rf) in dcs {
                    validate_datacenter_name(dc).map_err(|reason| {
                        MigrateError::InvalidConfiguration {
                            kind: "datacenter",
                            value: dc.clone(),
                            reason,
                        }
                    })?;
                    if *rf == 0 {
                        return Err(MigrateError::InvalidConfiguration {
                            kind: "replication_factor",
                            value: format!("{dc}:0"),
                            reason: "replication factor must be at least 1".to_string(),
                        });
                    }
                }
                Ok(())
            }
        }
    }

    fn to_cql_map(&self) -> String {
        match self {
            Self::SimpleStrategy { replication_factor } => {
                format!("{{'class': 'SimpleStrategy', 'replication_factor': {replication_factor}}}")
            }
            Self::NetworkTopologyUniform { replication_factor } => format!(
                "{{'class': 'NetworkTopologyStrategy', 'replication_factor': {replication_factor}}}"
            ),
            Self::NetworkTopology(dcs) => {
                let mut entries = Vec::with_capacity(dcs.len() + 1);
                entries.push("'class': 'NetworkTopologyStrategy'".to_string());
                for (dc, rf) in dcs {
                    entries.push(format!("'{dc}': {rf}"));
                }
                format!("{{{}}}", entries.join(", "))
            }
        }
    }
}

/// Policy when an already-applied migration's file checksum differs from the recorded checksum.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ChecksumMismatchPolicy {
    /// Fail immediately with [`MigrateError::ChecksumMismatch`] (default, safest).
    #[default]
    Error,
    /// Re-execute the modified migration and update its recorded checksum.
    Reapply,
}

/// Policy when a pending migration has a version older than an already-applied migration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OutOfOrderPolicy {
    /// Allow applying older versions that have not yet been applied (default).
    #[default]
    Allow,
    /// Fail with [`MigrateError::OutOfOrderMigration`].
    Error,
}

/// Summary of actions taken (or planned, in dry-run mode) by [`Migrator::run`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct MigrationReport {
    /// Migration versions newly applied during this run.
    pub applied: Vec<i64>,
    /// Migration versions skipped because they were already applied with matching checksums.
    pub skipped: Vec<i64>,
    /// Migration versions re-applied due to checksum drift (when [`ChecksumMismatchPolicy::Reapply`] is enabled).
    pub reapplied: Vec<i64>,
    /// Migration versions recorded in ScyllaDB that were absent from the migration source.
    pub missing_from_source: Vec<i64>,
    /// Whether this report was produced by a dry run without modifying the database.
    pub dry_run: bool,
}

/// Current state of a migration as reported by [`Migrator::status`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "kebab-case"))]
pub enum MigrationState {
    /// Applied and matching the current source checksum.
    Applied,
    /// Present in source but not yet recorded in ScyllaDB.
    Pending,
    /// Started applying in a previous run and failed before completion.
    Dirty,
    /// Recorded in ScyllaDB, but the source file's checksum has changed.
    ChecksumMismatch,
    /// Recorded in ScyllaDB, but no longer present in the migration source.
    MissingFromSource,
}

impl std::fmt::Display for MigrationState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let label = match self {
            Self::Applied => "applied",
            Self::Pending => "pending",
            Self::Dirty => "dirty",
            Self::ChecksumMismatch => "checksum-mismatch",
            Self::MissingFromSource => "missing",
        };
        f.write_str(label)
    }
}

/// Status record for a single migration returned by [`Migrator::status`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize))]
pub struct MigrationStatusEntry {
    /// Numeric migration version.
    pub version: i64,
    /// Migration description.
    pub description: String,
    /// Classification of the migration relative to database state.
    pub state: MigrationState,
    /// RFC 3339 UTC timestamp when the migration was last recorded, if applied.
    pub applied_at: Option<String>,
    /// Wall-clock duration of the migration in milliseconds, if recorded.
    pub execution_time_ms: Option<i64>,
    /// Number of CQL statements completed, if recorded.
    pub applied_statements: Option<i32>,
}

/// Validates all `.cql` migration files in `dir` offline (without connecting to ScyllaDB).
///
/// Checks filename syntax, duplicate versions, and CQL statement lexing for every migration.
///
/// # Errors
/// Returns an error if reading files fails, any filename or CQL script is invalid,
/// or duplicate versions exist.
pub async fn validate_directory(dir: impl AsRef<Path>) -> Result<Vec<Migration>> {
    let mut migrations = load_migrations_from_dir(dir.as_ref()).await?;
    validate_and_sort_migrations(&mut migrations)?;
    for migration in &migrations {
        let _ = migration.statements()?;
    }
    Ok(migrations)
}

#[derive(Debug, Clone)]
enum MigrationSource {
    Directory(PathBuf),
    Embedded(Vec<Migration>),
}

/// Builder for configuring a [`Migrator`].
#[derive(Debug)]
pub struct MigratorBuilder<'a> {
    session: &'a Session,
    source: MigrationSource,
    keyspace: String,
    table: String,
    replication: ReplicationStrategy,
    tablets: Option<bool>,
    create_keyspace: bool,
    consistency: Option<Consistency>,
    checksum_mismatch: ChecksumMismatchPolicy,
    out_of_order: OutOfOrderPolicy,
    fail_on_missing: bool,
    await_schema_agreement: bool,
    use_lock: bool,
    lock_ttl_seconds: i32,
    lock_wait: Duration,
    dry_run: bool,
}

impl<'a> MigratorBuilder<'a> {
    fn new(session: &'a Session) -> Self {
        Self {
            session,
            source: MigrationSource::Directory(PathBuf::from("migrations")),
            keyspace: DEFAULT_KEYSPACE.to_string(),
            table: DEFAULT_TABLE.to_string(),
            replication: ReplicationStrategy::default(),
            tablets: None,
            create_keyspace: true,
            consistency: None,
            checksum_mismatch: ChecksumMismatchPolicy::Error,
            out_of_order: OutOfOrderPolicy::Allow,
            fail_on_missing: false,
            await_schema_agreement: true,
            use_lock: false,
            lock_ttl_seconds: DEFAULT_LOCK_TTL_SECONDS,
            lock_wait: Duration::ZERO,
            dry_run: false,
        }
    }

    /// Sets the directory from which `.cql` migration files will be loaded.
    #[must_use]
    pub fn migrations_dir(mut self, path: impl AsRef<Path>) -> Self {
        self.source = MigrationSource::Directory(path.as_ref().to_path_buf());
        self
    }

    /// Supplies in-memory / compile-time embedded migrations instead of reading from disk.
    #[must_use]
    pub fn migrations(mut self, migrations: Vec<Migration>) -> Self {
        self.source = MigrationSource::Embedded(migrations);
        self
    }

    /// Sets the keyspace storing the migration tracking table (default: `"public"`).
    ///
    /// Folded to lowercase, as ScyllaDB does for unquoted identifiers.
    #[must_use]
    pub fn keyspace(mut self, keyspace: impl Into<String>) -> Self {
        self.keyspace = keyspace.into();
        self
    }

    /// Sets the name of the migration tracking table (default: `"migrations"`).
    ///
    /// Folded to lowercase, as ScyllaDB does for unquoted identifiers.
    #[must_use]
    pub fn table(mut self, table: impl Into<String>) -> Self {
        self.table = table.into();
        self
    }

    /// Sets the replication strategy used if the tracking keyspace must be created.
    #[must_use]
    pub fn replication(mut self, replication: ReplicationStrategy) -> Self {
        self.replication = replication;
        self
    }

    /// Explicitly sets `AND tablets = {'enabled': <bool>}` when creating the tracking keyspace.
    ///
    /// Leave unset (`None`) for compatibility with older ScyllaDB (< 6.0) and Apache Cassandra.
    #[must_use]
    pub fn tablets(mut self, enabled: bool) -> Self {
        self.tablets = Some(enabled);
        self
    }

    /// Controls whether [`Migrator::run`] attempts to create the tracking keyspace if missing (default: `true`).
    ///
    /// Set to `false` in restricted RBAC environments where the keyspace is pre-provisioned.
    #[must_use]
    pub fn create_keyspace(mut self, create: bool) -> Self {
        self.create_keyspace = create;
        self
    }

    /// Sets the consistency level for reading and writing the migration tracking table.
    ///
    /// Defaults to `Consistency::Quorum` for `SimpleStrategy` or when [`Self::use_lock`] is enabled (so a
    /// new lock holder sees state written from any datacenter), and `Consistency::LocalQuorum` otherwise.
    #[must_use]
    pub fn consistency(mut self, consistency: Consistency) -> Self {
        self.consistency = Some(consistency);
        self
    }

    /// Sets the policy when an applied migration's checksum differs from the source (default: [`ChecksumMismatchPolicy::Error`]).
    #[must_use]
    pub fn checksum_mismatch(mut self, policy: ChecksumMismatchPolicy) -> Self {
        self.checksum_mismatch = policy;
        self
    }

    /// Sets the policy when a pending migration predates the latest applied version (default: [`OutOfOrderPolicy::Allow`]).
    #[must_use]
    pub fn out_of_order(mut self, policy: OutOfOrderPolicy) -> Self {
        self.out_of_order = policy;
        self
    }

    /// Fails with [`MigrateError::MissingMigration`] if the database records a migration absent from the source (default: `false`).
    #[must_use]
    pub fn fail_on_missing(mut self, fail: bool) -> Self {
        self.fail_on_missing = fail;
        self
    }

    /// Waits for ScyllaDB schema agreement after every migration statement (default: `true`).
    #[must_use]
    pub fn await_schema_agreement(mut self, await_agreement: bool) -> Self {
        self.await_schema_agreement = await_agreement;
        self
    }

    /// Enables or disables an LWT-based distributed lock (`{keyspace}.{table}_lock`) (default: `false`).
    ///
    /// Held during [`Migrator::run`], [`Migrator::baseline`], [`Migrator::resolve_mark_applied`], and
    /// [`Migrator::resolve_delete`]. The lock uses `SERIAL` consistency, so it is exclusive across all
    /// datacenters and needs a quorum of all tracking keyspace replicas.
    ///
    /// Requires LWT support on the tracking keyspace (supported on vnodes and ScyllaDB 2025.4+ tablets).
    #[must_use]
    pub fn use_lock(mut self, enabled: bool) -> Self {
        self.use_lock = enabled;
        self
    }

    /// Sets the lease TTL (in seconds) for the LWT distributed lock (default: `300`).
    ///
    /// While migrations execute, a background heartbeat refreshes the TTL every `ttl / 3` seconds.
    /// If the lease is lost anyway, no further statement is started and the run fails with
    /// [`MigrateError::LockLost`].
    #[must_use]
    pub fn lock_ttl_seconds(mut self, seconds: i32) -> Self {
        self.lock_ttl_seconds = seconds;
        self
    }

    /// Sets how long to retry with jittered exponential backoff when another instance holds the
    /// distributed lock (default: `Duration::ZERO`, i.e., fail immediately). `Duration::MAX` waits forever.
    #[must_use]
    pub fn lock_wait(mut self, wait: Duration) -> Self {
        self.lock_wait = wait;
        self
    }

    /// Enables read-only dry-run mode: validates migrations and returns the planned [`MigrationReport`]
    /// without executing any statements or modifying the database.
    #[must_use]
    pub fn dry_run(mut self, enabled: bool) -> Self {
        self.dry_run = enabled;
        self
    }

    /// Validates configuration and constructs the [`Migrator`].
    ///
    /// # Errors
    /// Returns [`MigrateError::InvalidConfiguration`] if identifiers, replication settings,
    /// or lock TTL are invalid.
    pub fn build(mut self) -> Result<Migrator<'a>> {
        // Queries interpolate these names unquoted, so ScyllaDB folds them to lowercase. Lookups in
        // `system_schema` compare exact strings and must use the same folded form.
        self.keyspace.make_ascii_lowercase();
        self.table.make_ascii_lowercase();

        validate_cql_identifier(&self.keyspace).map_err(|reason| {
            MigrateError::InvalidConfiguration {
                kind: "keyspace",
                value: self.keyspace.clone(),
                reason,
            }
        })?;
        validate_cql_identifier(&self.table).map_err(|reason| {
            MigrateError::InvalidConfiguration {
                kind: "table",
                value: self.table.clone(),
                reason,
            }
        })?;
        if self.use_lock {
            let lock_table = format!("{}_lock", self.table);
            validate_cql_identifier(&lock_table).map_err(|reason| {
                MigrateError::InvalidConfiguration {
                    kind: "lock_table",
                    value: lock_table,
                    reason,
                }
            })?;
            if self.lock_ttl_seconds <= 0 {
                return Err(MigrateError::InvalidConfiguration {
                    kind: "lock_ttl_seconds",
                    value: self.lock_ttl_seconds.to_string(),
                    reason: "lock TTL must be greater than 0 seconds".to_string(),
                });
            }
        }
        self.replication.validate()?;

        let consistency = self.consistency.unwrap_or(match self.replication {
            _ if self.use_lock => Consistency::Quorum,
            ReplicationStrategy::SimpleStrategy { .. } => Consistency::Quorum,
            ReplicationStrategy::NetworkTopologyUniform { .. }
            | ReplicationStrategy::NetworkTopology(_) => Consistency::LocalQuorum,
        });

        Ok(Migrator {
            session: self.session,
            source: self.source,
            keyspace: self.keyspace,
            table: self.table,
            replication: self.replication,
            tablets: self.tablets,
            create_keyspace: self.create_keyspace,
            consistency,
            checksum_mismatch: self.checksum_mismatch,
            out_of_order: self.out_of_order,
            fail_on_missing: self.fail_on_missing,
            await_schema_agreement: self.await_schema_agreement,
            use_lock: self.use_lock,
            lock_ttl_seconds: self.lock_ttl_seconds,
            lock_wait: self.lock_wait,
            dry_run: self.dry_run,
        })
    }
}

/// Whether the distributed lock held by the current operation has been lost.
///
/// Never set when locking is disabled.
#[derive(Debug, Default)]
struct LockLease {
    lost: AtomicBool,
}

impl LockLease {
    fn mark_lost(&self) {
        self.lost.store(true, Ordering::Release);
    }

    fn is_lost(&self) -> bool {
        self.lost.load(Ordering::Acquire)
    }
}

/// A migration that passed all checks and is ready to execute.
struct PlannedMigration {
    migration: Migration,
    statements: Vec<String>,
    is_reapply: bool,
}

/// Outcome of comparing source migrations with the recorded database state.
struct MigrationPlan {
    pending: Vec<PlannedMigration>,
    skipped: Vec<i64>,
    missing_from_source: Vec<i64>,
}

/// Main runner for executing ScyllaDB migrations.
#[derive(Debug)]
pub struct Migrator<'a> {
    session: &'a Session,
    source: MigrationSource,
    keyspace: String,
    table: String,
    replication: ReplicationStrategy,
    tablets: Option<bool>,
    create_keyspace: bool,
    consistency: Consistency,
    checksum_mismatch: ChecksumMismatchPolicy,
    out_of_order: OutOfOrderPolicy,
    fail_on_missing: bool,
    await_schema_agreement: bool,
    use_lock: bool,
    lock_ttl_seconds: i32,
    lock_wait: Duration,
    dry_run: bool,
}

impl<'a> Migrator<'a> {
    /// Creates a new `Migrator` reading `.cql` files from `migrations_dir` with default settings.
    ///
    /// For production clusters, prefer [`Migrator::builder`] to configure keyspace, replication
    /// factor, consistency level, and locking.
    #[must_use]
    pub fn new(session: &'a Session, migrations_dir: impl AsRef<Path>) -> Self {
        MigratorBuilder::new(session)
            .migrations_dir(migrations_dir)
            .build()
            .expect("default Migrator configuration is always valid")
    }

    /// Creates a new `Migrator` using pre-loaded or compile-time embedded [`Migration`]s.
    #[must_use]
    pub fn from_migrations(session: &'a Session, migrations: Vec<Migration>) -> Self {
        MigratorBuilder::new(session)
            .migrations(migrations)
            .build()
            .expect("default Migrator configuration is always valid")
    }

    /// Returns a [`MigratorBuilder`] for full configuration.
    #[must_use]
    pub fn builder(session: &'a Session) -> MigratorBuilder<'a> {
        MigratorBuilder::new(session)
    }

    fn qualified_table(&self) -> String {
        format!("{}.{}", self.keyspace, self.table)
    }

    fn qualified_lock_table(&self) -> String {
        format!("{}.{}_lock", self.keyspace, self.table)
    }

    fn create_keyspace_cql(&self) -> String {
        let mut cql = format!(
            "CREATE KEYSPACE IF NOT EXISTS {} WITH REPLICATION = {}",
            self.keyspace,
            self.replication.to_cql_map()
        );
        if let Some(enabled) = self.tablets {
            cql.push_str(&format!(" AND tablets = {{'enabled': {enabled}}}"));
        }
        cql
    }

    async fn keyspace_exists(&self) -> Result<bool> {
        let cql = "SELECT keyspace_name FROM system_schema.keyspaces WHERE keyspace_name = ?";
        let mut pager = self
            .session
            .query_iter(cql, (&self.keyspace,))
            .await
            .map_err(Box::new)?
            .rows_stream::<(String,)>()?;
        Ok(pager.try_next().await.map_err(Box::new)?.is_some())
    }

    async fn table_exists(&self, table_name: &str) -> Result<bool> {
        let cql = "SELECT table_name FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?";
        let mut pager = self
            .session
            .query_iter(cql, (&self.keyspace, table_name))
            .await
            .map_err(Box::new)?
            .rows_stream::<(String,)>()?;
        Ok(pager.try_next().await.map_err(Box::new)?.is_some())
    }

    /// Inspects `system_schema.columns` for an existing tracking table to catch incompatible
    /// `0.1.x` schemas (`PRIMARY KEY (version, checksum)` or missing `dirty` column) before
    /// issuing queries against it. Returns the set of existing column names.
    async fn inspect_tracking_table_columns(&self) -> Result<BTreeSet<String>> {
        let cql = "SELECT column_name, kind FROM system_schema.columns WHERE keyspace_name = ? AND table_name = ?";
        let mut rows = self
            .session
            .query_iter(cql, (&self.keyspace, &self.table))
            .await
            .map_err(Box::new)?
            .rows_stream::<(String, String)>()?;

        let mut columns = BTreeSet::new();
        let mut clustering_cols = Vec::new();
        while let Some((col_name, kind)) = rows.try_next().await.map_err(Box::new)? {
            if kind == "clustering" {
                clustering_cols.push(col_name.clone());
            }
            columns.insert(col_name);
        }

        if columns.is_empty() {
            return Ok(columns);
        }

        if !clustering_cols.is_empty() {
            return Err(MigrateError::LegacySchemaDetected {
                keyspace: self.keyspace.clone(),
                table: self.table.clone(),
                details: format!(
                    "found clustering column(s) [{}] (legacy 0.1.x schema used PRIMARY KEY (version, checksum))",
                    clustering_cols.join(", ")
                ),
            });
        }

        if !columns.contains("dirty") {
            return Err(MigrateError::LegacySchemaDetected {
                keyspace: self.keyspace.clone(),
                table: self.table.clone(),
                details: "missing required 'dirty' boolean column".to_string(),
            });
        }

        Ok(columns)
    }

    async fn ensure_keyspace(&self) -> Result<()> {
        if !self.create_keyspace || self.keyspace_exists().await? {
            return Ok(());
        }
        let cql = self.create_keyspace_cql();
        debug!(keyspace = %self.keyspace, "Creating migration tracking keyspace");
        self.session
            .query_unpaged(cql.as_str(), &[])
            .await
            .map_err(|err| MigrateError::QueryFailed {
                version: None,
                description: None,
                statement: cql,
                source: Box::new(err),
            })?;
        self.session
            .await_schema_agreement()
            .await
            .map_err(Box::new)?;
        Ok(())
    }

    async fn ensure_migration_table(&self) -> Result<()> {
        if self.table_exists(&self.table).await? {
            let columns = self.inspect_tracking_table_columns().await?;
            // Seamlessly add optional diagnostic columns if upgrading an early 0.2 table.
            for (col, ty) in [
                ("execution_time_ms", "bigint"),
                ("applied_statements", "int"),
            ] {
                if !columns.contains(col) {
                    let alter = format!("ALTER TABLE {} ADD {col} {ty}", self.qualified_table());
                    debug!(table = %self.qualified_table(), column = col, "Adding diagnostic column to tracking table");
                    self.session
                        .query_unpaged(alter.as_str(), &[])
                        .await
                        .map_err(|err| MigrateError::QueryFailed {
                            version: None,
                            description: None,
                            statement: alter,
                            source: Box::new(err),
                        })?;
                    self.session
                        .await_schema_agreement()
                        .await
                        .map_err(Box::new)?;
                }
            }
            return Ok(());
        }

        let cql = format!(
            "CREATE TABLE IF NOT EXISTS {} (\
                version bigint PRIMARY KEY, \
                checksum blob, \
                description text, \
                applied_at timestamp, \
                dirty boolean, \
                execution_time_ms bigint, \
                applied_statements int\
            )",
            self.qualified_table()
        );
        debug!(table = %self.qualified_table(), "Creating migration tracking table");
        self.session
            .query_unpaged(cql.as_str(), &[])
            .await
            .map_err(|err| MigrateError::QueryFailed {
                version: None,
                description: None,
                statement: cql,
                source: Box::new(err),
            })?;
        self.session
            .await_schema_agreement()
            .await
            .map_err(Box::new)?;
        Ok(())
    }

    async fn ensure_lock_table(&self) -> Result<()> {
        let lock_table_name = format!("{}_lock", self.table);
        if self.table_exists(&lock_table_name).await? {
            return Ok(());
        }
        let cql = format!(
            "CREATE TABLE IF NOT EXISTS {} (\
                lock_id int PRIMARY KEY, \
                owner text, \
                acquired_at timestamp\
            )",
            self.qualified_lock_table()
        );
        debug!(table = %self.qualified_lock_table(), "Creating migration lock table");
        self.session
            .query_unpaged(cql.as_str(), &[])
            .await
            .map_err(|err| MigrateError::QueryFailed {
                version: None,
                description: None,
                statement: cql,
                source: Box::new(err),
            })?;
        self.session
            .await_schema_agreement()
            .await
            .map_err(Box::new)?;
        Ok(())
    }

    async fn try_acquire_lock_once(&self, owner: &str) -> Result<bool> {
        let cql = format!(
            "INSERT INTO {} (lock_id, owner, acquired_at) VALUES (0, ?, ?) IF NOT EXISTS USING TTL ?",
            self.qualified_lock_table()
        );
        let stmt = self.lock_statement(cql.clone());
        let result = self
            .session
            .query_unpaged(
                stmt,
                (owner, OffsetDateTime::now_utc(), self.lock_ttl_seconds),
            )
            .await
            .map_err(|err| MigrateError::QueryFailed {
                version: None,
                description: None,
                statement: cql,
                source: Box::new(err),
            })?;
        self.lwt_applied(result)
    }

    /// Builds a lock statement with cluster-wide `SERIAL` consistency. The driver's default is
    /// `LOCAL_SERIAL`, which would let each datacenter acquire the lock independently.
    fn lock_statement(&self, cql: String) -> Statement {
        let mut stmt = Statement::new(cql);
        stmt.set_consistency(self.consistency);
        stmt.set_serial_consistency(Some(SerialConsistency::Serial));
        stmt
    }

    fn lwt_applied(&self, result: QueryResult) -> Result<bool> {
        let rows_result =
            result
                .into_rows_result()
                .map_err(|e| MigrateError::InvalidConfiguration {
                    kind: "lock_result",
                    value: self.qualified_lock_table(),
                    reason: format!("unexpected non-rows LWT response: {e}"),
                })?;

        let row = rows_result.first_row::<scylla::value::Row>().map_err(|e| {
            MigrateError::InvalidConfiguration {
                kind: "lock_result",
                value: self.qualified_lock_table(),
                reason: format!("failed to read LWT lock result row: {e}"),
            }
        })?;

        Ok(matches!(
            row.columns.first(),
            Some(Some(scylla::value::CqlValue::Boolean(true)))
        ))
    }

    /// Acquires the lock and returns when its lease expires unless refreshed.
    ///
    /// Transient errors are retried regardless of `lock_wait`. On tablets, the first LWT on a table
    /// makes ScyllaDB create its Paxos state table, which can time out during other schema changes.
    async fn acquire_lock(&self, owner: &str) -> Result<Instant> {
        self.ensure_lock_table().await?;
        // `None` means the wait is too long to represent, i.e. effectively unbounded.
        let deadline = Instant::now().checked_add(self.lock_wait);
        let mut attempt: u32 = 0;
        let mut errors: u32 = 0;

        loop {
            let started = Instant::now();
            let result = match self.try_acquire_lock_once(owner).await {
                // An earlier attempt that reported an error may still have taken the lock.
                Ok(false) if errors > 0 => self.refresh_lock(owner).await,
                result => result,
            };
            match result {
                Ok(true) => {
                    debug!(owner, table = %self.qualified_lock_table(), "Acquired migration lock");
                    return Ok(started + self.lock_ttl());
                }
                Ok(false) => {}
                Err(err) if is_transient(&err) => {
                    errors += 1;
                    if errors > MAX_LOCK_ERROR_RETRIES {
                        // Do not leave behind a lock that a failed attempt may have taken.
                        self.release_lock(owner).await;
                        return Err(err);
                    }
                    warn!(
                        owner,
                        table = %self.qualified_lock_table(),
                        error = %err,
                        "Failed to acquire migration lock; retrying"
                    );
                    tokio::time::sleep(lock_backoff_delay(errors - 1, Duration::MAX)).await;
                    continue;
                }
                Err(err) => return Err(err),
            }

            let remaining = deadline.map_or(Duration::MAX, |deadline| {
                deadline.saturating_duration_since(Instant::now())
            });
            if remaining.is_zero() {
                return Err(MigrateError::LockAcquisitionFailed {
                    keyspace: self.keyspace.clone(),
                    table: format!("{}_lock", self.table),
                });
            }

            let delay = lock_backoff_delay(attempt, remaining);
            attempt = attempt.saturating_add(1);
            debug!(
                owner,
                table = %self.qualified_lock_table(),
                wait_ms = delay.as_millis(),
                attempt,
                "Migration lock is held by another instance; backing off"
            );
            tokio::time::sleep(delay).await;
        }
    }

    fn lock_ttl(&self) -> Duration {
        Duration::from_secs(u64::try_from(self.lock_ttl_seconds).unwrap_or(0))
    }

    /// Extends the lease, returning `false` if `owner` no longer holds the lock.
    async fn refresh_lock(&self, owner: &str) -> Result<bool> {
        // TTLs apply per column, so `owner` must be rewritten too or it expires on its original
        // schedule and the `IF owner = ?` condition stops matching.
        let cql = format!(
            "UPDATE {} USING TTL ? SET owner = ?, acquired_at = ? WHERE lock_id = 0 IF owner = ?",
            self.qualified_lock_table()
        );
        let stmt = self.lock_statement(cql.clone());
        let result = self
            .session
            .query_unpaged(
                stmt,
                (
                    self.lock_ttl_seconds,
                    owner,
                    OffsetDateTime::now_utc(),
                    owner,
                ),
            )
            .await
            .map_err(|err| MigrateError::QueryFailed {
                version: None,
                description: None,
                statement: cql,
                source: Box::new(err),
            })?;
        self.lwt_applied(result)
    }

    /// Refreshes the lock every `ttl / 3` until dropped, retrying failed refreshes while the lease
    /// is still valid. Marks `lease` lost and stops refreshing once the lock can no longer be
    /// assumed held. Never returns.
    async fn keep_lock_alive(&self, owner: &str, mut expires_at: Instant, lease: &LockLease) {
        let ttl = self.lock_ttl();
        loop {
            tokio::time::sleep(ttl / 3).await;
            let started = Instant::now();
            match tokio::time::timeout_at(expires_at.into(), self.refresh_lock(owner)).await {
                Ok(Ok(true)) => {
                    expires_at = started + ttl;
                    debug!(owner, table = %self.qualified_lock_table(), "Refreshed migration lock TTL");
                }
                Ok(Err(err)) if Instant::now() < expires_at => {
                    warn!(
                        owner,
                        table = %self.qualified_lock_table(),
                        error = %err,
                        "Failed to refresh migration lock TTL; retrying"
                    );
                }
                Ok(Ok(false) | Err(_)) | Err(_) => break,
            }
        }

        warn!(
            owner,
            table = %self.qualified_lock_table(),
            "Lost migration lock; stopping before the next statement"
        );
        lease.mark_lost();
        std::future::pending::<()>().await;
    }

    fn check_lock(&self, lease: &LockLease) -> Result<()> {
        if lease.is_lost() {
            return Err(MigrateError::LockLost {
                keyspace: self.keyspace.clone(),
                table: format!("{}_lock", self.table),
            });
        }
        Ok(())
    }

    /// Runs `operation` while holding the distributed lock, or directly if locking is disabled.
    ///
    /// `operation` should call [`Self::check_lock`] with the same `lease` before each write.
    async fn with_lock<T>(
        &self,
        lease: &LockLease,
        operation: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        if !self.use_lock {
            return operation.await;
        }

        let owner = format!(
            "pid-{}-{}",
            std::process::id(),
            OffsetDateTime::now_utc().unix_timestamp_nanos()
        );
        let expires_at = self.acquire_lock(&owner).await?;

        let result = {
            let heartbeat = self.keep_lock_alive(&owner, expires_at, lease);
            pin_mut!(operation);
            pin_mut!(heartbeat);
            match select(operation, heartbeat).await {
                Either::Left((result, _)) => result,
                Either::Right(((), _)) => unreachable!("lock heartbeat never returns"),
            }
        };

        self.release_lock(&owner).await;
        result
    }

    async fn release_lock(&self, owner: &str) {
        let cql = format!(
            "DELETE FROM {} WHERE lock_id = 0 IF owner = ?",
            self.qualified_lock_table()
        );
        let stmt = self.lock_statement(cql);
        if let Err(err) = self.session.query_unpaged(stmt, (owner,)).await {
            warn!(
                owner,
                table = %self.qualified_lock_table(),
                error = %err,
                "Failed to release migration lock; it will expire after TTL"
            );
        } else {
            debug!(owner, table = %self.qualified_lock_table(), "Released migration lock");
        }
    }

    async fn record_migration_state(
        &self,
        migration: &Migration,
        dirty: bool,
        execution_time_ms: Option<i64>,
        applied_statements: Option<i32>,
    ) -> Result<()> {
        let cql = format!(
            "INSERT INTO {} \
             (version, description, checksum, applied_at, dirty, execution_time_ms, applied_statements) \
             VALUES (?, ?, ?, ?, ?, ?, ?)",
            self.qualified_table()
        );
        let mut stmt = Statement::new(cql.clone());
        stmt.set_consistency(self.consistency);

        self.session
            .query_unpaged(
                stmt,
                (
                    migration.version,
                    migration.description.as_ref(),
                    migration.checksum.as_ref(),
                    OffsetDateTime::now_utc(),
                    dirty,
                    execution_time_ms,
                    applied_statements,
                ),
            )
            .await
            .map_err(|err| MigrateError::QueryFailed {
                version: Some(migration.version),
                description: Some(migration.description.to_string()),
                statement: cql,
                source: Box::new(err),
            })?;
        Ok(())
    }

    /// Reads all applied migration records from the tracking table using paged iteration.
    ///
    /// Returns an empty map if the tracking table does not yet exist.
    ///
    /// # Errors
    /// Returns [`MigrateError::LegacySchemaDetected`] if an incompatible `0.1.x` table is detected,
    /// or another error if querying or deserializing the tracking table fails.
    pub async fn applied_migrations(&self) -> Result<BTreeMap<i64, AppliedMigration>> {
        if !self.table_exists(&self.table).await? {
            return Ok(BTreeMap::new());
        }

        let columns = self.inspect_tracking_table_columns().await?;
        let has_diagnostics =
            columns.contains("execution_time_ms") && columns.contains("applied_statements");

        let mut map = BTreeMap::new();

        if has_diagnostics {
            let cql = format!(
                "SELECT version, checksum, description, applied_at, dirty, execution_time_ms, applied_statements FROM {}",
                self.qualified_table()
            );
            let mut stmt = Statement::new(cql);
            stmt.set_consistency(self.consistency);

            let mut rows_stream = self
                .session
                .query_iter(stmt, ())
                .await
                .map_err(Box::new)?
                .rows_stream::<(
                    i64,
                    Vec<u8>,
                    String,
                    Option<OffsetDateTime>,
                    Option<bool>,
                    Option<i64>,
                    Option<i32>,
                )>()?;

            while let Some((
                version,
                checksum,
                description,
                applied_at,
                dirty,
                execution_time_ms,
                applied_statements,
            )) = rows_stream.try_next().await.map_err(Box::new)?
            {
                map.insert(
                    version,
                    AppliedMigration {
                        version,
                        checksum,
                        description,
                        applied_at,
                        dirty: dirty.unwrap_or(false),
                        execution_time_ms,
                        applied_statements,
                    },
                );
            }
        } else {
            let cql = format!(
                "SELECT version, checksum, description, applied_at, dirty FROM {}",
                self.qualified_table()
            );
            let mut stmt = Statement::new(cql);
            stmt.set_consistency(self.consistency);

            let mut rows_stream = self
                .session
                .query_iter(stmt, ())
                .await
                .map_err(Box::new)?
                .rows_stream::<(i64, Vec<u8>, String, Option<OffsetDateTime>, Option<bool>)>()?;

            while let Some((version, checksum, description, applied_at, dirty)) =
                rows_stream.try_next().await.map_err(Box::new)?
            {
                map.insert(
                    version,
                    AppliedMigration {
                        version,
                        checksum,
                        description,
                        applied_at,
                        dirty: dirty.unwrap_or(false),
                        execution_time_ms: None,
                        applied_statements: None,
                    },
                );
            }
        }

        Ok(map)
    }

    /// Loads, validates, and sorts migrations from the configured source (directory or embedded).
    ///
    /// Follows symbolic links when reading from disk (supporting setups like Kubernetes ConfigMaps)
    /// and rejects duplicate version numbers.
    ///
    /// # Errors
    /// Returns an error on filesystem I/O failure, invalid filenames, or duplicate versions.
    pub async fn load_migrations(&self) -> Result<Vec<Migration>> {
        let mut migrations = match &self.source {
            MigrationSource::Directory(dir) => load_migrations_from_dir(dir).await?,
            MigrationSource::Embedded(list) => list.clone(),
        };

        validate_and_sort_migrations(&mut migrations)?;
        Ok(migrations)
    }

    /// Returns a sorted status listing of all migrations from both the source and ScyllaDB.
    ///
    /// Read-only: does not create keyspaces, tables, or modify database state.
    ///
    /// # Errors
    /// Returns an error if loading source migrations or querying the tracking table fails.
    pub async fn status(&self) -> Result<Vec<MigrationStatusEntry>> {
        let migrations = self.load_migrations().await?;
        let applied = self.applied_migrations().await?;

        let source_map: BTreeMap<i64, &Migration> =
            migrations.iter().map(|m| (m.version, m)).collect();
        let all_versions: BTreeSet<i64> = source_map
            .keys()
            .copied()
            .chain(applied.keys().copied())
            .collect();

        let mut entries = Vec::with_capacity(all_versions.len());
        for version in all_versions {
            match (source_map.get(&version), applied.get(&version)) {
                (Some(src), Some(app)) => {
                    let state = if app.dirty {
                        MigrationState::Dirty
                    } else if app.checksum.as_slice() == src.checksum.as_ref() {
                        MigrationState::Applied
                    } else {
                        MigrationState::ChecksumMismatch
                    };
                    entries.push(MigrationStatusEntry {
                        version,
                        description: src.description.to_string(),
                        state,
                        applied_at: format_applied_at(app.applied_at),
                        execution_time_ms: app.execution_time_ms,
                        applied_statements: app.applied_statements,
                    });
                }
                (Some(src), None) => {
                    entries.push(MigrationStatusEntry {
                        version,
                        description: src.description.to_string(),
                        state: MigrationState::Pending,
                        applied_at: None,
                        execution_time_ms: None,
                        applied_statements: None,
                    });
                }
                (None, Some(app)) => {
                    entries.push(MigrationStatusEntry {
                        version,
                        description: app.description.clone(),
                        state: if app.dirty {
                            MigrationState::Dirty
                        } else {
                            MigrationState::MissingFromSource
                        },
                        applied_at: format_applied_at(app.applied_at),
                        execution_time_ms: app.execution_time_ms,
                        applied_statements: app.applied_statements,
                    });
                }
                (None, None) => unreachable!("version came from union of source and applied"),
            }
        }

        Ok(entries)
    }

    /// Validates all source migrations (filenames, duplicates, CQL lexing) and verifies
    /// database integrity (dirty state, checksums, out-of-order, missing migrations).
    ///
    /// Read-only: does not modify the database.
    ///
    /// # Errors
    /// Returns the first validation error encountered.
    pub async fn validate(&self) -> Result<Vec<MigrationStatusEntry>> {
        let migrations = self.load_migrations().await?;
        for m in &migrations {
            let _ = m.statements()?;
        }

        let applied = self.applied_migrations().await?;
        self.plan_migrations(migrations, &applied)?;

        self.status().await
    }

    /// Checks every source migration against the recorded state without modifying anything, so that
    /// a problem with any migration is reported before the first one executes.
    fn plan_migrations(
        &self,
        migrations: Vec<Migration>,
        applied_migrations: &BTreeMap<i64, AppliedMigration>,
    ) -> Result<MigrationPlan> {
        let source_versions: BTreeSet<i64> = migrations.iter().map(|m| m.version).collect();
        let mut missing_from_source = Vec::new();

        for applied in applied_migrations.values() {
            // Checked for all records: a dirty migration still needs resolving if its file is gone.
            if applied.dirty {
                return Err(MigrateError::DirtyMigration {
                    version: applied.version,
                    description: applied.description.clone(),
                    applied_statements: applied.applied_statements,
                });
            }
            if !source_versions.contains(&applied.version) {
                if self.fail_on_missing {
                    return Err(MigrateError::MissingMigration {
                        version: applied.version,
                        description: applied.description.clone(),
                    });
                }
                missing_from_source.push(applied.version);
            }
        }

        let latest_applied = applied_migrations.keys().next_back().copied();
        let mut pending = Vec::new();
        let mut skipped = Vec::new();

        for migration in migrations {
            let mut is_reapply = false;

            if let Some(applied) = applied_migrations.get(&migration.version) {
                if applied.checksum.as_slice() == migration.checksum.as_ref() {
                    skipped.push(migration.version);
                    continue;
                }
                match self.checksum_mismatch {
                    ChecksumMismatchPolicy::Error => {
                        return Err(MigrateError::ChecksumMismatch {
                            version: migration.version,
                            description: migration.description.to_string(),
                        });
                    }
                    ChecksumMismatchPolicy::Reapply => is_reapply = true,
                }
            } else if self.out_of_order == OutOfOrderPolicy::Error
                && let Some(latest) = latest_applied
                && migration.version < latest
            {
                return Err(MigrateError::OutOfOrderMigration {
                    version: migration.version,
                    description: migration.description.to_string(),
                    latest_applied: latest,
                });
            }

            let statements = migration.statements()?;
            pending.push(PlannedMigration {
                migration,
                statements,
                is_reapply,
            });
        }

        Ok(MigrationPlan {
            pending,
            skipped,
            missing_from_source,
        })
    }

    /// Marks `version` as cleanly applied (`dirty = false`) using the current source migration's
    /// checksum and description.
    ///
    /// Use this after manually completing or fixing a migration that failed midway.
    ///
    /// # Errors
    /// Returns [`MigrateError::MigrationNotFound`] if `version` does not exist in the migration source,
    /// or a database error if updating the tracking table fails.
    pub async fn resolve_mark_applied(&self, version: i64) -> Result<()> {
        self.ensure_keyspace().await?;
        self.ensure_migration_table().await?;

        let migrations = self.load_migrations().await?;
        let migration = migrations
            .iter()
            .find(|m| m.version == version)
            .ok_or(MigrateError::MigrationNotFound { version })?;

        let count = i32::try_from(migration.statements()?.len()).unwrap_or(i32::MAX);
        let lease = LockLease::default();
        self.with_lock(
            &lease,
            self.record_migration_state(migration, false, Some(0), Some(count)),
        )
        .await?;
        info!(
            version = migration.version,
            description = %migration.description,
            "Marked migration as applied"
        );
        Ok(())
    }

    /// Deletes the tracking record for `version` from the migrations table.
    ///
    /// Use this after manually reverting partial changes from a dirty migration so it can be re-run.
    ///
    /// # Errors
    /// Returns an error if the tracking table schema is incompatible or the `DELETE` fails.
    pub async fn resolve_delete(&self, version: i64) -> Result<()> {
        if !self.table_exists(&self.table).await? {
            return Ok(());
        }
        let _ = self.inspect_tracking_table_columns().await?;

        let cql = format!("DELETE FROM {} WHERE version = ?", self.qualified_table());
        let mut stmt = Statement::new(cql.clone());
        stmt.set_consistency(self.consistency);
        let lease = LockLease::default();
        self.with_lock(&lease, async {
            self.session
                .query_unpaged(stmt, (version,))
                .await
                .map_err(|err| MigrateError::QueryFailed {
                    version: Some(version),
                    description: None,
                    statement: cql,
                    source: Box::new(err),
                })
        })
        .await?;
        info!(version, "Deleted migration tracking record");
        Ok(())
    }

    /// Records all unapplied source migrations with `version <= target_version` as applied without
    /// executing their CQL statements.
    ///
    /// Useful when adopting `scylla-migrate` on an existing ScyllaDB cluster. Returns the list of
    /// newly baselined version numbers.
    ///
    /// # Errors
    /// Returns an error if loading migrations, initializing the tracking table, or recording rows fails.
    pub async fn baseline(&self, target_version: i64) -> Result<Vec<i64>> {
        self.ensure_keyspace().await?;
        self.ensure_migration_table().await?;

        let lease = LockLease::default();
        self.with_lock(&lease, self.baseline_inner(target_version, &lease))
            .await
    }

    async fn baseline_inner(&self, target_version: i64, lease: &LockLease) -> Result<Vec<i64>> {
        let migrations = self.load_migrations().await?;
        let applied = self.applied_migrations().await?;
        let mut baselined = Vec::new();

        for migration in migrations {
            if migration.version > target_version || applied.contains_key(&migration.version) {
                continue;
            }
            self.check_lock(lease)?;
            self.record_migration_state(&migration, false, Some(0), Some(0))
                .await?;
            info!(
                version = migration.version,
                description = %migration.description,
                "Baselined migration"
            );
            baselined.push(migration.version);
        }

        Ok(baselined)
    }

    /// Runs all pending migrations and returns a [`MigrationReport`].
    ///
    /// All migrations are checked before the first one executes, so a dirty record, checksum mismatch,
    /// or CQL parse error anywhere in the sequence leaves the database unchanged.
    ///
    /// When [`MigratorBuilder::dry_run`] is enabled, validates migrations and computes the report
    /// without creating tables, executing statements, or recording state.
    ///
    /// # Errors
    /// Returns a [`MigrateError`] if loading, validation, locking, schema setup, or query
    /// execution fails.
    pub async fn run(&self) -> Result<MigrationReport> {
        let lease = LockLease::default();
        if self.dry_run {
            return self.run_inner(&lease).await;
        }

        self.ensure_keyspace().await?;
        self.ensure_migration_table().await?;
        self.with_lock(&lease, self.run_inner(&lease)).await
    }

    async fn run_inner(&self, lease: &LockLease) -> Result<MigrationReport> {
        let migrations = self.load_migrations().await?;
        let applied_migrations = self.applied_migrations().await?;
        let plan = self.plan_migrations(migrations, &applied_migrations)?;

        for version in &plan.missing_from_source {
            warn!(
                version,
                "Applied migration is missing from migration source"
            );
        }

        let mut report = MigrationReport {
            skipped: plan.skipped,
            missing_from_source: plan.missing_from_source,
            dry_run: self.dry_run,
            ..MigrationReport::default()
        };

        for planned in plan.pending {
            let PlannedMigration {
                migration,
                statements,
                is_reapply,
            } = planned;

            if self.dry_run {
                info!(
                    version = migration.version,
                    description = %migration.description,
                    statements = statements.len(),
                    reapply = is_reapply,
                    "Dry run: would apply migration"
                );
                if is_reapply {
                    report.reapplied.push(migration.version);
                } else {
                    report.applied.push(migration.version);
                }
                continue;
            }

            if is_reapply {
                warn!(
                    version = migration.version,
                    description = %migration.description,
                    "Migration checksum changed; re-applying"
                );
            }

            self.check_lock(lease)?;
            let started = Instant::now();

            // Mark dirty before running non-transactional CQL statements.
            self.record_migration_state(&migration, true, None, Some(0))
                .await?;

            match migration
                .execute_statements(
                    self.session,
                    &statements,
                    self.await_schema_agreement,
                    || self.check_lock(lease),
                )
                .await
            {
                Ok(count) => {
                    let elapsed_ms =
                        i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX);
                    let stmt_count = i32::try_from(count).unwrap_or(i32::MAX);
                    self.record_migration_state(
                        &migration,
                        false,
                        Some(elapsed_ms),
                        Some(stmt_count),
                    )
                    .await?;

                    info!(
                        version = migration.version,
                        description = %migration.description,
                        statements = count,
                        elapsed_ms,
                        reapply = is_reapply,
                        "Applied migration"
                    );

                    if is_reapply {
                        report.reapplied.push(migration.version);
                    } else {
                        report.applied.push(migration.version);
                    }
                }
                Err((succeeded_before_err, err)) => {
                    let elapsed_ms =
                        i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX);
                    let stmt_count = i32::try_from(succeeded_before_err).unwrap_or(i32::MAX);
                    if let Err(record_err) = self
                        .record_migration_state(
                            &migration,
                            true,
                            Some(elapsed_ms),
                            Some(stmt_count),
                        )
                        .await
                    {
                        warn!(
                            version = migration.version,
                            error = %record_err,
                            "Failed to update dirty migration diagnostics after execution error"
                        );
                    }
                    return Err(err);
                }
            }
        }

        Ok(report)
    }
}

fn format_applied_at(ts: Option<OffsetDateTime>) -> Option<String> {
    ts.and_then(|dt| dt.format(&Rfc3339).ok())
}

/// Whether a failed lock query may succeed if retried.
fn is_transient(err: &MigrateError) -> bool {
    let MigrateError::QueryFailed { source, .. } = err else {
        return false;
    };
    matches!(
        **source,
        ExecutionError::RequestTimeout(_)
            | ExecutionError::LastAttemptError(RequestAttemptError::DbError(
                DbError::WriteTimeout { .. }
                    | DbError::ReadTimeout { .. }
                    | DbError::Unavailable { .. }
                    | DbError::Overloaded
                    | DbError::ServerError,
                _,
            ))
    )
}

fn lock_backoff_delay(attempt: u32, remaining: Duration) -> Duration {
    // Exponential backoff starting at 200ms, capped at 5s, with lightweight jitter.
    let exp_ms = 200u64.saturating_mul(1u64 << attempt.min(5)).min(5_000);
    let nanos = OffsetDateTime::now_utc().unix_timestamp_nanos();
    let jitter_ms = u64::try_from(nanos.rem_euclid(150)).unwrap_or(0);
    Duration::from_millis(exp_ms.saturating_add(jitter_ms)).min(remaining)
}

async fn load_migrations_from_dir(dir: &Path) -> Result<Vec<Migration>> {
    let mut entries = fs::read_dir(dir).await.map_err(|source| MigrateError::Io {
        path: dir.to_path_buf(),
        source,
    })?;

    let mut migrations = Vec::new();

    while let Some(entry) = entries
        .next_entry()
        .await
        .map_err(|source| MigrateError::Io {
            path: dir.to_path_buf(),
            source,
        })?
    {
        let path = entry.path();
        // Follow symlinks (unlike DirEntry::metadata, which uses lstat and breaks Kubernetes ConfigMaps).
        let meta = fs::metadata(&path)
            .await
            .map_err(|source| MigrateError::Io {
                path: path.clone(),
                source,
            })?;

        if !meta.is_file() {
            continue;
        }

        let is_cql = path
            .extension()
            .and_then(|ext| ext.to_str())
            .is_some_and(|ext| ext.eq_ignore_ascii_case("cql"));
        if !is_cql {
            continue;
        }

        let filename =
            entry
                .file_name()
                .into_string()
                .map_err(|os| MigrateError::InvalidFilename {
                    filename: os.to_string_lossy().into_owned(),
                    reason: "filename is not valid UTF-8".to_string(),
                })?;

        let (version, description) = parse_migration_filename(&filename).map_err(|reason| {
            MigrateError::InvalidFilename {
                filename: filename.clone(),
                reason,
            }
        })?;

        let cql = fs::read_to_string(&path)
            .await
            .map_err(|source| MigrateError::Io {
                path: path.clone(),
                source,
            })?;

        migrations.push(Migration::new(version, description, cql));
    }

    Ok(migrations)
}

fn validate_and_sort_migrations(migrations: &mut [Migration]) -> Result<()> {
    migrations.sort_by(|a, b| {
        a.version
            .cmp(&b.version)
            .then_with(|| a.description.cmp(&b.description))
    });

    for window in migrations.windows(2) {
        if window[0].version == window[1].version {
            return Err(MigrateError::DuplicateVersion {
                version: window[0].version,
                first: window[0].description.to_string(),
                second: window[1].description.to_string(),
            });
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(prefix: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let id = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "scylla_migrate_test_{prefix}_{}_{id}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(&path).expect("create temp test dir");
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn split_cql_handles_comments_quotes_and_dollar_strings() {
        let script = r#"
            -- Leading comment with semicolon; ignored
            // Another line comment; ignored
            /* Multi-line comment
               containing ; semicolons and 'quotes' */
            CREATE KEYSPACE IF NOT EXISTS demo
                WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 3};
            INSERT INTO demo.cfg (k, v) VALUES ('a;b', 'it''s a; test -- not comment');
            CREATE TABLE demo."weird;name" (id int PRIMARY KEY) WITH comment = $$a; b; 'c'$$;
            -- Trailing comment after final semicolon
        "#;

        let stmts = split_cql_statements(script).expect("valid CQL");
        assert_eq!(stmts.len(), 3);
        assert!(stmts[0].contains("CREATE KEYSPACE IF NOT EXISTS demo"));
        assert!(stmts[1].contains("'it''s a; test -- not comment'"));
        assert!(stmts[2].contains(r#""weird;name""#));
        assert!(stmts[2].contains("$$a; b; 'c'$$"));
    }

    #[test]
    fn split_cql_skips_comment_only_template() {
        let template = "\
            -- Migration: create_users\n\
            -- Timestamp: 20261231120000\n\n\
            -- Add your CQL queries here\n";
        let stmts = split_cql_statements(template).expect("valid comment-only template");
        assert!(stmts.is_empty());
    }

    #[test]
    fn split_cql_handles_bom_and_empty_semicolons() {
        let script = "\u{FEFF};;; CREATE TABLE ks.t (id int PRIMARY KEY); ;;";
        let stmts = split_cql_statements(script).expect("valid CQL");
        assert_eq!(stmts, vec!["CREATE TABLE ks.t (id int PRIMARY KEY)"]);
    }

    #[test]
    fn split_cql_rejects_unterminated_literals_and_comments() {
        assert!(split_cql_statements("SELECT 'unterminated").is_err());
        assert!(split_cql_statements("SELECT \"unterminated").is_err());
        assert!(split_cql_statements("SELECT $$unterminated").is_err());
        assert!(split_cql_statements("/* unterminated comment").is_err());
    }

    #[test]
    fn split_cql_keeps_batch_blocks_whole() {
        for begin in [
            "BEGIN BATCH",
            "begin unlogged batch",
            "BEGIN /* c; */ COUNTER BATCH USING TIMESTAMP 1",
        ] {
            let block = format!(
                "{begin} INSERT INTO ks.t (k) VALUES ('a;b'); -- note; here\n DELETE FROM ks.t WHERE k = 'x'; APPLY BATCH"
            );
            let script = format!("SELECT 1; {block}; SELECT 2;");
            assert_eq!(
                split_cql_statements(&script).expect("valid CQL"),
                vec!["SELECT 1", block.as_str(), "SELECT 2"]
            );
        }

        // Words that merely look like batch keywords do not affect splitting.
        assert_eq!(
            split_cql_statements("CREATE TABLE ks.batch (apply int PRIMARY KEY); SELECT 1;")
                .expect("valid CQL")
                .len(),
            2
        );
        assert!(split_cql_statements("BEGIN BATCH DELETE FROM ks.t WHERE k = 1;").is_err());
    }

    #[test]
    fn detect_use_statement_ignores_leading_comments() {
        assert!(cql::starts_with_use_statement("-- comment\n  USE my_ks"));
        assert!(cql::starts_with_use_statement("/* hi */ use \"MyKs\""));
        assert!(!cql::starts_with_use_statement(
            "CREATE TABLE users (id int PRIMARY KEY)"
        ));
        assert!(!cql::starts_with_use_statement("USER_TABLE"));
    }

    #[test]
    fn checksum_normalizes_crlf_and_lf() {
        let lf = Migration::new(1, "init", "CREATE TABLE ks.t (\n  id int PRIMARY KEY\n);\n");
        let crlf = Migration::new(
            1,
            "init",
            "CREATE TABLE ks.t (\r\n  id int PRIMARY KEY\r\n);\r\n",
        );
        assert_eq!(lf.checksum, crlf.checksum);
    }

    #[test]
    fn parse_migration_filename_valid_and_invalid() {
        assert_eq!(
            parse_migration_filename("20261231120000_create_users.cql").unwrap(),
            (20261231120000, "create_users".to_string())
        );
        assert_eq!(
            parse_migration_filename("0001_init_schema.CQL").unwrap(),
            (1, "init_schema".to_string())
        );
        assert!(parse_migration_filename("-1_negative.cql").is_err());
        assert!(parse_migration_filename("+1_plus.cql").is_err());
        assert!(parse_migration_filename("20261231_.cql").is_err());
        assert!(parse_migration_filename("no_version.cql").is_err());
        assert!(parse_migration_filename("20261231.cql").is_err());
        assert!(parse_migration_filename("20261231_init.sql").is_err());
    }

    #[test]
    fn identifier_and_replication_validation() {
        assert!(validate_cql_identifier("public").is_ok());
        assert!(validate_cql_identifier("my_app_2").is_ok());
        assert!(validate_cql_identifier("").is_err());
        assert!(validate_cql_identifier("1invalid").is_err());
        assert!(validate_cql_identifier("bad;drop").is_err());
        assert!(validate_cql_identifier(&"a".repeat(49)).is_err());

        assert!(
            ReplicationStrategy::NetworkTopology(vec![("dc-1".to_string(), 3)])
                .validate()
                .is_ok()
        );
        assert!(
            ReplicationStrategy::NetworkTopology(vec![("dc'1".to_string(), 3)])
                .validate()
                .is_err()
        );
        assert!(
            ReplicationStrategy::NetworkTopology(vec![])
                .validate()
                .is_err()
        );
        assert!(
            ReplicationStrategy::SimpleStrategy {
                replication_factor: 0
            }
            .validate()
            .is_err()
        );
    }

    #[test]
    fn replication_strategy_cql_generation() {
        assert_eq!(
            ReplicationStrategy::SimpleStrategy {
                replication_factor: 2
            }
            .to_cql_map(),
            "{'class': 'SimpleStrategy', 'replication_factor': 2}"
        );
        assert_eq!(
            ReplicationStrategy::NetworkTopologyUniform {
                replication_factor: 3
            }
            .to_cql_map(),
            "{'class': 'NetworkTopologyStrategy', 'replication_factor': 3}"
        );
        assert_eq!(
            ReplicationStrategy::NetworkTopology(vec![
                ("us-east".to_string(), 3),
                ("eu-west".to_string(), 2),
            ])
            .to_cql_map(),
            "{'class': 'NetworkTopologyStrategy', 'us-east': 3, 'eu-west': 2}"
        );
    }

    #[test]
    fn lock_backoff_respects_remaining_budget() {
        let short = Duration::from_millis(50);
        assert!(lock_backoff_delay(3, short) <= short);
        let long = Duration::from_secs(60);
        let d = lock_backoff_delay(10, long);
        assert!(d >= Duration::from_secs(5) && d <= Duration::from_millis(5_150));
    }

    #[test]
    fn only_transient_lock_errors_are_retried() {
        let failed = |source| MigrateError::QueryFailed {
            version: None,
            description: None,
            statement: String::new(),
            source: Box::new(source),
        };
        let db = |err| {
            failed(ExecutionError::LastAttemptError(
                RequestAttemptError::DbError(err, String::new()),
            ))
        };
        assert!(is_transient(&db(DbError::ServerError)));
        assert!(is_transient(&failed(ExecutionError::RequestTimeout(
            Duration::from_secs(1)
        ))));
        assert!(!is_transient(&db(DbError::Invalid)));
        assert!(!is_transient(&db(DbError::Unauthorized)));
    }

    #[tokio::test]
    async fn load_migrations_sorts_and_rejects_duplicates() {
        let dir = TempDir::new("sort_and_dup");
        std::fs::write(
            dir.path().join("20261231120002_second.cql"),
            "CREATE TABLE ks.b (id int PRIMARY KEY);",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("20261231120001_first.cql"),
            "CREATE TABLE ks.a (id int PRIMARY KEY);",
        )
        .unwrap();
        std::fs::write(dir.path().join("README.txt"), "ignored").unwrap();

        let loaded = validate_directory(dir.path()).await.unwrap();
        assert_eq!(loaded.len(), 2);
        assert_eq!(loaded[0].version, 20261231120001);
        assert_eq!(loaded[0].description, "first");
        assert_eq!(loaded[1].version, 20261231120002);
        assert_eq!(loaded[1].description, "second");

        // Now add a duplicate version with a different name.
        std::fs::write(
            dir.path().join("20261231120001_collision.cql"),
            "CREATE TABLE ks.c (id int PRIMARY KEY);",
        )
        .unwrap();
        let err = validate_directory(dir.path()).await.unwrap_err();
        assert!(matches!(
            err,
            MigrateError::DuplicateVersion {
                version: 20261231120001,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn validate_directory_catches_invalid_cql() {
        let dir = TempDir::new("invalid_cql");
        std::fs::write(
            dir.path().join("20261231120001_broken.cql"),
            "INSERT INTO ks.t (k) VALUES ('unterminated;",
        )
        .unwrap();
        let err = validate_directory(dir.path()).await.unwrap_err();
        assert!(matches!(
            err,
            MigrateError::ParseCql {
                version: 20261231120001,
                ..
            }
        ));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn load_migrations_follows_symlinks() {
        let target_dir = TempDir::new("symlink_target");
        let mount_dir = TempDir::new("symlink_mount");
        let real_file = target_dir.path().join("20261231120000_create_users.cql");
        std::fs::write(&real_file, "CREATE TABLE ks.users (id uuid PRIMARY KEY);").unwrap();

        std::os::unix::fs::symlink(
            &real_file,
            mount_dir.path().join("20261231120000_create_users.cql"),
        )
        .unwrap();

        let loaded = load_migrations_from_dir(mount_dir.path()).await.unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].version, 20261231120000);
        assert_eq!(loaded[0].description, "create_users");
    }

    #[tokio::test]
    async fn load_migrations_reports_missing_dir_error() {
        let missing = std::env::temp_dir().join("scylla_migrate_definitely_missing_dir_9999");
        let err = load_migrations_from_dir(&missing).await.unwrap_err();
        assert!(matches!(err, MigrateError::Io { .. }));
    }

    async fn connect_live_session() -> Session {
        let uri = std::env::var("SCYLLA_URI").unwrap_or_else(|_| "127.0.0.1:9042".to_string());
        scylla::client::session_builder::SessionBuilder::new()
            .known_node(&uri)
            .build()
            .await
            .expect("failed to connect to ScyllaDB (set SCYLLA_URI)")
    }

    fn locking_migrator<'a>(session: &'a Session, keyspace: &str) -> Migrator<'a> {
        Migrator::builder(session)
            .migrations(vec![Migration::new(1, "v1", "-- noop")])
            .keyspace(keyspace)
            .use_lock(true)
            .lock_ttl_seconds(3)
            .build()
            .expect("valid configuration")
    }

    async fn drop_live_keyspace(session: &Session, keyspace: &str) {
        let _ = session
            .query_unpaged(format!("DROP KEYSPACE IF EXISTS {keyspace}"), &[])
            .await;
    }

    #[tokio::test]
    #[ignore = "requires a running ScyllaDB instance (SCYLLA_URI)"]
    async fn heartbeat_holds_lock_beyond_its_ttl() {
        let session = connect_live_session().await;
        let ks = format!("sm_lock_hold_{}", std::process::id());
        let holder = locking_migrator(&session, &ks);
        holder.ensure_keyspace().await.unwrap();
        assert_eq!(holder.consistency, Consistency::Quorum);
        assert_eq!(
            holder
                .lock_statement(String::new())
                .get_serial_consistency(),
            Some(SerialConsistency::Serial)
        );

        // Longer than two TTLs: an un-refreshed `owner` column would have expired by then.
        let lease = LockLease::default();
        holder
            .with_lock(&lease, async {
                for _ in 0..16 {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    let err = holder.acquire_lock("contender").await.unwrap_err();
                    assert!(matches!(err, MigrateError::LockAcquisitionFailed { .. }));
                }
                holder.check_lock(&lease)
            })
            .await
            .unwrap();

        // Released immediately afterwards rather than lingering until the TTL.
        holder.acquire_lock("contender").await.unwrap();
        drop_live_keyspace(&session, &ks).await;
    }

    #[tokio::test]
    #[ignore = "requires a running ScyllaDB instance (SCYLLA_URI)"]
    async fn losing_the_lock_stops_the_run() {
        let session = connect_live_session().await;
        let ks = format!("sm_lock_lost_{}", std::process::id());
        let migrator = locking_migrator(&session, &ks);
        migrator.ensure_keyspace().await.unwrap();
        migrator.ensure_migration_table().await.unwrap();

        // The heartbeat notices that the lock row is gone.
        let lease = LockLease::default();
        let result = migrator
            .with_lock(&lease, async {
                session
                    .query_unpaged(
                        format!("DELETE FROM {ks}.migrations_lock WHERE lock_id = 0 IF EXISTS"),
                        &[],
                    )
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_secs(2)).await;
                migrator.check_lock(&lease)
            })
            .await;
        assert!(matches!(result, Err(MigrateError::LockLost { .. })));

        // A run whose lease is lost does not start any migration.
        let err = migrator.run_inner(&lease).await.unwrap_err();
        assert!(matches!(err, MigrateError::LockLost { .. }));
        assert!(migrator.applied_migrations().await.unwrap().is_empty());
        drop_live_keyspace(&session, &ks).await;
    }

    proptest! {
        #[test]
        fn split_cql_never_panics_on_arbitrary_input(s in "\\PC{0,256}") {
            let _ = split_cql_statements(&s);
        }

        #[test]
        fn split_cql_never_panics_on_cql_tokens(
            tokens in prop::collection::vec(
                prop_oneof![
                    Just("--"), Just("//"), Just("/*"), Just("*/"),
                    Just("'"), Just("''"), Just("\""), Just("\"\""),
                    Just("$$"), Just(";"), Just("\n"), Just("\r\n"),
                    Just(" "), Just("BEGIN"), Just("BATCH"), Just("APPLY"), Just("SELECT 1"), Just("é"), Just("\u{FEFF}"),
                ],
                0..40,
            )
        ) {
            let script = tokens.concat();
            let _ = split_cql_statements(&script);
        }

        #[test]
        fn parse_filename_round_trips_valid_names(
            version in 0_i64..=99_999_999_999_999_i64,
            desc in "[a-zA-Z0-9_-]{1,32}",
        ) {
            let filename = format!("{version}_{desc}.cql");
            let parsed = parse_migration_filename(&filename).expect("valid filename");
            prop_assert_eq!(parsed, (version, desc));
        }

        #[test]
        fn checksum_is_invariant_to_crlf_vs_lf(lines in prop::collection::vec("[a-zA-Z0-9 ;()']{0,40}", 1..10)) {
            let lf = lines.join("\n");
            let crlf = lines.join("\r\n");
            let m1 = Migration::new(1, "test", lf);
            let m2 = Migration::new(1, "test", crlf);
            prop_assert_eq!(m1.checksum, m2.checksum);
        }
    }
}

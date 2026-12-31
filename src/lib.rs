//! ScyllaDB migration runner library.
//!
//! Provides both filesystem-backed and in-memory database migration execution for ScyllaDB,
//! with comment- and quote-aware CQL splitting, checksum drift detection, dirty-state tracking,
//! configurable keyspace/replication/consistency settings, dry-run support, and optional
//! LWT-based distributed locking.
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
mod migration;

pub use crate::cql::split_cql_statements;
pub use crate::error::{MigrateError, Result};
pub use crate::migration::{AppliedMigration, Migration, parse_migration_filename};

use crate::cql::{validate_cql_identifier, validate_datacenter_name};
use futures::TryStreamExt;
use scylla::client::session::Session;
use scylla::statement::{Consistency, Statement};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use time::OffsetDateTime;
use tokio::fs;
use tracing::{debug, info, warn};

const DEFAULT_KEYSPACE: &str = "public";
const DEFAULT_TABLE: &str = "migrations";
const DEFAULT_LOCK_TTL_SECONDS: i32 = 300;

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
    #[must_use]
    pub fn keyspace(mut self, keyspace: impl Into<String>) -> Self {
        self.keyspace = keyspace.into();
        self
    }

    /// Sets the name of the migration tracking table (default: `"migrations"`).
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
    /// Defaults to `Consistency::Quorum` for `SimpleStrategy` and `Consistency::LocalQuorum` otherwise.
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

    /// Enables or disables an LWT-based distributed lock (`{keyspace}.{table}_lock`) during [`Migrator::run`] (default: `false`).
    ///
    /// Requires LWT support on the tracking keyspace (supported on vnodes and ScyllaDB 2025.4+ tablets).
    #[must_use]
    pub fn use_lock(mut self, enabled: bool) -> Self {
        self.use_lock = enabled;
        self
    }

    /// Sets the lease TTL (in seconds) for the LWT distributed lock (default: `300`).
    #[must_use]
    pub fn lock_ttl_seconds(mut self, seconds: i32) -> Self {
        self.lock_ttl_seconds = seconds;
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
    pub fn build(self) -> Result<Migrator<'a>> {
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
            dry_run: self.dry_run,
        })
    }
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
            return Ok(());
        }
        let cql = format!(
            "CREATE TABLE IF NOT EXISTS {} (\
                version bigint PRIMARY KEY, \
                checksum blob, \
                description text, \
                applied_at timestamp, \
                dirty boolean\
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

    async fn acquire_lock(&self, owner: &str) -> Result<()> {
        self.ensure_lock_table().await?;
        let cql = format!(
            "INSERT INTO {} (lock_id, owner, acquired_at) VALUES (0, ?, ?) IF NOT EXISTS USING TTL ?",
            self.qualified_lock_table()
        );
        let mut stmt = Statement::new(cql.clone());
        stmt.set_consistency(self.consistency);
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
                statement: cql.clone(),
                source: Box::new(err),
            })?;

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

        let applied = matches!(
            row.columns.first(),
            Some(Some(scylla::value::CqlValue::Boolean(true)))
        );

        if applied {
            debug!(owner, table = %self.qualified_lock_table(), "Acquired migration lock");
            return Ok(());
        }

        Err(MigrateError::LockAcquisitionFailed {
            keyspace: self.keyspace.clone(),
            table: format!("{}_lock", self.table),
        })
    }

    async fn release_lock(&self, owner: &str) {
        let cql = format!(
            "DELETE FROM {} WHERE lock_id = 0 IF owner = ?",
            self.qualified_lock_table()
        );
        let mut stmt = Statement::new(cql);
        stmt.set_consistency(self.consistency);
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

    async fn record_migration_state(&self, migration: &Migration, dirty: bool) -> Result<()> {
        let cql = format!(
            "INSERT INTO {} (version, description, checksum, applied_at, dirty) VALUES (?, ?, ?, ?, ?)",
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
    /// Returns an error if querying or deserializing the tracking table fails.
    pub async fn applied_migrations(&self) -> Result<BTreeMap<i64, AppliedMigration>> {
        if !self.table_exists(&self.table).await? {
            return Ok(BTreeMap::new());
        }

        let cql = format!(
            "SELECT version, checksum, description, dirty FROM {}",
            self.qualified_table()
        );
        let mut stmt = Statement::new(cql);
        stmt.set_consistency(self.consistency);

        let mut rows_stream = self
            .session
            .query_iter(stmt, ())
            .await
            .map_err(Box::new)?
            .rows_stream::<(i64, Vec<u8>, String, Option<bool>)>()?;

        let mut map = BTreeMap::new();
        while let Some((version, checksum, description, dirty)) =
            rows_stream.try_next().await.map_err(Box::new)?
        {
            map.insert(
                version,
                AppliedMigration {
                    version,
                    checksum,
                    description,
                    dirty: dirty.unwrap_or(false),
                },
            );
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

    /// Runs all pending migrations and returns a [`MigrationReport`].
    ///
    /// When [`MigratorBuilder::dry_run`] is enabled, validates migrations and computes the report
    /// without creating tables, executing statements, or recording state.
    ///
    /// # Errors
    /// Returns a [`MigrateError`] if loading, validation, locking, schema setup, or query
    /// execution fails.
    pub async fn run(&self) -> Result<MigrationReport> {
        if self.dry_run {
            return self.run_inner().await;
        }

        self.ensure_keyspace().await?;
        self.ensure_migration_table().await?;

        let lock_owner = if self.use_lock {
            let owner = format!(
                "pid-{}-{}",
                std::process::id(),
                OffsetDateTime::now_utc().unix_timestamp_nanos()
            );
            self.acquire_lock(&owner).await?;
            Some(owner)
        } else {
            None
        };

        let result = self.run_inner().await;

        if let Some(owner) = lock_owner {
            self.release_lock(&owner).await;
        }

        result
    }

    async fn run_inner(&self) -> Result<MigrationReport> {
        let migrations = self.load_migrations().await?;
        let applied_migrations = self.applied_migrations().await?;

        let mut report = MigrationReport {
            dry_run: self.dry_run,
            ..MigrationReport::default()
        };

        // Detect migrations recorded in DB that are no longer present in the source.
        let source_versions: HashMap<i64, &Migration> =
            migrations.iter().map(|m| (m.version, m)).collect();
        for applied in applied_migrations.values() {
            if !source_versions.contains_key(&applied.version) {
                warn!(
                    version = applied.version,
                    description = %applied.description,
                    "Applied migration is missing from migration source"
                );
                if self.fail_on_missing {
                    return Err(MigrateError::MissingMigration {
                        version: applied.version,
                        description: applied.description.clone(),
                    });
                }
                report.missing_from_source.push(applied.version);
            }
        }

        let latest_applied = applied_migrations.keys().next_back().copied();

        for migration in migrations {
            let mut is_reapply = false;

            if let Some(applied) = applied_migrations.get(&migration.version) {
                if applied.dirty {
                    return Err(MigrateError::DirtyMigration {
                        version: migration.version,
                        description: migration.description.to_string(),
                    });
                }

                if applied.checksum.as_slice() == migration.checksum.as_ref() {
                    debug!(
                        version = migration.version,
                        description = %migration.description,
                        "Migration already applied"
                    );
                    report.skipped.push(migration.version);
                    continue;
                }

                match self.checksum_mismatch {
                    ChecksumMismatchPolicy::Error => {
                        return Err(MigrateError::ChecksumMismatch {
                            version: migration.version,
                            description: migration.description.to_string(),
                        });
                    }
                    ChecksumMismatchPolicy::Reapply => {
                        warn!(
                            version = migration.version,
                            description = %migration.description,
                            "Migration checksum changed; re-applying"
                        );
                        is_reapply = true;
                    }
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

            // Validate CQL syntax before touching database state.
            let statements = migration.statements()?;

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

            // Mark dirty before running non-transactional CQL statements.
            self.record_migration_state(&migration, true).await?;
            let count = migration
                .execute_statements(self.session, &statements, self.await_schema_agreement)
                .await?;
            self.record_migration_state(&migration, false).await?;

            info!(
                version = migration.version,
                description = %migration.description,
                statements = count,
                reapply = is_reapply,
                "Applied migration"
            );

            if is_reapply {
                report.reapplied.push(migration.version);
            } else {
                report.applied.push(migration.version);
            }
        }

        Ok(report)
    }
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
        // Non-CQL files are ignored.
        std::fs::write(dir.path().join("README.txt"), "ignored").unwrap();

        let mut loaded = load_migrations_from_dir(dir.path()).await.unwrap();
        validate_and_sort_migrations(&mut loaded).unwrap();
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
        let mut loaded_dup = load_migrations_from_dir(dir.path()).await.unwrap();
        let err = validate_and_sort_migrations(&mut loaded_dup).unwrap_err();
        assert!(matches!(
            err,
            MigrateError::DuplicateVersion {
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
}

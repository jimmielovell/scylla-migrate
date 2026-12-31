use scylla::errors::{
    ExecutionError, NextRowError, PagerExecutionError, SchemaAgreementError, TypeCheckError,
};
use std::path::PathBuf;
use thiserror::Error;

/// Convenience result alias for migration operations.
pub type Result<T> = std::result::Result<T, MigrateError>;

/// Errors that can occur while loading or applying ScyllaDB migrations.
#[derive(Debug, Error)]
pub enum MigrateError {
    /// Failed to read a directory or migration file from disk.
    #[error("I/O error at '{}': {source}", path.display())]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    /// A `.cql` file in the migrations directory did not match `<version>_<description>.cql`.
    #[error("invalid migration filename '{filename}': {reason}")]
    InvalidFilename { filename: String, reason: String },

    /// Two migrations resolved to the same numeric version.
    #[error("duplicate migration version {version}: '{first}' and '{second}'")]
    DuplicateVersion {
        version: i64,
        first: String,
        second: String,
    },

    /// Invalid configuration supplied to `MigratorBuilder`.
    #[error("invalid {kind} '{value}': {reason}")]
    InvalidConfiguration {
        kind: &'static str,
        value: String,
        reason: String,
    },

    /// The existing tracking table uses an incompatible legacy (e.g. `0.1.x`) schema.
    #[error(
        "incompatible migration tracking table schema in {keyspace}.{table}: {details}. \
         Migrate or recreate {keyspace}.{table} with PRIMARY KEY (version) before running scylla-migrate 0.2+"
    )]
    LegacySchemaDetected {
        keyspace: String,
        table: String,
        details: String,
    },

    /// Failed to lex or split a migration's CQL statements.
    #[error("failed to parse CQL in migration {version} ({description}): {reason}")]
    ParseCql {
        version: i64,
        description: String,
        reason: String,
    },

    /// An already-applied migration's file contents changed since it was recorded.
    #[error("checksum mismatch for applied migration {version} ({description})")]
    ChecksumMismatch { version: i64, description: String },

    /// A previously started migration did not finish cleanly and is marked dirty.
    #[error(
        "migration {version} ({description}) is marked dirty from a previous failed run{}; \
         inspect the schema and run `scylla-migrate resolve --version {version} --mark-applied|--delete`",
        format_applied_statements(*applied_statements)
    )]
    DirtyMigration {
        version: i64,
        description: String,
        applied_statements: Option<i32>,
    },

    /// A pending migration has a version older than an already-applied migration.
    #[error(
        "out-of-order migration {version} ({description}) predates latest applied version {latest_applied}"
    )]
    OutOfOrderMigration {
        version: i64,
        description: String,
        latest_applied: i64,
    },

    /// A migration recorded in the database is no longer present in the migration source.
    #[error("applied migration {version} ({description}) is missing from migration source")]
    MissingMigration { version: i64, description: String },

    /// A requested migration version was not found in the migration source.
    #[error("migration version {version} was not found in migration source")]
    MigrationNotFound { version: i64 },

    /// Another process currently holds the distributed migration lock.
    #[error("could not acquire migration lock in {keyspace}.{table}")]
    LockAcquisitionFailed { keyspace: String, table: String },

    /// The distributed migration lock expired or was taken over while migrations were running.
    #[error(
        "lost migration lock in {keyspace}.{table} while running; stopped before the next statement"
    )]
    LockLost { keyspace: String, table: String },

    /// Executing a CQL statement failed.
    #[error("{}", format_query_error(*.version, description.as_deref(), statement, source))]
    QueryFailed {
        version: Option<i64>,
        description: Option<String>,
        statement: String,
        #[source]
        source: Box<ExecutionError>,
    },

    /// Starting a paged query against the migration tracking table failed.
    #[error("failed to query migration history: {0}")]
    PagerExecution(#[from] Box<PagerExecutionError>),

    /// Reading the next row from a paged query failed.
    #[error("failed to read row from migration history: {0}")]
    NextRow(#[from] Box<NextRowError>),

    /// Column types in the tracking table did not match the expected schema.
    #[error("migration tracking table schema mismatch: {0}")]
    TypeCheck(#[from] TypeCheckError),

    /// Waiting for ScyllaDB cluster schema agreement failed or timed out.
    #[error("failed waiting for cluster schema agreement: {0}")]
    SchemaAgreement(#[from] Box<SchemaAgreementError>),
}

fn format_applied_statements(count: Option<i32>) -> String {
    match count {
        Some(n) => format!(" ({n} statement(s) succeeded before failure)"),
        None => String::new(),
    }
}

fn format_query_error(
    version: Option<i64>,
    description: Option<&str>,
    statement: &str,
    source: &ExecutionError,
) -> String {
    match (version, description) {
        (Some(v), Some(desc)) => {
            format!("migration {v} ({desc}) failed executing statement '{statement}': {source}")
        }
        _ => format!("failed executing CQL statement '{statement}': {source}"),
    }
}

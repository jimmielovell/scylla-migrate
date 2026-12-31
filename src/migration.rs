use crate::cql::{normalize_line_endings, split_cql_statements, starts_with_use_statement};
use crate::error::{MigrateError, Result};
use scylla::client::session::Session;
use sha2::{Digest, Sha384};
use std::borrow::Cow;
use std::path::Path;
use time::OffsetDateTime;
use tracing::warn;

/// Represents a single database migration.
///
/// Each file-based migration corresponds to a `.cql` file named
/// `<VERSION>_<DESCRIPTION>.cql`, for example:
/// `"20261231120000_create_users.cql"`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Migration {
    /// Monotonically increasing version identifier (typically `YYYYMMDDHHMMSS`).
    pub version: i64,
    /// Human-readable description of the migration (without version prefix or `.cql` extension).
    pub description: Cow<'static, str>,
    /// Raw CQL script contents.
    pub cql: Cow<'static, str>,
    /// SHA-384 digest of the line-ending-normalized CQL script.
    pub checksum: Cow<'static, [u8]>,
}

impl Migration {
    /// Creates a new `Migration` and computes its SHA-384 checksum (with `\r\n` normalized to `\n`).
    pub fn new(
        version: i64,
        description: impl Into<Cow<'static, str>>,
        cql: impl Into<Cow<'static, str>>,
    ) -> Self {
        let description = description.into();
        let cql = cql.into();
        let normalized = normalize_line_endings(&cql);
        let checksum = Cow::Owned(Sha384::digest(normalized.as_bytes()).to_vec());

        Self {
            version,
            description,
            cql,
            checksum,
        }
    }

    /// Parses and returns the executable CQL statements contained in this migration.
    ///
    /// # Errors
    /// Returns [`MigrateError::ParseCql`] if the script contains an unterminated
    /// string literal, quoted identifier, or block comment.
    pub fn statements(&self) -> Result<Vec<String>> {
        split_cql_statements(&self.cql).map_err(|reason| MigrateError::ParseCql {
            version: self.version,
            description: self.description.to_string(),
            reason,
        })
    }

    /// Executes all parsed CQL statements sequentially against `session`.
    ///
    /// On error, returns `(succeeded_count, error)` so callers can record how many
    /// statements completed before failure.
    pub(crate) async fn execute_statements(
        &self,
        session: &Session,
        statements: &[String],
        await_schema_agreement: bool,
    ) -> std::result::Result<usize, (usize, MigrateError)> {
        let mut completed = 0usize;
        for stmt in statements {
            if starts_with_use_statement(stmt) {
                warn!(
                    version = self.version,
                    description = %self.description,
                    "Migration executes a USE statement, which mutates the shared Session keyspace; prefer fully-qualified keyspace.table names"
                );
            }

            if let Err(err) = session.query_unpaged(stmt.as_str(), &[]).await {
                return Err((
                    completed,
                    MigrateError::QueryFailed {
                        version: Some(self.version),
                        description: Some(self.description.to_string()),
                        statement: stmt.clone(),
                        source: Box::new(err),
                    },
                ));
            }

            if await_schema_agreement && let Err(err) = session.await_schema_agreement().await {
                return Err((completed + 1, MigrateError::SchemaAgreement(Box::new(err))));
            }

            completed += 1;
        }

        Ok(completed)
    }
}

/// Metadata recorded in the migrations tracking table for an applied migration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedMigration {
    /// Numeric migration version.
    pub version: i64,
    /// SHA-384 checksum recorded when the migration was applied.
    pub checksum: Vec<u8>,
    /// Description recorded for the migration.
    pub description: String,
    /// UTC timestamp when the migration was last recorded.
    pub applied_at: Option<OffsetDateTime>,
    /// Whether the migration started executing without finishing cleanly.
    pub dirty: bool,
    /// Elapsed wall-clock execution time in milliseconds, if recorded.
    pub execution_time_ms: Option<i64>,
    /// Number of CQL statements completed before finishing or failing, if recorded.
    pub applied_statements: Option<i32>,
}

/// Parses a migration filename of the form `<version>_<description>.cql`.
///
/// The version prefix must consist exclusively of ASCII digits and fit into an `i64`.
/// The description part must be non-empty.
///
/// # Errors
/// Returns an explanatory error string if the filename does not match the required format.
pub fn parse_migration_filename(filename: &str) -> std::result::Result<(i64, String), String> {
    let path = Path::new(filename);
    let ext = path.extension().and_then(|e| e.to_str());
    if !ext.is_some_and(|e| e.eq_ignore_ascii_case("cql")) {
        return Err("file must have a .cql extension".to_string());
    }

    let stem = path
        .file_stem()
        .and_then(|s| s.to_str())
        .ok_or_else(|| "filename is not valid UTF-8".to_string())?;

    let (version_str, description) = stem
        .split_once('_')
        .ok_or_else(|| "expected '<version>_<description>.cql'".to_string())?;

    if version_str.is_empty() || !version_str.bytes().all(|b| b.is_ascii_digit()) {
        return Err("version prefix must contain only ASCII digits".to_string());
    }

    let version = version_str
        .parse::<i64>()
        .map_err(|e| format!("invalid version number: {e}"))?;

    if description.is_empty() {
        return Err("migration description after '_' must not be empty".to_string());
    }

    Ok((version, description.to_string()))
}

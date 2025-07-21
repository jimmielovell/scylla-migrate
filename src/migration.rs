use anyhow::{Context, Result};
use scylla::client::session::Session;
use sha2::{Digest, Sha384};
use std::borrow::Cow;
use tokio::fs;

/// Represents a single database migration
///
/// Each migration corresponds to a .cql file in the migrations directory.
/// The file name format should be: TIMESTAMP_description.cql
/// For example: "20240117000000_create_users.cql"
#[derive(Debug)]
pub struct Migration {
    pub version: i64,
    pub description: Cow<'static, str>,
    pub cql: Cow<'static, str>,
    pub checksum: Cow<'static, [u8]>,
    pub r#type: MigrationType,
}

impl Migration {
    /// Creates a new Migration instance
    pub fn new(
        version: i64,
        description: Cow<'static, str>,
        cql: Cow<'static, str>,
        r#type: MigrationType,
    ) -> Self {
        let checksum = Cow::Owned(Vec::from(Sha384::digest(cql.as_bytes()).as_slice()));

        Migration {
            version,
            description,
            cql,
            checksum,
            r#type,
        }
    }

    pub async fn run(&self, session: &Session) -> Result<()> {
        // Split the content into individual statements
        let statements: Vec<_> = self
            .cql
            .split(';')
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .collect();

        for stmt in statements {
            session
                .query_unpaged(stmt, &[])
                .await
                .with_context(|| format!("Failed to execute migration statement: {}", stmt))?;
        }

        Ok(())
    }

    pub fn is_up(&self) -> bool {
        self.r#type.is_up()
    }

    pub fn is_reversible(&self) -> bool {
        self.r#type.is_reversible()
    }

    pub async fn load_migrations(path: &str) -> Result<Vec<Migration>> {
        let mut entries = fs::read_dir(path)
            .await
            .context("Could not find migrations directory")?;

        let mut migrations = Vec::new();

        while let Some(entry) = entries.next_entry().await? {
            if let Ok(meta) = entry.metadata().await {
                if !meta.is_file() {
                    continue;
                }

                let path = entry.path();
                if path.extension().and_then(|ext| ext.to_str()) != Some("cql") {
                    continue;
                }

                let filename = entry.file_name().to_string_lossy().into_owned();
                let mut split = filename.split('_');

                let version = split
                    .next()
                    .and_then(|v| v.parse::<i64>().ok())
                    .ok_or_else(|| {
                        anyhow::anyhow!("Invalid migration filename format: {}", filename)
                    })?;

                let description: Cow<'static, str> = split
                    .next()
                    .map(|d| Cow::Owned(d.to_string()))
                    .ok_or_else(|| {
                        anyhow::anyhow!("Invalid migration filename format: {}", filename)
                    })?;

                let cql = fs::read_to_string(path).await?;

                migrations.push(Migration::new(
                    version,
                    description,
                    Cow::Owned(cql),
                    MigrationType::from_filename(&filename),
                ));
            }
        }

        // Sort migrations by version
        migrations.sort_by(|a, b| a.version.cmp(&b.version));
        Ok(migrations)
    }
}

pub struct AppliedMigration {
    pub checksum: Cow<'static, [u8]>,
}

#[derive(Debug)]
pub enum MigrationType {
    Simple,
    ReversibleUp,
    ReversibleDown,
}

impl MigrationType {
    pub fn from_filename(filename: &str) -> Self {
        if filename.ends_with(MigrationType::ReversibleUp.suffix()) {
            MigrationType::ReversibleUp
        } else if filename.ends_with(MigrationType::ReversibleDown.suffix()) {
            MigrationType::ReversibleDown
        } else {
            MigrationType::Simple
        }
    }

    pub fn suffix(&self) -> &'static str {
        match self {
            MigrationType::Simple => ".cql",
            MigrationType::ReversibleUp => "_up.cql",
            MigrationType::ReversibleDown => "_down.cql",
        }
    }

    pub fn label(&self) -> &'static str {
        match self {
            MigrationType::Simple => "migrate",
            MigrationType::ReversibleUp => "migrate",
            MigrationType::ReversibleDown => "revert",
        }
    }

    pub fn file_contents(&self) -> &'static str {
        match self {
            MigrationType::Simple => "-- Add your CQL queries here\n",
            MigrationType::ReversibleUp => "-- Add your CQL queries for the up migration here\n",
            MigrationType::ReversibleDown => {
                "-- Add your CQL queries for the down migration here\n"
            }
        }
    }

    pub fn is_reversible(&self) -> bool {
        matches!(
            self,
            MigrationType::ReversibleUp | MigrationType::ReversibleDown
        )
    }

    pub fn is_up(&self) -> bool {
        matches!(self, MigrationType::Simple | MigrationType::ReversibleUp)
    }
}

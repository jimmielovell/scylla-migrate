//! ScyllaDB migration runner library
//!
//! This library provides functionality for managing database migrations in ScyllaDB.
//! It supports reading .cql files from a specified directory and executing them in order,
//! while tracking which migrations have been applied.
//!
//! # Example
//! ```no_run
//! use scylla_migrate::Migrator;
//! use scylla::client::session_builder::SessionBuilder;
//!
//! async fn migrate() -> anyhow::Result<()> {
//!     let session = SessionBuilder::new()
//!         .known_node("localhost:9042")
//!         .build()
//!         .await?;
//!
//!     let runner = Migrator::new(&session, "migrations");
//!     runner.run().await?;
//!     Ok(())
//! }
//! ```

pub mod migration;

use crate::migration::{AppliedMigration, Migration};
use anyhow::{Context, Result};
use scylla::client::session::Session;
use std::borrow::Cow;
use std::collections::HashMap;
use time::OffsetDateTime;

/// Main runner for executing database migrations
#[derive(Debug)]
pub struct Migrator<'a> {
    session: &'a Session,
    migrations_src: &'a str,
}

impl<'a> Migrator<'a> {
    /// Creates a new Migrator instance
    pub fn new(session: &'a Session, migrations_src: &'a str) -> Self {
        Self {
            session,
            migrations_src,
        }
    }

    pub async fn create_keyspace(&self, keyspace: &str) -> Result<()> {
        self.session
            .query_unpaged(
                format!(
                    r#"
                CREATE KEYSPACE IF NOT EXISTS {}
                WITH REPLICATION = {{'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1}}
                "#,
                    keyspace
                ),
                &[],
            )
            .await?;
        self.session.await_schema_agreement().await?;
        Ok(())
    }

    pub async fn create_migration_table(&self) -> Result<()> {
        self.session
            .query_unpaged(
                r#"CREATE TABLE IF NOT EXISTS migrations (
                    version bigint,
                    checksum blob,
                    description text,
                    applied_at timestamp,
                    PRIMARY KEY (version, checksum)
                )"#,
                &[],
            )
            .await?;
        self.session.await_schema_agreement().await?;
        Ok(())
    }

    async fn record_migration(&self, migration: &Migration) -> Result<()> {
        self.session
            .query_unpaged(
                r#"
                    INSERT INTO migrations
                        (version, description, checksum, applied_at)
                        VALUES (?, ?, ?, ?)
                "#,
                (
                    migration.version,
                    migration.description.as_ref(),
                    migration.checksum.as_ref(),
                    OffsetDateTime::now_utc(),
                ),
            )
            .await?;
        Ok(())
    }

    async fn remove_migration(&self, migration: &Migration) -> Result<()> {
        self.session
            .query_unpaged(
                r#"
                    DELETE FROM migrations
                    WHERE version = ?
                "#,
                (migration.version,),
            )
            .await?;
        Ok(())
    }

    pub async fn get_applied_migrations(&self) -> Result<HashMap<i64, AppliedMigration>> {
        let query_rows = self
            .session
            .query_unpaged("SELECT version, checksum FROM migrations", ())
            .await?
            .into_rows_result()
            .context("Failed to get rows from migrations table")?;

        let mut map = HashMap::new();

        for row in query_rows.rows()? {
            let (v, c): (i64, Vec<u8>) = row?;
            map.insert(
                v,
                AppliedMigration {
                    checksum: Cow::Owned(c),
                },
            );
        }

        Ok(map)
    }

    pub async fn load_migrations(&self) -> Result<Vec<Migration>> {
        Migration::load_migrations(self.migrations_src).await
    }

    pub async fn apply(&self, migration: &Migration) -> Result<()> {
        if !migration.is_up() {
            return Err(anyhow::anyhow!(
                "Cannot apply a down migration: {}",
                migration.description
            ));
        }

        migration.run(self.session).await?;
        self.record_migration(migration).await?;
        Ok(())
    }

    pub async fn revert(&self, migration: &Migration) -> Result<()> {
        if migration.is_up() {
            return Err(anyhow::anyhow!(
                "Cannot revert using a up migration: {}",
                migration.description
            ));
        }

        migration.run(self.session).await?;
        self.remove_migration(migration).await?;
        Ok(())
    }
}

use anyhow::{Context, Result};
use chrono::Utc;
use clap::{Args, Parser};
use console::style;
use scylla::client::session_builder::SessionBuilder;
use scylla_migrate::migration::Migration;
use scylla_migrate::{migration::MigrationType, Migrator};
use std::fs;
use std::path::{Path, PathBuf};

// cargo invokes this binary as `scylla-migrate <args>`
#[derive(Debug, Parser)]
#[command(bin_name = "scylla-migrate")]
#[command(version, about, long_about = None)]
enum Opts {
    /// Add a new migration
    Add {
        /// Name of the migration
        name: String,
        /// Directory to store migrations
        #[arg(short, long, default_value = "migrations")]
        source: String,
        /// If set, create an up-migration only. Conflicts with `--reversible`.
        #[clap(long, conflicts_with = "reversible")]
        simple: bool,
        /// If set, create a pair of up and down migration files with same version.
        ///
        /// Conflicts with `--simple`.
        #[clap(short, long, conflicts_with = "simple")]
        reversible: bool,
    },
    /// Run pending migrations
    Run {
        /// Directory containing migrations
        #[arg(short, long, default_value = "migrations")]
        source: PathBuf,
        #[clap(flatten)]
        connection_opts: ConnectionOpts,
        #[clap(long)]
        dry_run: bool,
    },
    Revert {
        /// Directory containing migrations
        #[arg(short, long, default_value = "migrations")]
        source: PathBuf,
        #[clap(flatten)]
        connection_opts: ConnectionOpts,
        #[clap(long)]
        dry_run: bool,
    },
    /// List all migrations
    List {
        /// Directory containing migrations
        #[arg(short, long, default_value = "migrations")]
        source: PathBuf,
        #[clap(flatten)]
        connection_opts: ConnectionOpts,
    },
}

#[derive(Args, Debug)]
struct ConnectionOpts {
    /// ScyllaDB connection string
    #[arg(short, long)]
    uri: String,
    /// ScyllaDB username (optional)
    #[arg(short = 'U', long)]
    user: Option<String>,
    /// ScyllaDB password (optional)
    #[arg(short, long)]
    password: Option<String>,
    #[arg(short, long, default_value = "public")]
    keyspace: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Opts::parse();

    match args {
        Opts::Add {
            name,
            source,
            simple,
            reversible,
        } => {
            let reversible = match (simple, reversible) {
                (true, _) => false,
                (_, true) => true,
                _ => {
                    // Infer latest migration type
                    let migrations = Migration::load_migrations(&source).await?;
                    migrations
                        .last()
                        .map_or(false, |m| m.r#type.is_reversible())
                }
            };
            let migrations_path = PathBuf::from(source);
            create_migration(&migrations_path, &name, reversible)?;
        }
        Opts::Run {
            source,
            dry_run,
            connection_opts:
                ConnectionOpts {
                    uri,
                    user,
                    password,
                    keyspace,
                },
        } => {
            let migrations_path = source;
            run_migrations(&uri, &migrations_path, dry_run, user, password, keyspace).await?;
        }
        Opts::Revert {
            source,
            dry_run,
            connection_opts:
                ConnectionOpts {
                    uri,
                    user,
                    password,
                    keyspace,
                },
        } => {
            let migrations_path = source;
            revert_migrations(&uri, &migrations_path, dry_run, user, password, keyspace).await?;
        }
        Opts::List {
            source,
            connection_opts:
                ConnectionOpts {
                    uri,
                    user,
                    password,
                    keyspace,
                },
        } => {
            let migrations_path = source;
            list_migrations(&uri, &migrations_path, user, password, keyspace).await?;
        }
    }

    Ok(())
}

fn create_migration(path: &PathBuf, name: &str, reversible: bool) -> Result<()> {
    fs::create_dir_all(path).context("Unable to create migrations directory")?;

    fn create_file(
        path: &PathBuf,
        version_prefix: &str,
        name: &str,
        migration_type: MigrationType,
    ) -> Result<()> {
        let name = name.replace(' ', "_");
        let filename = format!("{}_{}{}", version_prefix, name, migration_type.suffix());
        let filepath = path.join(filename);

        fs::write(&filepath, migration_type.file_contents())?;

        println!("Created migration: {:?}", filepath);

        Ok(())
    }

    let prefix = Utc::now().format("%Y%m%d%H%M%S").to_string();

    if reversible {
        // Create both up and down migrations
        create_file(path, &prefix, name, MigrationType::ReversibleUp)?;
        create_file(path, &prefix, name, MigrationType::ReversibleDown)?;
    } else {
        // Create a single migration file
        create_file(path, &prefix, name, MigrationType::Simple)?;
    }

    Ok(())
}

async fn run_migrations(
    node: &String,
    migrations_path: &Path,
    dry_run: bool,
    user: Option<String>,
    password: Option<String>,
    keyspace: String,
) -> Result<()> {
    let mut builder = SessionBuilder::new()
        .known_node(node)
        .use_keyspace(&keyspace, true);

    if let (Some(username), Some(pass)) = (user, password) {
        builder = builder.user(username, pass);
    }

    let session = builder.build().await?;

    // Migrate the scylla database
    let runner = Migrator::new(&session, migrations_path.to_str().unwrap());

    runner.create_keyspace(&keyspace).await?;
    runner.create_migration_table().await?;

    let up_migrations = runner
        .load_migrations()
        .await?
        .into_iter()
        .filter(|m| m.is_up());
    let applied_migrations = runner.get_applied_migrations().await?;
    for migration in up_migrations {
        if let Some(applied) = applied_migrations.get(&migration.version) {
            if applied.checksum.as_ref() == migration.checksum.as_ref() {
                continue;
            } else {
                // Checksum different - run the migration again as it might have new statements
                println!(
                    "Migration {} has changes, applying updates",
                    migration.description
                );
            }
        }

        // Either migration hasn't been applied or has changes
        if !dry_run {
            runner.apply(&migration).await?;
        };
        let status = dry_run.then(|| "Can apply").unwrap_or("Applied");
        println!(
            "{} {}/{} {}",
            status,
            style(migration.version).cyan(),
            style(migration.r#type.label()).green(),
            migration.description
        );
    }

    Ok(())
}

async fn revert_migrations(
    node: &String,
    migrations_path: &Path,
    dry_run: bool,
    user: Option<String>,
    password: Option<String>,
    keyspace: String,
) -> Result<()> {
    let mut builder = SessionBuilder::new()
        .known_node(node)
        .use_keyspace(&keyspace, true);

    if let (Some(username), Some(pass)) = (user, password) {
        builder = builder.user(username, pass);
    }

    let session = builder.build().await?;

    // Migrate the scylla database
    let runner = Migrator::new(&session, migrations_path.to_str().unwrap());

    runner.create_keyspace(&keyspace).await?;
    runner.create_migration_table().await?;

    let migrations = runner.load_migrations().await?;
    let applied_migrations = runner.get_applied_migrations().await?;

    let last_applied_version = applied_migrations
        .keys()
        .max()
        .ok_or_else(|| anyhow::anyhow!("No migrations have been applied yet"))?;
    let last_applied_migration = migrations
        .iter()
        .find(|m| m.version == *last_applied_version)
        .ok_or_else(|| anyhow::anyhow!("Last applied migration not found"))?;
    if !last_applied_migration.is_reversible() {
        return Err(anyhow::anyhow!(
            "Last applied migration is not reversible: {}",
            last_applied_migration.description
        ));
    }
    let migration = migrations
        .into_iter()
        .find(|m| !m.is_up() && m.version <= *last_applied_version)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "No down migrations found for version {}",
                last_applied_version
            )
        })?;

    if !dry_run {
        runner.revert(&migration).await?;
    };
    let status = dry_run.then(|| "Can apply").unwrap_or("Applied");
    println!(
        "{} {}/{} {}",
        status,
        style(migration.version).cyan(),
        style(migration.r#type.label()).green(),
        migration.description
    );

    Ok(())
}

async fn list_migrations(
    node: &String,
    migrations_path: &Path,
    user: Option<String>,
    password: Option<String>,
    keyspace: String,
) -> Result<()> {
    let mut builder = SessionBuilder::new()
        .known_node(node)
        .use_keyspace(keyspace, true);

    if let (Some(username), Some(pass)) = (user, password) {
        builder = builder.user(username, pass);
    }

    let session = builder.build().await?;

    // List the migrations
    let runner = Migrator::new(&session, migrations_path.to_str().unwrap());
    let migrations = runner.load_migrations().await?;
    let applied_migrations = runner.get_applied_migrations().await?;

    for migration in migrations {
        if !migration.is_up() {
            continue;
        }
        let status = if let Some(applied) = applied_migrations.get(&migration.version) {
            if applied.checksum.as_ref() == migration.checksum.as_ref() {
                style("Applied").green()
            } else {
                style("Applied (Checksum mismatch)").red()
            }
        } else {
            style("Pending").yellow()
        };

        println!(
            "{}/{} {}",
            style(migration.version).cyan(),
            status,
            migration.description
        );
    }

    Ok(())
}

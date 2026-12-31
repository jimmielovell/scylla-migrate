use anyhow::{Context, Result, anyhow, bail};
use clap::builder::BoolishValueParser;
use clap::{ArgGroup, Args as ClapArgs, Parser};
use scylla::client::execution_profile::ExecutionProfile;
use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use scylla_migrate::{
    ChecksumMismatchPolicy, MigrationStatusEntry, Migrator, MigratorBuilder, OutOfOrderPolicy,
    ReplicationStrategy, validate_directory,
};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;
use time::OffsetDateTime;
use time::macros::format_description;
use tracing_subscriber::EnvFilter;

const DEFAULT_CQL_PORT: u16 = 9042;

#[derive(Debug, Parser)]
#[command(bin_name = "scylla-migrate")]
#[command(version, about, long_about = None)]
enum Cli {
    /// Add a new timestamped migration file
    Add {
        /// Name of the migration (ASCII alphanumeric, '_' or '-')
        name: String,
        /// Directory to store migrations
        #[arg(short, long, default_value = "migrations")]
        path: PathBuf,
    },
    /// Run pending migrations
    Run(Box<RunArgs>),
    /// Show the status of all migrations (applied, pending, dirty, checksum-mismatch, missing)
    Status(Box<StatusArgs>),
    /// Validate migration files offline (or against ScyllaDB when --uri is provided)
    Validate(Box<ValidateArgs>),
    /// Resolve a dirty or failed migration record (--mark-applied or --delete)
    Resolve(Box<ResolveArgs>),
    /// Record migrations up to a target version as applied without executing them
    Baseline(Box<BaselineArgs>),
}

#[derive(Debug, ClapArgs)]
struct ConnectionArgs {
    /// ScyllaDB node address(es) or URI(s) (e.g. "127.0.0.1:9042" or "scylla://node1:9042,node2:9042")
    #[arg(
        long = "uri",
        alias = "node",
        env = "SCYLLA_URI",
        value_delimiter = ',',
        required = true
    )]
    uris: Vec<String>,

    /// ScyllaDB username (must be provided together with --password / SCYLLA_PASSWORD)
    #[arg(long, env = "SCYLLA_USER", requires = "password")]
    user: Option<String>,

    /// ScyllaDB password (prefer SCYLLA_PASSWORD env var over passing on the command line)
    #[arg(
        long,
        env = "SCYLLA_PASSWORD",
        requires = "user",
        hide_env_values = true
    )]
    password: Option<String>,

    /// Optional default session keyspace set via `Session::use_keyspace` before executing migrations
    #[arg(long, env = "SCYLLA_DEFAULT_KEYSPACE")]
    default_keyspace: Option<String>,

    /// TCP connection timeout in seconds
    #[arg(long, default_value_t = 15)]
    connect_timeout: u64,

    /// Default CQL request timeout in seconds
    #[arg(long, default_value_t = 60)]
    request_timeout: u64,

    /// Maximum time in seconds to wait for cluster schema agreement
    #[arg(long, default_value_t = 60)]
    schema_agreement_timeout: u64,

    /// Enable TLS using system root certificates (or --ca-cert)
    #[cfg(feature = "tls")]
    #[arg(long, env = "SCYLLA_TLS", value_parser = BoolishValueParser::new())]
    tls: bool,

    /// Path to a PEM-encoded CA certificate bundle for TLS verification (implies --tls)
    #[cfg(feature = "tls")]
    #[arg(long, env = "SCYLLA_CA_CERT")]
    ca_cert: Option<PathBuf>,

    /// Path to a PEM-encoded client certificate chain for mTLS (requires --client-key)
    #[cfg(feature = "tls")]
    #[arg(long, env = "SCYLLA_CLIENT_CERT", requires = "client_key")]
    client_cert: Option<PathBuf>,

    /// Path to a PEM-encoded client private key for mTLS (requires --client-cert)
    #[cfg(feature = "tls")]
    #[arg(long, env = "SCYLLA_CLIENT_KEY", requires = "client_cert")]
    client_key: Option<PathBuf>,
}

#[derive(Debug, ClapArgs)]
struct OptionalConnectionArgs {
    /// ScyllaDB node address(es) or URI(s); when omitted, validate runs offline
    #[arg(
        long = "uri",
        alias = "node",
        env = "SCYLLA_URI",
        value_delimiter = ','
    )]
    uris: Vec<String>,

    /// ScyllaDB username (must be provided together with --password / SCYLLA_PASSWORD)
    #[arg(long, env = "SCYLLA_USER", requires = "password")]
    user: Option<String>,

    /// ScyllaDB password (prefer SCYLLA_PASSWORD env var over passing on the command line)
    #[arg(
        long,
        env = "SCYLLA_PASSWORD",
        requires = "user",
        hide_env_values = true
    )]
    password: Option<String>,

    /// TCP connection timeout in seconds
    #[arg(long, default_value_t = 15)]
    connect_timeout: u64,

    /// Default CQL request timeout in seconds
    #[arg(long, default_value_t = 60)]
    request_timeout: u64,

    /// Maximum time in seconds to wait for cluster schema agreement
    #[arg(long, default_value_t = 60)]
    schema_agreement_timeout: u64,

    /// Enable TLS using system root certificates (or --ca-cert)
    #[cfg(feature = "tls")]
    #[arg(long, env = "SCYLLA_TLS", value_parser = BoolishValueParser::new())]
    tls: bool,

    /// Path to a PEM-encoded CA certificate bundle for TLS verification (implies --tls)
    #[cfg(feature = "tls")]
    #[arg(long, env = "SCYLLA_CA_CERT")]
    ca_cert: Option<PathBuf>,

    /// Path to a PEM-encoded client certificate chain for mTLS (requires --client-key)
    #[cfg(feature = "tls")]
    #[arg(long, env = "SCYLLA_CLIENT_CERT", requires = "client_key")]
    client_cert: Option<PathBuf>,

    /// Path to a PEM-encoded client private key for mTLS (requires --client-cert)
    #[cfg(feature = "tls")]
    #[arg(long, env = "SCYLLA_CLIENT_KEY", requires = "client_cert")]
    client_key: Option<PathBuf>,
}

impl OptionalConnectionArgs {
    fn into_required(self) -> Option<ConnectionArgs> {
        if self.uris.is_empty() {
            return None;
        }
        Some(ConnectionArgs {
            uris: self.uris,
            user: self.user,
            password: self.password,
            default_keyspace: None,
            connect_timeout: self.connect_timeout,
            request_timeout: self.request_timeout,
            schema_agreement_timeout: self.schema_agreement_timeout,
            #[cfg(feature = "tls")]
            tls: self.tls,
            #[cfg(feature = "tls")]
            ca_cert: self.ca_cert,
            #[cfg(feature = "tls")]
            client_cert: self.client_cert,
            #[cfg(feature = "tls")]
            client_key: self.client_key,
        })
    }
}

#[derive(Debug, ClapArgs)]
struct TrackingArgs {
    /// Directory containing .cql migration files
    #[arg(short, long, default_value = "migrations")]
    path: PathBuf,

    /// Keyspace used to store the migration tracking table
    #[arg(long, env = "SCYLLA_KEYSPACE", default_value = "public")]
    keyspace: String,

    /// Table name used to track applied migrations
    #[arg(long, default_value = "migrations")]
    table: String,

    /// Replication factor when creating the tracking keyspace (ignored if --dc is provided)
    #[arg(long, default_value_t = 1)]
    replication_factor: u32,

    /// Explicit per-datacenter replication factor(s) in "DC:RF" format (repeatable)
    #[arg(long = "dc", value_name = "DC:RF")]
    datacenters: Vec<String>,

    /// Do not attempt to create the tracking keyspace (useful in restricted RBAC environments)
    #[arg(long)]
    no_create_keyspace: bool,

    /// Explicitly enable or disable tablets when creating the tracking keyspace
    /// (use "false" with --lock on ScyllaDB versions before 2025.4)
    #[arg(long, value_name = "BOOL")]
    tablets: Option<bool>,
}

#[derive(Debug, ClapArgs)]
struct LockArgs {
    /// Hold an LWT-based distributed lock while modifying migration state
    #[arg(long)]
    lock: bool,

    /// Lease TTL in seconds for the distributed migration lock (refreshed automatically while running)
    #[arg(long, default_value_t = 300)]
    lock_ttl: i32,

    /// Maximum seconds to wait with backoff if another instance holds the lock (0 = fail immediately)
    #[arg(long, default_value_t = 0)]
    lock_wait: u64,
}

#[derive(Debug, Parser)]
struct RunArgs {
    #[command(flatten)]
    conn: ConnectionArgs,

    #[command(flatten)]
    tracking: TrackingArgs,

    /// Re-apply migrations whose checksum has changed instead of failing
    #[arg(long)]
    reapply_on_mismatch: bool,

    /// Fail if a pending migration has a version older than the latest applied migration
    #[arg(long)]
    fail_on_out_of_order: bool,

    /// Fail if a migration recorded in ScyllaDB is missing from the migrations directory
    #[arg(long)]
    fail_on_missing: bool,

    #[command(flatten)]
    lock: LockArgs,

    /// Validate migrations and print planned actions without modifying the database
    #[arg(long)]
    dry_run: bool,
}

#[derive(Debug, Parser)]
struct StatusArgs {
    #[command(flatten)]
    conn: ConnectionArgs,

    #[command(flatten)]
    tracking: TrackingArgs,

    /// Output status as JSON
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Parser)]
struct ValidateArgs {
    #[command(flatten)]
    conn: OptionalConnectionArgs,

    #[command(flatten)]
    tracking: TrackingArgs,

    /// Fail if a pending migration predates the latest applied version (online mode)
    #[arg(long)]
    fail_on_out_of_order: bool,

    /// Fail if an applied migration in ScyllaDB is missing from disk (online mode)
    #[arg(long)]
    fail_on_missing: bool,
}

#[derive(Debug, Parser)]
#[command(group(
    ArgGroup::new("resolve_action")
        .required(true)
        .multiple(false)
        .args(["mark_applied", "delete"])
))]
struct ResolveArgs {
    #[command(flatten)]
    conn: ConnectionArgs,

    #[command(flatten)]
    tracking: TrackingArgs,

    #[command(flatten)]
    lock: LockArgs,

    /// Migration version to resolve
    #[arg(long)]
    version: i64,

    /// Mark the migration as cleanly applied (dirty = false) using the current source file checksum
    #[arg(long)]
    mark_applied: bool,

    /// Delete the migration record from the tracking table so it can be re-executed
    #[arg(long)]
    delete: bool,
}

#[derive(Debug, Parser)]
struct BaselineArgs {
    #[command(flatten)]
    conn: ConnectionArgs,

    #[command(flatten)]
    tracking: TrackingArgs,

    #[command(flatten)]
    lock: LockArgs,

    /// Record all unapplied migrations with version <= VERSION as applied without executing them
    #[arg(long)]
    version: i64,
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .without_time()
        // Keep stdout for command output such as `status --json`.
        .with_writer(std::io::stderr)
        .init();

    let cli = Cli::parse();

    match cli {
        Cli::Add { name, path } => {
            let filepath = create_migration(&path, &name)?;
            println!("Created migration: {}", filepath.display());
            Ok(())
        }
        Cli::Run(args) => run_async(run_migrations(*args)),
        Cli::Status(args) => run_async(run_status(*args)),
        Cli::Validate(args) => run_async(run_validate(*args)),
        Cli::Resolve(args) => run_async(run_resolve(*args)),
        Cli::Baseline(args) => run_async(run_baseline(*args)),
    }
}

fn run_async<F>(fut: F) -> Result<()>
where
    F: std::future::Future<Output = Result<()>>,
{
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("Failed to initialize Tokio runtime")?;
    rt.block_on(fut)
}

fn validate_migration_name(name: &str) -> Result<()> {
    if name.is_empty() {
        bail!("Migration name must not be empty");
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        bail!("Invalid migration name '{name}': use only ASCII letters, digits, '_' or '-'");
    }
    Ok(())
}

fn create_migration(migrations_path: &Path, name: &str) -> Result<PathBuf> {
    validate_migration_name(name)?;
    fs::create_dir_all(migrations_path).with_context(|| {
        format!(
            "Unable to create migrations directory '{}'",
            migrations_path.display()
        )
    })?;

    let fmt = format_description!("[year][month][day][hour][minute][second]");
    let timestamp = OffsetDateTime::now_utc()
        .format(&fmt)
        .context("Failed to format UTC timestamp")?;

    let filename = format!("{timestamp}_{name}.cql");
    let filepath = migrations_path.join(filename);

    let content = format!(
        "-- Migration: {name}\n-- Timestamp: {timestamp}\n\n-- Add your CQL queries here\n"
    );

    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&filepath)
        .with_context(|| format!("Failed to create migration file '{}'", filepath.display()))?;

    file.write_all(content.as_bytes())
        .with_context(|| format!("Failed to write migration file '{}'", filepath.display()))?;

    Ok(filepath)
}

fn parse_contact_points(raw_entries: &[String]) -> Result<(Vec<String>, bool)> {
    let mut nodes = Vec::new();
    let mut tls_implied = false;

    for raw in raw_entries {
        let entry = raw.trim();
        if entry.is_empty() {
            continue;
        }

        let remainder = if let Some((scheme, rest)) = entry.split_once("://") {
            match scheme.to_ascii_lowercase().as_str() {
                "scylla" | "cql" | "cassandra" => rest,
                "scyllas" | "cqls" => {
                    tls_implied = true;
                    rest
                }
                other => {
                    bail!(
                        "Unsupported URI scheme '{other}://' in '{entry}'; expected host:port or scylla:// / scyllas:// / cql://"
                    );
                }
            }
        } else {
            entry
        };

        if remainder.contains('@') {
            bail!(
                "Embedded credentials in --uri are not supported; use --user/--password or SCYLLA_USER/SCYLLA_PASSWORD"
            );
        }

        let host_list = if let Some((hosts, path)) = remainder.split_once('/') {
            if !path.is_empty() {
                bail!("Unexpected path '/{path}' in --uri '{entry}'; pass keyspace via --keyspace");
            }
            hosts
        } else {
            remainder
        };

        for part in host_list.split(',') {
            let host = part.trim();
            if host.is_empty() {
                continue;
            }
            nodes.push(normalize_host_port(host)?);
        }
    }

    if nodes.is_empty() {
        bail!("At least one valid ScyllaDB node address must be provided via --uri");
    }

    Ok((nodes, tls_implied))
}

fn normalize_host_port(host: &str) -> Result<String> {
    if let Some(rest) = host.strip_prefix('[') {
        let (addr, after) = rest
            .split_once(']')
            .ok_or_else(|| anyhow!("Invalid IPv6 address '{host}': missing closing ']'"))?;
        if addr.is_empty() {
            bail!("Invalid IPv6 address '{host}': empty host");
        }
        if after.is_empty() {
            return Ok(format!("[{addr}]:{DEFAULT_CQL_PORT}"));
        }
        let port_str = after
            .strip_prefix(':')
            .ok_or_else(|| anyhow!("Invalid address '{host}': expected ':port' after ']'"))?;
        let port: u16 = port_str
            .parse()
            .with_context(|| format!("Invalid port '{port_str}' in '{host}'"))?;
        return Ok(format!("[{addr}]:{port}"));
    }

    if let Some((h, port_str)) = host.rsplit_once(':') {
        if h.is_empty() {
            bail!("Invalid node address '{host}': missing hostname");
        }
        let port: u16 = port_str
            .parse()
            .with_context(|| format!("Invalid port '{port_str}' in '{host}'"))?;
        return Ok(format!("{h}:{port}"));
    }

    Ok(format!("{host}:{DEFAULT_CQL_PORT}"))
}

fn parse_datacenters(specs: &[String]) -> Result<Vec<(String, u32)>> {
    let mut dcs = Vec::with_capacity(specs.len());
    for spec in specs {
        let (dc, rf_str) = spec
            .split_once(':')
            .ok_or_else(|| anyhow!("Invalid --dc value '{spec}': expected 'DATACENTER:RF'"))?;
        let rf: u32 = rf_str
            .parse()
            .with_context(|| format!("Invalid replication factor in --dc '{spec}'"))?;
        dcs.push((dc.to_string(), rf));
    }
    Ok(dcs)
}

fn build_replication(tracking: &TrackingArgs) -> Result<ReplicationStrategy> {
    if tracking.datacenters.is_empty() {
        Ok(ReplicationStrategy::NetworkTopologyUniform {
            replication_factor: tracking.replication_factor,
        })
    } else {
        Ok(ReplicationStrategy::NetworkTopology(parse_datacenters(
            &tracking.datacenters,
        )?))
    }
}

#[cfg(feature = "tls")]
fn build_tls_config(
    ca_cert: Option<&Path>,
    client_cert: Option<&Path>,
    client_key: Option<&Path>,
) -> Result<std::sync::Arc<rustls::ClientConfig>> {
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    use rustls::{ClientConfig, RootCertStore};
    use std::sync::Arc;

    let mut root_store = RootCertStore::empty();

    if let Some(ca_path) = ca_cert {
        let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(ca_path)
            .with_context(|| format!("Failed to open CA certificate file '{}'", ca_path.display()))?
            .collect::<std::result::Result<Vec<_>, _>>()
            .with_context(|| {
                format!(
                    "Failed to parse PEM certificates from '{}'",
                    ca_path.display()
                )
            })?;
        if certs.is_empty() {
            bail!(
                "No PEM certificates found in CA file '{}'",
                ca_path.display()
            );
        }
        let (added, _) = root_store.add_parsable_certificates(certs);
        if added == 0 {
            bail!(
                "No valid certificates could be loaded from CA file '{}'",
                ca_path.display()
            );
        }
    } else {
        let native = rustls_native_certs::load_native_certs();
        if native.certs.is_empty() && !native.errors.is_empty() {
            bail!(
                "Failed to load system root certificates: {:?}",
                native.errors
            );
        }
        root_store.add_parsable_certificates(native.certs);
    }

    let builder = ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .context("Failed to configure TLS protocol versions")?
    .with_root_certificates(root_store);

    let config = match (client_cert, client_key) {
        (Some(cert_path), Some(key_path)) => {
            let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(cert_path)
                .with_context(|| {
                    format!(
                        "Failed to open client certificate '{}'",
                        cert_path.display()
                    )
                })?
                .collect::<std::result::Result<Vec<_>, _>>()
                .with_context(|| {
                    format!(
                        "Failed to parse client certificate PEM '{}'",
                        cert_path.display()
                    )
                })?;
            let key = PrivateKeyDer::from_pem_file(key_path).with_context(|| {
                format!("Failed to read client private key '{}'", key_path.display())
            })?;
            builder
                .with_client_auth_cert(chain, key)
                .context("Invalid mTLS client certificate or private key")?
        }
        _ => builder.with_no_client_auth(),
    };

    Ok(Arc::new(config))
}

async fn connect_session(conn: &ConnectionArgs) -> Result<Session> {
    let (nodes, tls_implied) = parse_contact_points(&conn.uris)?;

    let profile = ExecutionProfile::builder()
        .request_timeout(Some(Duration::from_secs(conn.request_timeout)))
        .build()
        .into_handle();

    let mut builder = SessionBuilder::new()
        .known_nodes(&nodes)
        .connection_timeout(Duration::from_secs(conn.connect_timeout))
        .schema_agreement_timeout(Duration::from_secs(conn.schema_agreement_timeout))
        .default_execution_profile_handle(profile);

    if let (Some(username), Some(pass)) = (&conn.user, &conn.password) {
        builder = builder.user(username, pass);
    }

    #[cfg(feature = "tls")]
    {
        let enable_tls =
            conn.tls || tls_implied || conn.ca_cert.is_some() || conn.client_cert.is_some();
        if enable_tls {
            let tls_cfg = build_tls_config(
                conn.ca_cert.as_deref(),
                conn.client_cert.as_deref(),
                conn.client_key.as_deref(),
            )?;
            builder = builder.tls_context(Some(tls_cfg));
        }
    }

    #[cfg(not(feature = "tls"))]
    if tls_implied {
        bail!(
            "TLS scheme (scyllas:// or cqls://) requires rebuilding scylla-migrate with the 'tls' feature enabled"
        );
    }

    let session = builder.build().await.with_context(|| {
        format!(
            "Failed to connect to ScyllaDB node(s): {}",
            nodes.join(", ")
        )
    })?;

    if let Some(ref default_ks) = conn.default_keyspace {
        session
            .use_keyspace(default_ks, false)
            .await
            .with_context(|| format!("Failed to set default keyspace '{default_ks}'"))?;
    }

    Ok(session)
}

/// Configures a [`MigratorBuilder`] for the commands that modify migration state.
fn writer_builder<'a>(
    session: &'a Session,
    tracking: TrackingArgs,
    lock: &LockArgs,
    replication: ReplicationStrategy,
) -> MigratorBuilder<'a> {
    let builder = Migrator::builder(session)
        .migrations_dir(tracking.path)
        .keyspace(tracking.keyspace)
        .table(tracking.table)
        .replication(replication)
        .create_keyspace(!tracking.no_create_keyspace)
        .use_lock(lock.lock)
        .lock_ttl_seconds(lock.lock_ttl)
        .lock_wait(Duration::from_secs(lock.lock_wait));
    match tracking.tablets {
        Some(enabled) => builder.tablets(enabled),
        None => builder,
    }
}

async fn run_migrations(args: RunArgs) -> Result<()> {
    let replication = build_replication(&args.tracking)?;
    let session = connect_session(&args.conn).await?;

    let migrator = writer_builder(&session, args.tracking, &args.lock, replication)
        .checksum_mismatch(if args.reapply_on_mismatch {
            ChecksumMismatchPolicy::Reapply
        } else {
            ChecksumMismatchPolicy::Error
        })
        .out_of_order(if args.fail_on_out_of_order {
            OutOfOrderPolicy::Error
        } else {
            OutOfOrderPolicy::Allow
        })
        .fail_on_missing(args.fail_on_missing)
        .dry_run(args.dry_run)
        .build()?;

    let report = migrator.run().await?;

    if report.dry_run {
        println!(
            "Dry run complete: {} would be applied, {} would be re-applied, {} already applied",
            report.applied.len(),
            report.reapplied.len(),
            report.skipped.len()
        );
    } else {
        println!(
            "Migrations complete: {} applied, {} re-applied, {} skipped",
            report.applied.len(),
            report.reapplied.len(),
            report.skipped.len()
        );
    }

    if !report.missing_from_source.is_empty() {
        eprintln!(
            "Warning: {} applied migration(s) are missing from source: {:?}",
            report.missing_from_source.len(),
            report.missing_from_source
        );
    }

    Ok(())
}

async fn run_status(args: StatusArgs) -> Result<()> {
    let replication = build_replication(&args.tracking)?;
    let session = connect_session(&args.conn).await?;

    let migrator = Migrator::builder(&session)
        .migrations_dir(&args.tracking.path)
        .keyspace(args.tracking.keyspace)
        .table(args.tracking.table)
        .replication(replication)
        .create_keyspace(false)
        .build()?;

    let entries = migrator.status().await?;

    if args.json {
        println!("{}", serde_json::to_string_pretty(&entries)?);
    } else {
        print_status_table(&entries);
    }

    Ok(())
}

fn print_status_table(entries: &[MigrationStatusEntry]) {
    if entries.is_empty() {
        println!("No migrations found.");
        return;
    }

    println!(
        "{:<16} {:<18} {:<26} {:<10} DESCRIPTION",
        "VERSION", "STATE", "APPLIED AT", "TIME (ms)"
    );
    println!("{}", "-".repeat(88));
    for entry in entries {
        let applied_at = entry.applied_at.as_deref().unwrap_or("-");
        let elapsed = entry
            .execution_time_ms
            .map_or_else(|| "-".to_string(), |ms| ms.to_string());
        println!(
            "{:<16} {:<18} {:<26} {:<10} {}",
            entry.version,
            entry.state.to_string(),
            applied_at,
            elapsed,
            entry.description
        );
    }
}

async fn run_validate(args: ValidateArgs) -> Result<()> {
    let Some(conn) = args.conn.into_required() else {
        let migrations = validate_directory(&args.tracking.path).await?;
        println!(
            "Offline validation passed: {} migration file(s) valid.",
            migrations.len()
        );
        return Ok(());
    };

    let replication = build_replication(&args.tracking)?;
    let session = connect_session(&conn).await?;

    let migrator = Migrator::builder(&session)
        .migrations_dir(&args.tracking.path)
        .keyspace(args.tracking.keyspace)
        .table(args.tracking.table)
        .replication(replication)
        .create_keyspace(false)
        .out_of_order(if args.fail_on_out_of_order {
            OutOfOrderPolicy::Error
        } else {
            OutOfOrderPolicy::Allow
        })
        .fail_on_missing(args.fail_on_missing)
        .build()?;

    let entries = migrator.validate().await?;
    println!(
        "Online validation passed: {} migration(s) verified against ScyllaDB.",
        entries.len()
    );
    Ok(())
}

async fn run_resolve(args: ResolveArgs) -> Result<()> {
    let replication = build_replication(&args.tracking)?;
    let session = connect_session(&args.conn).await?;

    let migrator = writer_builder(&session, args.tracking, &args.lock, replication).build()?;

    if args.mark_applied {
        migrator.resolve_mark_applied(args.version).await?;
        println!("Marked migration {} as applied.", args.version);
    } else if args.delete {
        migrator.resolve_delete(args.version).await?;
        println!("Deleted tracking record for migration {}.", args.version);
    }

    Ok(())
}

async fn run_baseline(args: BaselineArgs) -> Result<()> {
    let replication = build_replication(&args.tracking)?;
    let session = connect_session(&args.conn).await?;

    let migrator = writer_builder(&session, args.tracking, &args.lock, replication).build()?;

    let baselined = migrator.baseline(args.version).await?;
    println!(
        "Baselined {} migration(s) up to version {}.",
        baselined.len(),
        args.version
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use scylla_migrate::{parse_migration_filename, split_cql_statements};
    use std::sync::atomic::{AtomicU64, Ordering};

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(prefix: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let id = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "scylla_migrate_cli_test_{prefix}_{}_{id}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).expect("create temp test dir");
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn parse_contact_points_accepts_uris_and_host_ports() {
        let (nodes, tls) = parse_contact_points(&["scylla://localhost:9042".to_string()]).unwrap();
        assert_eq!(nodes, vec!["localhost:9042"]);
        assert!(!tls);

        let (nodes, tls) =
            parse_contact_points(&["scyllas://db1.example.com,db2.example.com:9142".to_string()])
                .unwrap();
        assert_eq!(nodes, vec!["db1.example.com:9042", "db2.example.com:9142"]);
        assert!(tls);

        let (nodes, tls) = parse_contact_points(&[
            "127.0.0.1:9042".to_string(),
            "[::1]".to_string(),
            "[::1]:9142".to_string(),
        ])
        .unwrap();
        assert_eq!(nodes, vec!["127.0.0.1:9042", "[::1]:9042", "[::1]:9142"]);
        assert!(!tls);
    }

    #[test]
    fn parse_contact_points_rejects_bad_inputs() {
        assert!(parse_contact_points(&["http://localhost:9042".to_string()]).is_err());
        assert!(parse_contact_points(&["scylla://user:pass@localhost:9042".to_string()]).is_err());
        assert!(parse_contact_points(&["scylla://localhost:9042/keyspace".to_string()]).is_err());
        assert!(parse_contact_points(&["localhost:notaport".to_string()]).is_err());
        assert!(parse_contact_points(&["".to_string()]).is_err());
    }

    #[test]
    fn validate_migration_name_checks_input() {
        assert!(validate_migration_name("create_users").is_ok());
        assert!(validate_migration_name("add-user-idx-2").is_ok());
        assert!(validate_migration_name("").is_err());
        assert!(validate_migration_name("../escape").is_err());
        assert!(validate_migration_name("dir/file").is_err());
        assert!(validate_migration_name("line1\nDROP KEYSPACE x;").is_err());
        assert!(validate_migration_name("has space").is_err());
    }

    #[test]
    fn create_migration_uses_14_digit_timestamp_and_is_parseable() {
        let dir = TempDir::new("create");
        let path = create_migration(dir.path(), "create_users").unwrap();
        let filename = path.file_name().unwrap().to_str().unwrap();

        let (version, desc) = parse_migration_filename(filename).unwrap();
        assert_eq!(desc, "create_users");
        assert!(
            version >= 20_000_101_000_000,
            "expected 14-digit YYYYMMDDHHMMSS timestamp, got {version}"
        );

        let content = fs::read_to_string(&path).unwrap();
        assert!(split_cql_statements(&content).unwrap().is_empty());

        let existing_file = OpenOptions::new().write(true).create_new(true).open(&path);
        assert!(existing_file.is_err());
    }

    #[test]
    fn cli_parses_subcommands_and_enforces_flag_constraints() {
        // Partial auth flags must fail.
        assert!(
            Cli::try_parse_from([
                "scylla-migrate",
                "run",
                "--uri",
                "127.0.0.1:9042",
                "--user",
                "u",
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "scylla-migrate",
                "run",
                "--uri",
                "127.0.0.1:9042",
                "--password",
                "p",
            ])
            .is_err()
        );

        // Full run command with timeouts, lock-wait, and default-keyspace.
        assert!(
            Cli::try_parse_from([
                "scylla-migrate",
                "run",
                "--uri",
                "scylla://127.0.0.1:9042",
                "--user",
                "u",
                "--password",
                "p",
                "--default-keyspace",
                "my_app",
                "--connect-timeout",
                "10",
                "--request-timeout",
                "120",
                "--schema-agreement-timeout",
                "90",
                "--lock",
                "--lock-wait",
                "30",
                "--dry-run",
                "--dc",
                "dc1:3",
            ])
            .is_ok()
        );

        // Offline validate (no --uri required).
        assert!(Cli::try_parse_from(["scylla-migrate", "validate", "-p", "./migrations"]).is_ok());

        // Status with --json.
        assert!(
            Cli::try_parse_from([
                "scylla-migrate",
                "status",
                "--uri",
                "127.0.0.1:9042",
                "--json",
            ])
            .is_ok()
        );

        // Resolve requires exactly one of --mark-applied or --delete.
        assert!(
            Cli::try_parse_from([
                "scylla-migrate",
                "resolve",
                "--uri",
                "127.0.0.1:9042",
                "--version",
                "1",
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "scylla-migrate",
                "resolve",
                "--uri",
                "127.0.0.1:9042",
                "--version",
                "1",
                "--mark-applied",
                "--delete",
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "scylla-migrate",
                "resolve",
                "--uri",
                "127.0.0.1:9042",
                "--version",
                "1",
                "--mark-applied",
            ])
            .is_ok()
        );

        // Baseline subcommand.
        assert!(
            Cli::try_parse_from([
                "scylla-migrate",
                "baseline",
                "--uri",
                "127.0.0.1:9042",
                "--version",
                "20261231120000",
            ])
            .is_ok()
        );
    }

    #[test]
    fn parse_datacenters_parses_valid_and_rejects_invalid() {
        assert_eq!(
            parse_datacenters(&["dc1:3".to_string(), "dc2:2".to_string()]).unwrap(),
            vec![("dc1".to_string(), 3), ("dc2".to_string(), 2)]
        );
        assert!(parse_datacenters(&["dc1".to_string()]).is_err());
        assert!(parse_datacenters(&["dc1:abc".to_string()]).is_err());
    }
}

use anyhow::{Context, Result, anyhow, bail};
use clap::Parser;
use scylla::client::session_builder::SessionBuilder;
use scylla_migrate::{ChecksumMismatchPolicy, Migrator, OutOfOrderPolicy, ReplicationStrategy};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use time::OffsetDateTime;
use time::macros::format_description;
use tracing_subscriber::EnvFilter;

const DEFAULT_CQL_PORT: u16 = 9042;

#[derive(Debug, Parser)]
#[command(bin_name = "scylla-migrate")]
#[command(version, about, long_about = None)]
enum Args {
    /// Add a new migration file
    Add {
        /// Name of the migration (ASCII alphanumeric, '_' or '-')
        name: String,
        /// Directory to store migrations
        #[arg(short, long, default_value = "migrations")]
        path: PathBuf,
    },
    /// Run pending migrations
    Run(Box<RunArgs>),
}

#[derive(Debug, Parser)]
struct RunArgs {
    /// Directory containing .cql migration files
    #[arg(short, long, default_value = "migrations")]
    path: PathBuf,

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

    /// Re-apply migrations whose checksum has changed instead of failing
    #[arg(long)]
    reapply_on_mismatch: bool,

    /// Fail if a pending migration has a version older than the latest applied migration
    #[arg(long)]
    fail_on_out_of_order: bool,

    /// Fail if a migration recorded in ScyllaDB is missing from the migrations directory
    #[arg(long)]
    fail_on_missing: bool,

    /// Acquire an LWT-based distributed lock before applying migrations
    #[arg(long)]
    lock: bool,

    /// Lease TTL in seconds for the distributed migration lock
    #[arg(long, default_value_t = 300)]
    lock_ttl: i32,

    /// Validate migrations and print planned actions without modifying the database
    #[arg(long)]
    dry_run: bool,

    /// Enable TLS using system root certificates (or --ca-cert)
    #[cfg(feature = "tls")]
    #[arg(long, env = "SCYLLA_TLS")]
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

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .without_time()
        .init();

    let args = Args::parse();

    match args {
        Args::Add { name, path } => {
            let filepath = create_migration(&path, &name)?;
            println!("Created migration: {}", filepath.display());
            Ok(())
        }
        Args::Run(run_args) => {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .context("Failed to initialize Tokio runtime")?;
            rt.block_on(run_migrations(*run_args))
        }
    }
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
    // Bracketed IPv6: [::1] or [::1]:9042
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

async fn run_migrations(args: RunArgs) -> Result<()> {
    let (nodes, tls_implied) = parse_contact_points(&args.uris)?;

    let mut builder = SessionBuilder::new().known_nodes(&nodes);

    if let (Some(username), Some(pass)) = (args.user, args.password) {
        builder = builder.user(username, pass);
    }

    #[cfg(feature = "tls")]
    {
        let enable_tls =
            args.tls || tls_implied || args.ca_cert.is_some() || args.client_cert.is_some();
        if enable_tls {
            let tls_cfg = build_tls_config(
                args.ca_cert.as_deref(),
                args.client_cert.as_deref(),
                args.client_key.as_deref(),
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

    let replication = if args.datacenters.is_empty() {
        ReplicationStrategy::NetworkTopologyUniform {
            replication_factor: args.replication_factor,
        }
    } else {
        ReplicationStrategy::NetworkTopology(parse_datacenters(&args.datacenters)?)
    };

    let session = builder.build().await.with_context(|| {
        format!(
            "Failed to connect to ScyllaDB node(s): {}",
            nodes.join(", ")
        )
    })?;

    let migrator = Migrator::builder(&session)
        .migrations_dir(&args.path)
        .keyspace(args.keyspace)
        .table(args.table)
        .replication(replication)
        .create_keyspace(!args.no_create_keyspace)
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
        .use_lock(args.lock)
        .lock_ttl_seconds(args.lock_ttl)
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

        // Fresh template must be cleanly skipped by the CQL splitter without syntax error.
        let content = fs::read_to_string(&path).unwrap();
        assert!(split_cql_statements(&content).unwrap().is_empty());

        // Attempting to create the exact same file path again must fail rather than overwrite.
        let existing_file = OpenOptions::new().write(true).create_new(true).open(&path);
        assert!(existing_file.is_err());
    }

    #[test]
    fn cli_rejects_partial_auth_flags() {
        let only_user = Args::try_parse_from([
            "scylla-migrate",
            "run",
            "--uri",
            "127.0.0.1:9042",
            "--user",
            "u",
        ]);
        assert!(only_user.is_err());

        let only_pass = Args::try_parse_from([
            "scylla-migrate",
            "run",
            "--uri",
            "127.0.0.1:9042",
            "--password",
            "p",
        ]);
        assert!(only_pass.is_err());

        let both = Args::try_parse_from([
            "scylla-migrate",
            "run",
            "--uri",
            "scylla://127.0.0.1:9042",
            "--user",
            "u",
            "--password",
            "p",
            "--dry-run",
            "--lock",
            "--dc",
            "dc1:3",
        ]);
        assert!(both.is_ok());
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

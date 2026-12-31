#![cfg(feature = "cli")]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "scylla_migrate_bin_test_{prefix}_{}_{id}",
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

fn bin() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_scylla-migrate"));
    // Isolate from any ambient SCYLLA_* variables on the host.
    for key in [
        "SCYLLA_URI",
        "SCYLLA_USER",
        "SCYLLA_PASSWORD",
        "SCYLLA_KEYSPACE",
        "SCYLLA_DEFAULT_KEYSPACE",
        "SCYLLA_TLS",
        "SCYLLA_CA_CERT",
        "SCYLLA_CLIENT_CERT",
        "SCYLLA_CLIENT_KEY",
    ] {
        cmd.env_remove(key);
    }
    cmd
}

#[test]
fn cli_add_and_offline_validate_succeed() {
    let dir = TempDir::new("add_validate");

    let add_out = bin()
        .args(["add", "create_users", "--path"])
        .arg(dir.path())
        .output()
        .expect("run scylla-migrate add");
    assert!(
        add_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&add_out.stderr)
    );
    let stdout = String::from_utf8_lossy(&add_out.stdout);
    assert!(stdout.contains("Created migration:"));
    assert!(stdout.contains("_create_users.cql"));

    // Offline validate should succeed even on the freshly created comment-only template.
    let val_out = bin()
        .args(["validate", "--path"])
        .arg(dir.path())
        .output()
        .expect("run scylla-migrate validate");
    assert!(
        val_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&val_out.stderr)
    );
    assert!(String::from_utf8_lossy(&val_out.stdout).contains("1 migration file(s) valid"));
}

#[test]
fn cli_add_rejects_path_traversal_and_invalid_names() {
    let dir = TempDir::new("bad_name");
    let out = bin()
        .args(["add", "../escape", "--path"])
        .arg(dir.path())
        .output()
        .expect("run scylla-migrate add");
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("Invalid migration name"));
}

#[test]
fn cli_offline_validate_fails_on_duplicate_versions_and_bad_cql() {
    let dir = TempDir::new("bad_validate");
    fs::write(
        dir.path().join("20261231120001_first.cql"),
        "CREATE TABLE ks.a (id int PRIMARY KEY);",
    )
    .unwrap();
    fs::write(
        dir.path().join("20261231120001_second.cql"),
        "CREATE TABLE ks.b (id int PRIMARY KEY);",
    )
    .unwrap();

    let dup_out = bin()
        .args(["validate", "--path"])
        .arg(dir.path())
        .output()
        .expect("run validate");
    assert!(!dup_out.status.success());
    assert!(String::from_utf8_lossy(&dup_out.stderr).contains("duplicate migration version"));

    // Replace duplicate with broken CQL literal.
    fs::remove_file(dir.path().join("20261231120001_second.cql")).unwrap();
    fs::write(
        dir.path().join("20261231120002_broken.cql"),
        "INSERT INTO ks.a (k) VALUES ('unterminated;",
    )
    .unwrap();

    let cql_out = bin()
        .args(["validate", "--path"])
        .arg(dir.path())
        .output()
        .expect("run validate");
    assert!(!cql_out.status.success());
    assert!(String::from_utf8_lossy(&cql_out.stderr).contains("unterminated single-quoted"));
}

#[test]
fn cli_enforces_env_and_flag_auth_pairing_and_hides_password_in_help() {
    // SCYLLA_USER without SCYLLA_PASSWORD must fail argument parsing.
    let partial_env = bin()
        .env("SCYLLA_URI", "127.0.0.1:9042")
        .env("SCYLLA_USER", "admin")
        .args(["run"])
        .output()
        .expect("run scylla-migrate");
    assert!(!partial_env.status.success());

    // Help output must never reveal SCYLLA_PASSWORD value.
    let help = bin()
        .env("SCYLLA_PASSWORD", "SUPER_SECRET_DO_NOT_PRINT")
        .args(["run", "--help"])
        .output()
        .expect("run --help");
    assert!(help.status.success());
    let help_text = String::from_utf8_lossy(&help.stdout);
    assert!(!help_text.contains("SUPER_SECRET_DO_NOT_PRINT"));
}

#[test]
fn cli_resolve_requires_mutually_exclusive_action() {
    let neither = bin()
        .args(["resolve", "--uri", "127.0.0.1:9042", "--version", "1"])
        .output()
        .expect("run resolve");
    assert!(!neither.status.success());

    let both = bin()
        .args([
            "resolve",
            "--uri",
            "127.0.0.1:9042",
            "--version",
            "1",
            "--mark-applied",
            "--delete",
        ])
        .output()
        .expect("run resolve");
    assert!(!both.status.success());
}

#[test]
fn cli_tls_env_accepts_common_boolean_spellings() {
    let dir = TempDir::new("tls_env");
    for (value, ok) in [("1", true), ("yes", true), ("0", true), ("maybe", false)] {
        let out = bin()
            .env("SCYLLA_TLS", value)
            .args(["validate", "--path"])
            .arg(dir.path())
            .output()
            .expect("run validate");
        assert_eq!(out.status.success(), ok, "SCYLLA_TLS={value}");
    }
}

#[test]
fn cli_logs_to_stderr_so_json_output_stays_parseable() {
    // Nothing listens on port 1, so the driver logs warnings and the command fails.
    let out = bin()
        .args(["status", "--json", "--uri", "127.0.0.1:1"])
        .args(["--connect-timeout", "1"])
        .output()
        .expect("run status");
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("WARN"));
    assert_eq!(String::from_utf8_lossy(&out.stdout), "");
}

//! Compile-time migration embedding macro for `scylla-migrate`.

// A proc-macro crate cannot export these, and `scylla-migrate` depends on this crate, so both files
// are verbatim copies of `src/cql.rs` and `src/filename.rs`. `tests/macro_test.rs` in the main crate
// fails if they differ.
#[allow(dead_code)]
mod cql;
mod filename;

use proc_macro::{TokenStream, TokenTree};
use std::fs;
use std::path::PathBuf;

/// Embeds all `.cql` migrations from a directory at compile time, returning `Vec<scylla_migrate::Migration>`.
///
/// The path is resolved relative to `CARGO_MANIFEST_DIR` (defaults to `"migrations"` when omitted).
/// Filenames, duplicate versions, and CQL lexical syntax are validated at compile time, and each
/// file is embedded via `include_str!` so Cargo automatically recompiles when an embedded migration
/// changes.
///
/// # Detecting new migration files
/// Cargo cannot tell that a file was *added* to the directory, so without a build script a new
/// migration is silently left out until something else recompiles your crate. Add this `build.rs`
/// next to your `Cargo.toml`:
///
/// ```ignore
/// fn main() {
///     println!("cargo:rerun-if-changed=migrations");
/// }
/// ```
///
/// Compiler caches set as `rustc-wrapper` may still serve a stale build, because they cannot see
/// the new file either. Bypass the cache (e.g. `RUSTC_WRAPPER= cargo build`) for release builds.
///
/// # Examples
/// ```ignore
/// use scylla_migrate::{Migrator, migrate};
///
/// let migrations = migrate!("./migrations");
/// let report = Migrator::from_migrations(&session, migrations).run().await?;
/// ```
#[proc_macro]
pub fn migrate(input: TokenStream) -> TokenStream {
    expand_migrate(input).unwrap_or_else(|msg| compile_error(&msg))
}

fn compile_error(message: &str) -> TokenStream {
    format!("compile_error!({message:?})")
        .parse()
        .expect("valid compile_error! invocation")
}

fn expand_migrate(input: TokenStream) -> Result<TokenStream, String> {
    let rel_dir = parse_optional_string_arg(input)?;
    let manifest_dir = std::env::var("CARGO_MANIFEST_DIR")
        .map_err(|_| "CARGO_MANIFEST_DIR environment variable is not set".to_string())?;
    let dir = PathBuf::from(manifest_dir).join(&rel_dir);

    let read_dir = fs::read_dir(&dir).map_err(|e| {
        format!(
            "failed to read migrations directory '{}': {e}",
            dir.display()
        )
    })?;

    let mut migrations: Vec<(i64, String, PathBuf)> = Vec::new();

    for entry in read_dir {
        let entry = entry.map_err(|e| {
            format!(
                "failed to read entry in migrations directory '{}': {e}",
                dir.display()
            )
        })?;
        let path = entry.path();

        let meta = fs::metadata(&path)
            .map_err(|e| format!("failed to inspect '{}': {e}", path.display()))?;
        if !meta.is_file() {
            continue;
        }

        let is_cql = path
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|e| e.eq_ignore_ascii_case("cql"));
        if !is_cql {
            continue;
        }

        let filename = entry
            .file_name()
            .into_string()
            .map_err(|_| format!("migration filename '{}' is not valid UTF-8", path.display()))?;
        let (version, description) = filename::parse_migration_filename(&filename)
            .map_err(|reason| format!("invalid migration filename '{filename}': {reason}"))?;

        let content = fs::read_to_string(&path)
            .map_err(|e| format!("failed to read '{}': {e}", path.display()))?;
        cql::split_cql_statements(&content)
            .map_err(|reason| format!("invalid CQL in '{}': {reason}", path.display()))?;

        let canonical = fs::canonicalize(&path).unwrap_or(path);
        migrations.push((version, description, canonical));
    }

    migrations.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));

    for window in migrations.windows(2) {
        if window[0].0 == window[1].0 {
            return Err(format!(
                "duplicate migration version {}: '{}' and '{}'",
                window[0].0, window[0].1, window[1].1
            ));
        }
    }

    let mut out = String::from("::std::vec![");
    for (version, description, path) in &migrations {
        let path_str = path
            .to_str()
            .ok_or_else(|| format!("migration path '{}' is not valid UTF-8", path.display()))?;
        out.push_str(&format!(
            "::scylla_migrate::Migration::new({version}_i64, {description:?}, include_str!({path_str:?})),"
        ));
    }
    out.push(']');

    out.parse()
        .map_err(|e| format!("internal error generating migration tokens: {e}"))
}

fn parse_optional_string_arg(input: TokenStream) -> Result<String, String> {
    let mut trees = input.into_iter();
    let Some(first) = trees.next() else {
        return Ok("migrations".to_string());
    };

    if trees.next().is_some() {
        return Err("migrate! expects at most one string literal argument".to_string());
    }

    match first {
        TokenTree::Literal(lit) => parse_string_literal(&lit.to_string()),
        _ => Err("migrate! expects a string literal directory path".to_string()),
    }
}

fn parse_string_literal(raw: &str) -> Result<String, String> {
    // Support standard "..." and raw r"..." / r#"..."# string literals.
    if let Some(rest) = raw.strip_prefix('r') {
        let hashes = rest.bytes().take_while(|&b| b == b'#').count();
        let after_hashes = &rest[hashes..];
        let inner = after_hashes
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix(&format!("\"{}", "#".repeat(hashes))))
            .ok_or_else(|| format!("expected a string literal, found {raw}"))?;

        return Ok(inner.to_string());
    }

    let inner = raw
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .ok_or_else(|| format!("expected a string literal, found {raw}"))?;

    let mut unescaped = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            match chars.next() {
                Some('\\') => unescaped.push('\\'),
                Some('"') => unescaped.push('"'),
                Some('n') => unescaped.push('\n'),
                Some('r') => unescaped.push('\r'),
                Some('t') => unescaped.push('\t'),
                Some(other) => {
                    return Err(format!(
                        "unsupported escape sequence '\\{other}' in migrate! path"
                    ));
                }
                None => return Err("unterminated escape sequence in migrate! path".to_string()),
            }
        } else {
            unescaped.push(ch);
        }
    }

    Ok(unescaped)
}

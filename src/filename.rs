use std::path::Path;

/// Parses a migration filename of the form `<version>_<description>.cql`.
///
/// The version prefix must consist exclusively of ASCII digits and fit into an `i64`.
/// The description part must be non-empty.
///
/// # Errors
/// Returns an explanatory error string if the filename does not match the required format.
pub fn parse_migration_filename(filename: &str) -> Result<(i64, String), String> {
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

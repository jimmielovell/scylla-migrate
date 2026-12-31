use std::borrow::Cow;

/// Splits a CQL script into individual executable statements.
///
/// Respects CQL lexical rules:
/// - Single-line comments (`-- ...` and `// ...`)
/// - Block comments (`/* ... */`)
/// - Single-quoted string literals (`'...'` with `''` escapes)
/// - Double-quoted identifiers (`"..."` with `""` escapes)
/// - Dollar-quoted string literals (`$$...$$`)
/// - `BEGIN [UNLOGGED | COUNTER] BATCH ... APPLY BATCH` blocks, which are kept as one statement
///   even when their inner statements are separated by semicolons
///
/// Empty segments and comment-only segments (including trailing comments after the
/// final semicolon) are omitted so they are never sent to ScyllaDB.
///
/// # Errors
/// Returns an error message if a block comment, quoted identifier, string literal, or
/// `BATCH` block is unterminated.
pub fn split_cql_statements(input: &str) -> Result<Vec<String>, String> {
    let bytes = input.as_bytes();
    let len = bytes.len();
    let mut statements = Vec::new();
    let mut stmt_start = 0;
    let mut has_code = false;
    let mut batch = BatchTracker::default();
    let mut i = 0;

    while i < len {
        // Single-line comment: -- or //
        if (bytes[i] == b'-' && i + 1 < len && bytes[i + 1] == b'-')
            || (bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'/')
        {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            if i < len {
                i += 1;
            }
            continue;
        }

        // Block comment: /* ... */
        if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i += 2;
            let mut closed = false;
            while i + 1 < len {
                if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    i += 2;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err("unterminated block comment (/* ... */)".to_string());
            }
            continue;
        }

        // Single-quoted string literal: '...' with '' escape
        if bytes[i] == b'\'' {
            has_code = true;
            i += 1;
            let mut closed = false;
            while i < len {
                if bytes[i] == b'\'' {
                    if i + 1 < len && bytes[i + 1] == b'\'' {
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            if !closed {
                return Err("unterminated single-quoted string literal".to_string());
            }
            continue;
        }

        // Double-quoted identifier: "..." with "" escape
        if bytes[i] == b'"' {
            has_code = true;
            i += 1;
            let mut closed = false;
            while i < len {
                if bytes[i] == b'"' {
                    if i + 1 < len && bytes[i + 1] == b'"' {
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            if !closed {
                return Err("unterminated double-quoted identifier".to_string());
            }
            continue;
        }

        // Dollar-quoted string literal: $$...$$
        if bytes[i] == b'$' && i + 1 < len && bytes[i + 1] == b'$' {
            has_code = true;
            i += 2;
            let mut closed = false;
            while i + 1 < len {
                if bytes[i] == b'$' && bytes[i + 1] == b'$' {
                    i += 2;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err("unterminated dollar-quoted string literal ($$...$$)".to_string());
            }
            continue;
        }

        // Statement terminator: ; (unless it separates statements inside a BATCH block)
        if bytes[i] == b';' {
            if batch.is_open() {
                i += 1;
                continue;
            }
            if has_code {
                let stmt = trim_statement(&input[stmt_start..i]);
                if !stmt.is_empty() {
                    statements.push(stmt.to_string());
                }
            }
            stmt_start = i + 1;
            has_code = false;
            batch = BatchTracker::default();
            i += 1;
            continue;
        }

        // Bare word: keyword, unquoted identifier, or number
        if is_word_byte(bytes[i]) {
            has_code = true;
            let word_start = i;
            while i < len && is_word_byte(bytes[i]) {
                i += 1;
            }
            batch.observe_word(&input[word_start..i]);
            continue;
        }

        // Regular UTF-8 character
        let ch = input[i..].chars().next().expect("valid UTF-8 boundary");
        if !ch.is_whitespace() && ch != '\u{FEFF}' {
            has_code = true;
        }
        i += ch.len_utf8();
    }

    if batch.is_open() {
        return Err("unterminated BATCH block (missing APPLY BATCH)".to_string());
    }

    if has_code {
        let stmt = trim_statement(&input[stmt_start..]);
        if !stmt.is_empty() {
            statements.push(stmt.to_string());
        }
    }

    Ok(statements)
}

fn is_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

/// Tracks whether the statement being scanned is a `BATCH` block still waiting for `APPLY BATCH`.
#[derive(Default)]
struct BatchTracker {
    words_seen: usize,
    starts_with_begin: bool,
    in_batch: bool,
    previous_was_apply: bool,
    applied: bool,
}

impl BatchTracker {
    fn observe_word(&mut self, word: &str) {
        let is_batch = word.eq_ignore_ascii_case("batch");
        if self.words_seen == 0 {
            self.starts_with_begin = word.eq_ignore_ascii_case("begin");
        } else if self.words_seen <= 2 && self.starts_with_begin && is_batch {
            // BEGIN BATCH, BEGIN UNLOGGED BATCH, or BEGIN COUNTER BATCH
            self.in_batch = true;
        }
        self.applied = self.in_batch && self.previous_was_apply && is_batch;
        self.previous_was_apply = word.eq_ignore_ascii_case("apply");
        self.words_seen = self.words_seen.saturating_add(1);
    }

    fn is_open(&self) -> bool {
        self.in_batch && !self.applied
    }
}

fn trim_statement(s: &str) -> &str {
    s.trim().trim_start_matches('\u{FEFF}').trim()
}

/// Normalizes CRLF and CR line endings to LF so migration checksums are consistent
/// across Windows and Unix checkouts.
pub(crate) fn normalize_line_endings(input: &str) -> Cow<'_, str> {
    if input.contains('\r') {
        Cow::Owned(input.replace("\r\n", "\n").replace('\r', "\n"))
    } else {
        Cow::Borrowed(input)
    }
}

/// Returns `true` if the statement begins with a CQL `USE` directive (ignoring
/// leading whitespace and comments).
pub(crate) fn starts_with_use_statement(stmt: &str) -> bool {
    let bytes = stmt.as_bytes();
    let len = bytes.len();
    let mut i = 0;

    while i < len {
        if (bytes[i] == b'-' && i + 1 < len && bytes[i + 1] == b'-')
            || (bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'/')
        {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if bytes[i] == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < len {
                if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    i += 2;
                    break;
                }
                i += 1;
            }
            continue;
        }
        let ch = stmt[i..].chars().next().expect("valid UTF-8 boundary");
        if ch.is_whitespace() || ch == '\u{FEFF}' {
            i += ch.len_utf8();
            continue;
        }
        break;
    }

    let rest = &stmt[i..];
    if rest.len() < 4 {
        return false;
    }
    let prefix = &rest.as_bytes()[..3];
    let next = rest.as_bytes()[3];
    prefix.eq_ignore_ascii_case(b"use") && (next.is_ascii_whitespace() || next == b'"')
}

/// Validates an unquoted CQL keyspace or table identifier (`^[a-zA-Z][a-zA-Z0-9_]{0,47}$`).
pub(crate) fn validate_cql_identifier(name: &str) -> std::result::Result<(), String> {
    if name.is_empty() {
        return Err("identifier must not be empty".to_string());
    }
    if name.len() > 48 {
        return Err("identifier must be at most 48 characters".to_string());
    }
    let mut chars = name.chars();
    let first = chars.next().expect("checked non-empty");
    if !first.is_ascii_alphabetic() {
        return Err("identifier must start with an ASCII letter".to_string());
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(
            "identifier must contain only ASCII letters, digits, and underscores".to_string(),
        );
    }
    Ok(())
}

/// Validates a ScyllaDB datacenter name used inside `NetworkTopologyStrategy` replication maps.
pub(crate) fn validate_datacenter_name(dc: &str) -> std::result::Result<(), String> {
    if dc.is_empty() {
        return Err("datacenter name must not be empty".to_string());
    }
    if !dc
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
    {
        return Err(
            "datacenter name must contain only ASCII letters, digits, '_', '-', or '.'".to_string(),
        );
    }
    Ok(())
}

//! Plain SQL and SpiceDB identifier validation.

/// Maximum length of an unquoted PostgreSQL identifier (`NAMEDATALEN - 1`).
pub const MAX_IDENT_LEN: usize = 63;

/// Whether `s` is a plain lowercase SQL identifier (`[a-z_][a-z0-9_]*`) of
/// length `1..=max_len`.
pub fn is_plain_ident_max(s: &str, max_len: usize) -> bool {
    !s.is_empty()
        && s.len() <= max_len
        && s.chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        && !s.starts_with(|c: char| c.is_ascii_digit())
}

/// Whether `s` is a plain lowercase SQL identifier (`[a-z_][a-z0-9_]*`,
/// length `1..=63`).
pub fn is_plain_ident(s: &str) -> bool {
    is_plain_ident_max(s, MAX_IDENT_LEN)
}

/// Whether `s` is a valid SpiceDB schema identifier (`[a-z][a-z0-9_]*`).
pub fn is_spicedb_ident(s: &str) -> bool {
    !s.is_empty()
        && s.starts_with(|c: char| c.is_ascii_lowercase())
        && s.chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// Whether `s` is a plain gqlize/parton model name (`[A-Za-z_][A-Za-z0-9_]*`,
/// length `1..=63`).
pub fn is_model_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= MAX_IDENT_LEN
        && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !s.starts_with(|c: char| c.is_ascii_digit())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_identifiers() {
        assert!(is_plain_ident("users"));
        assert!(is_plain_ident("_private_1"));
        assert!(!is_plain_ident(""));
        assert!(!is_plain_ident("1abc"));
        assert!(!is_plain_ident("Users"));
        assert!(!is_plain_ident("bad-name"));
        assert!(!is_plain_ident(&"a".repeat(64)));
        assert!(is_plain_ident(&"a".repeat(63)));
        assert!(!is_plain_ident_max(&"a".repeat(60), 59));

        assert!(is_spicedb_ident("site_role"));
        assert!(!is_spicedb_ident("_leading"));
        assert!(!is_spicedb_ident("1abc"));

        assert!(is_model_name("SiteRole"));
        assert!(is_model_name("_Internal2"));
        assert!(!is_model_name("1Bad"));
        assert!(!is_model_name("Bad-Name"));
    }
}

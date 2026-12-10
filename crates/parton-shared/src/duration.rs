//! Config and environment duration parsing (`30`, `30s`, `500ms`, `2m`).

use std::time::Duration;

/// Parse a positive duration: whole seconds (`30`), or a number with `ms`,
/// `s`, or `m` (`500ms`, `30s`, `2m`). Zero, negative values, and overflows
/// return `None`.
pub fn parse_duration(s: &str) -> Option<Duration> {
    let t = s.trim();
    let (n, unit) = match t.find(|c: char| !c.is_ascii_digit()) {
        Some(i) => (&t[..i], t[i..].trim()),
        None => (t, "s"),
    };
    let n: u64 = n.parse().ok()?;
    let d = match unit {
        "ms" => Duration::from_millis(n),
        "s" => Duration::from_secs(n),
        "m" => Duration::from_secs(n.checked_mul(60)?),
        _ => return None,
    };
    (!d.is_zero()).then_some(d)
}

/// Like [`parse_duration`], returning a standard user-facing error message.
pub fn parse_duration_str(s: &str) -> Result<Duration, String> {
    parse_duration(s).ok_or_else(|| format!("not a duration (`30`, `30s`, `500ms`, `2m`): `{s}`"))
}

/// Read an environment variable `name` if set and non-empty, parsing it with
/// [`parse_duration_str`].
pub fn env_duration(name: &str) -> Result<Option<Duration>, String> {
    match std::env::var(name) {
        Ok(v) if !v.trim().is_empty() => parse_duration_str(&v)
            .map(Some)
            .map_err(|e| format!("{name}: {e}")),
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_supported_units_and_rejects_bad_input() {
        assert_eq!(parse_duration("30"), Some(Duration::from_secs(30)));
        assert_eq!(parse_duration("30s"), Some(Duration::from_secs(30)));
        assert_eq!(parse_duration(" 500ms "), Some(Duration::from_millis(500)));
        assert_eq!(parse_duration("2m"), Some(Duration::from_secs(120)));
        assert_eq!(parse_duration("0"), None);
        assert_eq!(parse_duration("0ms"), None);
        assert_eq!(parse_duration("soon"), None);
        assert_eq!(parse_duration("5h"), None);
        assert_eq!(parse_duration(""), None);
        assert_eq!(parse_duration("18446744073709551615m"), None);
        assert!(parse_duration_str("0").is_err());
    }
}

//! Unix clock timestamps and timestamp-suffixed identifiers.

use std::time::{SystemTime, UNIX_EPOCH};

/// Current Unix timestamp in whole seconds (`u64`).
pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or_default()
}

/// Current Unix timestamp in whole seconds (`i64`).
pub fn now_secs_i64() -> i64 {
    now_secs() as i64
}

/// Current Unix timestamp in milliseconds (`u64`).
pub fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or_default()
}

/// Current Unix timestamp in milliseconds (`i64`).
pub fn now_millis_i64() -> i64 {
    now_millis() as i64
}

/// Current Unix timestamp in nanoseconds (`u128`).
pub fn now_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default()
}

/// Build an identifier with a hex nanosecond suffix (`{prefix}-{nanos:x}`).
pub fn unique_id(prefix: &str) -> String {
    format!("{prefix}-{:x}", now_nanos())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamps_and_ids_are_non_empty() {
        assert!(now_secs() > 0);
        assert!(now_secs_i64() > 0);
        assert!(now_millis() > 0);
        assert!(now_millis_i64() > 0);
        assert!(now_nanos() > 0);
        assert!(unique_id("parton-grant").starts_with("parton-grant-"));
    }
}

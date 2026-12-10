//! # parton-shared
//!
//! Low-level helpers shared across the `parton-*` crates, with no slice,
//! database or HTTP dependencies of their own:
//!
//! - [`duration`]: parse config/env durations (`30`, `30s`, `500ms`, `2m`).
//! - [`ident`]: validate plain Postgres and SpiceDB identifiers.
//! - [`time`]: unix timestamps (`now_secs`, `now_secs_i64`, `now_millis`,
//!   `now_nanos`) and timestamp-based unique suffixes/ids.
//! - [`hash`]: lowercase hex encoding and SHA-256 hex digests.
//! - `temporal` (behind the `temporal` feature): non-retryable (`permanent`)
//!   and retryable (`transient`) Temporal `ActivityError` constructors.

pub mod duration;
pub mod hash;
pub mod ident;
#[cfg(feature = "temporal")]
pub mod temporal;
pub mod time;

pub use duration::{env_duration, parse_duration, parse_duration_str};
pub use hash::{hex_encode, sha256_hex, sha256_hex_prefix};
pub use ident::{
    is_model_name, is_plain_ident, is_plain_ident_max, is_spicedb_ident, MAX_IDENT_LEN,
};
pub use time::{now_millis, now_millis_i64, now_nanos, now_secs, now_secs_i64, unique_id};

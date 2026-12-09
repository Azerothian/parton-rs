//! [`TemporalSlice`](crate::TemporalSlice)'s settings from the environment,
//! a sandwich config section: read through the jam (`Jam::with_env`,
//! `Jam::configure`) and checked at load (a bad value fails the slice in the
//! `LoadReport`, never a panic).

use std::time::Duration;

use sandwich::config::EnvValue;
use sandwich::Section;

use crate::QueueSet;

/// A duration in config that must be above zero: whole seconds (`30`), or a
/// whole number with `ms`, `s`, `m`, `h` or `d` (`500ms`, `30s`, `2m`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PositiveDuration(pub Duration);

impl PositiveDuration {
    /// The duration.
    pub fn get(self) -> Duration {
        self.0
    }
}

impl From<PositiveDuration> for Duration {
    fn from(d: PositiveDuration) -> Self {
        d.0
    }
}

/// What a bad duration is told.
pub(crate) const EXPECTED_DURATION: &str = "expected a duration above zero: whole seconds \
     (`30`), or a number with ms, s, m, h or d (`500ms`, `30s`, `2m`)";

impl EnvValue for PositiveDuration {
    fn parse_env(s: &str) -> Result<Self, String> {
        match sandwich::config::parse_duration(s) {
            Ok(d) if !d.is_zero() => Ok(PositiveDuration(d)),
            _ => Err(EXPECTED_DURATION.into()),
        }
    }
}

/// [`QueueSet::parse`]: never fails (`all`, `listed`, `none` or patterns).
impl EnvValue for QueueSet {
    fn parse_env(s: &str) -> Result<Self, String> {
        Ok(QueueSet::parse(s))
    }
}

/// The Temporal slice's settings. Every field is optional: unset, the
/// builder's value or the default applies.
///
/// - `connect_timeout` is read from the jam at `INITIALIZE` (the builder's
///   [`TemporalSlice::connect_timeout`](crate::TemporalSlice::connect_timeout)
///   wins).
/// - `queues`, `call_timeout` and `worker_threads` apply where the app asks
///   for them:
///   [`TemporalSlice::poll_from_env`](crate::TemporalSlice::poll_from_env)
///   (the process environment) or
///   [`TemporalSlice::poll_from_config`](crate::TemporalSlice::poll_from_config).
/// - `address` and `namespace` are for an app that connects with
///   [`TemporalSlice::connect`](crate::TemporalSlice::connect);
///   [`TemporalSlice::from_env`](crate::TemporalSlice::from_env) reads them
///   (and the rest of Temporal's own variables) through the Temporal SDK.
#[derive(Debug, Clone, Default, PartialEq, Eq, Section)]
#[section(name = "temporal")]
pub struct TemporalConfig {
    /// `TEMPORAL_ADDRESS` (`localhost:7233`).
    #[env("TEMPORAL_ADDRESS")]
    pub address: Option<String>,
    /// `TEMPORAL_NAMESPACE`.
    #[env("TEMPORAL_NAMESPACE")]
    pub namespace: Option<String>,
    /// [`QUEUES_ENV`](crate::QUEUES_ENV) (`PARTON_TEMPORAL_QUEUES`): unset
    /// is [`QueueSet::All`] for `poll_from_env`.
    #[env("PARTON_TEMPORAL_QUEUES")]
    pub queues: Option<QueueSet>,
    /// [`CALL_TIMEOUT_ENV`](crate::CALL_TIMEOUT_ENV) (`PARTON_TEMPORAL_CALL_TIMEOUT`).
    #[env("PARTON_TEMPORAL_CALL_TIMEOUT")]
    pub call_timeout: Option<PositiveDuration>,
    /// [`CONNECT_TIMEOUT_ENV`](crate::CONNECT_TIMEOUT_ENV)
    /// (`PARTON_TEMPORAL_CONNECT_TIMEOUT`).
    #[env("PARTON_TEMPORAL_CONNECT_TIMEOUT")]
    pub connect_timeout: Option<PositiveDuration>,
    /// [`WORKER_THREADS_ENV`](crate::WORKER_THREADS_ENV)
    /// (`PARTON_TEMPORAL_WORKER_THREADS`).
    #[env("PARTON_TEMPORAL_WORKER_THREADS")]
    pub worker_threads: Option<usize>,
}

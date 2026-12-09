//! [`TemporalSlice`](crate::TemporalSlice)'s settings from the environment,
//! a sandwich config section: read through the jam (`Jam::with_env`,
//! `Jam::configure`) and checked at load (a bad value fails the slice in the
//! `LoadReport`, never a panic). A variable that is unset, empty or only
//! whitespace is unset.

use std::time::Duration;

use sandwich::config::{Env, EnvValue, FromEnv, SectionError};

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

/// Read `variable`: `Ok(None)` when unset, empty or only whitespace (as
/// parton's settings always were), an error naming the section and the
/// variable when it does not parse.
fn read_setting<T: EnvValue>(env: &Env, variable: &str) -> Result<Option<T>, SectionError> {
    match env.get(variable) {
        Some(raw) if !raw.trim().is_empty() => {
            sandwich::config::parse(TemporalConfig::NAME, variable, &raw).map(Some)
        }
        _ => Ok(None),
    }
}

/// The Temporal slice's settings. Every field is optional: unset, the
/// builder's value or the default applies.
///
/// [`TemporalSlice`](crate::TemporalSlice) declares this section, so **every**
/// field is checked when the jam loads, whether or not the app uses it: a
/// bad `PARTON_TEMPORAL_WORKER_THREADS` (say) fails the slice at load even
/// in an app that configures the slice in code and never calls
/// `poll_from_env` (before sections it was then never read).
///
/// - `connect_timeout` is applied from the jam at `INITIALIZE` (the
///   builder's
///   [`TemporalSlice::connect_timeout`](crate::TemporalSlice::connect_timeout)
///   wins).
/// - `queues`, `call_timeout` and `worker_threads` are **not** applied from
///   the jam by themselves: only where the app asks for them, with
///   [`TemporalSlice::poll_from_env`](crate::TemporalSlice::poll_from_env)
///   (the process environment, as before) or
///   [`TemporalSlice::poll_from_config`](crate::TemporalSlice::poll_from_config)
///   (a section it read, such as `loaf.section::<TemporalConfig>()` of
///   another jam, or [`FromEnv::from_env`] over an `Env`). A jam's
///   `with_env("PARTON_TEMPORAL_QUEUES", ..)` alone changes nothing.
/// - `address` and `namespace` are for an app that connects with
///   [`TemporalSlice::connect`](crate::TemporalSlice::connect);
///   [`TemporalSlice::from_env`](crate::TemporalSlice::from_env) reads them
///   (and the rest of Temporal's own variables) through the Temporal SDK.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TemporalConfig {
    /// `TEMPORAL_ADDRESS` (`localhost:7233`).
    pub address: Option<String>,
    /// `TEMPORAL_NAMESPACE`.
    pub namespace: Option<String>,
    /// [`QUEUES_ENV`](crate::QUEUES_ENV) (`PARTON_TEMPORAL_QUEUES`): unset
    /// is [`QueueSet::All`] for `poll_from_env`.
    pub queues: Option<QueueSet>,
    /// [`CALL_TIMEOUT_ENV`](crate::CALL_TIMEOUT_ENV) (`PARTON_TEMPORAL_CALL_TIMEOUT`).
    pub call_timeout: Option<PositiveDuration>,
    /// [`CONNECT_TIMEOUT_ENV`](crate::CONNECT_TIMEOUT_ENV)
    /// (`PARTON_TEMPORAL_CONNECT_TIMEOUT`).
    pub connect_timeout: Option<PositiveDuration>,
    /// [`WORKER_THREADS_ENV`](crate::WORKER_THREADS_ENV)
    /// (`PARTON_TEMPORAL_WORKER_THREADS`).
    pub worker_threads: Option<usize>,
}

impl TemporalConfig {
    const NAME: &'static str = "temporal";
}

impl FromEnv for TemporalConfig {
    fn section_name() -> &'static str {
        Self::NAME
    }

    fn from_env(env: &Env) -> Result<Self, SectionError> {
        let mut c = TemporalConfig::default();
        c.apply_env(env)?;
        Ok(c)
    }

    fn apply_env(&mut self, env: &Env) -> Result<(), SectionError> {
        if let Some(v) = read_setting(env, "TEMPORAL_ADDRESS")? {
            self.address = Some(v);
        }
        if let Some(v) = read_setting(env, "TEMPORAL_NAMESPACE")? {
            self.namespace = Some(v);
        }
        if let Some(v) = read_setting(env, crate::QUEUES_ENV)? {
            self.queues = Some(v);
        }
        if let Some(v) = read_setting(env, crate::CALL_TIMEOUT_ENV)? {
            self.call_timeout = Some(v);
        }
        if let Some(v) = read_setting(env, crate::CONNECT_TIMEOUT_ENV)? {
            self.connect_timeout = Some(v);
        }
        if let Some(v) = read_setting(env, crate::WORKER_THREADS_ENV)? {
            self.worker_threads = Some(v);
        }
        Ok(())
    }
}

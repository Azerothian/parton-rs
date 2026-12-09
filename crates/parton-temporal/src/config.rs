//! [`TemporalSlice`](crate::TemporalSlice)'s settings from the environment,
//! a sandwich config section: read through the jam (`Jam::with_env`,
//! `Jam::configure`) and checked at load (a bad value fails the slice in the
//! `LoadReport`, never a panic). A variable that is unset, empty or only
//! whitespace is unset.

use std::time::Duration;

use sandwich::config::{Env, EnvValue, FieldInfo, FieldValue, FromEnv, SectionError, ValueKind};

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
    read_setting_any(env, &[variable])
}

/// [`read_setting`] for the first of `names` that is set (the canonical
/// name, then the old one): by layer, the canonical name first within one.
fn read_setting_any<T: EnvValue>(env: &Env, names: &[&str]) -> Result<Option<T>, SectionError> {
    // a blank value counts as unset and never hides a lower name or layer
    let mut names: Vec<&str> = names.to_vec();
    while let Some((name, raw)) = env.get_any(&names) {
        if !raw.trim().is_empty() {
            return sandwich::config::parse(TemporalConfig::NAME, name, &raw).map(Some);
        }
        names.retain(|n| *n != name);
    }
    Ok(None)
}

/// `PARTON_TEMPORAL_ADDRESS`: the Temporal server ([`TemporalConfig::address`]).
pub const ADDRESS_ENV: &str = "PARTON_TEMPORAL_ADDRESS";
/// `PARTON_TEMPORAL_NAMESPACE`: the namespace ([`TemporalConfig::namespace`]).
pub const NAMESPACE_ENV: &str = "PARTON_TEMPORAL_NAMESPACE";
/// The old name of [`ADDRESS_ENV`], still read when it is unset (the
/// Temporal SDK also reads it itself in [`TemporalSlice::from_env`](crate::TemporalSlice::from_env)).
pub const ADDRESS_ALIAS: &str = "TEMPORAL_ADDRESS";
/// The old name of [`NAMESPACE_ENV`], still read when it is unset.
pub const NAMESPACE_ALIAS: &str = "TEMPORAL_NAMESPACE";

const FIELDS: &[FieldInfo] = &[
    FieldInfo::new(TemporalConfig::NAME, "address", ADDRESS_ENV)
        .with_aliases(&[ADDRESS_ALIAS])
        .with_default("localhost:7233")
        .with_kind(ValueKind::Text)
        .with_doc(
            "The Temporal server (`temporal:7233` or `https://temporal.example:7233`).\n\
             Unset, `TemporalSlice::from_env` uses the Temporal SDK's own config\n\
             (`TEMPORAL_ADDRESS`, `temporal.toml`), else `localhost:7233`.",
        ),
    FieldInfo::new(TemporalConfig::NAME, "namespace", NAMESPACE_ENV)
        .with_aliases(&[NAMESPACE_ALIAS])
        .with_default("default")
        .with_kind(ValueKind::Text)
        .with_doc("The Temporal namespace."),
    FieldInfo::new(TemporalConfig::NAME, "queues", crate::QUEUES_ENV)
        .with_default("all")
        .with_kind(ValueKind::Custom)
        .with_doc(
            "Which task queues this process polls: `all`, `listed`, `none` (an API-only\n\
             process) or a comma-separated list of names and `prefix.*` patterns.",
        ),
    FieldInfo::new(
        TemporalConfig::NAME,
        "call_timeout",
        crate::CALL_TIMEOUT_ENV,
    )
    .with_default("30s")
    .with_kind(ValueKind::Time)
    .with_doc(
        "How long a request waits for a workflow it starts; past it the request fails\n\
             and the workflow never runs.",
    ),
    FieldInfo::new(
        TemporalConfig::NAME,
        "connect_timeout",
        crate::CONNECT_TIMEOUT_ENV,
    )
    .with_default("30s")
    .with_kind(ValueKind::Time)
    .with_doc("How long the first connection keeps retrying a transient failure."),
    FieldInfo::new(
        TemporalConfig::NAME,
        "worker_threads",
        crate::WORKER_THREADS_ENV,
    )
    .with_default("1")
    .with_kind(ValueKind::Int)
    .with_doc("How many threads the Temporal workers share."),
];

/// The text `PARTON_TEMPORAL_QUEUES` takes for `q`.
fn queue_text(q: &QueueSet) -> String {
    match q {
        QueueSet::All => "all".into(),
        QueueSet::Listed => "listed".into(),
        QueueSet::None => "none".into(),
        QueueSet::Only(list) => list.join(","),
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
/// - [`TemporalSlice::from_env`](crate::TemporalSlice::from_env) applies
///   the whole section from the jam at `LOAD`: `address` and `namespace`
///   over the Temporal SDK's own config (which reads the rest of
///   Temporal's variables, `TEMPORAL_API_KEY`, `TEMPORAL_TLS_*`, from the
///   process), and the queue settings as `poll_from_config` does, except
///   those the builder set. An app that connects with
///   [`TemporalSlice::connect`](crate::TemporalSlice::connect) reads
///   `address` and `namespace` itself.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TemporalConfig {
    /// [`ADDRESS_ENV`] (`PARTON_TEMPORAL_ADDRESS`, or the old
    /// `TEMPORAL_ADDRESS`): `localhost:7233`.
    pub address: Option<String>,
    /// [`NAMESPACE_ENV`] (`PARTON_TEMPORAL_NAMESPACE`, or the old
    /// `TEMPORAL_NAMESPACE`).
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
    /// The section's name in errors and reports.
    pub const NAME: &'static str = "temporal";
}

impl FromEnv for TemporalConfig {
    fn section_name() -> &'static str {
        Self::NAME
    }

    fn fields() -> &'static [FieldInfo] {
        FIELDS
    }

    fn field_values(&self) -> Vec<FieldValue> {
        let time = |d: Option<PositiveDuration>, default| {
            Some(sandwich::config::format_duration(
                d.map_or(default, PositiveDuration::get),
            ))
        };
        vec![
            FieldValue::shown(self.address.clone()),
            FieldValue::shown(self.namespace.clone()),
            FieldValue::shown(self.queues.as_ref().map(queue_text)),
            FieldValue::shown(time(self.call_timeout, crate::DEFAULT_CALL_TIMEOUT)),
            FieldValue::shown(time(self.connect_timeout, crate::DEFAULT_CONNECT_TIMEOUT)),
            FieldValue::shown(Some(self.worker_threads.unwrap_or(1).to_string())),
        ]
    }

    fn from_env(env: &Env) -> Result<Self, SectionError> {
        let mut c = TemporalConfig::default();
        c.apply_env(env)?;
        Ok(c)
    }

    fn apply_env(&mut self, env: &Env) -> Result<(), SectionError> {
        if let Some(v) = read_setting_any(env, &[ADDRESS_ENV, ADDRESS_ALIAS])? {
            self.address = Some(v);
        }
        if let Some(v) = read_setting_any(env, &[NAMESPACE_ENV, NAMESPACE_ALIAS])? {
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

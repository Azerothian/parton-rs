//! The settings [`SeaOrmSlice`](crate::SeaOrmSlice) and the startup DDL
//! ([`crate::ddl`]) read from the environment, as sandwich config sections:
//! read through the jam (`Jam::with_env`, `Jam::configure`), checked at load
//! (a bad value fails the slice in the `LoadReport`, never a panic), with
//! the connection URL a [`Secret`] that no error or `Debug` prints.
//!
//! A variable that is unset, empty or only whitespace is unset (its default).

use std::time::Duration;

use sandwich::config::{Env, EnvValue, FieldInfo, FieldValue, FromEnv, SectionError, ValueKind};
use sandwich::Secret;

/// A duration in config that must be above zero: whole seconds (`30`), or a
/// whole number with `ms`, `s`, `m`, `h` or `d` (`500ms`, `30s`, `2m`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PositiveDuration(pub Duration);

impl PositiveDuration {
    /// The duration.
    pub fn get(self) -> Duration {
        self.0
    }

    /// Parse `s` as above; `None` when it is not a duration or is zero.
    pub fn parse(s: &str) -> Option<Duration> {
        Self::parse_env(s).ok().map(Self::get)
    }
}

impl From<PositiveDuration> for Duration {
    fn from(d: PositiveDuration) -> Self {
        d.0
    }
}

impl EnvValue for PositiveDuration {
    fn parse_env(s: &str) -> Result<Self, String> {
        const EXPECTED: &str = "expected a duration above zero: whole seconds (`30`), or a \
                                number with ms, s, m, h or d (`500ms`, `30s`, `2m`)";
        match sandwich::config::parse_duration(s) {
            Ok(d) if !d.is_zero() => Ok(PositiveDuration(d)),
            _ => Err(EXPECTED.into()),
        }
    }
}

/// Read `variable` for `section`: `Ok(None)` when it is unset, empty or only
/// whitespace (parton's settings have always treated those as unset), an
/// error naming the section and the variable when it does not parse (a
/// [`Secret`]'s value is never in it).
pub fn read_setting<T: EnvValue>(
    env: &Env,
    section: &'static str,
    variable: &str,
) -> Result<Option<T>, SectionError> {
    match env.get(variable) {
        Some(raw) if !raw.trim().is_empty() => {
            sandwich::config::parse(section, variable, &raw).map(Some)
        }
        _ => Ok(None),
    }
}

/// [`read_setting`] for the first of `names` that is set (the canonical
/// name, then its aliases): by layer, so `Jam::with_env` beats the process
/// and the process beats a `.env` file whatever the name; within a layer
/// the canonical name wins. A value that is only whitespace is unset: the
/// next name (or layer) is read.
pub fn read_setting_any<T: EnvValue>(
    env: &Env,
    section: &'static str,
    names: &[&str],
) -> Result<Option<T>, SectionError> {
    // a blank value counts as unset and never hides a lower name or layer
    let mut names: Vec<&str> = names.to_vec();
    while let Some((name, raw)) = env.get_any(&names) {
        if !raw.trim().is_empty() {
            return sandwich::config::parse(section, name, &raw).map(Some);
        }
        names.retain(|n| *n != name);
    }
    Ok(None)
}

/// `PARTON_DATABASE_URL`: the database URL ([`DbConfig::url`]).
pub const DATABASE_URL_ENV: &str = "PARTON_DATABASE_URL";

/// The old name of [`DATABASE_URL_ENV`], still read when it is unset.
pub const DATABASE_URL_ALIAS: &str = "DATABASE_URL";

/// The database connection's settings.
#[derive(Debug, Clone, Default)]
pub struct DbConfig {
    /// [`DATABASE_URL_ENV`] (`PARTON_DATABASE_URL`, or the old
    /// `DATABASE_URL`): where [`SeaOrmSlice::from_env`](crate::SeaOrmSlice::from_env)
    /// connects. Optional here: a slice built with a URL in code needs none.
    pub url: Option<Secret<String>>,
    /// [`CONNECT_TIMEOUT_ENV`](crate::CONNECT_TIMEOUT_ENV)
    /// (`PARTON_DB_CONNECT_TIMEOUT`), when
    /// [`SeaOrmSlice::connect_timeout`](crate::SeaOrmSlice::connect_timeout)
    /// was not set.
    pub connect_timeout: Option<PositiveDuration>,
}

impl DbConfig {
    /// The section's name in errors and reports.
    pub const NAME: &'static str = "sea-orm";
}

const DB_FIELDS: &[FieldInfo] = &[
    FieldInfo::new(DbConfig::NAME, "url", DATABASE_URL_ENV)
        .with_aliases(&[DATABASE_URL_ALIAS])
        .with_secret(true)
        .with_kind(ValueKind::Text)
        .with_doc(
            "The database URL (`postgres://user:password@host/db`); the app connects as the\n\
             tables' owner. Required by `SeaOrmSlice::from_env`.",
        ),
    FieldInfo::new(
        DbConfig::NAME,
        "connect_timeout",
        crate::CONNECT_TIMEOUT_ENV,
    )
    .with_default("30s")
    .with_kind(ValueKind::Time)
    .with_doc(
        "How long the first connection keeps retrying a dropped connection (`30`,\n\
             `30s`, `500ms`, `2m`).",
    ),
];

impl FromEnv for DbConfig {
    fn section_name() -> &'static str {
        Self::NAME
    }

    fn fields() -> &'static [FieldInfo] {
        DB_FIELDS
    }

    fn field_values(&self) -> Vec<FieldValue> {
        vec![
            FieldValue::secret(self.url.as_ref().map(|u| u.expose().clone())),
            FieldValue::shown(Some(sandwich::config::format_duration(
                self.connect_timeout
                    .map_or(crate::DEFAULT_CONNECT_TIMEOUT, PositiveDuration::get),
            ))),
        ]
    }

    fn from_env(env: &Env) -> Result<Self, SectionError> {
        let mut c = DbConfig::default();
        c.apply_env(env)?;
        Ok(c)
    }

    fn apply_env(&mut self, env: &Env) -> Result<(), SectionError> {
        if let Some(v) = read_setting_any(env, Self::NAME, &[DATABASE_URL_ENV, DATABASE_URL_ALIAS])?
        {
            self.url = Some(v);
        }
        if let Some(v) = read_setting(env, Self::NAME, crate::CONNECT_TIMEOUT_ENV)? {
            self.connect_timeout = Some(v);
        }
        Ok(())
    }
}

/// The startup DDL policy's settings ([`crate::ddl`]). Each is the lowest
/// level of its setting: a DDL's own, a [`scoped`](crate::ddl::scoped) one and
/// the process's ([`set_deadline`](crate::ddl::set_deadline),
/// [`set_allow_stale`](crate::ddl::set_allow_stale)) win over it.
///
/// The startup DDL reads it from the **process** environment
/// ([`env_config`](crate::ddl::env_config)), never from a jam: startup DDL
/// runs inside other slices' handlers with no jam to ask, and a setting one
/// jam made must never reach another jam's DDL in the same process (that
/// could turn a refused start into a stale one). [`SeaOrmSlice`](crate::SeaOrmSlice)
/// still declares the section, so a bad value fails it at load; a jam's
/// `with_env("PARTON_DDL_…")` is checked but **not applied**. Set the
/// policy in code with [`scoped`](crate::ddl::scoped) or
/// [`set_deadline`](crate::ddl::set_deadline) /
/// [`set_allow_stale`](crate::ddl::set_allow_stale).
///
/// Unset, empty or whitespace is the default; a value that is not a
/// duration (above zero) or a boolean (`1`/`0`, `true`/`false`,
/// `yes`/`no`, `on`/`off`) is an error, not the default.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DdlConfig {
    /// [`DEADLINE_ENV`](crate::ddl::DEADLINE_ENV) (`PARTON_DDL_DEADLINE`):
    /// unset is [`DDL_DEADLINE`](crate::ddl::DDL_DEADLINE).
    pub deadline: Option<PositiveDuration>,
    /// [`ALLOW_STALE_ENV`](crate::ddl::ALLOW_STALE_ENV) (`PARTON_DDL_ALLOW_STALE`).
    pub allow_stale: bool,
    /// [`ALLOW_DOWNGRADE_ENV`](crate::ddl::ALLOW_DOWNGRADE_ENV)
    /// (`PARTON_DDL_ALLOW_DOWNGRADE`).
    pub allow_downgrade: bool,
}

impl DdlConfig {
    /// The section's name in errors and reports.
    pub const NAME: &'static str = "ddl";
}

const DDL_FIELDS: &[FieldInfo] = &[
    FieldInfo::new(DdlConfig::NAME, "deadline", crate::ddl::DEADLINE_ENV)
        .with_default("30s")
        .with_kind(ValueKind::Time)
        .with_doc(
            "How long a security startup DDL retries locked tables before the start fails.\n\
             Read from the process environment only.",
        ),
    FieldInfo::new(DdlConfig::NAME, "allow_stale", crate::ddl::ALLOW_STALE_ENV)
        .with_default("false")
        .with_kind(ValueKind::Bool)
        .with_doc(
            "Start although a security startup DDL could not be applied (unhealthy, Temporal\n\
             workers held, until a background retry applies it). Process environment only.",
        ),
    FieldInfo::new(
        DdlConfig::NAME,
        "allow_downgrade",
        crate::ddl::ALLOW_DOWNGRADE_ENV,
    )
    .with_default("false")
    .with_kind(ValueKind::Bool)
    .with_doc(
        "Install this build's startup DDL over a newer version (a deliberate rollback).\n\
             Process environment only.",
    ),
];

impl FromEnv for DdlConfig {
    fn section_name() -> &'static str {
        Self::NAME
    }

    fn fields() -> &'static [FieldInfo] {
        DDL_FIELDS
    }

    fn field_values(&self) -> Vec<FieldValue> {
        vec![
            FieldValue::shown(Some(sandwich::config::format_duration(
                self.deadline
                    .map_or(crate::ddl::DDL_DEADLINE, PositiveDuration::get),
            ))),
            FieldValue::shown(Some(self.allow_stale.to_string())),
            FieldValue::shown(Some(self.allow_downgrade.to_string())),
        ]
    }

    fn from_env(env: &Env) -> Result<Self, SectionError> {
        let mut c = DdlConfig::default();
        c.apply_env(env)?;
        Ok(c)
    }

    fn apply_env(&mut self, env: &Env) -> Result<(), SectionError> {
        use crate::ddl::{ALLOW_DOWNGRADE_ENV, ALLOW_STALE_ENV, DEADLINE_ENV};
        if let Some(v) = read_setting(env, Self::NAME, DEADLINE_ENV)? {
            self.deadline = Some(v);
        }
        if let Some(v) = read_setting(env, Self::NAME, ALLOW_STALE_ENV)? {
            self.allow_stale = v;
        }
        if let Some(v) = read_setting(env, Self::NAME, ALLOW_DOWNGRADE_ENV)? {
            self.allow_downgrade = v;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positive_durations() {
        let p = PositiveDuration::parse;
        assert_eq!(p("30"), Some(Duration::from_secs(30)));
        assert_eq!(p(" 30s "), Some(Duration::from_secs(30)));
        assert_eq!(p("500ms"), Some(Duration::from_millis(500)));
        assert_eq!(p("2m"), Some(Duration::from_secs(120)));
        assert_eq!(p("1h"), Some(Duration::from_secs(3600)));
        assert_eq!(p("0"), None);
        assert_eq!(p("0ms"), None);
        assert_eq!(p("soon"), None);
        assert_eq!(p("5 minutes"), None);
    }

    #[test]
    fn whitespace_is_unset() {
        let mut env = Env::isolated();
        env.set("PARTON_DB_CONNECT_TIMEOUT", "   ")
            .set("DATABASE_URL", " \t ")
            .set("PARTON_DDL_DEADLINE", "  ")
            .set("PARTON_DDL_ALLOW_STALE", " ")
            .set("PARTON_DDL_ALLOW_DOWNGRADE", "\t");
        let db = DbConfig::from_env(&env).unwrap();
        assert!(db.url.is_none());
        assert_eq!(db.connect_timeout, None);
        assert_eq!(DdlConfig::from_env(&env).unwrap(), DdlConfig::default());
    }
}

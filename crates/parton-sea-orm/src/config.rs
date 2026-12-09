//! The settings [`SeaOrmSlice`](crate::SeaOrmSlice) and the startup DDL
//! ([`crate::ddl`]) read from the environment, as sandwich config sections:
//! read through the jam (`Jam::with_env`, `Jam::configure`), checked at load
//! (a bad value fails the slice in the `LoadReport`, never a panic), with
//! the connection URL a [`Secret`] that no error or `Debug` prints.
//!
//! A variable that is unset, empty or only whitespace is unset (its default).

use std::time::Duration;

use sandwich::config::{Env, EnvValue, FromEnv, SectionError};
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

/// The database connection's settings.
#[derive(Debug, Clone, Default)]
pub struct DbConfig {
    /// `DATABASE_URL`: where [`SeaOrmSlice::from_env`](crate::SeaOrmSlice::from_env)
    /// connects. Optional here: a slice built with a URL in code needs none.
    pub url: Option<Secret<String>>,
    /// [`CONNECT_TIMEOUT_ENV`](crate::CONNECT_TIMEOUT_ENV)
    /// (`PARTON_DB_CONNECT_TIMEOUT`), when
    /// [`SeaOrmSlice::connect_timeout`](crate::SeaOrmSlice::connect_timeout)
    /// was not set.
    pub connect_timeout: Option<PositiveDuration>,
}

impl DbConfig {
    const NAME: &'static str = "sea-orm";
}

impl FromEnv for DbConfig {
    fn section_name() -> &'static str {
        Self::NAME
    }

    fn from_env(env: &Env) -> Result<Self, SectionError> {
        let mut c = DbConfig::default();
        c.apply_env(env)?;
        Ok(c)
    }

    fn apply_env(&mut self, env: &Env) -> Result<(), SectionError> {
        if let Some(v) = read_setting(env, Self::NAME, "DATABASE_URL")? {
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
    const NAME: &'static str = "ddl";
}

impl FromEnv for DdlConfig {
    fn section_name() -> &'static str {
        Self::NAME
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

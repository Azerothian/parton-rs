//! The settings [`SeaOrmSlice`](crate::SeaOrmSlice) and the startup DDL
//! ([`crate::ddl`]) read from the environment, as sandwich config sections:
//! read through the jam (`Jam::with_env`, `Jam::configure`), checked at load
//! (a bad value fails the slice in the `LoadReport`, never a panic), with
//! the connection URL a [`Secret`] that no error or `Debug` prints.

use std::time::Duration;

use sandwich::config::EnvValue;
use sandwich::{Secret, Section};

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

/// The database connection's settings.
#[derive(Debug, Clone, Default, Section)]
#[section(name = "sea-orm")]
pub struct DbConfig {
    /// `DATABASE_URL`: where [`SeaOrmSlice::from_env`](crate::SeaOrmSlice::from_env)
    /// connects. Optional here: a slice built with a URL in code needs none.
    #[env("DATABASE_URL")]
    pub url: Option<Secret<String>>,
    /// [`CONNECT_TIMEOUT_ENV`](crate::CONNECT_TIMEOUT_ENV)
    /// (`PARTON_DB_CONNECT_TIMEOUT`), when
    /// [`SeaOrmSlice::connect_timeout`](crate::SeaOrmSlice::connect_timeout)
    /// was not set.
    #[env("PARTON_DB_CONNECT_TIMEOUT")]
    pub connect_timeout: Option<PositiveDuration>,
}

/// The startup DDL policy's settings ([`crate::ddl`]). Each is the lowest
/// level of its setting: a DDL's own, a [`scoped`](crate::ddl::scoped) one and
/// the process's ([`set_deadline`](crate::ddl::set_deadline),
/// [`set_allow_stale`](crate::ddl::set_allow_stale)) win over it.
///
/// An unset or empty variable is the default; a value that is not a
/// duration (above zero) or a boolean (`1`/`0`, `true`/`false`,
/// `yes`/`no`, `on`/`off`) is an error, not the default.
#[derive(Debug, Clone, Default, PartialEq, Eq, Section)]
#[section(name = "ddl")]
pub struct DdlConfig {
    /// [`DEADLINE_ENV`](crate::ddl::DEADLINE_ENV) (`PARTON_DDL_DEADLINE`):
    /// unset is [`DDL_DEADLINE`](crate::ddl::DDL_DEADLINE).
    #[env("PARTON_DDL_DEADLINE")]
    pub deadline: Option<PositiveDuration>,
    /// [`ALLOW_STALE_ENV`](crate::ddl::ALLOW_STALE_ENV) (`PARTON_DDL_ALLOW_STALE`).
    #[env("PARTON_DDL_ALLOW_STALE", default = false)]
    pub allow_stale: bool,
    /// [`ALLOW_DOWNGRADE_ENV`](crate::ddl::ALLOW_DOWNGRADE_ENV)
    /// (`PARTON_DDL_ALLOW_DOWNGRADE`).
    #[env("PARTON_DDL_ALLOW_DOWNGRADE", default = false)]
    pub allow_downgrade: bool,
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
}

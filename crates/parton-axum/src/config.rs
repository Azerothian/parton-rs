//! [`AxumConfig`]: the axum slice's settings from the environment, a sandwich
//! config section read through the jam (`Jam::with_env`, `Jam::configure`)
//! and checked at load: a bad value fails the slice in the `LoadReport`,
//! never a panic. A variable that is unset, empty or only whitespace is
//! unset. The builder ([`AxumSlice::trusted_proxies`](crate::AxumSlice::trusted_proxies),
//! [`max_connections`](crate::AxumSlice::max_connections),
//! [`idle_timeout`](crate::AxumSlice::idle_timeout),
//! [`sessions_from`](crate::AxumSlice::sessions_from)) beats it.

use std::time::Duration;

use sandwich::config::{
    format_duration, Env, EnvValue, FieldInfo, FieldValue, FromEnv, SectionError, ValueKind,
};
use sandwich::Secret;

use crate::{
    Cidr, DEFAULT_IDLE_TIMEOUT, DEFAULT_MAX_CONNECTIONS, MAX_CONNECTIONS_LIMIT, MAX_IDLE_TIMEOUT,
};

/// `PARTON_ADDR`: where [`AxumSlice::from_env`](crate::AxumSlice::from_env)
/// listens (`host:port`).
pub const ENV_ADDR: &str = "PARTON_ADDR";
/// The old name of [`ENV_ADDR`], still read as its alias.
pub const ENV_ADDR_FALLBACK: &str = "ADDR";
/// [`AxumSlice::from_env`](crate::AxumSlice::from_env)'s address when
/// [`ENV_ADDR`] is unset.
pub const DEFAULT_ADDR: &str = "0.0.0.0:3000";

/// `PARTON_TRUSTED_PROXIES`: the trusted proxies (CIDR blocks, comma- or
/// space-separated).
pub const ENV_TRUSTED_PROXIES: &str = "PARTON_TRUSTED_PROXIES";
/// The old name of [`ENV_TRUSTED_PROXIES`], still read as its alias (the
/// name apps used with `parton-auth-local`).
pub const ENV_TRUSTED_PROXIES_FALLBACK: &str = "TRUSTED_PROXIES";
/// `PARTON_HTTP_MAX_CONNECTIONS`: the connection limit; `0`: none.
pub const ENV_MAX_CONNECTIONS: &str = "PARTON_HTTP_MAX_CONNECTIONS";
/// `PARTON_HTTP_IDLE_TIMEOUT`: the idle timeout, whole seconds (or a
/// number with `ms`, `s`, `m`, `h`, `d`); `0`: none.
pub const ENV_IDLE_TIMEOUT: &str = "PARTON_HTTP_IDLE_TIMEOUT";
/// `PARTON_REDIS_URL`: where [`AxumSlice::sessions_from_env`](crate::AxumSlice::sessions_from_env)
/// keeps sessions.
pub const ENV_REDIS_URL: &str = "PARTON_REDIS_URL";
/// The old name of [`ENV_REDIS_URL`], still read as its alias.
pub const ENV_REDIS_URL_FALLBACK: &str = "REDIS_URL";

const ADDR_NAMES: &[&str] = &[ENV_ADDR, ENV_ADDR_FALLBACK];
const TRUSTED_PROXIES_NAMES: &[&str] = &[ENV_TRUSTED_PROXIES, ENV_TRUSTED_PROXIES_FALLBACK];
const REDIS_URL_NAMES: &[&str] = &[ENV_REDIS_URL, ENV_REDIS_URL_FALLBACK];

/// The axum slice's settings. Every field is `None` when its variable is
/// unset (the builder's value, else the slice's default, applies).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AxumConfig {
    /// [`ENV_ADDR`] (alias [`ENV_ADDR_FALLBACK`]): `host:port`, for
    /// [`AxumSlice::from_env`](crate::AxumSlice::from_env) only.
    pub addr: Option<String>,
    /// [`ENV_TRUSTED_PROXIES`] (alias [`ENV_TRUSTED_PROXIES_FALLBACK`]).
    pub trusted_proxies: Option<Vec<Cidr>>,
    /// [`ENV_MAX_CONNECTIONS`], at most [`MAX_CONNECTIONS_LIMIT`].
    pub max_connections: Option<usize>,
    /// [`ENV_IDLE_TIMEOUT`], at most [`MAX_IDLE_TIMEOUT`]; zero: none.
    pub idle_timeout: Option<Duration>,
    /// [`ENV_REDIS_URL`] (alias [`ENV_REDIS_URL_FALLBACK`]); a [`Secret`]
    /// (the URL can carry a password).
    pub redis_url: Option<Secret<String>>,
}

impl AxumConfig {
    /// The section's name in errors.
    pub const NAME: &'static str = "axum";
}

/// The first of `names` that is set and not only whitespace (layer order,
/// then canonical before alias: [`Env::get_any`]).
pub(crate) fn first_set<'a>(env: &Env, names: &[&'a str]) -> Option<(&'a str, String)> {
    // a whitespace-only value counts as unset and falls through to the
    // next name (by layer, then canonical before alias: `Env::get_any`)
    let mut rest: Vec<&'a str> = names.to_vec();
    loop {
        match env.get_any(&rest) {
            Some((name, v)) if v.trim().is_empty() => rest.retain(|n| *n != name),
            Some((name, v)) => return Some((name, v.trim().to_string())),
            None => return None,
        }
    }
}

fn invalid(variable: &str, why: impl std::fmt::Display) -> SectionError {
    SectionError::variable(AxumConfig::NAME, variable, format!("{why}"))
}

const FIELDS: &[FieldInfo] = &[
    FieldInfo::new(AxumConfig::NAME, "addr", ENV_ADDR)
        .with_aliases(&[ENV_ADDR_FALLBACK])
        .with_default(DEFAULT_ADDR)
        .with_kind(ValueKind::Text)
        .with_doc("Where AxumSlice::from_env listens (host:port)."),
    FieldInfo::new(AxumConfig::NAME, "trusted_proxies", ENV_TRUSTED_PROXIES)
        .with_aliases(&[ENV_TRUSTED_PROXIES_FALLBACK])
        .with_kind(ValueKind::List)
        .with_separator(",")
        .with_doc("Proxies (CIDR blocks) whose X-Forwarded-For is believed; default none."),
    FieldInfo::new(AxumConfig::NAME, "max_connections", ENV_MAX_CONNECTIONS)
        .with_default("8192")
        .with_kind(ValueKind::Int)
        .with_doc("At most this many connections at once; 0: no limit."),
    FieldInfo::new(AxumConfig::NAME, "idle_timeout", ENV_IDLE_TIMEOUT)
        .with_default("75")
        .with_kind(ValueKind::Time)
        .with_doc("Close a connection with no request in flight after this long; 0: never."),
    FieldInfo::new(AxumConfig::NAME, "redis_url", ENV_REDIS_URL)
        .with_aliases(&[ENV_REDIS_URL_FALLBACK])
        .with_secret(true)
        .with_kind(ValueKind::Text)
        .with_doc("Sessions in Redis here (sessions_from_env); unset: in memory."),
];

impl FromEnv for AxumConfig {
    fn section_name() -> &'static str {
        Self::NAME
    }

    fn from_env(env: &Env) -> Result<Self, SectionError> {
        let mut c = AxumConfig::default();
        c.apply_env(env)?;
        Ok(c)
    }

    fn apply_env(&mut self, env: &Env) -> Result<(), SectionError> {
        self.apply(env, true)
    }

    fn fields() -> &'static [FieldInfo] {
        FIELDS
    }

    fn field_values(&self) -> Vec<FieldValue> {
        self.values()
    }
}

/// `names`, or with `aliases` off only its first (canonical) name.
fn names<'a>(names: &'a [&'a str], aliases: bool) -> &'a [&'a str] {
    if aliases {
        names
    } else {
        &names[..1]
    }
}

impl AxumConfig {
    /// Overwrite the fields whose variables are set in `env`; the old
    /// names too when `aliases` is on.
    fn apply(&mut self, env: &Env, aliases: bool) -> Result<(), SectionError> {
        if let Some((name, v)) = first_set(env, names(ADDR_NAMES, aliases)) {
            let v = v.trim();
            // `host:port` with a numeric port (the host may be a name, so it
            // is resolved when it is bound, at INITIALIZE)
            let ok = v
                .rsplit_once(':')
                .is_some_and(|(host, port)| !host.is_empty() && port.parse::<u16>().is_ok());
            if !ok {
                return Err(invalid(name, format!("`{v}` is not a `host:port` address")));
            }
            self.addr = Some(v.to_string());
        }
        if let Some((name, v)) = first_set(env, names(TRUSTED_PROXIES_NAMES, aliases)) {
            self.trusted_proxies = Some(Cidr::parse_list(&v).map_err(|e| invalid(name, e))?);
        }
        if let Some((name, v)) = first_set(env, &[ENV_MAX_CONNECTIONS]) {
            let n: usize = v.trim().parse().map_err(|_| {
                invalid(
                    name,
                    format!("`{}` is not a number of connections", v.trim()),
                )
            })?;
            if n > MAX_CONNECTIONS_LIMIT {
                return Err(invalid(
                    name,
                    format!("{n} connections is more than {MAX_CONNECTIONS_LIMIT}"),
                ));
            }
            self.max_connections = Some(n);
        }
        if let Some((name, v)) = first_set(env, &[ENV_IDLE_TIMEOUT]) {
            let t = Duration::parse_env(&v)
                .map_err(|why| invalid(name, format!("`{}` is not a duration: {why}", v.trim())))?;
            if t > MAX_IDLE_TIMEOUT {
                return Err(invalid(
                    name,
                    format!("{t:?} is longer than {MAX_IDLE_TIMEOUT:?}"),
                ));
            }
            self.idle_timeout = Some(t);
        }
        if let Some((_, v)) = first_set(env, names(REDIS_URL_NAMES, aliases)) {
            self.redis_url = Some(Secret::new(v.trim().to_string()));
        }
        Ok(())
    }

    /// In [`FIELDS`]' order; unset settings show their defaults (the Redis
    /// URL as `***`).
    fn values(&self) -> Vec<FieldValue> {
        vec![
            FieldValue::shown(Some(
                self.addr
                    .clone()
                    .unwrap_or_else(|| DEFAULT_ADDR.to_string()),
            )),
            FieldValue::shown(
                self.trusted_proxies
                    .as_ref()
                    .map(|t| t.iter().map(Cidr::to_string).collect::<Vec<_>>().join(",")),
            ),
            FieldValue::shown(Some(
                self.max_connections
                    .unwrap_or(DEFAULT_MAX_CONNECTIONS)
                    .to_string(),
            )),
            FieldValue::shown(Some(format_duration(
                self.idle_timeout.unwrap_or(DEFAULT_IDLE_TIMEOUT),
            ))),
            FieldValue::secret(self.redis_url.as_ref().map(|u| u.expose().clone())),
        ]
    }
}

/// [`AxumConfig`] read from the `PARTON_*` names only: the old names
/// (`ADDR`, `TRUSTED_PROXIES`, `REDIS_URL`) are neither read nor checked.
/// The section of an `AxumSlice` built with
/// [`parton_names_only`](crate::AxumSlice::parton_names_only), for an app
/// whose environment uses those generic names for something else.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AxumPartonConfig(pub AxumConfig);

impl AxumPartonConfig {
    /// The section's name in errors and reports.
    pub const NAME: &'static str = "axum (PARTON_* only)";
}

impl std::ops::Deref for AxumPartonConfig {
    type Target = AxumConfig;

    fn deref(&self) -> &AxumConfig {
        &self.0
    }
}

const PARTON_FIELDS: &[FieldInfo] = &[
    FieldInfo::new(AxumPartonConfig::NAME, "addr", ENV_ADDR)
        .with_default(DEFAULT_ADDR)
        .with_kind(ValueKind::Text)
        .with_doc("Where AxumSlice::from_env listens (host:port)."),
    FieldInfo::new(
        AxumPartonConfig::NAME,
        "trusted_proxies",
        ENV_TRUSTED_PROXIES,
    )
    .with_kind(ValueKind::List)
    .with_separator(",")
    .with_doc("Proxies (CIDR blocks) whose X-Forwarded-For is believed; default none."),
    FieldInfo::new(
        AxumPartonConfig::NAME,
        "max_connections",
        ENV_MAX_CONNECTIONS,
    )
    .with_default("8192")
    .with_kind(ValueKind::Int)
    .with_doc("At most this many connections at once; 0: no limit."),
    FieldInfo::new(AxumPartonConfig::NAME, "idle_timeout", ENV_IDLE_TIMEOUT)
        .with_default("75")
        .with_kind(ValueKind::Time)
        .with_doc("Close a connection with no request in flight after this long; 0: never."),
    FieldInfo::new(AxumPartonConfig::NAME, "redis_url", ENV_REDIS_URL)
        .with_secret(true)
        .with_kind(ValueKind::Text)
        .with_doc("Sessions in Redis here (sessions_from_env); unset: in memory."),
];

impl FromEnv for AxumPartonConfig {
    fn section_name() -> &'static str {
        Self::NAME
    }

    fn from_env(env: &Env) -> Result<Self, SectionError> {
        let mut c = AxumPartonConfig::default();
        c.apply_env(env)?;
        Ok(c)
    }

    fn apply_env(&mut self, env: &Env) -> Result<(), SectionError> {
        self.0.apply(env, false)
    }

    fn fields() -> &'static [FieldInfo] {
        PARTON_FIELDS
    }

    fn field_values(&self) -> Vec<FieldValue> {
        self.0.values()
    }
}

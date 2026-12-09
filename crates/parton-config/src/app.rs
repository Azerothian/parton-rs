//! [`AppConfig`]: the app-level settings every slice and app can read.

use std::fmt;
use std::sync::Arc;

use sandwich::config::{
    Env, EnvValue, FieldInfo, FieldValue, FromEnv, Secret, SectionError, ValueKind,
};
use sandwich::{Error, Loaf};

/// `PARTON_ENV`: the environment the app runs in.
pub const ENV_VAR: &str = "PARTON_ENV";
/// `PARTON_DEBUG`: debug mode (refused in production).
pub const DEBUG_VAR: &str = "PARTON_DEBUG";
/// `PARTON_URL`: the app's public base URL.
pub const URL_VAR: &str = "PARTON_URL";
/// `PARTON_SIGNING_KEY`: the app's signing key.
pub const SIGNING_KEY_VAR: &str = "PARTON_SIGNING_KEY";
/// The shortest signing key the built-in check accepts, in bytes.
pub const MIN_SIGNING_KEY_LEN: usize = 32;

/// The environment the app runs in (`PARTON_ENV`). Unset, it is
/// [`Environment::Production`], the strictest, so a forgotten variable never
/// loosens a deployment.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum Environment {
    /// A developer's machine (`local`).
    Local,
    /// A pre-production deployment (`staging`).
    Staging,
    /// A production deployment (`production`, the default).
    #[default]
    Production,
    /// A test run (`testing`).
    Testing,
}

impl Environment {
    /// Every environment, in the order the docs list them.
    pub const ALL: [Environment; 4] = [
        Environment::Local,
        Environment::Staging,
        Environment::Production,
        Environment::Testing,
    ];

    /// The value `PARTON_ENV` takes for it.
    pub fn as_str(self) -> &'static str {
        match self {
            Environment::Local => "local",
            Environment::Staging => "staging",
            Environment::Production => "production",
            Environment::Testing => "testing",
        }
    }

    /// Production: a check's [`Severity::Refuse`](crate::Severity::Refuse)
    /// fails the start.
    pub fn is_production(self) -> bool {
        self == Environment::Production
    }

    pub fn is_staging(self) -> bool {
        self == Environment::Staging
    }

    pub fn is_local(self) -> bool {
        self == Environment::Local
    }

    pub fn is_testing(self) -> bool {
        self == Environment::Testing
    }
}

impl fmt::Display for Environment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// `local`, `staging`, `production` or `testing`, any case, surrounding
/// whitespace ignored.
impl EnvValue for Environment {
    fn parse_env(s: &str) -> Result<Self, String> {
        let s = s.trim().to_ascii_lowercase();
        Environment::ALL
            .into_iter()
            .find(|e| e.as_str() == s)
            .ok_or_else(|| "expected `local`, `staging`, `production` or `testing`".into())
    }
}

/// An absolute `http://` or `https://` URL (`PARTON_URL`).
fn parse_url(s: &str) -> Result<String, String> {
    let s = s.trim();
    let rest = s
        .strip_prefix("https://")
        .or_else(|| s.strip_prefix("http://"));
    match rest {
        Some(host) if !host.is_empty() && !host.starts_with('/') => Ok(s.to_string()),
        _ => Err("expected an absolute http:// or https:// URL".into()),
    }
}

/// The app-level settings, a sandwich config section read through the jam
/// (`Jam::with_env`, `Jam::configure`). A variable that is unset, empty or
/// only whitespace is unset; a bad value is a [`SectionError`] naming the
/// variable (never a secret's value).
///
/// Read it with [`AppConfig::of`] (`loaf.section::<AppConfig>()`), or take a
/// `Section<AppConfig>` handler parameter. A slice that needs it declares it
/// (`#[slice(sections(AppConfig))]`), so a bad `PARTON_ENV` fails that slice
/// at load.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AppConfig {
    /// `PARTON_ENV` (default [`Environment::Production`]).
    pub env: Environment,
    /// `PARTON_DEBUG` (default `false`; refused in production).
    pub debug: bool,
    /// `PARTON_URL`: the app's public base URL, when the app has one.
    pub url: Option<String>,
    /// `PARTON_SIGNING_KEY`: optional here; a slice that signs requires it
    /// itself. The built-in check refuses one under
    /// [`MIN_SIGNING_KEY_LEN`] bytes.
    pub signing_key: Option<Secret<String>>,
}

impl AppConfig {
    /// The section's name in errors.
    pub const NAME: &'static str = "parton";

    /// The jam's `AppConfig` (read once, then cached on the loaf).
    pub fn of(loaf: &Loaf) -> Result<Arc<AppConfig>, Error> {
        loaf.section::<AppConfig>()
    }

    /// Debug mode: `PARTON_DEBUG` on and not in production. (Production with
    /// `PARTON_DEBUG` on never starts once checks are enforced; this is
    /// `false` there regardless, so nothing leaks before that.)
    pub fn debug_enabled(&self) -> bool {
        self.debug && !self.env.is_production()
    }
}

/// Read `variable`: `Ok(None)` when unset, empty or only whitespace.
fn read<T: EnvValue>(env: &Env, variable: &str) -> Result<Option<T>, SectionError> {
    match env.get(variable) {
        Some(raw) if !raw.trim().is_empty() => {
            sandwich::config::parse(AppConfig::NAME, variable, &raw).map(Some)
        }
        _ => Ok(None),
    }
}

/// [`AppConfig`]'s fields, for `config show` / `config example`.
const FIELDS: &[FieldInfo] = &[
    FieldInfo::new(AppConfig::NAME, "env", ENV_VAR)
        .with_default("production")
        .with_kind(ValueKind::Custom)
        .with_doc(
            "The environment: `local`, `staging`, `production` or `testing`. Unset is\n\
             production, where the startup checks refuse unsafe settings.",
        ),
    FieldInfo::new(AppConfig::NAME, "debug", DEBUG_VAR)
        .with_default("false")
        .with_kind(ValueKind::Bool)
        .with_doc("Debug mode. Refused in production."),
    FieldInfo::new(AppConfig::NAME, "url", URL_VAR)
        // shown as `***`: a URL can carry credentials
        .with_secret(true)
        .with_kind(ValueKind::Text)
        .with_doc(
            "The app's public base URL (`https://app.example`). Reports show it as `***`:\n\
             a URL can carry credentials.",
        ),
    FieldInfo::new(AppConfig::NAME, "signing_key", SIGNING_KEY_VAR)
        .with_secret(true)
        .with_kind(ValueKind::Text)
        .with_doc("The app's signing key: 32 bytes or more of random text."),
];

impl FromEnv for AppConfig {
    fn section_name() -> &'static str {
        Self::NAME
    }

    fn fields() -> &'static [FieldInfo] {
        FIELDS
    }

    fn field_values(&self) -> Vec<FieldValue> {
        vec![
            FieldValue::shown(Some(self.env.to_string())),
            FieldValue::shown(Some(self.debug.to_string())),
            FieldValue::secret(self.url.clone()),
            FieldValue::secret(self.signing_key.as_ref().map(|k| k.expose().clone())),
        ]
    }

    fn from_env(env: &Env) -> Result<Self, SectionError> {
        let mut c = AppConfig::default();
        c.apply_env(env)?;
        Ok(c)
    }

    fn apply_env(&mut self, env: &Env) -> Result<(), SectionError> {
        if let Some(v) = read(env, ENV_VAR)? {
            self.env = v;
        }
        if let Some(v) = read(env, DEBUG_VAR)? {
            self.debug = v;
        }
        if let Some(raw) = read::<String>(env, URL_VAR)? {
            // the value is never printed: a URL can carry credentials
            let url = parse_url(&raw).map_err(|why| {
                SectionError::variable(Self::NAME, URL_VAR, format!("has an invalid value: {why}"))
            })?;
            self.url = Some(url);
        }
        if let Some(v) = read::<Secret<String>>(env, SIGNING_KEY_VAR)? {
            self.signing_key = Some(v);
        }
        Ok(())
    }
}

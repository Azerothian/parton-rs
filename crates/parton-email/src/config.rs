//! [`EmailConfig`]: the email slice's settings, a sandwich config section
//! read through the jam (`Jam::with_env`, `Jam::configure`). A variable that
//! is unset, empty or only whitespace is unset; a bad value fails the slice
//! at load, naming the variable (never the password).

use std::net::IpAddr;
use std::path::PathBuf;

use sandwich::config::{
    Env, EnvValue, FieldInfo, FieldValue, FromEnv, Secret, SectionError, ValueKind,
};
use sandwich::Error;

use crate::smtp::{SmtpConfig, SmtpSecurity};

/// `PARTON_SMTP_HOST` (alias `SMTP_HOST`).
pub const SMTP_HOST_VAR: &str = "PARTON_SMTP_HOST";
/// `PARTON_SMTP_PORT` (alias `SMTP_PORT`).
pub const SMTP_PORT_VAR: &str = "PARTON_SMTP_PORT";
/// `PARTON_SMTP_SECURITY` (alias `SMTP_SECURITY`).
pub const SMTP_SECURITY_VAR: &str = "PARTON_SMTP_SECURITY";
/// `PARTON_SMTP_USERNAME` (alias `SMTP_USERNAME`).
pub const SMTP_USERNAME_VAR: &str = "PARTON_SMTP_USERNAME";
/// `PARTON_SMTP_PASSWORD` (alias `SMTP_PASSWORD`).
pub const SMTP_PASSWORD_VAR: &str = "PARTON_SMTP_PASSWORD";
/// `PARTON_EMAIL_FROM` (alias `EMAIL_FROM`).
pub const EMAIL_FROM_VAR: &str = "PARTON_EMAIL_FROM";
/// `PARTON_EMAIL_TEMPLATES` (alias `EMAIL_TEMPLATES`).
pub const EMAIL_TEMPLATES_VAR: &str = "PARTON_EMAIL_TEMPLATES";

const HOST: &[&str] = &[SMTP_HOST_VAR, "SMTP_HOST"];
const PORT: &[&str] = &[SMTP_PORT_VAR, "SMTP_PORT"];
const SECURITY: &[&str] = &[SMTP_SECURITY_VAR, "SMTP_SECURITY"];
const USERNAME: &[&str] = &[SMTP_USERNAME_VAR, "SMTP_USERNAME"];
const PASSWORD: &[&str] = &[SMTP_PASSWORD_VAR, "SMTP_PASSWORD"];
const FROM: &[&str] = &[EMAIL_FROM_VAR, "EMAIL_FROM"];
const TEMPLATES: &[&str] = &[EMAIL_TEMPLATES_VAR, "EMAIL_TEMPLATES"];

/// `none`, `starttls` or `tls`, any case.
impl EnvValue for SmtpSecurity {
    fn parse_env(s: &str) -> Result<Self, String> {
        match s.trim().to_ascii_lowercase().as_str() {
            "none" => Ok(SmtpSecurity::None),
            "starttls" => Ok(SmtpSecurity::StartTls),
            "tls" => Ok(SmtpSecurity::Tls),
            _ => Err("expected `none`, `starttls` or `tls`".into()),
        }
    }

    fn to_env(&self) -> Option<String> {
        Some(
            match self {
                SmtpSecurity::None => "none",
                SmtpSecurity::StartTls => "starttls",
                SmtpSecurity::Tls => "tls",
            }
            .into(),
        )
    }
}

/// The first of `names` set to something other than whitespace (layer
/// order, then canonical before alias), parsed.
pub(crate) fn read<T: EnvValue>(
    env: &Env,
    section: &'static str,
    names: &[&str],
) -> Result<Option<T>, SectionError> {
    let mut rest = names.to_vec();
    while let Some((name, raw)) = env.get_any(&rest) {
        if !raw.trim().is_empty() {
            return sandwich::config::parse(section, name, &raw).map(Some);
        }
        rest.retain(|n| *n != name);
    }
    Ok(None)
}

/// A host on this machine: `localhost`, `127.0.0.0/8` or `::1`. Plain
/// connections to it never cross a network.
pub(crate) fn is_local_host(host: &str) -> bool {
    let host = host.trim().trim_start_matches('[').trim_end_matches(']');
    host.eq_ignore_ascii_case("localhost")
        || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

/// The email slice's settings. Every field is optional: the slice is often
/// configured in code ([`EmailSlice::smtp`](crate::EmailSlice::smtp)), and
/// [`EmailSlice::new`](crate::EmailSlice::new) never reads them.
/// [`EmailSlice::from_env`](crate::EmailSlice::from_env) and
/// [`SmtpConfig::from_env`] do.
///
/// [`EmailSlice`](crate::EmailSlice) declares this section, so every field
/// is checked when the jam loads (a bad `PARTON_SMTP_PORT` fails the slice
/// even when the app configures SMTP in code).
///
/// | Variable | Alias | Field |
/// |---|---|---|
/// | `PARTON_SMTP_HOST` | `SMTP_HOST` | `smtp_host` |
/// | `PARTON_SMTP_PORT` | `SMTP_PORT` | `smtp_port` (default by security: 25, 587, 465) |
/// | `PARTON_SMTP_SECURITY` | `SMTP_SECURITY` | `none`, `starttls` (default), `tls` |
/// | `PARTON_SMTP_USERNAME` | `SMTP_USERNAME` | `smtp_username` |
/// | `PARTON_SMTP_PASSWORD` | `SMTP_PASSWORD` | `smtp_password` (`Secret`) |
/// | `PARTON_EMAIL_FROM` | `EMAIL_FROM` | `from` (required with a host) |
/// | `PARTON_EMAIL_TEMPLATES` | `EMAIL_TEMPLATES` | `templates`: a directory to seed |
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EmailConfig {
    pub smtp_host: Option<String>,
    pub smtp_port: Option<u16>,
    pub smtp_security: Option<SmtpSecurity>,
    pub smtp_username: Option<String>,
    pub smtp_password: Option<Secret<String>>,
    pub from: Option<String>,
    pub templates: Option<PathBuf>,
}

impl EmailConfig {
    /// The section's name in errors.
    pub const NAME: &'static str = "email";

    /// The SMTP server these settings name: `None` without a host; an error
    /// when the host is set without `PARTON_EMAIL_FROM`, or the From
    /// address is not valid.
    pub fn smtp(&self) -> Result<Option<SmtpConfig>, Error> {
        let Some(host) = &self.smtp_host else {
            return Ok(None);
        };
        let from = self
            .from
            .clone()
            .ok_or_else(|| Error::msg(format!("{EMAIL_FROM_VAR} is not set")))?;
        let mut c = SmtpConfig::new(host.clone(), from);
        c.port = self.smtp_port;
        c.security = self.smtp_security.unwrap_or_default();
        c.username = self.smtp_username.clone();
        c.password = self.smtp_password.as_ref().map(|p| p.expose().clone());
        c.sender()?;
        Ok(Some(c))
    }
}

const FIELDS: &[FieldInfo] = &[
    FieldInfo::new(EmailConfig::NAME, "smtp_host", SMTP_HOST_VAR)
        .with_aliases(&["SMTP_HOST"])
        .with_kind(ValueKind::Text)
        .with_doc("The SMTP server (EmailSlice::from_env sends through it when set)."),
    FieldInfo::new(EmailConfig::NAME, "smtp_port", SMTP_PORT_VAR)
        .with_aliases(&["SMTP_PORT"])
        .with_kind(ValueKind::Int)
        .with_doc("The SMTP port; default 25 (none), 587 (starttls), 465 (tls)."),
    FieldInfo::new(EmailConfig::NAME, "smtp_security", SMTP_SECURITY_VAR)
        .with_aliases(&["SMTP_SECURITY"])
        .with_default("starttls")
        .with_doc("none, starttls or tls (none is refused in production to a non-local host)."),
    FieldInfo::new(EmailConfig::NAME, "smtp_username", SMTP_USERNAME_VAR)
        .with_aliases(&["SMTP_USERNAME"])
        .with_kind(ValueKind::Text)
        .with_doc("The SMTP user."),
    FieldInfo::new(EmailConfig::NAME, "smtp_password", SMTP_PASSWORD_VAR)
        .with_aliases(&["SMTP_PASSWORD"])
        .with_kind(ValueKind::Text)
        .with_secret(true)
        .with_doc("The SMTP password."),
    FieldInfo::new(EmailConfig::NAME, "from", EMAIL_FROM_VAR)
        .with_aliases(&["EMAIL_FROM"])
        .with_kind(ValueKind::Text)
        .with_doc("The From mailbox (`App <noreply@example.com>`); required with a host."),
    FieldInfo::new(EmailConfig::NAME, "templates", EMAIL_TEMPLATES_VAR)
        .with_aliases(&["EMAIL_TEMPLATES"])
        .with_kind(ValueKind::Text)
        .with_doc("A directory of templates seeded on start (EmailSlice::from_env)."),
];

impl FromEnv for EmailConfig {
    fn section_name() -> &'static str {
        Self::NAME
    }

    fn from_env(env: &Env) -> Result<Self, SectionError> {
        let mut c = EmailConfig::default();
        c.apply_env(env)?;
        Ok(c)
    }

    fn apply_env(&mut self, env: &Env) -> Result<(), SectionError> {
        let n = Self::NAME;
        if let Some(v) = read(env, n, HOST)? {
            self.smtp_host = Some(v);
        }
        if let Some(v) = read(env, n, PORT)? {
            self.smtp_port = Some(v);
        }
        if let Some(v) = read(env, n, SECURITY)? {
            self.smtp_security = Some(v);
        }
        if let Some(v) = read(env, n, USERNAME)? {
            self.smtp_username = Some(v);
        }
        if let Some(v) = read(env, n, PASSWORD)? {
            self.smtp_password = Some(v);
        }
        if let Some(v) = read(env, n, FROM)? {
            self.from = Some(v);
        }
        if let Some(v) = read(env, n, TEMPLATES)? {
            self.templates = Some(v);
        }
        Ok(())
    }

    fn fields() -> &'static [FieldInfo] {
        FIELDS
    }

    fn field_values(&self) -> Vec<FieldValue> {
        vec![
            FieldValue::shown(self.smtp_host.clone()),
            FieldValue::shown(self.smtp_port.map(|p| p.to_string())),
            FieldValue::shown(self.smtp_security.and_then(|s| s.to_env())),
            FieldValue::shown(self.smtp_username.clone()),
            FieldValue::secret(self.smtp_password.as_ref().map(|p| p.expose().clone())),
            FieldValue::shown(self.from.clone()),
            FieldValue::shown(self.templates.as_ref().map(|p| p.display().to_string())),
        ]
    }

    fn check(env: &Env) -> Vec<SectionError> {
        let n = Self::NAME;
        let mut errors = Vec::new();
        let mut push = |r: Result<(), SectionError>| {
            if let Err(e) = r {
                errors.push(e);
            }
        };
        push(read::<String>(env, n, HOST).map(drop));
        push(read::<u16>(env, n, PORT).map(drop));
        push(read::<SmtpSecurity>(env, n, SECURITY).map(drop));
        push(read::<String>(env, n, USERNAME).map(drop));
        push(read::<Secret<String>>(env, n, PASSWORD).map(drop));
        push(read::<String>(env, n, FROM).map(drop));
        push(read::<PathBuf>(env, n, TEMPLATES).map(drop));
        errors
    }
}

#[cfg(test)]
mod tests {
    use super::is_local_host;

    #[test]
    fn local_hosts() {
        for h in [
            "localhost",
            "LOCALHOST",
            "127.0.0.1",
            "127.1.2.3",
            "::1",
            "[::1]",
        ] {
            assert!(is_local_host(h), "{h}");
        }
        for h in [
            "mail.example.com",
            "10.0.0.1",
            "0.0.0.0",
            "localhost.example.com",
            "::",
        ] {
            assert!(!is_local_host(h), "{h}");
        }
    }
}

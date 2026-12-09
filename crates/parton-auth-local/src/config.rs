//! [`AuthLocalConfig`]: the local login's settings, a sandwich config
//! section read through the jam (`Jam::with_env`, `Jam::configure`). A
//! variable that is unset, empty or only whitespace is unset; a bad value
//! fails the slice at load, naming the variable (not the value: a URL can
//! carry credentials).

use std::net::IpAddr;

use sandwich::config::{Env, FieldInfo, FieldValue, FromEnv, SectionError, ValueKind};

/// `PARTON_RESET_URL` (alias `RESET_URL`).
pub const RESET_URL_VAR: &str = "PARTON_RESET_URL";

const RESET_URL: &[&str] = &[RESET_URL_VAR, "RESET_URL"];

/// The local login's settings.
/// [`AuthLocalSlice::new`](crate::AuthLocalSlice::new) never reads them;
/// [`AuthLocalSlice::from_env`](crate::AuthLocalSlice::from_env) does.
///
/// The slice does not declare it: only `from_env` reads it, on `LOAD`, where
/// a bad URL fails the load; `new()` never reads or validates it. The URL is
/// shown with any user and password (`user:pass@`) redacted.
///
/// | Variable | Alias | Field |
/// |---|---|---|
/// | `PARTON_RESET_URL` | `RESET_URL` | `reset_url`: the page that takes a reset token (an absolute `http(s)://` URL) |
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AuthLocalConfig {
    pub reset_url: Option<String>,
}

impl AuthLocalConfig {
    /// The section's name in errors.
    pub const NAME: &'static str = crate::NAME;
}

/// An absolute `http://` or `https://` URL with a host.
fn parse_url(s: &str) -> Result<String, String> {
    let s = s.trim();
    match url::Url::parse(s) {
        Ok(u) if matches!(u.scheme(), "http" | "https") && u.host().is_some() => Ok(s.to_string()),
        _ => Err("expected an absolute http:// or https:// URL".into()),
    }
}

/// `s` with any user and password (`user:pass@`) replaced by `***`, for
/// errors and reports: a URL can carry credentials.
pub fn redact_url(s: &str) -> String {
    let s = s.trim();
    match url::Url::parse(s) {
        Ok(mut u) if u.has_authority() => {
            if !u.username().is_empty() || u.password().is_some() {
                let _ = u.set_password(None);
                let _ = u.set_username("***");
            }
            u.to_string()
        }
        // not a URL with a host (`ann:pw@host/r` parses as scheme `ann`):
        // whatever comes before an `@` may be credentials
        _ => match s.rfind('@') {
            Some(i) => format!("***{}", &s[i..]),
            None => s.to_string(),
        },
    }
}

/// A reset link that is not `https://` and leads off this machine (not
/// `localhost`, `127.0.0.0/8` or `::1`).
pub(crate) fn is_insecure_link(link: &str) -> bool {
    let Ok(url) = url::Url::parse(link.trim()) else {
        return false;
    };
    if url.scheme() == "https" {
        return false;
    }
    match url.host() {
        Some(url::Host::Domain(d)) => !d.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(ip)) => !IpAddr::V4(ip).is_loopback(),
        Some(url::Host::Ipv6(ip)) => !IpAddr::V6(ip).is_loopback(),
        None => true,
    }
}

const FIELDS: &[FieldInfo] = &[
    FieldInfo::new(AuthLocalConfig::NAME, "reset_url", RESET_URL_VAR)
        .with_aliases(&["RESET_URL"])
        .with_kind(ValueKind::Text)
        .with_doc(
            "The page that takes a password-reset token (AuthLocalSlice::from_env); \
         not https to a non-local host is refused in production.",
        ),
];

impl FromEnv for AuthLocalConfig {
    fn section_name() -> &'static str {
        Self::NAME
    }

    fn from_env(env: &Env) -> Result<Self, SectionError> {
        let mut c = AuthLocalConfig::default();
        c.apply_env(env)?;
        Ok(c)
    }

    fn apply_env(&mut self, env: &Env) -> Result<(), SectionError> {
        let mut rest = RESET_URL.to_vec();
        while let Some((name, raw)) = env.get_any(&rest) {
            if !raw.trim().is_empty() {
                // shown redacted: a URL can carry credentials
                let url = parse_url(&raw).map_err(|why| {
                    SectionError::variable(
                        Self::NAME,
                        name,
                        format!("has an invalid value {:?}: {why}", redact_url(&raw)),
                    )
                })?;
                self.reset_url = Some(url);
                break;
            }
            rest.retain(|n| *n != name);
        }
        Ok(())
    }

    fn fields() -> &'static [FieldInfo] {
        FIELDS
    }

    fn field_values(&self) -> Vec<FieldValue> {
        vec![FieldValue::shown(self.reset_url.as_deref().map(redact_url))]
    }
}

#[cfg(test)]
mod tests {
    use super::{is_insecure_link, redact_url};

    #[test]
    fn credentials_are_redacted() {
        assert_eq!(
            redact_url("https://ann:s3cret@app.example.com/reset"),
            "https://***@app.example.com/reset"
        );
        assert_eq!(
            redact_url("https://app.example.com/reset"),
            "https://app.example.com/reset"
        );
        assert_eq!(
            redact_url("ann:s3cret@app.example.com/r"),
            "***@app.example.com/r"
        );
        assert_eq!(redact_url("/reset"), "/reset");
    }

    #[test]
    fn insecure_links() {
        for u in ["http://app.example.com/reset", "http://10.0.0.1/r"] {
            assert!(is_insecure_link(u), "{u}");
        }
        for u in [
            "https://app.example.com/reset",
            "http://localhost:5173/reset",
            "http://127.0.0.1/reset",
            "http://[::1]/reset",
        ] {
            assert!(!is_insecure_link(u), "{u}");
        }
    }
}

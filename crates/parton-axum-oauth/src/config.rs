//! [`OidcConfig`]: the OIDC client's settings from the environment, a
//! sandwich config section read through the jam (`Jam::with_env`,
//! `Jam::configure`) and checked at load: a bad value fails the slice in the
//! `LoadReport`, never a panic. A variable that is unset, empty or only
//! whitespace is unset. [`OAuthSlice::from_env`](crate::OAuthSlice::from_env)
//! builds its provider from it; [`OAuthSlice::new`](crate::OAuthSlice::new),
//! [`client_secret`](crate::OAuthSlice::client_secret) and
//! [`login`](crate::OAuthSlice::login) beat it.

use sandwich::config::{Env, FieldInfo, FieldValue, FromEnv, SectionError, ValueKind};
use sandwich::Secret;
use url::{Host, Url};

/// `PARTON_OIDC_ISSUER`: the provider's issuer URL.
pub const ENV_ISSUER: &str = "PARTON_OIDC_ISSUER";
/// `PARTON_OIDC_CLIENT_ID`: the client id.
pub const ENV_CLIENT_ID: &str = "PARTON_OIDC_CLIENT_ID";
/// `PARTON_OIDC_CLIENT_SECRET`: the client secret (a confidential client).
pub const ENV_CLIENT_SECRET: &str = "PARTON_OIDC_CLIENT_SECRET";
/// `PARTON_OIDC_REDIRECT`: the absolute callback URL; set, it enables the
/// browser login.
pub const ENV_REDIRECT: &str = "PARTON_OIDC_REDIRECT";

pub(crate) const ISSUER_NAMES: &[&str] = &[ENV_ISSUER, "OIDC_ISSUER"];
pub(crate) const CLIENT_ID_NAMES: &[&str] = &[ENV_CLIENT_ID, "OIDC_CLIENT_ID"];
const CLIENT_SECRET_NAMES: &[&str] = &[ENV_CLIENT_SECRET, "OIDC_CLIENT_SECRET"];
const REDIRECT_NAMES: &[&str] = &[ENV_REDIRECT, "OIDC_REDIRECT"];

/// The OIDC client's settings. Each is `None` when its variable (and its
/// old `OIDC_*` alias) is unset.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OidcConfig {
    /// [`ENV_ISSUER`] (alias `OIDC_ISSUER`): an absolute http(s) URL.
    pub issuer: Option<String>,
    /// [`ENV_CLIENT_ID`] (alias `OIDC_CLIENT_ID`).
    pub client_id: Option<String>,
    /// [`ENV_CLIENT_SECRET`] (alias `OIDC_CLIENT_SECRET`), never printed.
    pub client_secret: Option<Secret<String>>,
    /// [`ENV_REDIRECT`] (alias `OIDC_REDIRECT`): an absolute http(s) URL.
    pub redirect: Option<Url>,
}

impl OidcConfig {
    /// The section's name in errors.
    pub const NAME: &'static str = "axum-oauth";

    /// Whether OIDC is configured: the issuer is set (an app adds
    /// [`OAuthSlice::from_env`](crate::OAuthSlice::from_env) only then).
    pub fn is_configured(&self) -> bool {
        self.issuer.is_some()
    }
}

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

/// An absolute `http(s)` URL with a host.
pub(crate) fn http_url(s: &str) -> Result<Url, String> {
    match Url::parse(s) {
        Ok(u) if matches!(u.scheme(), "http" | "https") && u.host().is_some() => Ok(u),
        _ => Err("expected an absolute http:// or https:// URL".into()),
    }
}

fn url_setting(env: &Env, names: &[&str]) -> Result<Option<Url>, SectionError> {
    match first_set(env, names) {
        None => Ok(None),
        Some((name, v)) => http_url(&v).map(Some).map_err(|why| {
            SectionError::variable(OidcConfig::NAME, name, format!("`{v}` is not valid: {why}"))
        }),
    }
}

/// Whether `url` is plain `http` to a host other than this machine
/// (`localhost`, `*.localhost`, a loopback address).
pub(crate) fn plain_http_off_machine(url: &Url) -> bool {
    if url.scheme() != "http" {
        return false;
    }
    match url.host() {
        Some(Host::Domain(d)) => {
            let d = d.trim_end_matches('.').to_ascii_lowercase();
            d != "localhost" && !d.ends_with(".localhost")
        }
        Some(Host::Ipv4(ip)) => !ip.is_loopback(),
        Some(Host::Ipv6(ip)) => !ip.is_loopback(),
        None => false,
    }
}

const FIELDS: &[FieldInfo] = &[
    FieldInfo::new(OidcConfig::NAME, "issuer", ENV_ISSUER)
        .with_aliases(&["OIDC_ISSUER"])
        .with_kind(ValueKind::Text)
        .with_doc("The OpenID provider's issuer URL (OAuthSlice::from_env requires it)."),
    FieldInfo::new(OidcConfig::NAME, "client_id", ENV_CLIENT_ID)
        .with_aliases(&["OIDC_CLIENT_ID"])
        .with_kind(ValueKind::Text)
        .with_doc("The client id (OAuthSlice::from_env requires it)."),
    FieldInfo::new(OidcConfig::NAME, "client_secret", ENV_CLIENT_SECRET)
        .with_aliases(&["OIDC_CLIENT_SECRET"])
        .with_secret(true)
        .with_kind(ValueKind::Text)
        .with_doc("The client secret, for a confidential client."),
    FieldInfo::new(OidcConfig::NAME, "redirect", ENV_REDIRECT)
        .with_aliases(&["OIDC_REDIRECT"])
        .with_kind(ValueKind::Text)
        .with_doc("The absolute login callback URL; set, it enables the browser login."),
];

impl FromEnv for OidcConfig {
    fn section_name() -> &'static str {
        Self::NAME
    }

    fn from_env(env: &Env) -> Result<Self, SectionError> {
        let mut c = OidcConfig::default();
        c.apply_env(env)?;
        Ok(c)
    }

    fn apply_env(&mut self, env: &Env) -> Result<(), SectionError> {
        if let Some((name, v)) = first_set(env, ISSUER_NAMES) {
            // kept as written (trimmed): the issuer is compared with the
            // token's `iss` byte for byte, so `Url`'s normalising (a trailing
            // `/`) must not apply
            http_url(&v).map_err(|why| {
                SectionError::variable(Self::NAME, name, format!("`{v}` is not valid: {why}"))
            })?;
            self.issuer = Some(v);
        }
        if let Some((_, v)) = first_set(env, CLIENT_ID_NAMES) {
            self.client_id = Some(v);
        }
        if let Some((_, v)) = first_set(env, CLIENT_SECRET_NAMES) {
            self.client_secret = Some(Secret::new(v));
        }
        if let Some(u) = url_setting(env, REDIRECT_NAMES)? {
            self.redirect = Some(u);
        }
        Ok(())
    }

    fn fields() -> &'static [FieldInfo] {
        FIELDS
    }

    /// In [`FIELDS`]' order; the client secret as `***`.
    fn field_values(&self) -> Vec<FieldValue> {
        vec![
            FieldValue::shown(self.issuer.clone()),
            FieldValue::shown(self.client_id.clone()),
            FieldValue::secret(self.client_secret.as_ref().map(|s| s.expose().clone())),
            FieldValue::shown(self.redirect.as_ref().map(|u| u.to_string())),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_http_is_only_flagged_off_this_machine() {
        for (url, flagged) in [
            ("http://auth.example/realms/main", true),
            ("http://10.0.0.5:8080/cb", true),
            ("https://auth.example", false),
            ("http://localhost:8080/cb", false),
            ("http://app.localhost/cb", false),
            ("http://127.0.0.1:9000", false),
            ("http://[::1]:9000", false),
        ] {
            assert_eq!(
                plain_http_off_machine(&Url::parse(url).unwrap()),
                flagged,
                "{url}"
            );
        }
    }
}

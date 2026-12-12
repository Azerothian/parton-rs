//! # parton-cors
//!
//! The TS `cors` module: a [`CorsSlice`] that wraps the whole axum app
//! (every route, whichever slice added it) in a tower-http [`CorsLayer`],
//! through `parton-axum`'s [`HTTP_LAYERS`].
//!
//! - **Origins are an exact list**, compared byte for byte with the request's
//!   `Origin` (`https://app.example.com`, scheme and port included). The
//!   default is no origin: cross-origin requests get no CORS headers, so the
//!   browser refuses them. `"*"` allows any origin. A request from an origin
//!   that is not allowed gets no `access-control-*` header at all (tower-http
//!   would still send the allowed methods, headers and credentials on a
//!   preflight).
//! - **Credentials are never combined with a wildcard** (origin, method or
//!   header `"*"`): the browser would refuse it anyway, and an app that asks
//!   for it has a configuration bug. Building the layer then fails with an
//!   [`Error`], which fails `loaf.start()`.
//! - **Methods** default to `GET, HEAD, PUT, PATCH, POST, DELETE`.
//!   **Headers**: an empty list (the default) allows the headers the
//!   preflight asks for (`Access-Control-Request-Headers`), like the npm
//!   `cors` package.
//! - [`CORS_CONFIGURE`] is a waterfall run on `READY`, just before the layer
//!   is built: other slices can add origins (or anything else) to the
//!   options. The rules above are checked on its result.
//!
//! ## From the environment
//!
//! [`CorsSlice::from_env`] reads [`CorsConfig`], a sandwich config section
//! read through the jam at `LOAD` (a bad value fails the load; unset, empty
//! or only whitespace is unset). [`CorsSlice::new`] and
//! [`CorsSlice::with_options`] never read the environment:
//!
//! | Variable | Alias | |
//! |---|---|---|
//! | `PARTON_CORS_ORIGINS` | `CORS_ORIGINS` | comma-separated origins, used when the builder added none |
//! | `PARTON_CORS_CREDENTIALS` | | `true` / `false`, when the builder did not call [`CorsSlice::credentials`] |
//!
//! On a [`CorsSlice::from_env`] slice, [`CorsSlice::origin`] replaces the
//! variable's list (it is not added to it) and [`CorsSlice::credentials`]
//! beats `PARTON_CORS_CREDENTIALS`. Credentials with a wildcard are also a
//! production check ([`parton_config`]): refused in production, a warning
//! elsewhere (and the layer still fails `start()` in every environment).
//!
//! The layer is added where the slice sits in the [`HTTP_LAYERS`] chain: the
//! first slice there is the innermost layer. Add `CorsSlice` after slices
//! whose layers refuse requests (authentication), so a preflight is answered
//! before reaching them.
//!
//! ```no_run
//! use parton_axum::AxumSlice;
//! use parton_cors::CorsSlice;
//! # async fn run() -> Result<(), sandwich::Error> {
//! let (loaf, _) = sandwich::Jam::new("app")
//!     .slice(AxumSlice::bind("0.0.0.0:3000"))
//!     .slice(CorsSlice::new().origin("https://app.example.com").credentials(true))
//!     .load()
//!     .await?;
//! loaf.start().await
//! # }
//! ```

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use axum::extract::Request;
use axum::http::header::ACCESS_CONTROL_ALLOW_ORIGIN;
use axum::http::{HeaderName, HeaderValue, Method};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::Router;
use parton_axum::{AxumSlice, HTTP_LAYERS};
use sandwich::config::{Env, FieldInfo, FieldValue, FromEnv, SectionError, ValueKind};
use sandwich::{events, slice, Error, Event, Loaf};
use tower_http::cors::{AllowHeaders, AllowMethods, AllowOrigin, Any};

pub use tower_http::cors::CorsLayer;

/// The slice name.
pub const NAME: &str = "cors";

/// Waterfall, on `READY` before the layer is built: adjust the options
/// (typically push to [`CorsOptions::origins`]) and return them.
pub const CORS_CONFIGURE: Event<CorsOptions> = Event::new("cors:configure");

/// The wildcard: any origin, method or header.
pub const WILDCARD: &str = "*";

/// What the layer allows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CorsOptions {
    /// Exact origins (`https://app.example.com`), or `"*"` for any. Empty:
    /// no cross-origin request is allowed.
    pub origins: Vec<String>,
    /// Allowed methods, or `"*"` for any.
    pub methods: Vec<String>,
    /// Allowed request headers, or `"*"` for any. Empty: whatever the
    /// preflight asks for.
    pub headers: Vec<String>,
    /// Response headers the page may read (`Access-Control-Expose-Headers`).
    pub expose_headers: Vec<String>,
    /// `Access-Control-Allow-Credentials: true` (cookies, `Authorization`).
    pub credentials: bool,
    /// How long the browser may cache a preflight answer.
    pub max_age: Option<Duration>,
}

impl Default for CorsOptions {
    fn default() -> Self {
        CorsOptions {
            origins: Vec::new(),
            methods: ["GET", "HEAD", "PUT", "PATCH", "POST", "DELETE"]
                .map(String::from)
                .to_vec(),
            headers: Vec::new(),
            expose_headers: Vec::new(),
            credentials: false,
            max_age: None,
        }
    }
}

fn is_wild(list: &[String]) -> bool {
    list.iter().any(|s| s == WILDCARD)
}

fn header_values(what: &str, list: &[String]) -> Result<Vec<HeaderValue>, Error> {
    list.iter()
        .map(|s| {
            HeaderValue::from_str(s)
                .map_err(|_| Error::msg(format!("cors: `{s}` is not a valid {what}")))
        })
        .collect()
}

fn header_names(what: &str, list: &[String]) -> Result<Vec<HeaderName>, Error> {
    list.iter()
        .map(|s| {
            HeaderName::from_bytes(s.as_bytes())
                .map_err(|_| Error::msg(format!("cors: `{s}` is not a valid {what}")))
        })
        .collect()
}

impl CorsOptions {
    /// Build the layer, or an [`Error`] for a bad value or credentials with
    /// a wildcard.
    pub fn layer(&self) -> Result<CorsLayer, Error> {
        if self.credentials {
            for (what, list) in [
                ("origins", &self.origins),
                ("methods", &self.methods),
                ("headers", &self.headers),
                ("expose_headers", &self.expose_headers),
            ] {
                if is_wild(list) {
                    return Err(Error::msg(format!(
                        "cors: credentials cannot be combined with a wildcard in {what}"
                    )));
                }
            }
        }
        let origin = if is_wild(&self.origins) {
            AllowOrigin::from(Any)
        } else {
            let origins = header_values("origin", &self.origins)?;
            for (o, raw) in origins.iter().zip(&self.origins) {
                // an origin is `scheme://host[:port]`, no path
                let ok = raw.split_once("://").is_some_and(|(scheme, rest)| {
                    !scheme.is_empty() && !rest.is_empty() && !rest.contains('/')
                });
                if !ok {
                    return Err(Error::msg(format!(
                        "cors: `{}` is not an origin (scheme://host[:port])",
                        o.to_str().unwrap_or(raw)
                    )));
                }
            }
            AllowOrigin::list(origins)
        };
        let methods = if is_wild(&self.methods) {
            AllowMethods::from(Any)
        } else {
            let methods = self
                .methods
                .iter()
                .map(|m| {
                    Method::from_bytes(m.as_bytes())
                        .map_err(|_| Error::msg(format!("cors: `{m}` is not a valid method")))
                })
                .collect::<Result<Vec<_>, _>>()?;
            AllowMethods::list(methods)
        };
        let headers = if self.headers.is_empty() {
            AllowHeaders::mirror_request()
        } else if is_wild(&self.headers) {
            AllowHeaders::from(Any)
        } else {
            AllowHeaders::list(header_names("header", &self.headers)?)
        };
        let mut layer = CorsLayer::new()
            .allow_origin(origin)
            .allow_methods(methods)
            .allow_headers(headers)
            .allow_credentials(self.credentials);
        if is_wild(&self.expose_headers) {
            layer = layer.expose_headers(Any);
        } else if !self.expose_headers.is_empty() {
            layer = layer.expose_headers(header_names("header", &self.expose_headers)?);
        }
        if let Some(age) = self.max_age {
            layer = layer.max_age(age);
        }
        Ok(layer)
    }
}

/// `PARTON_CORS_ORIGINS`: comma-separated allowed origins.
pub const ENV_ORIGINS: &str = "PARTON_CORS_ORIGINS";
/// The old name of [`ENV_ORIGINS`], still read as its alias.
pub const ENV_ORIGINS_FALLBACK: &str = "CORS_ORIGINS";
/// `PARTON_CORS_CREDENTIALS`: allow credentials (`true` / `false`).
pub const ENV_CREDENTIALS: &str = "PARTON_CORS_CREDENTIALS";

const ORIGINS_NAMES: &[&str] = &[ENV_ORIGINS, ENV_ORIGINS_FALLBACK];

/// The CORS settings from the environment. Each is `None` when its variable
/// is unset (the builder's value, else the default, applies).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CorsConfig {
    /// [`ENV_ORIGINS`] (alias [`ENV_ORIGINS_FALLBACK`]): items trimmed,
    /// empty items skipped.
    pub origins: Option<Vec<String>>,
    /// [`ENV_CREDENTIALS`].
    pub credentials: Option<bool>,
}

impl CorsConfig {
    /// The section's name in errors.
    pub const NAME: &'static str = NAME;
}

fn first_set<'a>(env: &Env, names: &[&'a str]) -> Option<(&'a str, String)> {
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

const FIELDS: &[FieldInfo] = &[
    FieldInfo::new(NAME, "origins", ENV_ORIGINS)
        .with_aliases(&[ENV_ORIGINS_FALLBACK])
        .with_kind(ValueKind::List)
        .with_separator(",")
        .with_doc("Allowed origins (exact, or `*`), when the builder added none; default none."),
    FieldInfo::new(NAME, "credentials", ENV_CREDENTIALS)
        .with_default("false")
        .with_kind(ValueKind::Bool)
        .with_doc("Allow credentials (never with a wildcard), unless the builder set it."),
];

impl FromEnv for CorsConfig {
    fn section_name() -> &'static str {
        Self::NAME
    }

    fn from_env(env: &Env) -> Result<Self, SectionError> {
        let mut c = CorsConfig::default();
        c.apply_env(env)?;
        Ok(c)
    }

    fn apply_env(&mut self, env: &Env) -> Result<(), SectionError> {
        if let Some((name, v)) = first_set(env, ORIGINS_NAMES) {
            self.origins = Some(sandwich::config::parse_list(NAME, name, &v, ",")?);
        }
        if let Some((name, v)) = first_set(env, &[ENV_CREDENTIALS]) {
            self.credentials = Some(sandwich::config::parse(NAME, name, &v)?);
        }
        Ok(())
    }

    fn fields() -> &'static [FieldInfo] {
        FIELDS
    }

    /// In [`FIELDS`]' order; unset credentials show the default (`false`).
    fn field_values(&self) -> Vec<FieldValue> {
        vec![
            FieldValue::shown(self.origins.as_ref().map(|o| o.join(","))),
            FieldValue::shown(Some(self.credentials.unwrap_or(false).to_string())),
        ]
    }
}

/// The slice. Build it with [`CorsSlice::new`] (no origin allowed),
/// [`CorsSlice::with_options`], or [`CorsSlice::from_env`] (the environment,
/// [`CorsConfig`], fills in what the builder left out).
#[derive(Debug, Default)]
pub struct CorsSlice {
    options: CorsOptions,
    /// The builder set the origins / the credentials (the environment's
    /// then don't apply).
    origins_set: bool,
    credentials_set: bool,
    /// [`CorsSlice::from_env`]: read [`CorsConfig`] at `LOAD`.
    from_env: bool,
    /// The builder's options with the environment's, from `LOAD` on.
    settled: OnceLock<CorsOptions>,
}

#[slice(name = NAME, depends(AxumSlice), allow(CORS_CONFIGURE))]
impl CorsSlice {
    /// The default options: no cross-origin request is allowed until an
    /// origin is added. Reads nothing from the environment.
    pub fn new() -> Self {
        Self::default()
    }

    /// The default options, with the origins and credentials from the
    /// environment ([`CorsConfig`]: `PARTON_CORS_ORIGINS`, alias
    /// `CORS_ORIGINS`, and `PARTON_CORS_CREDENTIALS`), read through the jam
    /// at `LOAD`. [`CorsSlice::origin`] and [`CorsSlice::credentials`] beat
    /// the variables.
    pub fn from_env() -> Self {
        CorsSlice {
            from_env: true,
            ..Self::default()
        }
    }

    /// Start from `options`. Reads nothing from the environment.
    pub fn with_options(options: CorsOptions) -> Self {
        CorsSlice {
            options,
            ..Self::default()
        }
    }

    /// Allow `origin` (`https://app.example.com`, or `"*"`).
    pub fn origin(mut self, origin: impl Into<String>) -> Self {
        self.options.origins.push(origin.into());
        self.origins_set = true;
        self
    }

    /// Replace the allowed methods.
    pub fn methods<I: IntoIterator<Item = S>, S: Into<String>>(mut self, methods: I) -> Self {
        self.options.methods = methods.into_iter().map(Into::into).collect();
        self
    }

    /// Replace the allowed request headers (empty: mirror the preflight).
    pub fn headers<I: IntoIterator<Item = S>, S: Into<String>>(mut self, headers: I) -> Self {
        self.options.headers = headers.into_iter().map(Into::into).collect();
        self
    }

    /// Replace the response headers the page may read.
    pub fn expose_headers<I: IntoIterator<Item = S>, S: Into<String>>(
        mut self,
        headers: I,
    ) -> Self {
        self.options.expose_headers = headers.into_iter().map(Into::into).collect();
        self
    }

    /// Allow credentials (never with a wildcard).
    pub fn credentials(mut self, allow: bool) -> Self {
        self.options.credentials = allow;
        self.credentials_set = true;
        self
    }

    /// Cache preflight answers for `age`.
    pub fn max_age(mut self, age: Duration) -> Self {
        self.options.max_age = Some(age);
        self
    }

    /// The options the slice was built with (before [`CORS_CONFIGURE`]).
    pub fn options(&self) -> &CorsOptions {
        &self.options
    }

    /// The builder's options with the environment's ([`CorsConfig`]) for
    /// what the builder left out: what `LOAD` settled on, or (before it)
    /// the builder's alone. [`CORS_CONFIGURE`] starts from these.
    pub fn settled_options(&self) -> CorsOptions {
        self.settled
            .get()
            .cloned()
            .unwrap_or_else(|| self.options.clone())
    }

    /// Settles the options and contributes the production check: credentials
    /// with a wildcard are refused.
    #[on(events::LOAD)]
    async fn load(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let mut options = self.options.clone();
        let mut origins_from = "CorsSlice::origin";
        // only from_env reads the environment: new() and with_options never
        // pick up a CORS_ORIGINS set for something else
        let config = match self.from_env {
            true => loaf.section::<CorsConfig>()?,
            false => Arc::new(CorsConfig::default()),
        };
        if !self.origins_set {
            if let Some(origins) = &config.origins {
                options.origins = origins.clone();
                origins_from = match first_set(loaf.env(), ORIGINS_NAMES) {
                    Some((name, _)) => name,
                    None => ENV_ORIGINS,
                };
            }
        }
        let mut credentials_from = "CorsSlice::credentials";
        if !self.credentials_set {
            if let Some(c) = config.credentials {
                options.credentials = c;
                credentials_from = ENV_CREDENTIALS;
            }
        }
        let wildcard = options.credentials
            && [&options.origins, &options.methods, &options.headers]
                .into_iter()
                .any(|l| is_wild(l));
        let setting = if is_wild(&options.origins) {
            origins_from
        } else {
            credentials_from
        };
        let _ = self.settled.set(options);
        parton_config::check(&loaf, NAME, move |c| {
            if wildcard {
                c.refuse(
                    setting,
                    "CORS allows credentials with a wildcard (`*`): any site could make \
                     credentialed requests (the layer refuses it too)",
                );
            }
        })
    }

    #[on(HTTP_LAYERS)]
    async fn layers(self: Arc<Self>, loaf: Loaf, app: Router) -> Result<Router, Error> {
        let options = loaf
            .execute(CORS_CONFIGURE, self.settled_options(), ())
            .await?;
        Ok(app
            .layer(options.layer()?)
            .layer(middleware::from_fn(only_for_allowed_origins)))
    }
}

/// tower-http's `CorsLayer` answers a preflight from an origin it does not
/// allow with its other headers anyway (`access-control-allow-credentials`,
/// `-methods`, `-headers`), only without `access-control-allow-origin`.
/// Harmless to a browser, but it tells any caller what the server would
/// allow: a response without `access-control-allow-origin` gets no
/// `access-control-*` header at all.
async fn only_for_allowed_origins(req: Request, next: Next) -> Response {
    let has_origin = req.headers().contains_key(axum::http::header::ORIGIN);
    let mut res = next.run(req).await;
    if has_origin && !res.headers().contains_key(ACCESS_CONTROL_ALLOW_ORIGIN) {
        let cors: Vec<HeaderName> = res
            .headers()
            .keys()
            .filter(|k| k.as_str().starts_with("access-control-"))
            .cloned()
            .collect();
        for k in cors {
            res.headers_mut().remove(k);
        }
    }
    res
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_with_a_wildcard_are_refused() {
        let o = CorsOptions {
            origins: vec!["*".into()],
            credentials: true,
            ..Default::default()
        };
        assert!(o.layer().is_err());
        let o = CorsOptions {
            origins: vec!["https://a.example".into()],
            headers: vec!["*".into()],
            credentials: true,
            ..Default::default()
        };
        assert!(o.layer().is_err());
        let o = CorsOptions {
            origins: vec!["https://a.example".into()],
            credentials: true,
            ..Default::default()
        };
        assert!(o.layer().is_ok());
    }

    #[test]
    fn bad_values_are_errors() {
        for origin in ["https://a.example/path", "a.example", "https://bad\norigin"] {
            let o = CorsOptions {
                origins: vec![origin.into()],
                ..Default::default()
            };
            assert!(o.layer().is_err(), "{origin}");
        }
        let o = CorsOptions {
            methods: vec!["GE T".into()],
            ..Default::default()
        };
        assert!(o.layer().is_err());
    }
}

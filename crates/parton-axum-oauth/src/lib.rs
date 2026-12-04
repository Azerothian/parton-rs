//! # parton-axum-oauth
//!
//! OpenID Connect for [`parton-axum`](parton_axum): a sandwich slice that
//! depends on the axum slice and adds authentication to it.
//!
//! - **APIs:** `Authorization: Bearer <jwt>` access tokens are checked
//!   against the provider's signing keys (fetched from its JWKS, refreshed
//!   when a new `kid` appears), issuer, audience and expiry.
//! - **Browsers:** `GET {prefix}/login` starts an authorization-code login
//!   with PKCE, the callback verifies the ID token, and the user is kept in an
//!   encrypted, `HttpOnly`, `SameSite=Lax` session cookie.
//!   `{prefix}/logout` ends it (and the provider's session, if
//!   [`OAuthSlice::after_logout`] is set).
//!
//! Handlers take an [`AuthUser`] (or [`MaybeAuthUser`]) and get the caller
//! from either source. `GET {prefix}/me` returns it as JSON.
//!
//! ```no_run
//! use axum::{routing::get, Router};
//! use parton_axum::{AxumSlice, HttpError, HTTP_ROUTES};
//! use parton_axum_oauth::{AuthUser, OAuthSlice};
//! use sandwich::{slice, Error, Jam, Loaf};
//! use std::sync::Arc;
//!
//! struct Api;
//!
//! #[slice(name = "api")]
//! impl Api {
//!     #[on(HTTP_ROUTES)]
//!     async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
//!         Ok(r.route("/admin", get(admin)))
//!     }
//! }
//!
//! async fn admin(user: AuthUser) -> Result<String, HttpError> {
//!     user.require_role("admin")?;
//!     Ok(format!("hello {}", user.display_name()))
//! }
//!
//! # async fn run() -> Result<(), Error> {
//! let oauth = OAuthSlice::new("https://auth.example.com/realms/main", "my-app")
//!     .client_secret("from-the-vault")
//!     .login("http://localhost:3000/auth/callback")?
//!     .cookie_key(&[7u8; 64])?;
//! let (loaf, _) = Jam::new("app")
//!     .slice(AxumSlice::bind("127.0.0.1:3000"))
//!     .slice(oauth)
//!     .slice(Api)
//!     .load()
//!     .await?;
//! loaf.start().await?;
//! # loaf.shutdown().await
//! # }
//! ```
//!
//! ## Notes
//!
//! - **Audience.** Bearer tokens must name the client id in `aud` by
//!   default. Keycloak access tokens only do with an audience mapper; set
//!   [`OAuthSlice::audiences`] or [`OAuthSlice::any_audience`] otherwise.
//! - **Roles** are read from `roles`, `realm_access.roles` and
//!   `resource_access.<client id>.roles`. At login they come from both the
//!   ID token and the access token, as Keycloak only puts them in the latter.
//! - **Sessions** last [`OAuthSlice::session_ttl`] (8 h by default), not as
//!   long as the provider's tokens, and are not refreshed. Logging out of
//!   the provider elsewhere doesn't end them.
//! - **Cookie key.** Without [`OAuthSlice::cookie_key`] a random key is used
//!   and sessions end when the app restarts; several replicas need the same
//!   key.
//! - **CSRF.** The session cookie is `SameSite=Lax`, so cross-site `POST`s
//!   don't carry it. Keep state-changing routes off `GET`.

mod provider;
mod routes;
mod session;
mod user;

use std::sync::{Arc, RwLock};
use std::time::Duration;

use axum::http::header::AUTHORIZATION;
use axum::http::HeaderMap;
use axum::Router;
use cookie::Key;
use parton_axum::{AxumSlice, HTTP_ROUTES};
use sandwich::{events, slice, Error, Event, Loaf, ResultExt};
use url::Url;

use provider::Provider;
pub use provider::{ProviderMetadata, TokenError};
pub use user::{AuthRejection, AuthSource, AuthUser, MaybeAuthUser};

/// The slice name.
pub const NAME: &str = "axum-oauth";

/// Waterfall, after a browser login succeeds and before the session is
/// created. Handlers can record the user (upsert it in the database), adjust
/// it (add roles) or refuse the login by returning an error, which answers
/// `403`.
pub const OAUTH_LOGIN: Event<AuthUser> = Event::new("axum-oauth:login");

/// The slice. Build it with [`OAuthSlice::new`]; add
/// [`OAuthSlice::login`] for the browser login.
pub struct OAuthSlice {
    issuer: String,
    client_id: String,
    client_secret: Option<String>,
    /// `None`: any audience.
    audiences: Option<Vec<String>>,
    leeway: Duration,
    jwks_refresh: Duration,
    http: Option<reqwest::Client>,

    redirect_url: Option<Url>,
    scopes: Vec<String>,
    cookie_key: Key,
    random_key: bool,
    cookie_name: String,
    secure: Option<bool>,
    prefix: String,
    after_login: String,
    after_logout: Option<String>,
    session_ttl: Duration,

    provider: RwLock<Option<Arc<Provider>>>,
}

#[slice(name = NAME, depends(AxumSlice), allow(OAUTH_LOGIN))]
impl OAuthSlice {
    /// Bearer-token validation for the provider at `issuer` (its discovery
    /// document is `{issuer}/.well-known/openid-configuration`), for the
    /// client `client_id`.
    pub fn new(issuer: impl Into<String>, client_id: impl Into<String>) -> Self {
        let client_id = client_id.into();
        OAuthSlice {
            issuer: issuer.into(),
            audiences: Some(vec![client_id.clone()]),
            client_id,
            client_secret: None,
            leeway: Duration::from_secs(30),
            jwks_refresh: Duration::from_secs(60),
            http: None,
            redirect_url: None,
            scopes: vec!["openid".into(), "profile".into(), "email".into()],
            cookie_key: session::random_key(),
            random_key: true,
            cookie_name: "parton_session".into(),
            secure: None,
            prefix: "/auth".into(),
            after_login: "/".into(),
            after_logout: None,
            session_ttl: Duration::from_secs(8 * 3600),
            provider: RwLock::new(None),
        }
    }

    /// The client secret, for a confidential client. It is sent with HTTP
    /// Basic authentication (`client_secret_basic`) when exchanging the code.
    pub fn client_secret(mut self, secret: impl Into<String>) -> Self {
        self.client_secret = Some(secret.into());
        self
    }

    /// Accept bearer tokens whose `aud` includes any of these (default: the
    /// client id).
    pub fn audiences<I: IntoIterator<Item = S>, S: Into<String>>(mut self, audiences: I) -> Self {
        self.audiences = Some(audiences.into_iter().map(Into::into).collect());
        self
    }

    /// Don't check `aud` on bearer tokens. Only for a provider that issues
    /// tokens for this API alone.
    pub fn any_audience(mut self) -> Self {
        self.audiences = None;
        self
    }

    /// Clock skew allowed on `exp` / `nbf` (default 30 s).
    pub fn leeway(mut self, leeway: Duration) -> Self {
        self.leeway = leeway;
        self
    }

    /// How often an unknown `kid` may refetch the JWKS (default 60 s).
    pub fn jwks_refresh_interval(mut self, interval: Duration) -> Self {
        self.jwks_refresh = interval;
        self
    }

    /// The HTTP client for the provider (proxies, custom CA certificates).
    pub fn http_client(mut self, client: reqwest::Client) -> Self {
        self.http = Some(client);
        self
    }

    /// Enable the browser login. `redirect_url` is the absolute callback URL
    /// registered with the provider; its path is served by this slice (for
    /// example `https://app.example.com/auth/callback`). Cookies are `Secure`
    /// when it is `https`.
    pub fn login(mut self, redirect_url: &str) -> Result<Self, Error> {
        let url = Url::parse(redirect_url).handler_err()?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(Error::msg(format!(
                "the redirect URL must be http(s): {redirect_url}"
            )));
        }
        self.redirect_url = Some(url);
        Ok(self)
    }

    /// The key that encrypts and signs the cookies: at least 64 bytes, kept
    /// secret, the same for every replica.
    pub fn cookie_key(mut self, key: &[u8]) -> Result<Self, Error> {
        self.cookie_key = Key::try_from(key)
            .map_err(|_| Error::msg("the cookie key must be at least 64 bytes"))?;
        self.random_key = false;
        Ok(self)
    }

    /// The scopes to request (default `openid profile email`; `openid` is
    /// always added).
    pub fn scopes<I: IntoIterator<Item = S>, S: Into<String>>(mut self, scopes: I) -> Self {
        let mut s: Vec<String> = scopes.into_iter().map(Into::into).collect();
        if !s.iter().any(|x| x == "openid") {
            s.insert(0, "openid".into());
        }
        self.scopes = s;
        self
    }

    /// Where `login`, `logout` and `me` are served (default `/auth`).
    pub fn route_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into().trim_end_matches('/').to_owned();
        self
    }

    /// Where to go after a login without `?return_to=` (default `/`).
    pub fn after_login(mut self, path: impl Into<String>) -> Self {
        self.after_login = path.into();
        self
    }

    /// Where to go after logout. If set and the provider has an
    /// `end_session_endpoint`, logout also ends the provider's session and
    /// the provider sends the browser here; register it as a valid
    /// post-logout redirect URI. Default: `/`, local logout only.
    pub fn after_logout(mut self, url: impl Into<String>) -> Self {
        self.after_logout = Some(url.into());
        self
    }

    /// How long a session lasts (default 8 hours).
    pub fn session_ttl(mut self, ttl: Duration) -> Self {
        self.session_ttl = ttl;
        self
    }

    /// The session cookie's name (default `parton_session`).
    pub fn cookie_name(mut self, name: impl Into<String>) -> Self {
        self.cookie_name = name.into();
        self
    }

    /// Force the cookies' `Secure` flag (default: on when the redirect URL is
    /// `https`).
    pub fn secure_cookies(mut self, secure: bool) -> Self {
        self.secure = Some(secure);
        self
    }

    pub fn client_id(&self) -> &str {
        &self.client_id
    }

    /// Whether [`OAuthSlice::login`] was set.
    pub fn login_enabled(&self) -> bool {
        self.redirect_url.is_some()
    }

    /// The provider's discovery document, from `INITIALIZE` on.
    pub fn metadata(&self) -> Option<ProviderMetadata> {
        self.provider().map(|p| p.metadata.clone())
    }

    /// Verify a bearer token and return its user.
    pub async fn verify_token(&self, token: &str) -> Result<AuthUser, TokenError> {
        let provider = self
            .provider()
            .ok_or_else(|| TokenError::Invalid("the provider is not connected".into()))?;
        let claims = provider
            .verify(token, self.audiences.as_deref(), self.leeway.as_secs())
            .await?;
        AuthUser::from_claims(claims, None, &self.client_id, AuthSource::Bearer)
    }

    /// Authenticate a request from its headers: a bearer token if there is
    /// an `Authorization` header, else the session cookie. `Ok(None)` when
    /// there are no credentials. This is what the extractors call; use it
    /// in middleware.
    pub async fn authenticate(
        &self,
        headers: &HeaderMap,
    ) -> Result<Option<AuthUser>, AuthRejection> {
        if self.provider().is_none() {
            return Err(AuthRejection::Unavailable);
        }
        if let Some(h) = headers.get(AUTHORIZATION) {
            let value = h.to_str().map_err(|_| AuthRejection::BadHeader)?;
            let token = match value.split_once(' ') {
                Some((scheme, t))
                    if scheme.eq_ignore_ascii_case("bearer") && !t.trim().is_empty() =>
                {
                    t.trim()
                }
                _ => return Err(AuthRejection::BadHeader),
            };
            return self
                .verify_token(token)
                .await
                .map(Some)
                .map_err(AuthRejection::Invalid);
        }
        if self.login_enabled() {
            if let Some(s) =
                session::read::<session::Session>(headers, &self.cookie_key, &self.cookie_name)
            {
                if s.expires > session::now() {
                    return Ok(Some(s.user));
                }
            }
        }
        Ok(None)
    }

    #[on(events::INITIALIZE)]
    async fn initialize(self: Arc<Self>) -> Result<(), Error> {
        let http = match &self.http {
            Some(c) => c.clone(),
            None => reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .handler_err()?,
        };
        let provider = Provider::discover(http, &self.issuer, self.jwks_refresh)
            .await
            .map_err(|e| Error::msg(format!("OpenID discovery failed: {e}")))?;
        if self.login_enabled() {
            if provider.metadata.authorization_endpoint.is_none()
                || provider.metadata.token_endpoint.is_none()
            {
                return Err(Error::msg(
                    "the provider has no authorization or token endpoint, so login can't work",
                ));
            }
            if self.random_key {
                tracing::warn!(
                    "oauth: no cookie_key set; using a random one, so sessions end when the app restarts"
                );
            }
        }
        *self.provider.write().unwrap_or_else(|e| e.into_inner()) = Some(Arc::new(provider));
        Ok(())
    }

    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(routes::add(self, r))
    }

    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>) -> Result<(), Error> {
        self.provider
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        Ok(())
    }

    fn provider(&self) -> Option<Arc<Provider>> {
        self.provider
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn secure(&self) -> bool {
        self.secure.unwrap_or_else(|| {
            self.redirect_url
                .as_ref()
                .is_some_and(|u| u.scheme() == "https")
        })
    }
}

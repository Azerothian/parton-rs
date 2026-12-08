//! # parton-axum-oauth
//!
//! OpenID Connect for [`parton-axum`](parton_axum): a sandwich slice that
//! depends on the axum slice and adds authentication to it.
//!
//! - **APIs:** `Authorization: Bearer <jwt>` access tokens are checked
//!   against the provider's signing keys (fetched from its JWKS, refreshed
//!   when a new `kid` appears), issuer, audience and expiry.
//! - **Browsers:** `GET {prefix}/login` starts an authorization-code login
//!   with PKCE, the callback verifies the ID token, and the user is kept in
//!   the axum slice's server-side session ([`AxumSlice::sessions`] or
//!   `redis_sessions`, which login needs). `POST {prefix}/logout` deletes the
//!   session (and ends the provider's session with `id_token_hint`, if
//!   [`OAuthSlice::after_logout`] is set).
//!
//! Handlers take an [`AuthUser`] (or [`MaybeAuthUser`]) and get the caller
//! from either source. `GET {prefix}/me` returns a [`PublicUser`] JSON view
//! (omitting raw protocol claims; disable with [`OAuthSlice::disable_me`]).
//!
//! ```no_run
//! use axum::{routing::get, Router};
//! use parton_axum::{AxumSlice, HttpError, MemoryStore, HTTP_ROUTES};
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
//!     .login("http://localhost:3000/auth/callback")?;
//! let (loaf, _) = Jam::new("app")
//!     // browser login keeps the user in the axum slice's sessions
//!     .slice(AxumSlice::bind("127.0.0.1:3000").sessions(MemoryStore::default()))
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
//!   the provider elsewhere doesn't end them. The session id is replaced at
//!   login (no session fixation), and logout deletes the session from the
//!   store, so a copied cookie stops working too. With `MemoryStore`,
//!   sessions end when the app restarts and aren't shared by replicas; use
//!   Redis for both.
//! - **Cookie.** The axum slice sets it: `SameSite=Lax` (needed for the
//!   provider's redirect back to the callback; `Strict` would break login),
//!   `HttpOnly` and `Secure`. Over plain `http` in development, use
//!   `sessions_with(store, |l| l.with_secure(false))`.
//! - **CSRF.** `SameSite=Lax` keeps cross-site `POST`s from carrying the
//!   session. Keep state-changing routes off `GET`.

mod provider;
mod routes;
mod session;
mod user;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::Duration;

use axum::http::header::AUTHORIZATION;
use axum::http::HeaderMap;
use axum::Router;
use parton_axum::{AxumSlice, Session, HTTP_ROUTES};
use sandwich::{events, slice, Dep, Error, Event, Loaf, ResultExt};
use serde_json::Value;
use url::Url;

use provider::{Provider, RefreshError};
pub use provider::{ProviderMetadata, TokenError};
pub use user::{
    default_roles, AuthRejection, AuthSource, AuthUser, MaybeAuthUser, PublicUser, RoleExtractor,
};

/// The slice name.
pub const NAME: &str = "axum-oauth";

/// Waterfall, after a browser login succeeds and before the session is
/// created. Handlers can record the user (upsert it in the database), adjust
/// it (add roles) or refuse the login by returning an error, which answers
/// `403`.
pub const OAUTH_LOGIN: Event<AuthUser> = Event::new("axum-oauth:login");

/// Configuration for server-side token refresh and back-channel logout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefreshConfig {
    /// Refresh the access token when it expires within this window (default 30 s).
    pub margin: Duration,
    /// Also notify the provider on logout via its revocation or end-session
    /// endpoint using the stored refresh token (default `true`).
    pub backchannel_logout: bool,
}

impl Default for RefreshConfig {
    fn default() -> Self {
        RefreshConfig {
            margin: Duration::from_secs(30),
            backchannel_logout: true,
        }
    }
}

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
    metadata_ttl: Option<Duration>,
    lazy_discovery: bool,
    http: Option<reqwest::Client>,

    redirect_url: Option<Url>,
    scopes: Vec<String>,
    prefix: String,
    after_login: String,
    after_logout: Option<String>,
    session_ttl: Duration,
    idle_timeout: Option<Duration>,
    refresh_config: Option<RefreshConfig>,
    fetch_userinfo: bool,
    role_extractor: Option<RoleExtractor>,
    allow_get_logout: bool,
    serve_me: bool,

    http_client: RwLock<Option<reqwest::Client>>,
    provider: RwLock<Option<Arc<Provider>>>,
    discover_lock: tokio::sync::Mutex<()>,
    refresh_locks: Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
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
            metadata_ttl: Some(Duration::from_secs(600)),
            lazy_discovery: false,
            http: None,
            redirect_url: None,
            scopes: vec!["openid".into(), "profile".into(), "email".into()],
            prefix: "/auth".into(),
            after_login: "/".into(),
            after_logout: None,
            session_ttl: Duration::from_secs(8 * 3600),
            idle_timeout: None,
            refresh_config: None,
            fetch_userinfo: false,
            role_extractor: None,
            allow_get_logout: false,
            serve_me: true,
            http_client: RwLock::new(None),
            provider: RwLock::new(None),
            discover_lock: tokio::sync::Mutex::new(()),
            refresh_locks: Mutex::new(HashMap::new()),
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
    /// example `https://app.example.com/auth/callback`). The axum slice must
    /// have sessions, or `INITIALIZE` fails.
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
        let p = prefix.into();
        let trimmed = p.trim_end_matches('/');
        self.prefix = if trimmed.is_empty() {
            String::new()
        } else if trimmed.starts_with('/') {
            trimmed.to_owned()
        } else {
            format!("/{trimmed}")
        };
        self
    }

    /// Also accept `GET` on `{prefix}/logout` (default `false`: `POST`-only to
    /// prevent cross-site logout CSRF under `SameSite=Lax`).
    pub fn allow_get_logout(mut self, allow: bool) -> Self {
        self.allow_get_logout = allow;
        self
    }

    /// Do not register `GET {prefix}/me` (for apps providing their own endpoint).
    pub fn disable_me(mut self) -> Self {
        self.serve_me = false;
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

    /// How long a login lasts (default 8 hours). The session expires then,
    /// whatever the axum slice's session expiry is.
    pub fn session_ttl(mut self, ttl: Duration) -> Self {
        self.session_ttl = ttl;
        self
    }

    /// Expire a session after `timeout` without any authenticated request
    /// (default: no idle timeout, only the absolute [`OAuthSlice::session_ttl`]).
    pub fn idle_timeout(mut self, timeout: Duration) -> Self {
        self.idle_timeout = Some(timeout);
        self
    }

    /// Keep provider access and refresh tokens server-side in the session,
    /// transparently refresh expiring access tokens, end sessions if the
    /// provider revokes the refresh token, and send a back-channel logout on
    /// sign-out.
    pub fn refresh_tokens(mut self, enable: bool) -> Self {
        self.refresh_config = enable.then(RefreshConfig::default);
        self
    }

    /// Fine-grained configuration for server-side token refresh and
    /// back-channel logout.
    pub fn token_refresh(mut self, config: RefreshConfig) -> Self {
        self.refresh_config = Some(config);
        self
    }

    /// When `true`, `INITIALIZE` does not fail if the identity provider is
    /// unreachable; discovery is retried lazily on incoming requests (returning
    /// `503` until the provider answers).
    pub fn lazy_discovery(mut self, lazy: bool) -> Self {
        self.lazy_discovery = lazy;
        self
    }

    /// How long a discovered OpenID configuration is cached before refreshing
    /// it in the background on next use (default 10 minutes). Pass `None` to
    /// cache forever (only JWKS refreshes on unknown `kid`).
    pub fn metadata_ttl(mut self, ttl: Option<Duration>) -> Self {
        self.metadata_ttl = ttl;
        self
    }

    /// Call the provider's `userinfo_endpoint` during login callback to fill in
    /// missing `name`, `email`, and `preferred_username` fields (default `false`).
    pub fn fetch_userinfo(mut self, enable: bool) -> Self {
        self.fetch_userinfo = enable;
        self
    }

    /// Override how roles are extracted from verified token claims.
    ///
    /// Receives `(primary_claims, extra_access_claims, client_id)`. Default is
    /// [`default_roles`].
    pub fn role_extractor<F>(mut self, f: F) -> Self
    where
        F: Fn(&Value, Option<&Value>, &str) -> Vec<String> + Send + Sync + 'static,
    {
        self.role_extractor = Some(Arc::new(f));
        self
    }

    pub fn client_id(&self) -> &str {
        &self.client_id
    }

    /// Whether [`OAuthSlice::login`] was set.
    pub fn login_enabled(&self) -> bool {
        self.redirect_url.is_some()
    }

    /// Whether the provider's discovery document has been fetched.
    pub fn is_ready(&self) -> bool {
        self.provider().is_some()
    }

    /// The provider's discovery document, from `INITIALIZE` (or first lazy
    /// discovery) on.
    pub fn metadata(&self) -> Option<ProviderMetadata> {
        self.provider().map(|p| p.metadata.clone())
    }

    /// Verify a bearer token and return its user.
    pub async fn verify_token(&self, token: &str) -> Result<AuthUser, TokenError> {
        let provider = self
            .ensure_provider()
            .await
            .map_err(|_| TokenError::Invalid("the provider is not connected".into()))?;
        let claims = provider
            .verify(token, self.audiences.as_deref(), self.leeway.as_secs())
            .await?;
        AuthUser::from_claims(
            claims,
            None,
            &self.client_id,
            AuthSource::Bearer,
            self.role_extractor.as_ref(),
        )
    }

    /// Authenticate a request: a bearer token if there is an
    /// `Authorization` header, else the user in its session (the
    /// [`Session`] request extension). `Ok(None)` when there are no
    /// credentials. This is what the extractors call; use it in middleware.
    pub async fn authenticate(
        &self,
        headers: &HeaderMap,
        session: Option<&Session>,
    ) -> Result<Option<AuthUser>, AuthRejection> {
        let provider = self.ensure_provider().await?;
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
            let claims = provider
                .verify(token, self.audiences.as_deref(), self.leeway.as_secs())
                .await
                .map_err(AuthRejection::Invalid)?;
            let user = AuthUser::from_claims(
                claims,
                None,
                &self.client_id,
                AuthSource::Bearer,
                self.role_extractor.as_ref(),
            )
            .map_err(AuthRejection::Invalid)?;
            return Ok(Some(user));
        }
        if let (true, Some(session)) = (self.login_enabled(), session) {
            let stored = session
                .get::<session::SessionUser>(session::USER_KEY)
                .await
                .map_err(|e| {
                    tracing::error!(error = %e, "oauth: could not read the session");
                    AuthRejection::Unavailable
                })?;
            if let Some(mut s) = stored {
                let now = session::now();
                let idle_expired = self.idle_timeout.is_some_and(|idle| {
                    s.touched_at > 0 && now.saturating_sub(s.touched_at) >= idle.as_secs()
                });
                if s.expires <= now || idle_expired {
                    let _ = session
                        .remove::<session::SessionUser>(session::USER_KEY)
                        .await;
                    return Ok(None);
                }

                // Refresh expiring provider access token behind a per-session lock
                // so concurrent requests don't race a rotating refresh token.
                if let Some(cfg) = self.refresh_config {
                    let needs_refresh = s.tokens.as_ref().is_some_and(|t| {
                        t.access_expires_at <= now.saturating_add(cfg.margin.as_secs())
                    });
                    if needs_refresh {
                        let lock_key = session
                            .id()
                            .map(|id| id.to_string())
                            .unwrap_or_else(|| s.user.subject.clone());
                        let lock = self.session_lock(&lock_key);
                        let _guard = lock.lock().await;

                        // Reload from the backing store inside the lock: another concurrent
                        // request may already have refreshed and saved the rotating token.
                        session.load().await.map_err(|e| {
                            tracing::error!(error = %e, "oauth: could not reload the session");
                            AuthRejection::Unavailable
                        })?;
                        let Some(mut latest) = session
                            .get::<session::SessionUser>(session::USER_KEY)
                            .await
                            .map_err(|e| {
                                tracing::error!(error = %e, "oauth: could not read the session");
                                AuthRejection::Unavailable
                            })?
                        else {
                            return Ok(None);
                        };
                        let now = session::now();
                        let still_needs = latest.tokens.as_ref().is_some_and(|t| {
                            t.access_expires_at <= now.saturating_add(cfg.margin.as_secs())
                        });
                        if still_needs {
                            let refresh_token =
                                latest.tokens.as_ref().and_then(|t| t.refresh_token.clone());
                            let Some(rt) = refresh_token else {
                                let _ = session.flush().await;
                                return Ok(None);
                            };
                            match provider
                                .exchange_refresh_token(
                                    &self.client_id,
                                    self.client_secret.as_deref(),
                                    &rt,
                                )
                                .await
                            {
                                Ok(refreshed) => {
                                    let expires_at =
                                        now.saturating_add(refreshed.expires_in.unwrap_or(300));
                                    if let Some(tokens) = latest.tokens.as_mut() {
                                        tokens.access_token = refreshed.access_token;
                                        tokens.access_expires_at = expires_at;
                                        if let Some(new_rt) = refreshed.refresh_token {
                                            tokens.refresh_token = Some(new_rt);
                                        }
                                    }
                                    if let Some(new_id) = refreshed.id_token {
                                        latest.id_token = Some(new_id);
                                    }
                                    latest.touched_at = now;
                                    session.insert(session::USER_KEY, &latest).await.map_err(
                                        |e| {
                                            tracing::error!(
                                                error = %e,
                                                "oauth: could not save refreshed session"
                                            );
                                            AuthRejection::Unavailable
                                        },
                                    )?;
                                    session.save().await.map_err(|e| {
                                        tracing::error!(
                                            error = %e,
                                            "oauth: could not persist refreshed session"
                                        );
                                        AuthRejection::Unavailable
                                    })?;
                                    return Ok(Some(latest.user));
                                }
                                Err(RefreshError::Revoked) => {
                                    tracing::info!(
                                        subject = %latest.user.subject,
                                        "oauth: refresh token rejected; ending session"
                                    );
                                    let _ = session.flush().await;
                                    return Ok(None);
                                }
                                Err(RefreshError::Unavailable(e)) => {
                                    tracing::warn!(error = %e, "oauth: token refresh failed");
                                    return Err(AuthRejection::Unavailable);
                                }
                            }
                        }
                        s = latest;
                    }
                }

                // Touch the session for idle tracking (throttled to avoid writing on every GET).
                if let Some(idle) = self.idle_timeout {
                    let throttle = (idle.as_secs() / 4).clamp(1, 60);
                    if now.saturating_sub(s.touched_at) >= throttle {
                        s.touched_at = now;
                        if let Err(e) = session.insert(session::USER_KEY, &s).await {
                            tracing::warn!(error = %e, "oauth: could not update session activity");
                        }
                    }
                }
                return Ok(Some(s.user));
            }
        }
        Ok(None)
    }

    #[on(events::INITIALIZE)]
    async fn initialize(self: Arc<Self>, axum: Dep<AxumSlice>) -> Result<(), Error> {
        provider::ensure_crypto_provider();
        if self.login_enabled() && !axum.sessions_enabled() {
            return Err(Error::msg(
                "browser login needs sessions: configure the axum slice with \
                 `.sessions(store)` or `.redis_sessions(url)`",
            ));
        }
        let http = match &self.http {
            Some(c) => c.clone(),
            None => reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(10))
                .build()
                .handler_err()?,
        };
        *self.http_client.write().unwrap_or_else(|e| e.into_inner()) = Some(http.clone());

        match self.discover_with(http).await {
            Ok(provider) => {
                *self.provider.write().unwrap_or_else(|e| e.into_inner()) = Some(provider);
                Ok(())
            }
            Err(e) if self.lazy_discovery => {
                tracing::warn!(
                    error = %e,
                    issuer = %self.issuer,
                    "oauth: initial discovery failed; will retry lazily"
                );
                Ok(())
            }
            Err(e) => Err(e),
        }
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
        self.http_client
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        self.refresh_locks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        Ok(())
    }

    async fn discover_with(&self, http: reqwest::Client) -> Result<Arc<Provider>, Error> {
        let provider = Provider::discover(http, &self.issuer, self.jwks_refresh)
            .await
            .map_err(|e| Error::msg(format!("OpenID discovery failed: {e}")))?;
        if self.login_enabled()
            && (provider.metadata.authorization_endpoint.is_none()
                || provider.metadata.token_endpoint.is_none())
        {
            return Err(Error::msg(
                "the provider has no authorization or token endpoint, so login can't work",
            ));
        }
        Ok(Arc::new(provider))
    }

    pub(crate) async fn ensure_provider(&self) -> Result<Arc<Provider>, AuthRejection> {
        let cached = self.provider();
        if let Some(p) = &cached {
            let fresh = self.metadata_ttl.is_none_or(|ttl| !p.is_stale(ttl));
            if fresh {
                return Ok(p.clone());
            }
        }
        let Some(http) = self
            .http_client
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        else {
            return Err(AuthRejection::Unavailable);
        };
        let _guard = self.discover_lock.lock().await;
        // Re-check after acquiring the lock: another task may have refreshed it.
        let cached = self.provider();
        if let Some(p) = &cached {
            let fresh = self.metadata_ttl.is_none_or(|ttl| !p.is_stale(ttl));
            if fresh {
                return Ok(p.clone());
            }
        }
        match self.discover_with(http).await {
            Ok(p) => {
                *self.provider.write().unwrap_or_else(|e| e.into_inner()) = Some(p.clone());
                Ok(p)
            }
            Err(e) => {
                if let Some(stale) = cached {
                    tracing::warn!(
                        error = %e,
                        issuer = %self.issuer,
                        "oauth: metadata refresh failed; continuing with cached metadata"
                    );
                    Ok(stale)
                } else {
                    tracing::warn!(error = %e, issuer = %self.issuer, "oauth: discovery failed");
                    Err(AuthRejection::Unavailable)
                }
            }
        }
    }

    fn session_lock(&self, key: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut map = self.refresh_locks.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = map.get(key).and_then(Weak::upgrade) {
            return existing;
        }
        if map.len() > 256 {
            map.retain(|_, v| v.strong_count() > 0);
        }
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        map.insert(key.to_owned(), Arc::downgrade(&lock));
        lock
    }

    fn provider(&self) -> Option<Arc<Provider>> {
        self.provider
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

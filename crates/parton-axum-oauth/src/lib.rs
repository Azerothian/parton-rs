//! # parton-axum-oauth
//!
//! OpenID Connect for [`parton-axum`](parton_axum): a sandwich slice that
//! depends on the axum slice and adds authentication to it.
//!
//! - **APIs:** `Authorization: Bearer <jwt>` access tokens are checked
//!   against the provider's signing keys (fetched from its JWKS, refreshed
//!   when a new `kid` appears), issuer, audience and expiry. Custom bearer
//!   tokens (opaque API keys, introspection) can plug in via
//!   [`BearerVerifier`].
//! - **Browsers:** `GET {prefix}/login` starts an authorization-code login
//!   with PKCE, the callback verifies the ID token, and the user is kept in
//!   server-side sessions ([`AxumSlice::sessions`], `redis_sessions`, or a
//!   custom [`SessionBackend`]). `POST {prefix}/logout` (as
//!   `application/json` or with `X-Requested-With`; never a plain `GET`,
//!   which any site could trigger) deletes the session and answers where to
//!   go next: the provider's end-session URL (with `id_token_hint`) if
//!   [`OAuthSlice::after_logout`] is set ([`end_session`]); with
//!   [`OAuthSlice::token_refresh`] it also revokes the refresh token at the
//!   provider (back-channel).
//! - **Multi-tenant & step-up:** [`OAuthSlice::with_resolver`] resolves the
//!   issuer and client per request via [`ProviderResolver`], and
//!   [`OAuthSlice::step_up_acrs`] / [`OAuthSlice::start_step_up`] support
//!   `max_age=0` + `acr_values` step-up authentication.
//!
//! - **From the environment:** [`OAuthSlice::from_env`] reads the provider
//!   from the [`OidcConfig`] section (`PARTON_OIDC_ISSUER`,
//!   `PARTON_OIDC_CLIENT_ID`, `PARTON_OIDC_CLIENT_SECRET`,
//!   `PARTON_OIDC_REDIRECT`; the old `OIDC_*` names are aliases) at `LOAD`.
//!   In production ([`parton_config`]) a plain `http` issuer or redirect URL
//!   off this machine is refused, and a login without a client secret is a
//!   warning.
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
//!   [`OAuthSlice::role_extractor`] replaces this ([`default_roles`]).
//! - **Sessions** last [`OAuthSlice::session_ttl`] (8 h by default), not as
//!   long as the provider's tokens, and optionally end sooner without
//!   activity ([`OAuthSlice::idle_timeout`]). By default they are not
//!   refreshed and logging out of the provider elsewhere doesn't end them;
//!   with [`OAuthSlice::refresh_tokens`] the provider's tokens stay in the
//!   session (server-side only), are refreshed before they expire, and a
//!   refused refresh (revoked elsewhere) ends the session. The session id is replaced at
//!   login (no session fixation), and logout deletes the session from the
//!   store, so a copied cookie stops working too. With `MemoryStore`,
//!   sessions end when the app restarts and aren't shared by replicas; use
//!   Redis for both.
//! - **Cookie.** The axum slice sets it: `SameSite=Lax` (needed for the
//!   provider's redirect back to the callback; `Strict` would break login),
//!   `HttpOnly` and `Secure`. Over plain `http` in development, use
//!   `sessions_with(store, |l| l.with_secure(false))`.
//! - **CSRF.** `SameSite=Lax` keeps cross-site `POST`s from carrying the
//!   session. Keep state-changing routes off `GET`, and take their `POST`s
//!   only as [`is_preflighted_post`] (logout does).
//! - **Errors** never say why a token or a login failed (the reason is
//!   logged): `401 invalid token`, `401 login failed`, `403 forbidden`. An
//!   [`OAuthSlice::error_formatter`] only changes how those are rendered; it
//!   gets the same generic [`OAuthError`].
//! - **Algorithms.** `HS*` and `none` tokens are refused before anything
//!   else looks at them, a [`BearerVerifier`] included.
//! - **Crypto backend.** JWT signatures are checked by jsonwebtoken on
//!   `aws-lc-rs` (feature `aws-lc-rs`, the default), on `ring` (feature
//!   `ring`, through this crate's own [`RING_PROVIDER`]; no `aws-lc-*`
//!   and no `rsa` crate) or on RustCrypto (feature `rust-crypto`).
//!   [`install_crypto_provider`] installs the chosen one; the slice calls it
//!   itself.

mod config;
mod ext;
mod provider;
#[cfg(feature = "ring")]
mod ring_crypto;
mod routes;
mod session;
mod user;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use std::time::Duration;

use axum::http::header::AUTHORIZATION;
use axum::http::request::Parts;
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use axum::Router;
use parton_axum::{AxumInstance, AxumSlice, HttpError, Primary, Session};
use parton_clock::{Clock, SliceClock};
use sandwich::{events, slice, Dependency, Error, Event, Loaf, Registrar, ResultExt, Signal};
use serde_json::Value;
use url::Url;

use ext::{session_get, session_set, TowerSessionHandle};
use provider::{Provider, ProviderRegistry, RefreshError};

pub use config::{OidcConfig, ENV_CLIENT_ID, ENV_CLIENT_SECRET, ENV_ISSUER, ENV_REDIRECT};
pub use ext::{
    AuthContext, BearerVerifier, BoxFuture, ClientConfig, ErrorFormatter, OAuthError,
    ProviderResolver, SessionBackend, SessionHandle,
};
pub use provider::{ProviderMetadata, TokenError};
#[cfg(feature = "ring")]
pub use ring_crypto::RING_PROVIDER;
pub use routes::{end_session, end_session_with, is_preflighted_post};
pub use session::{is_safe_return_to, safe_return_to, SessionUser, USER_KEY as SESSION_USER_KEY};
pub use user::{
    default_roles, AuthRejection, AuthSource, AuthUser, MaybeAuthUser, PublicUser, RoleExtractor,
};

/// Install jsonwebtoken's process-wide crypto provider for this crate's
/// features, once: `aws-lc-rs` first, then `ring` ([`RING_PROVIDER`]), then
/// `rust-crypto`. The slice calls it at `INITIALIZE` and before every
/// verification; call it yourself before using jsonwebtoken elsewhere in the
/// process with the `ring` feature (jsonwebtoken cannot pick ring on its
/// own). A provider installed before it is kept.
pub fn install_crypto_provider() {
    provider::ensure_crypto_provider();
}

/// Log `user` into `session` until `expires` (unix seconds), as the OIDC
/// callback does: a new session id first (an id planted before the login is
/// useless), then the user under [`SESSION_USER_KEY`] as a [`SessionUser`],
/// and the session's expiry at `expires`. Other login slices
/// (`parton-auth-local`) call it so that a session looks the same whichever
/// way the user logged in. Its activity time is the system time: with an
/// app clock, use [`begin_session_in`].
pub async fn begin_session(session: &Session, user: AuthUser, expires: u64) -> Result<(), String> {
    begin_session_with(
        &TowerSessionHandle(session.clone()),
        SessionUser::new(user, expires),
    )
    .await
}

/// The clock sessions are judged on: the [`OAuthSlice`]'s
/// ([`OAuthSlice::clock`], else the app's), or the app's
/// (`Jam::context(clock)`, else the system clock) without the slice. A login
/// slice reads its session times (`expires`, activity) from it, so they
/// agree with the expiry and idle checks.
pub fn session_clock(loaf: &Loaf) -> Clock {
    match loaf.get::<OAuthSlice>() {
        Some(slice) => slice.clock.get(),
        None => Clock::of(loaf),
    }
}

/// [`begin_session_with`], recording the login's activity (the idle
/// timeout's start) on [`session_clock`] unless the caller set it
/// ([`SessionUser::active_at`]). Prefer it to [`begin_session`] /
/// [`begin_session_with`], which take [`SessionUser::new`]'s system time:
/// with an app clock other than the system's, that time would make the
/// session idle at once, or never.
pub async fn begin_session_in(
    loaf: &Loaf,
    handle: &dyn SessionHandle,
    mut stored: SessionUser,
) -> Result<(), String> {
    if !stored.active_set {
        stored.touched_at = session_clock(loaf).unix_secs();
        stored.active_set = true;
    }
    begin_session_with(handle, stored).await
}

/// [`begin_session`] on any [`SessionHandle`] (a custom [`SessionBackend`]'s
/// too), with a whole [`SessionUser`]: the OIDC callback logs in through
/// this, so every login slice makes the same session.
pub async fn begin_session_with(
    handle: &dyn SessionHandle,
    stored: SessionUser,
) -> Result<(), String> {
    // a new session id at login, so an id planted before it is useless
    handle.cycle_id().await?;
    let expires = stored.expires;
    session_set(handle, session::USER_KEY, &stored).await?;
    // an expiry past what the cookie can carry is the furthest it can
    let at = i64::try_from(expires).unwrap_or(i64::MAX);
    if handle.set_expiry(at).is_err() {
        handle.set_expiry(253_402_300_799)?;
    }
    Ok(())
}

/// The logged-in user of `handle`'s session, whichever slice logged it in,
/// if it is live: through [`OAuthSlice::live_session_user`] when the jam has
/// the slice (its idle timeout), else only not past its end.
pub async fn session_user(
    loaf: &Loaf,
    handle: &dyn SessionHandle,
) -> Result<Option<SessionUser>, String> {
    if let Some(slice) = loaf.get::<OAuthSlice>() {
        return slice.live_session_user(handle).await;
    }
    let stored: Option<SessionUser> = session_get(handle, session::USER_KEY).await?;
    let now = session_clock(loaf).unix_secs();
    Ok(stored.filter(|s| s.expires > now))
}

/// This request's session: the [`OAuthSlice`]'s [`SessionBackend`] when it
/// has one, else the axum slice's tower-sessions [`Session`]. Other login
/// slices (`parton-auth-local`) go through this, so they share the session
/// whichever backend keeps it.
pub async fn request_session(
    loaf: &Loaf,
    parts: &Parts,
) -> Result<Option<Arc<dyn SessionHandle>>, String> {
    match loaf.get::<OAuthSlice>() {
        Some(slice) => slice
            .resolve_session(parts)
            .await
            .map_err(|e| e.to_string()),
        None => Ok(parts
            .extensions
            .get::<Session>()
            .cloned()
            .map(session_handle)),
    }
}

/// A [`SessionHandle`] on the axum slice's tower-sessions [`Session`].
pub fn session_handle(session: Session) -> Arc<dyn SessionHandle> {
    Arc::new(TowerSessionHandle(session))
}

/// The slice name.
pub const NAME: &str = "axum-oauth";

/// An [`OAUTH_LOGIN`] handler's error meaning it could not decide (a service
/// it needs is down), not that it refuses: the login answers `503`, and the
/// provider's session is not ended. Return it with
/// `sandwich::Error::handler(LoginUnavailable("why".into()))`.
#[derive(Debug, Clone)]
pub struct LoginUnavailable(pub String);

impl std::fmt::Display for LoginUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the login could not be decided: {}", self.0)
    }
}

impl std::error::Error for LoginUnavailable {}

impl LoginUnavailable {
    /// Whether `e`, or an error it was caused by, is a [`LoginUnavailable`].
    pub(crate) fn is_in(e: &(dyn std::error::Error + 'static)) -> bool {
        let mut next = Some(e);
        while let Some(err) = next {
            if err.downcast_ref::<LoginUnavailable>().is_some() {
                return true;
            }
            next = err.source();
        }
        false
    }
}

/// Waterfall, after a browser login succeeds and before the session is
/// created. Handlers can record the user (upsert it in the database), adjust
/// it (add roles), keep values of their own in the session
/// ([`AuthContext::session`]) or refuse the login by returning an error,
/// which answers `403` (and, when the provider gave a refresh token, ends the
/// provider's session too). The [`AuthContext`] is the callback's request,
/// with the address's client.
pub const OAUTH_LOGIN: Event<AuthUser, AuthContext> = Event::new("axum-oauth:login");

/// Waterfall, on every authenticated request (both bearer tokens and sessions)
/// before [`AuthUser`] is returned to handlers. Handlers can run live
/// authorization checks, enrich the caller (or hand the request's handlers a
/// value of their own, [`AuthContext::insert`]), or return an error to refuse
/// the request (`403`). The [`AuthContext`] names the request, the client the
/// caller was authenticated with and the session.
pub const OAUTH_AUTHENTICATE: Event<AuthUser, AuthContext> = Event::new("axum-oauth:authenticate");

/// Signal, at `{prefix}/logout`, before the session is deleted: handlers can
/// end what the session started. Its [`AuthContext`] has the session (still
/// whole) and the client it is bound to. A handler's error is logged; the
/// logout goes on.
pub const OAUTH_LOGOUT: Signal<AuthContext> = Signal::new("axum-oauth:logout");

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

enum Resolver {
    Static(Box<ClientConfig>),
    /// [`OAuthSlice::from_env`]: `base` holds what the builder set (an empty
    /// issuer or client id is the section's to fill), `resolved` the client
    /// `LOAD` settled on.
    Env {
        base: Box<ClientConfig>,
        resolved: OnceLock<Box<ClientConfig>>,
    },
    Dynamic(Arc<dyn ProviderResolver>),
}

/// The slice. Build it with [`OAuthSlice::new`] (single provider) or
/// [`OAuthSlice::with_resolver`] (multi-tenant); add [`OAuthSlice::login`] or
/// [`OAuthSlice::login_path`] for browser login.
pub struct OAuthSlice {
    resolver: Resolver,
    leeway: Duration,
    jwks_refresh: Duration,
    metadata_ttl: Option<Duration>,
    lazy_discovery: bool,
    http: Option<reqwest::Client>,

    /// Set by the builder, or at `LOAD` from `PARTON_OIDC_REDIRECT`.
    callback_path: OnceLock<String>,
    prefix: String,
    after_login: String,
    after_logout: Option<String>,
    session_ttl: Duration,
    idle_timeout: Option<Duration>,
    refresh_config: Option<RefreshConfig>,
    fetch_userinfo: bool,
    role_extractor: Option<RoleExtractor>,
    step_up_acrs: Vec<String>,
    step_up_failure_returns: bool,
    step_up_leeway: Option<Duration>,
    backchannel_end_session: bool,
    bearer_verifier: Option<Arc<dyn BearerVerifier>>,
    jwt_bearer_enabled: bool,
    session_backend: Option<Arc<dyn SessionBackend>>,
    error_formatter: Option<ErrorFormatter>,
    allow_get_logout: bool,
    serve_me: bool,
    clock: SliceClock,

    http_client: RwLock<Option<reqwest::Client>>,
    registry: ProviderRegistry,
    refresh_locks: Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
    mount: Mount,
}

/// Which axum server the slice is mounted on ([`OAuthSlice::on_instance`]).
#[derive(Clone, Copy)]
struct Mount {
    name: &'static str,
    routes: Event<Router<Loaf>>,
    dependency: fn() -> Dependency,
    sessions_enabled: fn(&Loaf) -> Option<bool>,
}

impl Mount {
    fn of<I: AxumInstance>() -> Self {
        Mount {
            name: I::NAME,
            routes: I::ROUTES,
            dependency: Dependency::slice::<AxumSlice<I>>,
            sessions_enabled: |loaf| loaf.get::<AxumSlice<I>>().map(|a| a.sessions_enabled()),
        }
    }
}

#[slice(name = NAME, allow(OAUTH_LOGIN, OAUTH_AUTHENTICATE, OAUTH_LOGOUT))]
impl OAuthSlice {
    /// Bearer-token validation for the provider at `issuer` (its discovery
    /// document is `{issuer}/.well-known/openid-configuration`), for the
    /// client `client_id`.
    pub fn new(issuer: impl Into<String>, client_id: impl Into<String>) -> Self {
        Self::from_resolver(Resolver::Static(Box::new(ClientConfig::new(
            issuer, client_id,
        ))))
    }

    /// A single-provider slice configured from the environment, read through
    /// the jam at `LOAD` ([`OidcConfig`]): the issuer from
    /// `PARTON_OIDC_ISSUER` and the client id from `PARTON_OIDC_CLIENT_ID`
    /// (required: unset fails the load, naming the variable), the client
    /// secret from `PARTON_OIDC_CLIENT_SECRET`, and the browser login from
    /// `PARTON_OIDC_REDIRECT` (the callback URL) when it is set. The old
    /// `OIDC_*` names are read as aliases. [`OAuthSlice::client_secret`]
    /// and [`OAuthSlice::login`] beat the variables; the other builder
    /// methods apply as with [`OAuthSlice::new`].
    pub fn from_env() -> Self {
        Self::from_resolver(Resolver::Env {
            base: Box::new(ClientConfig::new("", "")),
            resolved: OnceLock::new(),
        })
    }

    /// Multi-tenant slice: resolves the issuer, client credentials, audiences,
    /// redirect URL, and optional tenant key per request via `resolver`.
    ///
    /// Providers are discovered lazily on first use and cached per issuer.
    pub fn with_resolver(resolver: impl ProviderResolver) -> Self {
        Self::from_resolver(Resolver::Dynamic(Arc::new(resolver)))
    }

    fn from_resolver(resolver: Resolver) -> Self {
        OAuthSlice {
            resolver,
            leeway: Duration::from_secs(30),
            jwks_refresh: Duration::from_secs(60),
            metadata_ttl: Some(Duration::from_secs(600)),
            lazy_discovery: false,
            http: None,
            callback_path: OnceLock::new(),
            prefix: "/auth".into(),
            after_login: "/".into(),
            after_logout: None,
            session_ttl: Duration::from_secs(8 * 3600),
            idle_timeout: None,
            refresh_config: None,
            fetch_userinfo: false,
            role_extractor: None,
            step_up_acrs: Vec::new(),
            step_up_failure_returns: false,
            step_up_leeway: None,
            backchannel_end_session: false,
            bearer_verifier: None,
            jwt_bearer_enabled: true,
            session_backend: None,
            error_formatter: None,
            allow_get_logout: false,
            serve_me: true,
            clock: SliceClock::default(),
            http_client: RwLock::new(None),
            registry: ProviderRegistry::new(256),
            refresh_locks: Mutex::new(HashMap::new()),
            mount: Mount::of::<Primary>(),
        }
    }

    /// Mount on the axum server of instance `I` (declared with
    /// `parton_axum::axum_instance!`) instead of the primary `AxumSlice`:
    /// the slice then depends on `AxumSlice<I>`, adds its routes through
    /// `I::ROUTES`, and uses that server's sessions. [`AuthUser`] and the
    /// other extractors work on that server's routes.
    ///
    /// ```no_run
    /// # use parton_axum::{axum_instance, AxumSlice, MemoryStore};
    /// # use parton_axum_oauth::OAuthSlice;
    /// axum_instance!(pub struct Admin = "admin");
    ///
    /// let admin = AxumSlice::bind("0.0.0.0:8081")
    ///     .sessions(MemoryStore::default())
    ///     .instance::<Admin>();
    /// let oauth = OAuthSlice::new("https://auth.example.com/realms/main", "admin-ui")
    ///     .on_instance::<Admin>();
    /// ```
    pub fn on_instance<I: AxumInstance>(mut self) -> Self {
        self.mount = Mount::of::<I>();
        self
    }

    /// The name of the axum slice this one is mounted on (`"axum"` unless
    /// [`OAuthSlice::on_instance`] was used).
    pub fn axum_instance(&self) -> &'static str {
        self.mount.name
    }

    /// Depends on the chosen axum slice and adds the routes to its waterfall.
    #[register]
    fn mount(&self, r: &mut Registrar<Self>) {
        r.depends((self.mount.dependency)());
        r.on(self.mount.routes, |me: Arc<Self>, _cx, router| async move {
            Ok(routes::add(me, router))
        });
    }

    fn static_config_mut(&mut self) -> Option<&mut ClientConfig> {
        match &mut self.resolver {
            Resolver::Static(c) => Some(c),
            Resolver::Env { base, .. } => Some(base),
            Resolver::Dynamic(_) => None,
        }
    }

    /// The single provider's client: [`OAuthSlice::new`]'s, or (from `LOAD`
    /// on) [`OAuthSlice::from_env`]'s.
    fn static_config(&self) -> Option<&ClientConfig> {
        match &self.resolver {
            Resolver::Static(c) => Some(c),
            Resolver::Env { resolved, .. } => resolved.get().map(|c| &**c),
            Resolver::Dynamic(_) => None,
        }
    }

    /// The client secret, for a confidential client. It is sent with HTTP
    /// Basic authentication (`client_secret_basic`) when exchanging the code.
    /// (Applies to [`OAuthSlice::new`]; dynamic resolvers supply it on [`ClientConfig`].)
    pub fn client_secret(mut self, secret: impl Into<String>) -> Self {
        if let Some(c) = self.static_config_mut() {
            c.client_secret = Some(secret.into());
        }
        self
    }

    /// Accept bearer tokens whose `aud` includes any of these (default: the
    /// client id).
    pub fn audiences<I: IntoIterator<Item = S>, S: Into<String>>(mut self, audiences: I) -> Self {
        if let Some(c) = self.static_config_mut() {
            c.audiences = Some(audiences.into_iter().map(Into::into).collect());
        }
        self
    }

    /// Don't check `aud` on bearer tokens. Only for a provider that issues
    /// tokens for this API alone.
    pub fn any_audience(mut self) -> Self {
        if let Some(c) = self.static_config_mut() {
            c.audiences = None;
        }
        self
    }

    /// Clock skew allowed on `exp` / `nbf` / `auth_time` (default 30 s).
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

    /// Enable the browser login for a single-provider slice. `redirect_url` is
    /// the absolute callback URL registered with the provider; its path is
    /// served by this slice (for example `https://app.example.com/auth/callback`).
    /// Unless a custom [`SessionBackend`] is configured, the axum slice must
    /// have sessions, or `INITIALIZE` fails.
    pub fn login(mut self, redirect_url: &str) -> Result<Self, Error> {
        let url = Url::parse(redirect_url).handler_err()?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(Error::msg(format!(
                "the redirect URL must be http(s): {redirect_url}"
            )));
        }
        let path = url.path().to_owned();
        if let Some(c) = self.static_config_mut() {
            c.redirect_url = Some(url);
        }
        self.callback_path = OnceLock::from(path);
        Ok(self)
    }

    /// Enable the browser login routes for a multi-tenant [`OAuthSlice::with_resolver`]
    /// slice, serving the callback at `callback_path` (for example `"/auth/callback"`).
    /// Each resolved [`ClientConfig`] supplies its own absolute `redirect_url`.
    pub fn login_path(mut self, callback_path: impl Into<String>) -> Self {
        let p = callback_path.into();
        let path = if p.starts_with('/') {
            p
        } else {
            format!("/{p}")
        };
        self.callback_path = OnceLock::from(path);
        self
    }

    /// The scopes to request (default `openid profile email`; `openid` is
    /// always added).
    pub fn scopes<I: IntoIterator<Item = S>, S: Into<String>>(mut self, scopes: I) -> Self {
        let mut s: Vec<String> = scopes.into_iter().map(Into::into).collect();
        if !s.iter().any(|x| x == "openid") {
            s.insert(0, "openid".into());
        }
        if let Some(c) = self.static_config_mut() {
            c.scopes = s;
        }
        self
    }

    /// Where `login`, `logout`, `step-up` and `me` are served (default `/auth`).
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

    /// Also accept `GET` on `{prefix}/logout` (default `false`: `POST` only,
    /// a `GET` is `405`). Like the `POST`, the `GET` must carry a header no
    /// other site can send ([`is_preflighted_post`]: `X-Requested-With` or
    /// `GraphQL-Require-Preflight`), so a link or an image, which the
    /// `SameSite=Lax` cookie goes with, is still refused (`415`).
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

    /// Read the time (session expiry, the idle timeout, a login flow's
    /// limit) from `clock` instead of the app's (`Jam::context(clock)`,
    /// else the system clock).
    pub fn clock(mut self, clock: Clock) -> Self {
        self.clock = SliceClock::fixed(clock);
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
    /// it on next use (default 10 minutes). Pass `None` to cache forever (only
    /// JWKS refreshes on unknown `kid`).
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

    /// Enable `GET {prefix}/step-up?acr=<acr>&return_to=<path>` for the given
    /// allowlisted `acr` values (for example `["mfa", "urn:mace:incommon:iap:silver"]`).
    pub fn step_up_acrs<I: IntoIterator<Item = S>, S: Into<String>>(mut self, acrs: I) -> Self {
        self.step_up_acrs = acrs.into_iter().map(Into::into).collect();
        self
    }

    /// How much earlier than the step-up's start its `auth_time` may be and
    /// still count as fresh (default: [`OAuthSlice::leeway`]). `Duration::ZERO`
    /// requires an `auth_time` at or after the step-up started.
    pub fn step_up_leeway(mut self, leeway: Duration) -> Self {
        self.step_up_leeway = Some(leeway);
        self
    }

    pub(crate) fn step_up_slack(&self) -> Duration {
        self.step_up_leeway.unwrap_or(self.leeway)
    }

    /// Back-channel logout (at logout with [`RefreshConfig::backchannel_logout`],
    /// and for a login [`OAUTH_LOGIN`] refused) posts the refresh token to the
    /// provider's `end_session_endpoint` rather than its
    /// `revocation_endpoint`: the provider's whole session ends (Keycloak),
    /// not only that token. Off by default; without an end-session endpoint
    /// the revocation endpoint is used.
    pub fn backchannel_end_session(mut self, enable: bool) -> Self {
        self.backchannel_end_session = enable;
        self
    }

    /// A step-up that does not reach its level (the person gives up at the
    /// provider, or it comes back at another `acr` or without a fresh
    /// `auth_time`) goes back to its `return_to` with the session as it was,
    /// instead of answering `401 login failed`. Off by default. A step-up
    /// that comes back as another person, or for another session, is refused
    /// either way.
    pub fn step_up_failure_returns(mut self, enable: bool) -> Self {
        self.step_up_failure_returns = enable;
        self
    }

    /// Install a custom [`BearerVerifier`] invoked before OIDC JWT verification
    /// (for opaque API tokens, API keys, or RFC 7662 introspection).
    pub fn bearer_verifier(mut self, verifier: impl BearerVerifier) -> Self {
        self.bearer_verifier = Some(Arc::new(verifier));
        self
    }

    /// Disable OIDC JWT verification for `Authorization: Bearer` headers (only
    /// the configured [`BearerVerifier`] will accept bearer tokens).
    pub fn disable_jwt_bearer(mut self) -> Self {
        self.jwt_bearer_enabled = false;
        self
    }

    /// Replace `parton-axum`'s built-in tower-sessions layer with a custom
    /// [`SessionBackend`] (for example, per-path / per-tenant cookies).
    pub fn session_backend(mut self, backend: impl SessionBackend) -> Self {
        self.session_backend = Some(Arc::new(backend));
        self
    }

    /// Customize how authentication rejections and OAuth route errors are
    /// rendered into HTTP responses (for example, JSON Problem Details).
    pub fn error_formatter<F>(mut self, formatter: F) -> Self
    where
        F: Fn(OAuthError) -> Response + Send + Sync + 'static,
    {
        self.error_formatter = Some(Arc::new(formatter));
        self
    }

    /// The configured static client id, or `""` when using [`OAuthSlice::with_resolver`].
    pub fn client_id(&self) -> &str {
        self.static_config()
            .map(|c| c.client_id.as_str())
            .unwrap_or("")
    }

    /// Where `login`, `logout`, `step-up` and `me` are served ([`OAuthSlice::route_prefix`]).
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// Whether a custom [`SessionBackend`] keeps the sessions.
    pub fn has_session_backend(&self) -> bool {
        self.session_backend.is_some()
    }

    /// Whether browser login routes are enabled ([`OAuthSlice::login`] or [`OAuthSlice::login_path`]).
    pub fn login_enabled(&self) -> bool {
        self.callback_path.get().is_some()
    }

    /// Whether the slice is ready to authenticate requests (for static slices,
    /// whether discovery has succeeded; for dynamic resolver slices, whether
    /// `INITIALIZE` has completed).
    pub fn is_ready(&self) -> bool {
        match &self.resolver {
            Resolver::Static(_) | Resolver::Env { .. } => self
                .static_config()
                .is_some_and(|c| self.registry.get(&c.issuer).is_some()),
            Resolver::Dynamic(_) => self
                .http_client
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .is_some(),
        }
    }

    /// The provider's discovery document (for single-provider slices).
    pub fn metadata(&self) -> Option<ProviderMetadata> {
        self.static_config()
            .and_then(|c| self.registry.get(&c.issuer))
            .map(|p| p.metadata.clone())
    }

    /// Cached discovery metadata for a specific `issuer` (for multi-tenant slices).
    pub fn metadata_for(&self, issuer: &str) -> Option<ProviderMetadata> {
        self.registry.get(issuer).map(|p| p.metadata.clone())
    }

    /// Verify a bearer JWT against the configured static provider.
    pub async fn verify_token(&self, token: &str) -> Result<AuthUser, TokenError> {
        let Some(config) = self.static_config() else {
            return Err(TokenError::Invalid(
                "verify_token requires a static provider; use authenticate_parts with a resolver"
                    .into(),
            ));
        };
        let provider = self
            .ensure_provider(config, false)
            .await
            .map_err(|_| TokenError::Invalid("the provider is not connected".into()))?;
        let claims = provider
            .verify(token, config.audiences.as_deref(), self.leeway.as_secs())
            .await?;
        AuthUser::from_claims(
            claims,
            None,
            &config.client_id,
            AuthSource::Bearer,
            self.role_extractor.as_ref(),
        )
    }

    /// Start a step-up authentication flow (`max_age=0` and `acr_values=<acr>`)
    /// programmatically from a handler, returning the redirect response to the
    /// provider. Requires an existing signed-in browser session.
    pub async fn start_step_up(
        &self,
        parts: &Parts,
        acr: &str,
        return_to: Option<&str>,
    ) -> Result<Response, HttpError> {
        routes::start_step_up_flow(self, parts, acr, return_to).await
    }

    /// Authenticate a request using headers and an optional tower-sessions
    /// [`Session`] (convenience wrapper for single-provider middleware).
    pub async fn authenticate(
        &self,
        headers: &HeaderMap,
        session: Option<&Session>,
    ) -> Result<Option<AuthUser>, AuthRejection> {
        let Some(config) = self.static_config() else {
            return Err(AuthRejection::Unavailable);
        };
        let provider = self.ensure_provider(config, false).await?;
        if let Some(token) = parse_bearer(headers)? {
            let claims = provider
                .verify(token, config.audiences.as_deref(), self.leeway.as_secs())
                .await
                .map_err(AuthRejection::Invalid)?;
            let user = AuthUser::from_claims(
                claims,
                None,
                &config.client_id,
                AuthSource::Bearer,
                self.role_extractor.as_ref(),
            )
            .map_err(AuthRejection::Invalid)?;
            return Ok(Some(user));
        }
        if let (true, Some(session)) = (self.login_enabled(), session) {
            let handle = TowerSessionHandle(session.clone());
            let Some(stored) = session_get::<session::SessionUser>(&handle, session::USER_KEY)
                .await
                .map_err(|e| {
                    tracing::error!(error = %e, "oauth: could not read the session");
                    AuthRejection::Unavailable
                })?
            else {
                return Ok(None);
            };
            return Ok(self
                .authenticate_session(
                    &handle,
                    stored,
                    std::slice::from_ref(config),
                    Some(provider),
                )
                .await?
                .map(|(user, _)| user));
        }
        Ok(None)
    }

    /// Full request authentication supporting [`ProviderResolver`],
    /// [`BearerVerifier`], and [`SessionBackend`]. This is what [`AuthUser`]
    /// and [`MaybeAuthUser`] call.
    pub async fn authenticate_parts(
        &self,
        parts: &Parts,
    ) -> Result<Option<AuthUser>, AuthRejection> {
        Ok(self.authenticate_request(parts).await?.map(|a| a.user))
    }

    /// [`OAuthSlice::authenticate_parts`], with the client and the session
    /// the user was found with.
    pub(crate) async fn authenticate_request(
        &self,
        parts: &Parts,
    ) -> Result<Option<Authenticated>, AuthRejection> {
        if let Some(token) = parse_bearer(&parts.headers)? {
            if let Some(alg) = provider::forbidden_algorithm(token) {
                return Err(AuthRejection::Invalid(TokenError::UnsupportedAlgorithm(
                    alg,
                )));
            }
            if let Some(verifier) = &self.bearer_verifier {
                if let Some(user) = verifier.verify(token, parts).await? {
                    return Ok(Some(Authenticated {
                        user,
                        client: None,
                        session: None,
                    }));
                }
            }
            if !self.jwt_bearer_enabled {
                return Err(AuthRejection::Invalid(TokenError::Invalid(
                    "bearer token rejected".into(),
                )));
            }
            let config = self.resolve_client(parts).await?;
            let provider = self.ensure_provider(&config, false).await?;
            let claims = provider
                .verify(token, config.audiences.as_deref(), self.leeway.as_secs())
                .await
                .map_err(AuthRejection::Invalid)?;
            let user = AuthUser::from_claims(
                claims,
                None,
                &config.client_id,
                AuthSource::Bearer,
                self.role_extractor.as_ref(),
            )
            .map_err(AuthRejection::Invalid)?;
            return Ok(Some(Authenticated {
                user,
                client: Some(config),
                session: None,
            }));
        }

        // For static slices with JWT bearer enabled, preserve 503 if discovery
        // has not succeeded yet (e.g. lazy_discovery while IDP is unreachable).
        let static_provider = if let Some(config) = self.static_config() {
            if self.jwt_bearer_enabled {
                Some(self.ensure_provider(config, false).await?)
            } else {
                None
            }
        } else {
            None
        };

        if self.login_enabled() {
            if let Some(handle) = self.resolve_session(parts).await? {
                let stored: Option<session::SessionUser> =
                    session_get(handle.as_ref(), session::USER_KEY)
                        .await
                        .map_err(|e| {
                            tracing::error!(error = %e, "oauth: could not read the session");
                            AuthRejection::Unavailable
                        })?;
                if let Some(stored) = stored {
                    let own = self.resolve_client(parts).await?;
                    let allowed = self.session_clients(parts, &own).await?;
                    let found = self
                        .authenticate_session(handle.as_ref(), stored, &allowed, static_provider)
                        .await?;
                    return Ok(found.map(|(user, client)| Authenticated {
                        user,
                        client: Some(client),
                        session: Some(handle),
                    }));
                }
            }
        }
        Ok(None)
    }

    /// The session's user if it is live and bound to one of `allowed`, with
    /// that client (which refreshes it).
    async fn authenticate_session(
        &self,
        handle: &dyn SessionHandle,
        mut s: session::SessionUser,
        allowed: &[ClientConfig],
        prefetched_provider: Option<Arc<Provider>>,
    ) -> Result<Option<(AuthUser, ClientConfig)>, AuthRejection> {
        // Strict tenant & issuer isolation: a session from one issuer or tenant
        // is accepted only where that client is explicitly allowed
        // (`ProviderResolver::session_clients`, by default the address's own).
        let Some(config) = allowed
            .iter()
            .find(|c| c.binds(s.issuer.as_deref(), s.tenant.as_ref()))
            .cloned()
        else {
            return Ok(None);
        };
        let config = &config;
        // a provider fetched for another client is not this one's
        let prefetched_provider = prefetched_provider
            .filter(|p| p.metadata.issuer.trim_end_matches('/') == config.normalized_issuer());

        let now = self.now();
        if !self.is_live(&s, now) {
            let _ = handle.remove_value(session::USER_KEY).await;
            return Ok(None);
        }

        // Refresh expiring provider access token behind a per-session lock so
        // concurrent requests don't race a rotating refresh token.
        if let Some(cfg) = self.refresh_config {
            let needs_refresh = s
                .tokens
                .as_ref()
                .is_some_and(|t| t.access_expires_at <= now.saturating_add(cfg.margin.as_secs()));
            if needs_refresh {
                let lock_key = handle.id().unwrap_or_else(|| {
                    format!("{}:{}", config.normalized_issuer(), s.user.subject)
                });
                let lock = self.session_lock(&lock_key);
                let _guard = lock.lock().await;

                handle.reload().await.map_err(|e| {
                    tracing::error!(error = %e, "oauth: could not reload the session");
                    AuthRejection::Unavailable
                })?;
                let Some(mut latest) =
                    session_get::<session::SessionUser>(handle, session::USER_KEY)
                        .await
                        .map_err(|e| {
                            tracing::error!(error = %e, "oauth: could not read the session");
                            AuthRejection::Unavailable
                        })?
                else {
                    return Ok(None);
                };
                let now = self.now();
                let still_needs = latest.tokens.as_ref().is_some_and(|t| {
                    t.access_expires_at <= now.saturating_add(cfg.margin.as_secs())
                });
                if still_needs {
                    let refresh_token =
                        latest.tokens.as_ref().and_then(|t| t.refresh_token.clone());
                    let Some(rt) = refresh_token else {
                        let _ = handle.flush().await;
                        return Ok(None);
                    };
                    let provider = match prefetched_provider {
                        Some(p) => p,
                        None => self.ensure_provider(config, true).await?,
                    };
                    match provider
                        .exchange_refresh_token(
                            &config.client_id,
                            config.client_secret.as_deref(),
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
                            session_set(handle, session::USER_KEY, &latest)
                                .await
                                .map_err(|e| {
                                    tracing::error!(
                                        error = %e,
                                        "oauth: could not save refreshed session"
                                    );
                                    AuthRejection::Unavailable
                                })?;
                            handle.save().await.map_err(|e| {
                                tracing::error!(
                                    error = %e,
                                    "oauth: could not persist refreshed session"
                                );
                                AuthRejection::Unavailable
                            })?;
                            return Ok(Some((latest.user, config.clone())));
                        }
                        Err(RefreshError::Revoked) => {
                            tracing::info!(
                                subject = %latest.user.subject,
                                "oauth: refresh token rejected; ending session"
                            );
                            let _ = handle.flush().await;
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

        self.touch(handle, &mut s, now).await;
        Ok(Some((s.user, config.clone())))
    }

    /// Whether `s` is neither past its end nor idle too long.
    /// Now in Unix seconds, on [`Self::clock`] (else the app's clock).
    fn now(&self) -> u64 {
        self.clock.get().unix_secs()
    }

    fn is_live(&self, s: &session::SessionUser, now: u64) -> bool {
        let idle_expired = self.idle_timeout.is_some_and(|idle| {
            s.touched_at > 0 && now.saturating_sub(s.touched_at) >= idle.as_secs()
        });
        s.expires > now && !idle_expired
    }

    /// Record activity for the idle timeout (throttled to avoid writing on
    /// every request).
    async fn touch(&self, handle: &dyn SessionHandle, s: &mut session::SessionUser, now: u64) {
        if let Some(idle) = self.idle_timeout {
            let throttle = (idle.as_secs() / 4).clamp(1, 60);
            if now.saturating_sub(s.touched_at) >= throttle {
                s.touched_at = now;
                if let Err(e) = session_set(handle, session::USER_KEY, &*s).await {
                    tracing::warn!(error = %e, "oauth: could not update session activity");
                }
            }
        }
    }

    /// The logged-in user of `handle`'s session if it is still live: not
    /// past its end nor (with [`OAuthSlice::idle_timeout`]) idle too long; a
    /// session that is neither loses its user. Records the activity, as an
    /// [`AuthUser`] extraction does. Other login slices
    /// (`parton-auth-local`) check their sessions through this, so the idle
    /// timeout holds for them too.
    /// Whether `handle`'s session is live, read-only: its user and the time
    /// (unix seconds) it stops being live unless used again, the earlier of
    /// its end and its last activity plus [`OAuthSlice::idle_timeout`].
    /// Unlike [`OAuthSlice::live_session_user`] it records no activity, so a
    /// long-lived request (a stream) checking it again and again never keeps
    /// the session alive past its idle timeout.
    pub async fn session_deadline(
        &self,
        handle: &dyn SessionHandle,
    ) -> Result<Option<(SessionUser, u64)>, String> {
        let Some(s) = session_get::<SessionUser>(handle, session::USER_KEY).await? else {
            return Ok(None);
        };
        let now = self.now();
        if !self.is_live(&s, now) {
            return Ok(None);
        }
        let idle_end = self
            .idle_timeout
            .filter(|_| s.touched_at > 0)
            .map(|idle| s.touched_at.saturating_add(idle.as_secs()));
        let until = idle_end.map_or(s.expires, |i| i.min(s.expires));
        Ok(Some((s, until)))
    }

    pub async fn live_session_user(
        &self,
        handle: &dyn SessionHandle,
    ) -> Result<Option<SessionUser>, String> {
        let Some(mut s) = session_get::<SessionUser>(handle, session::USER_KEY).await? else {
            return Ok(None);
        };
        let now = self.now();
        if !self.is_live(&s, now) {
            handle.remove_value(session::USER_KEY).await?;
            return Ok(None);
        }
        self.touch(handle, &mut s, now).await;
        Ok(Some(s))
    }

    /// Adopts the app's clock (unless [`Self::clock`] set one), settles
    /// [`OAuthSlice::from_env`]'s client from the section, and contributes
    /// the production checks ([`parton_config::check`]): a plain `http`
    /// issuer or redirect URL off this machine is refused, a browser login
    /// with no client secret is a warning (a public PKCE client is
    /// legitimate).
    #[on(events::LOAD)]
    async fn load(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        self.clock.adopt(&loaf);
        // which settings came from the environment (named by variable in
        // the checks) rather than the builder (named by method)
        let mut from_env = (false, false, false);
        if let Resolver::Env { base, resolved } = &self.resolver {
            // only from_env reads the environment: new(..) and
            // with_resolver(..) never fail on another tool's OIDC_* values
            let config = loaf.section::<OidcConfig>()?;
            let mut c = (**base).clone();
            if c.issuer.is_empty() {
                c.issuer = config
                    .issuer
                    .clone()
                    .ok_or_else(|| missing(config::ISSUER_NAMES))?;
                from_env.0 = true;
            }
            if c.client_id.is_empty() {
                let id = config
                    .client_id
                    .clone()
                    .ok_or_else(|| missing(config::CLIENT_ID_NAMES))?;
                // the default audience follows the client id
                if c.audiences.as_ref().is_some_and(|a| a == &[String::new()]) {
                    c.audiences = Some(vec![id.clone()]);
                }
                c.client_id = id;
            }
            if c.client_secret.is_none() {
                c.client_secret = config.client_secret.as_ref().map(|s| s.expose().clone());
                from_env.2 = c.client_secret.is_some();
            }
            if c.redirect_url.is_none() && self.callback_path.get().is_none() {
                if let Some(url) = &config.redirect {
                    let _ = self.callback_path.set(url.path().to_owned());
                    c.redirect_url = Some(url.clone());
                    from_env.1 = true;
                }
            }
            let _ = resolved.set(Box::new(c));
        }
        let Some(client) = self.static_config() else {
            return Ok(());
        };
        let issuer_http = Url::parse(&client.issuer)
            .is_ok_and(|u| config::plain_http_off_machine(&u))
            .then_some(if from_env.0 {
                ENV_ISSUER
            } else {
                "OAuthSlice::new"
            });
        let redirect_http = client
            .redirect_url
            .as_ref()
            .is_some_and(config::plain_http_off_machine)
            .then_some(if from_env.1 {
                ENV_REDIRECT
            } else {
                "OAuthSlice::login"
            });
        let public_login = self.login_enabled() && client.client_secret.is_none();
        parton_config::check(&loaf, NAME, move |c| {
            if let Some(setting) = issuer_http {
                c.refuse(
                    setting,
                    "the OIDC issuer is plain http off this machine: discovery and keys \
                     can be tampered with",
                );
            }
            if let Some(setting) = redirect_http {
                c.refuse(
                    setting,
                    "the login redirect URL is plain http off this machine: the \
                     authorization code and the session cookie travel unencrypted",
                );
            }
            if public_login {
                c.warn(
                    ENV_CLIENT_SECRET,
                    "is not set: the browser login runs as a public client (PKCE only)",
                );
            }
        })
    }

    #[on(events::INITIALIZE)]
    async fn initialize(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        provider::ensure_crypto_provider();
        let sessions = (self.mount.sessions_enabled)(&loaf)
            .ok_or_else(|| Error::SliceNotFound(self.mount.name.into()))?;
        if self.login_enabled() && self.session_backend.is_none() && !sessions {
            return Err(Error::msg(
                "browser login needs sessions: configure the axum slice with \
                 `.sessions(store)` or `.redis_sessions(url)`, or set `.session_backend(..)`",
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

        if let Some(config) = self.static_config() {
            match self.discover_for(http, config, self.login_enabled()).await {
                Ok(provider) => {
                    self.registry.insert(provider);
                }
                Err(e) if self.lazy_discovery => {
                    tracing::warn!(
                        error = %e,
                        issuer = %config.issuer,
                        "oauth: initial discovery failed; will retry lazily"
                    );
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>) -> Result<(), Error> {
        self.registry.clear();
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

    pub(crate) async fn resolve_client(
        &self,
        parts: &Parts,
    ) -> Result<ClientConfig, AuthRejection> {
        match &self.resolver {
            Resolver::Static(c) => Ok((**c).clone()),
            Resolver::Env { resolved, .. } => resolved
                .get()
                .map(|c| (**c).clone())
                .ok_or(AuthRejection::Unavailable),
            Resolver::Dynamic(r) => r.resolve(parts).await,
        }
    }

    /// The clients a session may be bound to at this request
    /// ([`ProviderResolver::session_clients`]; `own` alone without a
    /// resolver).
    pub(crate) async fn session_clients(
        &self,
        parts: &Parts,
        own: &ClientConfig,
    ) -> Result<Vec<ClientConfig>, AuthRejection> {
        match &self.resolver {
            Resolver::Dynamic(r) => r.session_clients(parts, own).await,
            _ => Ok(vec![own.clone()]),
        }
    }

    /// This request's session handle (the [`SessionBackend`], or the axum
    /// slice's session). See [`request_session`].
    pub async fn resolve_session(
        &self,
        parts: &Parts,
    ) -> Result<Option<Arc<dyn SessionHandle>>, AuthRejection> {
        match &self.session_backend {
            Some(b) => b.resolve(parts).await.map_err(|e| {
                tracing::error!(error = %e, "oauth: session backend failed");
                AuthRejection::Unavailable
            }),
            None => Ok(parts
                .extensions
                .get::<Session>()
                .cloned()
                .map(|s| Arc::new(TowerSessionHandle(s)) as Arc<dyn SessionHandle>)),
        }
    }

    async fn discover_for(
        &self,
        http: reqwest::Client,
        config: &ClientConfig,
        require_login_endpoints: bool,
    ) -> Result<Arc<Provider>, Error> {
        let provider = Provider::discover(http, &config.issuer, self.jwks_refresh)
            .await
            .map_err(|e| Error::msg(format!("OpenID discovery failed: {e}")))?;
        if require_login_endpoints
            && (provider.metadata.authorization_endpoint.is_none()
                || provider.metadata.token_endpoint.is_none())
        {
            return Err(Error::msg(
                "the provider has no authorization or token endpoint, so login can't work",
            ));
        }
        Ok(Arc::new(provider))
    }

    pub(crate) async fn ensure_provider(
        &self,
        config: &ClientConfig,
        require_login_endpoints: bool,
    ) -> Result<Arc<Provider>, AuthRejection> {
        let cached = self.registry.get(&config.issuer);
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
        let lock = self.registry.issuer_lock(&config.issuer);
        let _guard = lock.lock().await;
        let cached = self.registry.get(&config.issuer);
        if let Some(p) = &cached {
            let fresh = self.metadata_ttl.is_none_or(|ttl| !p.is_stale(ttl));
            if fresh {
                return Ok(p.clone());
            }
        }
        match self
            .discover_for(http, config, require_login_endpoints)
            .await
        {
            Ok(p) => {
                self.registry.insert(p.clone());
                Ok(p)
            }
            Err(e) => {
                if let Some(stale) = cached {
                    tracing::warn!(
                        error = %e,
                        issuer = %config.issuer,
                        "oauth: metadata refresh failed; continuing with cached metadata"
                    );
                    Ok(stale)
                } else {
                    tracing::warn!(
                        error = %e,
                        issuer = %config.issuer,
                        "oauth: discovery failed"
                    );
                    Err(AuthRejection::Unavailable)
                }
            }
        }
    }

    pub(crate) fn format_rejection(&self, rej: AuthRejection) -> AuthRejection {
        let Some(formatter) = &self.error_formatter else {
            return rej;
        };
        match rej.into_oauth_error() {
            Err(response) => AuthRejection::Custom {
                status: response.status(),
                message: String::new(),
                response,
            },
            Ok(err) => {
                let status = err.status;
                let message = err.message.clone();
                let response = formatter(err);
                AuthRejection::Custom {
                    status,
                    message,
                    response,
                }
            }
        }
    }

    pub(crate) fn format_route_error(&self, err: OAuthError) -> Response {
        match &self.error_formatter {
            Some(formatter) => formatter(err),
            None => HttpError::from(err).into_response(),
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
}

/// A user [`OAuthSlice::authenticate_request`] found, with how.
pub(crate) struct Authenticated {
    pub(crate) user: AuthUser,
    pub(crate) client: Option<ClientConfig>,
    pub(crate) session: Option<Arc<dyn SessionHandle>>,
}

fn parse_bearer(headers: &HeaderMap) -> Result<Option<&str>, AuthRejection> {
    let Some(h) = headers.get(AUTHORIZATION) else {
        return Ok(None);
    };
    let value = h.to_str().map_err(|_| AuthRejection::BadHeader)?;
    match value.split_once(' ') {
        Some((scheme, t)) if scheme.eq_ignore_ascii_case("bearer") && !t.trim().is_empty() => {
            Ok(Some(t.trim()))
        }
        _ => Err(AuthRejection::BadHeader),
    }
}

/// A required [`OidcConfig`] variable is unset: the error names it (and its
/// alias).
fn missing(names: &[&str]) -> Error {
    Error::Section(sandwich::config::missing_any(OidcConfig::NAME, names))
}

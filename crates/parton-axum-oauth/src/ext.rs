//! Extensibility traits for multi-tenant providers, custom bearer tokens,
//! custom session storage, and custom error formatting.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use axum::http::request::Parts;
use axum::http::{Extensions, HeaderMap, Method, StatusCode, Uri};
use axum::response::Response;
use parton_axum::tower_sessions::cookie::time::OffsetDateTime;
use parton_axum::{Expiry, Session};
use serde_json::Value;
use url::Url;

use crate::{AuthRejection, AuthUser};

/// A boxed `Send` future returned by async extensibility traits.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Per-request OpenID Connect client configuration produced by a
/// [`ProviderResolver`].
#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// OpenID issuer URL (`{issuer}/.well-known/openid-configuration`).
    pub issuer: String,
    pub client_id: String,
    pub client_secret: Option<String>,
    /// Accepted JWT audiences (`None`: any audience).
    pub audiences: Option<Vec<String>>,
    /// Absolute callback URL registered with the provider for browser login.
    pub redirect_url: Option<Url>,
    /// Scopes requested on browser login (`openid` is always ensured).
    pub scopes: Vec<String>,
    /// Optional tenant key bound to sessions so a session from one tenant is
    /// never accepted at another, even if two tenants share an issuer.
    pub tenant: Option<String>,
}

impl ClientConfig {
    /// Build a client config for `issuer` and `client_id` (default audience:
    /// `[client_id]`, default scopes: `openid profile email`).
    pub fn new(issuer: impl Into<String>, client_id: impl Into<String>) -> Self {
        let client_id = client_id.into();
        ClientConfig {
            issuer: issuer.into(),
            audiences: Some(vec![client_id.clone()]),
            client_id,
            client_secret: None,
            redirect_url: None,
            scopes: vec!["openid".into(), "profile".into(), "email".into()],
            tenant: None,
        }
    }

    pub fn client_secret(mut self, secret: impl Into<String>) -> Self {
        self.client_secret = Some(secret.into());
        self
    }

    pub fn audiences<I: IntoIterator<Item = S>, S: Into<String>>(mut self, audiences: I) -> Self {
        self.audiences = Some(audiences.into_iter().map(Into::into).collect());
        self
    }

    pub fn any_audience(mut self) -> Self {
        self.audiences = None;
        self
    }

    pub fn redirect_url(mut self, url: Url) -> Self {
        self.redirect_url = Some(url);
        self
    }

    pub fn scopes<I: IntoIterator<Item = S>, S: Into<String>>(mut self, scopes: I) -> Self {
        let mut s: Vec<String> = scopes.into_iter().map(Into::into).collect();
        if !s.iter().any(|x| x == "openid") {
            s.insert(0, "openid".into());
        }
        self.scopes = s;
        self
    }

    pub fn tenant(mut self, tenant: impl Into<String>) -> Self {
        self.tenant = Some(tenant.into());
        self
    }

    pub(crate) fn normalized_issuer(&self) -> &str {
        self.issuer.trim_end_matches('/')
    }

    /// Whether a session stored with `issuer` and `tenant` was logged in at
    /// this client (no issuer: a local login, bound to the tenant only).
    pub(crate) fn binds(&self, issuer: Option<&str>, tenant: Option<&String>) -> bool {
        issuer.is_none_or(|i| i == self.normalized_issuer()) && tenant == self.tenant.as_ref()
    }
}

/// Resolves which OpenID provider and client handle an incoming HTTP request
/// (for multi-tenant / multi-realm deployments).
pub trait ProviderResolver: Send + Sync + 'static {
    /// The address's own client: the one a login, a step-up and a bearer JWT
    /// at this request use.
    fn resolve<'a>(
        &'a self,
        parts: &'a Parts,
    ) -> BoxFuture<'a, Result<ClientConfig, AuthRejection>>;

    /// The clients a session may be bound to at this request, decided per
    /// request. A session logged in at one of them (same issuer and tenant)
    /// is accepted here, and refreshed and logged out with that client; any
    /// other is not a session here. Logins and step-ups still go to
    /// [`ProviderResolver::resolve`]'s client.
    ///
    /// The default is `own` alone (the address's client): sessions are bound
    /// to the issuer and tenant they logged in at. Return more only to let a
    /// session from elsewhere in deliberately (an operator's session at a
    /// tenant's address, say), and check what it may do there in
    /// [`crate::OAUTH_AUTHENTICATE`], whose [`AuthContext::client`] is the
    /// client the session was matched to.
    fn session_clients<'a>(
        &'a self,
        parts: &'a Parts,
        own: &'a ClientConfig,
    ) -> BoxFuture<'a, Result<Vec<ClientConfig>, AuthRejection>> {
        let _ = parts;
        Box::pin(async move { Ok(vec![own.clone()]) })
    }
}

/// The request an [`crate::OAUTH_LOGIN`], [`crate::OAUTH_AUTHENTICATE`] or
/// [`crate::OAUTH_LOGOUT`] handler is run for (owned: an event's args live as
/// long as its handlers).
#[derive(Clone)]
pub struct AuthContext {
    /// The request's method.
    pub method: Method,
    /// The request's URI (as routed: after any pre-routing rewrite).
    pub uri: Uri,
    /// The request's headers.
    pub headers: HeaderMap,
    /// A copy of the request's extensions (connection info, what earlier
    /// layers inserted).
    pub extensions: Extensions,
    /// The client the caller was authenticated with: the address's at a
    /// login, the one a session was matched to
    /// ([`ProviderResolver::session_clients`]), the address's for a bearer
    /// JWT; `None` for a [`crate::BearerVerifier`]'s user.
    pub client: Option<ClientConfig>,
    /// The session the caller came with (`None` for a bearer token). At a
    /// login it is the session being logged in: values a handler sets in it
    /// are kept when its id is replaced.
    pub session: Option<Arc<dyn SessionHandle>>,
    out: Arc<Mutex<Extensions>>,
}

impl AuthContext {
    /// The context of the request `parts`, authenticated with `client` and
    /// `session`.
    pub fn new(
        parts: &Parts,
        client: Option<ClientConfig>,
        session: Option<Arc<dyn SessionHandle>>,
    ) -> Self {
        AuthContext {
            method: parts.method.clone(),
            uri: parts.uri.clone(),
            headers: parts.headers.clone(),
            extensions: parts.extensions.clone(),
            client,
            session,
            out: Arc::new(Mutex::new(Extensions::new())),
        }
    }

    /// A context with no request behind it (`GET /`, no headers, no client,
    /// no session): for running the events outside a request, in tests or a
    /// provisioning job.
    pub fn detached() -> Self {
        let (parts, ()) = axum::http::Request::new(()).into_parts();
        AuthContext::new(&parts, None, None)
    }

    /// The session's id, if there is a session ([`SessionHandle::id`]).
    pub fn session_id(&self) -> Option<String> {
        self.session.as_ref().and_then(|s| s.id())
    }

    /// The tenant of [`AuthContext::client`].
    pub fn tenant(&self) -> Option<&str> {
        self.client.as_ref().and_then(|c| c.tenant.as_deref())
    }

    /// Give the request's handlers `value`: after [`crate::OAUTH_AUTHENTICATE`]
    /// it is inserted into the request's extensions (an `Extension<T>`
    /// extractor, or `parts.extensions.get::<T>()`). What a refused request's
    /// handlers inserted is dropped.
    pub fn insert<T: Clone + Send + Sync + 'static>(&self, value: T) {
        self.out
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(value);
    }

    pub(crate) fn take_inserted(&self) -> Extensions {
        std::mem::take(&mut *self.out.lock().unwrap_or_else(|e| e.into_inner()))
    }
}

impl std::fmt::Debug for AuthContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // no headers (cookies, tokens) and no client secret
        f.debug_struct("AuthContext")
            .field("method", &self.method)
            .field("uri", &self.uri)
            .field("issuer", &self.client.as_ref().map(|c| c.issuer.as_str()))
            .field("tenant", &self.tenant())
            .field("session", &self.session.is_some())
            .finish_non_exhaustive()
    }
}

/// Verifies `Authorization: Bearer <token>` credentials before (or instead of)
/// default OIDC JWT verification (for opaque API tokens, API keys, or RFC 7662
/// token introspection).
///
/// - `Ok(Some(user))` accepts the token and returns `user`.
/// - `Ok(None)` declines to handle this token, falling through to OIDC JWT
///   verification (unless [`crate::OAuthSlice::disable_jwt_bearer`] is set).
/// - `Err(rejection)` rejects the request immediately.
pub trait BearerVerifier: Send + Sync + 'static {
    fn verify<'a>(
        &'a self,
        token: &'a str,
        parts: &'a Parts,
    ) -> BoxFuture<'a, Result<Option<AuthUser>, AuthRejection>>;
}

/// A per-request handle to server-side session storage.
///
/// The default implementation wraps `parton_axum::Session`; apps that manage
/// their own per-tenant / per-path session cookies can implement
/// [`SessionBackend`] and [`SessionHandle`].
pub trait SessionHandle: Send + Sync {
    /// A stable identifier for this session (used to serialize concurrent token
    /// refreshes for the same session).
    fn id(&self) -> Option<String>;

    fn get_value<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<Value>, String>>;

    fn set_value<'a>(&'a self, key: &'a str, value: Value) -> BoxFuture<'a, Result<(), String>>;

    fn remove_value<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<Value>, String>>;

    /// Reload the latest state from the backing store (used inside the refresh
    /// lock so concurrent requests see rotated tokens).
    fn reload<'a>(&'a self) -> BoxFuture<'a, Result<(), String>>;

    /// Persist pending changes immediately to the backing store.
    fn save<'a>(&'a self) -> BoxFuture<'a, Result<(), String>>;

    /// Replace the session id (called at login to prevent session fixation).
    fn cycle_id<'a>(&'a self) -> BoxFuture<'a, Result<(), String>>;

    /// Set absolute session expiry (unix seconds).
    fn set_expiry(&self, unix_seconds: i64) -> Result<(), String>;

    /// Delete the session from the backing store (called on logout / revocation).
    fn flush<'a>(&'a self) -> BoxFuture<'a, Result<(), String>>;

    /// Optional hook to attach `Set-Cookie` headers to responses produced by
    /// built-in OAuth routes (`/login`, `/callback`, `/step-up`, `/logout`).
    fn apply_to_response(&self, _response: &mut Response) {}
}

/// Resolves a [`SessionHandle`] for an incoming request.
pub trait SessionBackend: Send + Sync + 'static {
    fn resolve<'a>(
        &'a self,
        parts: &'a Parts,
    ) -> BoxFuture<'a, Result<Option<Arc<dyn SessionHandle>>, String>>;
}

/// Default [`SessionHandle`] backed by `parton_axum::Session` (tower-sessions).
pub(crate) struct TowerSessionHandle(pub(crate) Session);

impl SessionHandle for TowerSessionHandle {
    fn id(&self) -> Option<String> {
        self.0.id().map(|id| id.to_string())
    }

    fn get_value<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<Value>, String>> {
        let key = key.to_owned();
        Box::pin(async move { self.0.get::<Value>(&key).await.map_err(|e| e.to_string()) })
    }

    fn set_value<'a>(&'a self, key: &'a str, value: Value) -> BoxFuture<'a, Result<(), String>> {
        let key = key.to_owned();
        Box::pin(async move { self.0.insert(&key, value).await.map_err(|e| e.to_string()) })
    }

    fn remove_value<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<Value>, String>> {
        let key = key.to_owned();
        Box::pin(async move {
            self.0
                .remove::<Value>(&key)
                .await
                .map_err(|e| e.to_string())
        })
    }

    fn reload<'a>(&'a self) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move { self.0.load().await.map_err(|e| e.to_string()) })
    }

    fn save<'a>(&'a self) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move { self.0.save().await.map_err(|e| e.to_string()) })
    }

    fn cycle_id<'a>(&'a self) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move { self.0.cycle_id().await.map_err(|e| e.to_string()) })
    }

    fn set_expiry(&self, unix_seconds: i64) -> Result<(), String> {
        let at = OffsetDateTime::from_unix_timestamp(unix_seconds).map_err(|e| e.to_string())?;
        self.0.set_expiry(Some(Expiry::AtDateTime(at)));
        Ok(())
    }

    fn flush<'a>(&'a self) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move { self.0.flush().await.map_err(|e| e.to_string()) })
    }
}

/// Structured error passed to a custom [`ErrorFormatter`].
#[derive(Debug, Clone)]
pub struct OAuthError {
    pub status: StatusCode,
    /// Machine-readable error code (e.g. `"unauthenticated"`, `"invalid_token"`,
    /// `"forbidden"`, `"bad_request"`, `"unavailable"`, `"bad_gateway"`).
    pub code: &'static str,
    pub message: String,
    pub www_authenticate: Option<&'static str>,
}

/// Formats [`OAuthError`] values into HTTP responses (e.g. JSON Problem Details).
///
/// Usually you don't need one: without it, OAuth errors respond as
/// [`parton_axum::ErrorInfo`] (with the code above and `WWW-Authenticate`
/// kept), so the axum slice's [`parton_axum::AxumSlice::error_formatter`]
/// renders them like every other error. Set this only to render OAuth errors
/// differently; its responses are not passed to the axum slice's formatter.
pub type ErrorFormatter = Arc<dyn Fn(OAuthError) -> Response + Send + Sync>;

impl From<OAuthError> for parton_axum::ErrorInfo {
    fn from(e: OAuthError) -> Self {
        parton_axum::ErrorInfo::new(e.status, e.code, e.message)
    }
}

impl From<OAuthError> for parton_axum::HttpError {
    fn from(e: OAuthError) -> Self {
        let err = parton_axum::HttpError::new(e.status, e.message).with_code(e.code);
        match e.www_authenticate {
            Some(v) => err.with_header(
                axum::http::header::WWW_AUTHENTICATE,
                axum::http::HeaderValue::from_static(v),
            ),
            None => err,
        }
    }
}

pub(crate) async fn session_get<T: serde::de::DeserializeOwned>(
    handle: &dyn SessionHandle,
    key: &str,
) -> Result<Option<T>, String> {
    match handle.get_value(key).await? {
        Some(v) => serde_json::from_value(v)
            .map(Some)
            .map_err(|e| e.to_string()),
        None => Ok(None),
    }
}

pub(crate) async fn session_set<T: serde::Serialize>(
    handle: &dyn SessionHandle,
    key: &str,
    value: &T,
) -> Result<(), String> {
    let v = serde_json::to_value(value).map_err(|e| e.to_string())?;
    handle.set_value(key, v).await
}

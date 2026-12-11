//! # parton-axum
//!
//! A [sandwich](https://github.com/Azerothian/sandwich-rs) slice that runs an
//! [axum](https://docs.rs/axum) HTTP server.
//!
//! - **`INITIALIZE`** binds the listener, so a bad address or a port in use
//!   fails `loaf.start()`.
//! - **`READY`** builds the app and starts serving. Every slice has finished
//!   `INITIALIZE` by then, so routes can rely on that state. Building the app
//!   runs two waterfalls:
//!   1. [`HTTP_ROUTES`]: each slice adds routes to a `Router<Loaf>`;
//!   2. [`HTTP_LAYERS`]: after the `Loaf` is attached as state, each slice can
//!      wrap the whole app in middleware;
//!   3. [`HTTP_PRE_ROUTING`]: middleware that runs *before* route matching,
//!      so it can rewrite the request's URI.
//!
//!   Then [`HTTP_SERVING`] is emitted with the bound address.
//! - **`SHUTDOWN`**: the server stops accepting connections and drains
//!   in-flight requests (up to [`AxumSlice::shutdown_timeout`]) **before any
//!   slice's `SHUTDOWN` handler runs**, so no request sees a half-stopped app.
//!   Requests still running at the timeout whose response has not started
//!   are answered `503` (`Connection: close`; rendered by the
//!   [`AxumSlice::error_formatter`] when one is set, or the app's own
//!   [`AxumSlice::drain_response`]), given [`DRAIN_GRACE`] to be
//!   written, and then every connection left is closed (a response body
//!   still streaming, such as an event stream, is cut). Upgraded
//!   connections (websockets) never finish on their own: they are closed
//!   once the drain ends (every request done, or the timeout), and their
//!   handlers get [`DRAIN_GRACE`] to let go of them. A websocket over
//!   cleartext HTTP/2 (h2c, extended `CONNECT`) is a stream of its HTTP/2
//!   connection, not an upgraded one: it is not cut when the drain ends but
//!   holds its connection open, like a request in flight, until the timeout
//!   and [`DRAIN_GRACE`] have passed (then the connection is closed).
//!   Browsers use HTTP/2 only over TLS, so behind a TLS-terminating proxy
//!   speaking HTTP/1.1 to the app this does not arise.
//!
//! **Probe servers** (opt-in per instance, [`AxumSlice::probe_server`]):
//! [`AxumSlice::serve_from_initialize`] serves from the slice's own
//! `INITIALIZE` (as soon as it is bound, before the slices after it
//! initialise), and [`AxumSlice::drain_last`] drains it after every slice's
//! `SHUTDOWN` instead of before. For `/startupz`, `/livez`, `/readyz` and
//! `/metrics` on their own port, so Kubernetes probes answer while the app
//! starts and drains. Those routes must not rely on other slices being
//! initialised (or still running).
//!
//! **Connections.** At most [`AxumSlice::max_connections`] at once
//! (default [`DEFAULT_MAX_CONNECTIONS`], `PARTON_HTTP_MAX_CONNECTIONS`, `0`
//! for no limit, at most [`MAX_CONNECTIONS_LIMIT`]): at the limit, new
//! connections wait to be accepted; an upgraded connection (a websocket)
//! keeps its slot until it closes. A
//! connection with no request in flight for [`AxumSlice::idle_timeout`]
//! (default [`DEFAULT_IDLE_TIMEOUT`], `PARTON_HTTP_IDLE_TIMEOUT` in
//! seconds or with a unit, `0` for none, at most [`MAX_IDLE_TIMEOUT`]) is closed; a
//! request still running, a response
//! still being written (an event stream) and an upgraded connection (a
//! websocket) are never idle.
//!
//! **Client address.** Every request carries its [`ClientIp`] (an
//! extractor): the peer's address, unless the peer is one of
//! [`AxumSlice::trusted_proxies`] (`PARTON_TRUSTED_PROXIES`, or
//! `TRUSTED_PROXIES`, CIDR blocks; default none), in which case it is the
//! rightmost `X-Forwarded-For` entry that is not a trusted proxy. A header
//! from any other peer is ignored, so a client cannot choose its address.
//! The blocks must contain **only the proxies**: a client whose own address
//! is in one is skipped like a proxy, and the entry to its left (one it
//! wrote) becomes its address.
//!
//!
//! **Settings.** The variables are the [`AxumConfig`] config section, read
//! through the jam (`Jam::with_env`, `.env` files, the process), each used
//! only when its builder method was not called; a value that does not parse
//! or is out of range fails the slice's load (`LoadError::Section`, naming
//! the variable), a builder value out of range fails `start()`. Unset,
//! empty or only whitespace is unset.
//!
//! A variable is checked even when its builder method was called: a bad
//! value fails the load regardless.
//!
//! [`AxumSlice::parton_names_only`] reads only the `PARTON_*` names (not
//! `ADDR`, `TRUSTED_PROXIES`, `REDIS_URL`), and
//! [`AxumSlice::config_checks`]`(false)` contributes no production checks,
//! for an app that configures the server itself.
//!
//! **Production checks** ([`parton_config`], contributed at `LOAD`): a
//! session cookie that is not `Secure` and trusted proxy blocks that
//! together cover every address (`0.0.0.0/0`, `::/0`, two `/1`s) are
//! refused in production (a warning elsewhere); a block broader than a `/8`
//! (IPv4) or `/16` (IPv6) and sessions in memory from
//! [`AxumSlice::sessions_from_env`] are warnings.
//!
//! **Every app using this slice enforces parton-config's checks.** Because
//! the slice contributes one, parton-config's enforcer runs at the front of
//! `INITIALIZE` whether or not the app calls `parton_config::enforce`, with
//! its built-in checks: `PARTON_ENV` unset is **production**, `PARTON_DEBUG`
//! on and a short `PARTON_SIGNING_KEY` are refused there, and a bad
//! `PARTON_ENV` fails the load. Set `PARTON_ENV=local` for development (and
//! `testing` in tests).
//!
//! **OpenAPI** (`utoipa` feature): slices add utoipa-axum routes through
//! `HTTP_OPENAPI`; the app gets one merged document
//! (`AxumSlice::serve_openapi`, `openapi_document`).
//!
//! **More than one server:** [`axum_instance!`] declares another instance
//! (a health port next to the API); `AxumSlice::bind(..).instance::<I>()`
//! is its slice, with its own events.
//!
//! **Sessions:** [`AxumSlice::sessions`] (any tower-sessions store, such as
//! [`MemoryStore`]) or, with the `redis` feature,
//! [`AxumSlice::redis_sessions`]; [`AxumSlice::sessions_from_env`] picks
//! Redis when `PARTON_REDIS_URL` (or `REDIS_URL`) is set and memory otherwise
//! ([`AxumSlice::sessions_from_env_with`] sets the cookie's [`SessionCookie`]
//! options on either). Handlers then take a [`Session`].
//!
//! **Compression** (opt-in, [`AxumSlice::compression`]): gzip and brotli as
//! the client's `Accept-Encoding` asks, around every route; already
//! compressed media (images but SVG, video, audio, fonts, archives, PDFs,
//! `application/octet-stream`), event streams, gRPC and tiny bodies are
//! passed through ([`AxumSlice::compression_skip`] adds more).
//!
//! HTTP handlers get the `Loaf` as router state. The [`Inject<T>`] extractor
//! fills in anything a sandwich handler parameter can be (`Dep<S>`,
//! `Context<T>`, or a [`FromCall`] type such as `parton_sea_orm::Db`), and
//! [`HttpError`] turns `sandwich::Error` into a response.
//!
//! ```no_run
//! use std::sync::Arc;
//! use axum::{routing::get, Router};
//! use parton_axum::{AxumSlice, HttpError, Inject, HTTP_ROUTES};
//! use sandwich::{slice, Context, Error, Jam, Loaf};
//!
//! struct Greeting(String);
//!
//! struct Hello;
//!
//! #[slice(name = "hello")]
//! impl Hello {
//!     #[on(HTTP_ROUTES)]
//!     async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
//!         Ok(r.route("/hello", get(hello)))
//!     }
//! }
//!
//! async fn hello(Inject(g): Inject<Context<Greeting>>) -> Result<String, HttpError> {
//!     Ok(g.0.clone())
//! }
//!
//! # async fn run() -> Result<(), Error> {
//! let (loaf, _report) = Jam::new("app")
//!     .context(Greeting("hi".into()))
//!     .slice(AxumSlice::bind("127.0.0.1:3000"))
//!     .slice(Hello)
//!     .load()
//!     .await?;
//! loaf.start().await?;
//! tokio::signal::ctrl_c().await.ok();
//! loaf.shutdown().await
//! # }
//! ```

mod client;
mod compression;
mod config;
mod error;
mod extract;
mod instance;
#[cfg(feature = "utoipa")]
mod openapi;
mod server;
mod sessions;

use std::marker::PhantomData;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use sandwich::{events, slice, Error, Event, Loaf, ResultExt, Signal};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

pub use client::{client_address, client_from, forwarded_for, Cidr, CidrError, ClientIp};
pub use compression::DEFAULT_SKIP as COMPRESSION_SKIP;
pub use config::{
    AxumConfig, AxumPartonConfig, DEFAULT_ADDR, ENV_ADDR, ENV_ADDR_FALLBACK, ENV_IDLE_TIMEOUT,
    ENV_MAX_CONNECTIONS, ENV_REDIS_URL, ENV_REDIS_URL_FALLBACK, ENV_TRUSTED_PROXIES,
    ENV_TRUSTED_PROXIES_FALLBACK,
};
pub use error::{default_code, format_errors, ErrorFormatter, ErrorInfo, HttpError};
pub use extract::{Inject, InjectRejection};
#[doc(hidden)]
pub use instance::__private;
pub use instance::{AxumInstance, Primary};
#[cfg(feature = "utoipa")]
pub use openapi::{openapi_document, openapi_document_for, HTTP_OPENAPI, HTTP_OPENAPI_DOC};
pub use sandwich::FromCall;
pub use server::DRAIN_GRACE;
#[cfg(feature = "redis")]
pub use sessions::redis::RedisSessionLayer;
pub use sessions::{default_layer as default_session_layer, SessionCookie, DEFAULT_SESSION_COOKIE};
/// tower-sessions, re-exported so apps and slices use the same version.
pub use tower_sessions::{self, Expiry, MemoryStore, Session, SessionManagerLayer, SessionStore};
/// The Redis session store and its client (`fred`), with the `redis` feature.
#[cfg(feature = "redis")]
pub use tower_sessions_redis_store as redis_store;
/// utoipa and utoipa-axum, re-exported (`utoipa` feature) so apps and
/// slices use the same versions.
#[cfg(feature = "utoipa")]
pub use {utoipa, utoipa_axum};

/// The slice name (of the [`Primary`] instance).
pub const NAME: &str = "axum";

/// Waterfall: each slice adds its routes and returns the router. The router
/// state is the [`Loaf`], so handlers can use [`Inject<T>`] or
/// `State<Loaf>`.
pub const HTTP_ROUTES: Event<Router<Loaf>> = Event::new("axum:routes");

/// Waterfall, after [`HTTP_ROUTES`] and after the `Loaf` is attached as
/// state: wrap the whole app (`router.layer(..)`). Layers apply to every
/// route, whichever slice added it. The first slice in the chain is the
/// innermost layer.
pub const HTTP_LAYERS: Event<Router> = Event::new("axum:layers");

/// Waterfall, last: wrap the whole app in middleware that runs **before**
/// route matching (`router.layer(..)`), so it can rewrite the URI, for
/// example to strip a `/o/<tenant>` prefix. The router each handler gets has
/// no routes of its own: the app (routes, [`HTTP_LAYERS`], sessions) is its
/// fallback service, which matches routes against the URI as these layers
/// left it. [`AxumSlice::pre_routing`] runs first, then the slices in order:
/// the last slice in the chain is the outermost layer.
///
/// [`HTTP_LAYERS`] middleware can't do this: in axum, `Router::layer` runs
/// after the route has been picked.
pub const HTTP_PRE_ROUTING: Event<Router> = Event::new("axum:pre-routing");

/// Emitted once the server is accepting connections, with its address.
pub const HTTP_SERVING: Signal<SocketAddr> = Signal::new("axum:serving");

/// How long `SHUTDOWN` waits for in-flight requests by default.
pub const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

/// Connections served at once by default ([`AxumSlice::max_connections`]).
pub const DEFAULT_MAX_CONNECTIONS: usize = 8192;

/// How long a connection may sit with no request in flight by default
/// ([`AxumSlice::idle_timeout`]).
pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(75);

/// The largest connection limit ([`AxumSlice::max_connections`]).
pub const MAX_CONNECTIONS_LIMIT: usize = tokio::sync::Semaphore::MAX_PERMITS;

/// The longest idle timeout ([`AxumSlice::idle_timeout`]).
pub const MAX_IDLE_TIMEOUT: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// What the builder and the environment settled on.
#[derive(Clone, Debug)]
struct Settings {
    trusted_proxies: Arc<[Cidr]>,
    max_connections: usize,
    idle_timeout: Option<Duration>,
}

enum Bind {
    Addr(String),
    /// [`AxumSlice::from_env`]: `PARTON_ADDR` at `INITIALIZE`, else
    /// [`DEFAULT_ADDR`].
    Env,
    Std(Mutex<Option<std::net::TcpListener>>),
}

struct Running {
    stop: oneshot::Sender<()>,
    task: JoinHandle<std::io::Result<()>>,
}

/// The slice. Build it with [`AxumSlice::bind`] or
/// [`AxumSlice::from_listener`] and add it to the `Jam`.
///
/// `AxumSlice` is the [`Primary`] instance: slice `axum`, [`HTTP_ROUTES`] and
/// friends. For a second server in the same app (a health port next to the
/// API), declare an instance with [`axum_instance!`] and add
/// `AxumSlice::bind(..).instance::<Health>()`: it is a different slice type,
/// named after the instance, with its own events, sessions and options.
pub struct AxumSlice<I = Primary> {
    bind: Bind,
    shutdown_timeout: Duration,
    listener: Mutex<Option<TcpListener>>,
    local_addr: Mutex<Option<SocketAddr>>,
    running: Mutex<Option<Running>>,
    drain_registered: AtomicBool,
    serve_early: bool,
    drain_last: bool,
    sessions: sessions::Sessions,
    compression: Option<compression::Compression>,
    trusted_proxies: Option<Vec<Cidr>>,
    max_connections: Option<usize>,
    idle_timeout: Option<Duration>,
    settings: Mutex<Option<Settings>>,
    /// The session cookie's `Secure`, when the slice knows it (`None`: a
    /// `configure` function the app wrote, or no sessions).
    cookie_secure: Option<bool>,
    connect_info: bool,
    pre_routing: Option<WrapRouter>,
    error_formatter: Option<ErrorFormatter>,
    drain_response: Option<server::DrainResponse>,
    config_checks: bool,
    parton_names_only: bool,
    #[cfg(feature = "utoipa")]
    openapi: openapi::OpenApiOptions,
    _instance: PhantomData<fn() -> I>,
}

type WrapRouter = Arc<dyn Fn(Router) -> Router + Send + Sync>;
impl AxumSlice {
    /// Serve on `addr` (`"0.0.0.0:8080"`, `"localhost:3000"`; port `0` picks
    /// a free port, see [`AxumSlice::local_addr`]). The address is bound
    /// during `INITIALIZE`, and again on each restart.
    pub fn bind(addr: impl Into<String>) -> Self {
        Self::with(Bind::Addr(addr.into()))
    }

    /// Serve on the address in `PARTON_ADDR` (or `ADDR`; [`AxumConfig`],
    /// read through the jam), else [`DEFAULT_ADDR`]. A value that is
    /// not `host:port` fails the load; like [`AxumSlice::bind`], the
    /// address is bound during `INITIALIZE`.
    pub fn from_env() -> Self {
        Self::with(Bind::Env)
    }

    /// Serve on a listener the app already bound. It is used once: a restart
    /// after `SHUTDOWN` fails with `Error::NotReady`.
    pub fn from_listener(listener: std::net::TcpListener) -> Self {
        Self::with(Bind::Std(Mutex::new(Some(listener))))
    }
}

#[slice(
    name = I::NAME,
    allow(I::ROUTES, I::LAYERS, I::PRE_ROUTING, I::SERVING)
)]
impl<I: AxumInstance> AxumSlice<I> {
    fn with(bind: Bind) -> Self {
        AxumSlice {
            bind,
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
            listener: Mutex::new(None),
            local_addr: Mutex::new(None),
            running: Mutex::new(None),
            drain_registered: AtomicBool::new(false),
            serve_early: false,
            drain_last: false,
            sessions: sessions::Sessions::Off,
            compression: None,
            trusted_proxies: None,
            max_connections: None,
            idle_timeout: None,
            settings: Mutex::new(None),
            cookie_secure: None,
            connect_info: false,
            pre_routing: None,
            error_formatter: None,
            drain_response: None,
            config_checks: true,
            parton_names_only: false,
            #[cfg(feature = "utoipa")]
            openapi: Default::default(),
            _instance: PhantomData,
        }
    }

    /// Declares the config section ([`AxumConfig`], or
    /// [`AxumPartonConfig`] with [`AxumSlice::parton_names_only`]) and this
    /// instance's OpenAPI events (`utoipa` feature).
    #[register]
    fn register_extra(&self, r: &mut sandwich::Registrar<Self>) {
        if self.parton_names_only {
            r.section::<AxumPartonConfig>();
        } else {
            r.section::<AxumConfig>();
        }
        #[cfg(feature = "utoipa")]
        r.allow(I::OPENAPI).allow(I::OPENAPI_DOC);
    }

    /// The settings from the environment: the section this slice declared.
    fn config(&self, loaf: &Loaf) -> Result<AxumConfig, Error> {
        Ok(if self.parton_names_only {
            loaf.section::<AxumPartonConfig>()?.0.clone()
        } else {
            (*loaf.section::<AxumConfig>()?).clone()
        })
    }

    /// Contribute no production checks ([`parton_config::check`]) when
    /// `on` is `false` (default `true`): for an app that configures the
    /// server itself and checks its own settings. The slice then installs
    /// no parton-config enforcer either; it runs only when another slice
    /// contributes a check or the app calls `parton_config::enforce`.
    /// Settings that do not parse still fail the load.
    pub fn config_checks(mut self, on: bool) -> Self {
        self.config_checks = on;
        self
    }

    /// Read only the `PARTON_*` variables ([`AxumPartonConfig`]): the old
    /// names `ADDR`, `TRUSTED_PROXIES` and `REDIS_URL` are neither read nor
    /// checked, so an app whose environment uses them for something else
    /// is not configured (or failed) by them. Default off (they are
    /// aliases).
    pub fn parton_names_only(mut self) -> Self {
        self.parton_names_only = true;
        self
    }

    /// The document [`HTTP_OPENAPI`] starts from (`utoipa` feature): its
    /// `info`, `servers`, components and paths are kept, and the slices'
    /// routes are merged into it. Without it, the document starts empty.
    ///
    /// ```no_run
    /// # use parton_axum::AxumSlice;
    /// use parton_axum::utoipa::OpenApi;
    ///
    /// #[derive(OpenApi)]
    /// #[openapi(info(title = "My API", version = "1.0.0"))]
    /// struct ApiDoc;
    ///
    /// let axum = AxumSlice::bind("0.0.0.0:3000")
    ///     .openapi(ApiDoc::openapi())
    ///     .serve_openapi("/api/v1/openapi.json");
    /// ```
    #[cfg(feature = "utoipa")]
    pub fn openapi(mut self, base: utoipa::openapi::OpenApi) -> Self {
        self.openapi.base = Some(base);
        self
    }

    /// Serve the merged OpenAPI document as JSON at `path` (`utoipa`
    /// feature).
    #[cfg(feature = "utoipa")]
    pub fn serve_openapi(mut self, path: impl Into<String>) -> Self {
        self.openapi.serve_at = Some(path.into());
        self
    }

    /// The OpenAPI document of the app last built (by `READY` or
    /// [`build_router_for`]), `None` before (`utoipa` feature).
    #[cfg(feature = "utoipa")]
    pub fn openapi_doc(&self) -> Option<utoipa::openapi::OpenApi> {
        lock(&self.openapi.last).clone()
    }

    /// Make this the server of instance `J` (declared with
    /// [`axum_instance!`]), keeping every option set so far. The slice is
    /// then named `J::NAME`, builds its app from `J::ROUTES`, `J::LAYERS` and
    /// `J::PRE_ROUTING`, and is found with `loaf.get::<AxumSlice<J>>()` or
    /// `Dep<AxumSlice<J>>`.
    ///
    /// ```no_run
    /// use parton_axum::{axum_instance, AxumSlice};
    ///
    /// axum_instance!(pub struct Health = "health");
    ///
    /// let api = AxumSlice::bind("0.0.0.0:8080");
    /// let health = AxumSlice::bind("0.0.0.0:9000").instance::<Health>();
    /// ```
    pub fn instance<J: AxumInstance>(self) -> AxumSlice<J> {
        AxumSlice {
            bind: self.bind,
            shutdown_timeout: self.shutdown_timeout,
            listener: self.listener,
            local_addr: self.local_addr,
            running: self.running,
            drain_registered: self.drain_registered,
            serve_early: self.serve_early,
            drain_last: self.drain_last,
            sessions: self.sessions,
            compression: self.compression,
            trusted_proxies: self.trusted_proxies,
            max_connections: self.max_connections,
            idle_timeout: self.idle_timeout,
            settings: self.settings,
            cookie_secure: self.cookie_secure,
            connect_info: self.connect_info,
            pre_routing: self.pre_routing,
            error_formatter: self.error_formatter,
            drain_response: self.drain_response,
            config_checks: self.config_checks,
            parton_names_only: self.parton_names_only,
            #[cfg(feature = "utoipa")]
            openapi: self.openapi,
            _instance: PhantomData,
        }
    }

    /// The instance's slice name (`"axum"` for [`Primary`]).
    pub fn instance_name(&self) -> &'static str {
        I::NAME
    }

    /// The proxies (address blocks: only the proxies' own, since a client
    /// inside one can choose its address) whose `X-Forwarded-For` is
    /// believed for [`ClientIp`]. Empty: the peer always. Without this,
    /// `PARTON_TRUSTED_PROXIES` (or `TRUSTED_PROXIES`, [`AxumConfig`]);
    /// default none. A `/0` block is refused in production.
    pub fn trusted_proxies(mut self, blocks: Vec<Cidr>) -> Self {
        self.trusted_proxies = Some(blocks);
        self
    }

    /// At most `n` connections at once; at the limit, new connections wait
    /// to be accepted, and an upgraded connection (a websocket) keeps its
    /// slot until it closes. `0`: no limit; more than
    /// [`MAX_CONNECTIONS_LIMIT`] fails `start()`. Without this,
    /// `PARTON_HTTP_MAX_CONNECTIONS` ([`AxumConfig`]); default
    /// [`DEFAULT_MAX_CONNECTIONS`].
    pub fn max_connections(mut self, n: usize) -> Self {
        self.max_connections = Some(n);
        self
    }

    /// Close a connection that has had no request in flight for `timeout`
    /// (`Duration::ZERO`: never; longer than [`MAX_IDLE_TIMEOUT`] fails
    /// `start()`). A running request, a response still being
    /// written (an event stream) and an upgraded connection (a websocket)
    /// are never idle. Without this, `PARTON_HTTP_IDLE_TIMEOUT`
    /// ([`AxumConfig`]); default [`DEFAULT_IDLE_TIMEOUT`].
    pub fn idle_timeout(mut self, timeout: Duration) -> Self {
        self.idle_timeout = Some(timeout);
        self
    }

    /// The builder's settings, with the section (`config`, the environment)
    /// for those the builder left out. The section's values were checked at
    /// load; a builder value out of range is an error naming the method.
    fn settle(&self, config: &AxumConfig) -> Result<Settings, String> {
        let trusted_proxies = self
            .trusted_proxies
            .clone()
            .or_else(|| config.trusted_proxies.clone())
            .unwrap_or_default();
        let max_connections = self
            .max_connections
            .or(config.max_connections)
            .unwrap_or(DEFAULT_MAX_CONNECTIONS);
        let idle_timeout = self
            .idle_timeout
            .or(config.idle_timeout)
            .unwrap_or(DEFAULT_IDLE_TIMEOUT);
        if let Some(n) = self.max_connections.filter(|n| *n > MAX_CONNECTIONS_LIMIT) {
            return Err(format!(
                "AxumSlice::max_connections: {n} connections is more than {MAX_CONNECTIONS_LIMIT}"
            ));
        }
        if let Some(t) = self.idle_timeout.filter(|t| *t > MAX_IDLE_TIMEOUT) {
            return Err(format!(
                "AxumSlice::idle_timeout: {t:?} is longer than {MAX_IDLE_TIMEOUT:?}"
            ));
        }
        Ok(Settings {
            trusted_proxies: trusted_proxies.into(),
            max_connections,
            idle_timeout: (!idle_timeout.is_zero()).then_some(idle_timeout),
        })
    }

    /// What `INITIALIZE` settled on, or (before it) the builder's settings
    /// with the defaults.
    fn settings(&self) -> Settings {
        if let Some(s) = lock(&self.settings).clone() {
            return s;
        }
        // a builder value out of range fails INITIALIZE; until then (a
        // router built without starting) only the trusted proxies matter
        self.settle(&AxumConfig::default())
            .unwrap_or_else(|_| Settings {
                trusted_proxies: self.trusted_proxies.clone().unwrap_or_default().into(),
                max_connections: DEFAULT_MAX_CONNECTIONS,
                idle_timeout: Some(DEFAULT_IDLE_TIMEOUT),
            })
    }

    /// Compress responses (gzip, brotli) when the client accepts it
    /// (default off). Skipped: what [`COMPRESSION_SKIP`] lists (media that
    /// is compressed already, archives such as `application/zip`, binary
    /// streams), `text/event-stream`, gRPC, bodies under 32 bytes, and
    /// responses that already have a `Content-Encoding`.
    pub fn compression(mut self, on: bool) -> Self {
        self.compression = on.then(|| self.compression.take().unwrap_or_default());
        self
    }

    /// Also leave responses whose `Content-Type` starts with `content_type`
    /// uncompressed (turns compression on).
    pub fn compression_skip(mut self, content_type: impl Into<String>) -> Self {
        let mut c = self.compression.take().unwrap_or_default();
        c.skip.push(content_type.into());
        self.compression = Some(c);
        self
    }

    /// Sessions from the environment: in Redis at `PARTON_REDIS_URL` (or
    /// `REDIS_URL`) when it is set and not empty, else in memory
    /// ([`MemoryStore`]: per replica, lost on restart; a config-check
    /// warning). The variable is read through the jam ([`AxumConfig`]) and
    /// the store picked at the first `INITIALIZE`. A URL without the `redis`
    /// feature fails the load rather than quietly keeping sessions in memory.
    pub fn sessions_from_env(self) -> Self {
        self.sessions_from_env_with(SessionCookie::default())
    }

    /// [`AxumSlice::sessions_from_env`], with `cookie` applied to whichever
    /// store it picks (`SessionCookie::default().secure(false)` for plain
    /// `http` in development; refused in production).
    pub fn sessions_from_env_with(mut self, cookie: SessionCookie) -> Self {
        self.cookie_secure = Some(cookie.secure);
        self.sessions = sessions::Sessions::FromEnv(sessions::FromEnvSessions::new(cookie));
        self
    }

    /// [`AxumSlice::sessions_from_env`] with the URL given: Redis at `url`,
    /// or memory for `None`.
    pub fn sessions_from(self, redis_url: Option<String>) -> Self {
        self.sessions_from_with(redis_url, SessionCookie::default())
    }

    /// [`AxumSlice::sessions_from`], with `cookie` applied to the store's
    /// layer.
    pub fn sessions_from_with(self, redis_url: Option<String>, cookie: SessionCookie) -> Self {
        let secure = cookie.secure;
        let mut me = match redis_url {
            #[cfg(feature = "redis")]
            Some(url) => self.redis_sessions_with(url, move |l| cookie.apply(l)),
            #[cfg(not(feature = "redis"))]
            Some(_) => {
                let mut me = self;
                me.sessions = sessions::Sessions::Unavailable(
                    "REDIS_URL is set, but parton-axum was built without the `redis` feature"
                        .into(),
                );
                me
            }
            None => {
                tracing::warn!(
                    "axum: no REDIS_URL; sessions are in memory (per replica, lost on restart)"
                );
                self.sessions_with(MemoryStore::default(), move |l| cookie.apply(l))
            }
        };
        me.cookie_secure = Some(secure);
        me
    }

    /// Render errors with `formatter` instead of as plain text: every
    /// [`HttpError`], [`InjectRejection`], parton-axum-oauth rejection and
    /// other [`ErrorInfo`] response, from any route or middleware. Headers
    /// such as `WWW-Authenticate` or `Retry-After` are kept.
    ///
    /// ```no_run
    /// # use parton_axum::{AxumSlice, ErrorInfo};
    /// use axum::{response::IntoResponse, Json};
    ///
    /// let axum = AxumSlice::bind("0.0.0.0:3000").error_formatter(|e: ErrorInfo| {
    ///     let mut body = serde_json::json!({ "code": e.code, "message": e.message });
    ///     if let Some(fields) = e.details {
    ///         body["fields"] = fields;
    ///     }
    ///     (e.status, Json(body)).into_response()
    /// });
    /// ```
    pub fn error_formatter<F>(mut self, formatter: F) -> Self
    where
        F: Fn(ErrorInfo) -> axum::response::Response + Send + Sync + 'static,
    {
        self.error_formatter = Some(Arc::new(formatter));
        self
    }

    /// The response to a request still running at the drain deadline
    /// ([`AxumSlice::shutdown_timeout`]), instead of the default. It is sent
    /// by the server, not the router, so no layer sees it; `Connection:
    /// close` is added to it. Without this, the [`AxumSlice::error_formatter`]
    /// renders an [`ErrorInfo`] (`503`, code `unavailable`, "the server is
    /// shutting down") when one is set, else it is that message as plain
    /// text.
    ///
    /// ```no_run
    /// # use parton_axum::AxumSlice;
    /// use axum::{http::StatusCode, response::IntoResponse, Json};
    ///
    /// let axum = AxumSlice::bind("0.0.0.0:3000").drain_response(|| {
    ///     let body = serde_json::json!({ "code": "shutting_down" });
    ///     (StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response()
    /// });
    /// ```
    pub fn drain_response<F>(mut self, response: F) -> Self
    where
        F: Fn() -> axum::response::Response + Send + Sync + 'static,
    {
        self.drain_response = Some(Arc::new(response));
        self
    }

    /// What [`AxumSlice::drain_response`] says is sent at the drain
    /// deadline.
    fn drain_response_or_default(&self) -> server::DrainResponse {
        if let Some(r) = &self.drain_response {
            return r.clone();
        }
        match &self.error_formatter {
            Some(formatter) => {
                let formatter = formatter.clone();
                Arc::new(move || {
                    let status = axum::http::StatusCode::SERVICE_UNAVAILABLE;
                    formatter(ErrorInfo::new(
                        status,
                        default_code(status),
                        server::SHUTTING_DOWN,
                    ))
                })
            }
            None => Arc::new(server::plain_unavailable),
        }
    }

    /// Wrap the app in middleware that runs before route matching, like an
    /// [`HTTP_PRE_ROUTING`] handler that runs first (innermost). Calling it
    /// again replaces the earlier function.
    ///
    /// ```no_run
    /// # use parton_axum::AxumSlice;
    /// use axum::{extract::Request, middleware::{self, Next}};
    ///
    /// async fn strip_tenant(mut req: Request, next: Next) -> axum::response::Response {
    ///     // rewrite req.uri_mut() here; the routes see the new path
    ///     next.run(req).await
    /// }
    ///
    /// let axum = AxumSlice::bind("0.0.0.0:3000")
    ///     .pre_routing(|app| app.layer(middleware::from_fn(strip_tenant)));
    /// ```
    pub fn pre_routing<F>(mut self, wrap: F) -> Self
    where
        F: Fn(Router) -> Router + Send + Sync + 'static,
    {
        self.pre_routing = Some(Arc::new(wrap));
        self
    }

    /// Serve with the peer's address, so handlers and middleware can take
    /// [`ConnectInfo<SocketAddr>`](axum::extract::ConnectInfo) (for rate
    /// limits or logging). Works with [`AxumSlice::bind`] and
    /// [`AxumSlice::from_listener`]. Off by default.
    ///
    /// [`build_router`] doesn't know the peer; in tests that call the router
    /// directly, add [`MockConnectInfo`](axum::extract::connect_info::MockConnectInfo)
    /// as a layer.
    pub fn with_connect_info(mut self) -> Self {
        self.connect_info = true;
        self
    }

    /// Whether [`AxumSlice::with_connect_info`] is on.
    pub fn connect_info_enabled(&self) -> bool {
        self.connect_info
    }

    /// Server-side sessions in `store`: handlers take a [`Session`]
    /// extractor. The layer wraps every route and every [`HTTP_LAYERS`]
    /// middleware. The cookie defaults are [`default_session_layer`]'s.
    ///
    /// ```no_run
    /// # use parton_axum::{AxumSlice, MemoryStore};
    /// let axum = AxumSlice::bind("0.0.0.0:3000").sessions(MemoryStore::default());
    /// ```
    pub fn sessions<St: SessionStore + Clone>(self, store: St) -> Self {
        let mut me = self.sessions_with(store, |layer| layer);
        me.cookie_secure = Some(true);
        me
    }

    /// [`AxumSlice::sessions`], then `configure` adjusts the layer (cookie
    /// name, `Secure`, expiry, domain, signed or private cookies). For local
    /// development over plain `http`, `|l| l.with_secure(false)`.
    pub fn sessions_with<St, F>(mut self, store: St, configure: F) -> Self
    where
        St: SessionStore + Clone,
        F: FnOnce(SessionManagerLayer<St>) -> SessionManagerLayer<St>,
    {
        let layer = configure(sessions::default_layer(store));
        self.sessions = sessions::Sessions::Ready(sessions::apply(layer));
        self.cookie_secure = None;
        self
    }

    /// Sessions in Redis at `url` (`redis://host:6379/0`,
    /// `rediss://user:pass@host`). The pool connects during `INITIALIZE`, so
    /// an unreachable Redis fails `start()`, and it is closed on `SHUTDOWN`.
    /// Sessions outlive app restarts and are shared by every replica.
    #[cfg(feature = "redis")]
    pub fn redis_sessions(self, url: impl Into<String>) -> Self {
        let mut me = self.redis_sessions_with(url, |layer| layer);
        me.cookie_secure = Some(true);
        me
    }

    /// [`AxumSlice::redis_sessions`], then `configure` adjusts the layer.
    #[cfg(feature = "redis")]
    pub fn redis_sessions_with<F>(mut self, url: impl Into<String>, configure: F) -> Self
    where
        F: Fn(RedisSessionLayer) -> RedisSessionLayer + Send + Sync + 'static,
    {
        self.sessions = sessions::Sessions::Redis(sessions::redis::RedisSessions::new(
            url.into(),
            Box::new(configure),
        ));
        self.cookie_secure = None;
        self
    }

    /// Whether sessions are configured, so handlers can take a [`Session`].
    pub fn sessions_enabled(&self) -> bool {
        self.sessions.enabled()
    }

    /// How long `SHUTDOWN` waits for in-flight requests (default
    /// [`DEFAULT_SHUTDOWN_TIMEOUT`]). Then those whose response has not
    /// started are answered `503`, given [`DRAIN_GRACE`] to be written,
    /// and the connections left are closed.
    pub fn shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = timeout;
        self
    }

    /// Start serving at this slice's own `INITIALIZE`, as soon as the
    /// listener is bound, instead of at `READY` (default off). For a probe
    /// port (`/startupz`, `/livez`, `/readyz`, `/metrics`) that must answer
    /// while the rest of the app is still starting.
    ///
    /// The app is built (`I::ROUTES`, `I::LAYERS`, `I::PRE_ROUTING`) and
    /// `I::SERVING` emitted right then, so **its routes, layers and
    /// `SERVING` handlers must not rely on any other slice having
    /// initialised**: they run before the slices that come after this one
    /// in dependency order, and requests arrive while those slices are
    /// still in `INITIALIZE`. Report readiness from shared state that the
    /// other slices fill in (a probe answering `503` until then), not by
    /// calling into them. Only slices ordered after this one (those that
    /// depend on it, or come later in the `Jam`) initialise after it starts
    /// serving: add the instance early.
    ///
    /// If `start()` then fails, the server keeps serving until
    /// [`AxumSlice::stop`] or `SHUTDOWN`.
    pub fn serve_from_initialize(mut self) -> Self {
        self.serve_early = true;
        self
    }

    /// Drain this server **last** on `SHUTDOWN` (default off): its drain
    /// is appended to the end of the `SHUTDOWN` chain at the first
    /// `INITIALIZE`, so it runs after every slice's `SHUTDOWN` handler
    /// (sandwich's reverse dependency order) and keeps answering until the
    /// rest of the app has stopped. The session store is closed then too.
    ///
    /// The default (off) drains *before* any slice's `SHUTDOWN`, so no
    /// request sees a half-stopped app; with this on, requests do. Use it
    /// only for routes that work while other slices shut down (probes).
    /// A shutdown cut short (`shutdown_with_timeout`, a failing handler
    /// with `shutdown()`) may not reach the drain; the server then goes
    /// with the runtime.
    pub fn drain_last(mut self) -> Self {
        self.drain_last = true;
        self
    }

    /// A health and metrics server for Kubernetes probes:
    /// [`AxumSlice::serve_from_initialize`] and [`AxumSlice::drain_last`],
    /// so startup and liveness probes answer while the app starts and
    /// while it drains. Read both methods' caveats.
    ///
    /// ```no_run
    /// use parton_axum::{axum_instance, AxumSlice};
    ///
    /// axum_instance!(pub struct Health = "health");
    ///
    /// let health = AxumSlice::bind("0.0.0.0:9000").probe_server().instance::<Health>();
    /// ```
    pub fn probe_server(self) -> Self {
        self.serve_from_initialize().drain_last()
    }

    /// Whether [`AxumSlice::serve_from_initialize`] is on.
    pub fn serves_from_initialize(&self) -> bool {
        self.serve_early
    }

    /// Whether [`AxumSlice::drain_last`] is on.
    pub fn drains_last(&self) -> bool {
        self.drain_last
    }

    /// The bound address, from `INITIALIZE` on. `None` before.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        *lock(&self.local_addr)
    }

    /// Whether the server task is running.
    pub fn is_serving(&self) -> bool {
        lock(&self.running)
            .as_ref()
            .is_some_and(|r| !r.task.is_finished())
    }

    /// Stop accepting connections and wait for in-flight requests, up to the
    /// shutdown timeout, then answer `503` to the ones still running and
    /// close the rest. Idempotent. `SHUTDOWN` calls it for you.
    pub async fn stop(&self) -> Result<(), Error> {
        // drop a listener that was bound but never served (start failed
        // between INITIALIZE and READY)
        lock(&self.listener).take();
        let Some(Running { stop, mut task }) = lock(&self.running).take() else {
            return Ok(());
        };
        let _ = stop.send(());
        // the server task drains on its own (503 at the shutdown timeout,
        // then DRAIN_GRACE); this is only a backstop
        let backstop = self.shutdown_timeout + DRAIN_GRACE + Duration::from_secs(5);
        match tokio::time::timeout(backstop, &mut task).await {
            Ok(Ok(result)) => result.handler_err(),
            Ok(Err(join)) if join.is_cancelled() => Ok(()),
            Ok(Err(join)) => Err(Error::msg(format!(
                "the {} server task failed: {join}",
                I::NAME
            ))),
            Err(_elapsed) => {
                tracing::warn!(
                    instance = I::NAME,
                    timeout = ?self.shutdown_timeout,
                    "axum: the server did not stop in time; aborting it"
                );
                task.abort();
                Ok(())
            }
        }
    }

    /// Reads the section (a bad value already failed the load) and
    /// contributes the production checks ([`parton_config::check`]): a
    /// session cookie that is not `Secure` and trusted proxy blocks that
    /// together cover every address are refused; a block broader than a /8
    /// (IPv4) or /16 (IPv6) and sessions in memory from
    /// [`AxumSlice::sessions_from_env`] are a warning.
    #[on(events::LOAD)]
    async fn load(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let config = self.config(&loaf)?;
        let from_env = matches!(self.sessions, sessions::Sessions::FromEnv(_));
        if from_env && config.redis_url.is_some() && !cfg!(feature = "redis") {
            return Err(Error::msg(format!(
                "axum: {ENV_REDIS_URL} is set, but parton-axum was built without the `redis` feature"
            )));
        }
        if !self.config_checks {
            return Ok(());
        }
        // the trusted proxies, and where they came from (named in the checks)
        let (proxies, proxies_from) = match &self.trusted_proxies {
            Some(t) => (t.clone(), "AxumSlice::trusted_proxies"),
            None => (
                config.trusted_proxies.clone().unwrap_or_default(),
                config::first_set(
                    loaf.env(),
                    if self.parton_names_only {
                        &[ENV_TRUSTED_PROXIES]
                    } else {
                        &[ENV_TRUSTED_PROXIES, ENV_TRUSTED_PROXIES_FALLBACK]
                    },
                )
                .map_or(ENV_TRUSTED_PROXIES, |(name, _)| name),
            ),
        };
        let open_proxies = Cidr::cover_every_address(&proxies);
        let broad_proxies: Vec<String> = proxies
            .iter()
            .filter(|b| b.is_broad())
            .map(Cidr::to_string)
            .collect();
        let insecure_cookie = self.cookie_secure == Some(false);
        let memory_sessions = from_env && config.redis_url.is_none();
        parton_config::check(&loaf, I::NAME, move |c| {
            if insecure_cookie {
                c.refuse(
                    "SessionCookie::secure",
                    "the session cookie is not `Secure`: browsers send it over plain http",
                );
            }
            if open_proxies {
                c.refuse(
                    proxies_from,
                    "trusts every address as a proxy: any client can choose its own address \
                     with X-Forwarded-For",
                );
            } else if !broad_proxies.is_empty() {
                c.warn(
                    proxies_from,
                    format!(
                        "trusts a block broader than a /8 (IPv4) or /16 (IPv6) as proxies ({}): \
                         a client inside it can choose its own address",
                        broad_proxies.join(", ")
                    ),
                );
            }
            if memory_sessions {
                c.warn(
                    ENV_REDIS_URL,
                    "is not set: sessions are in memory (per replica, lost on restart)",
                );
            }
        })
    }

    #[on(events::INITIALIZE)]
    async fn initialize(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let config = self.config(&loaf)?;
        let settings = self.settle(&config).map_err(Error::msg)?;
        *lock(&self.settings) = Some(settings);
        let listener = match &self.bind {
            Bind::Addr(addr) => TcpListener::bind(addr.as_str()).await.handler_err()?,
            Bind::Env => {
                let addr = config.addr.as_deref().unwrap_or(DEFAULT_ADDR);
                TcpListener::bind(addr).await.handler_err()?
            }
            Bind::Std(std) => {
                let std = lock(std).take().ok_or_else(|| {
                    Error::NotReady(format!("the {} listener (already used)", I::NAME))
                })?;
                std.set_nonblocking(true).handler_err()?;
                TcpListener::from_std(std).handler_err()?
            }
        };
        *lock(&self.local_addr) = Some(listener.local_addr().handler_err()?);
        *lock(&self.listener) = Some(listener);
        self.sessions
            .connect(config.redis_url.as_ref().map(|u| u.expose().as_str()))
            .await?;

        // Drain the server before every other SHUTDOWN handler. Slice
        // handlers run in reverse dependency order, which would stop the
        // slices behind our routes first; a runtime handler at the front of
        // the chain runs before all of them. With `drain_last`, at the end
        // of the chain instead (after every slice's handler), and it closes
        // the session store too.
        if !self.drain_registered.swap(true, Ordering::SeqCst) {
            let me = Arc::downgrade(&self);
            let label = format!("{}:drain", I::NAME);
            let last = self.drain_last;
            let drain = move |_cx| {
                let me = me.upgrade();
                async move {
                    let Some(me) = me else { return Ok(()) };
                    let stopped = me.stop().await;
                    if last {
                        me.sessions.close().await;
                    }
                    stopped
                }
            };
            if last {
                loaf.push_signal(events::SHUTDOWN, &label, drain)?;
            } else {
                loaf.unshift_signal(events::SHUTDOWN, &label, drain)?;
            }
        }
        if self.serve_early {
            self.serve(&loaf).await?;
        }
        Ok(())
    }

    #[on(events::READY)]
    async fn ready(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        if self.serve_early && lock(&self.running).is_some() {
            return Ok(()); // serving since INITIALIZE
        }
        self.serve(&loaf).await
    }

    /// Build the app and start the server task on the bound listener.
    async fn serve(&self, loaf: &Loaf) -> Result<(), Error> {
        let app = build_router_for::<I>(loaf).await?;
        let listener = lock(&self.listener)
            .take()
            .ok_or_else(|| Error::NotReady(format!("the {} listener", I::NAME)))?;
        let addr = listener.local_addr().handler_err()?;

        let settings = self.settings();
        let limits = server::Limits {
            max_connections: settings.max_connections,
            idle_timeout: settings.idle_timeout,
            shutdown_timeout: self.shutdown_timeout,
            connect_info: self.connect_info,
        };
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(server::serve(
            listener,
            app,
            limits,
            self.drain_response_or_default(),
            stopped,
        ));
        *lock(&self.running) = Some(Running { stop, task });
        tracing::info!(
            instance = I::NAME,
            %addr,
            max_connections = limits.max_connections,
            idle_timeout = ?limits.idle_timeout,
            trusted_proxies = settings.trusted_proxies.len(),
            "axum: serving"
        );
        loaf.emit(I::SERVING, addr).await
    }

    /// Stops the server if the drain handler was removed (`loaf.clear`),
    /// then closes the session store. This runs after the slices that
    /// depend on this one have shut down. With [`AxumSlice::drain_last`]
    /// it leaves both to the drain at the end of the chain.
    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>) -> Result<(), Error> {
        if self.drain_last && self.drain_registered.load(Ordering::SeqCst) {
            return Ok(());
        }
        let stopped = self.stop().await;
        self.sessions.close().await;
        stopped
    }
}

/// Build the app the way `READY` does, without serving it: run
/// [`HTTP_ROUTES`] (and with the `utoipa` feature, `HTTP_OPENAPI` and
/// `HTTP_OPENAPI_DOC`, merging the documented routes), attach the `Loaf` as
/// state, run [`HTTP_LAYERS`], wrap everything in the session layer if
/// sessions are configured (a Redis store only after `INITIALIZE` has
/// connected it) and the compression layer if [`AxumSlice::compression`] is
/// on, then make that the fallback of an empty router and run
/// [`AxumSlice::pre_routing`] and [`HTTP_PRE_ROUTING`] on it. Next, the
/// [`AxumSlice::error_formatter`] (if any) renders errors from every layer,
/// and the outermost layer attaches [`ClientIp`].
///
/// Useful in tests (`tower::ServiceExt::oneshot`) or to serve the app
/// yourself. For another instance, use [`build_router_for`].
pub async fn build_router(loaf: &Loaf) -> Result<Router, Error> {
    build_router_for::<Primary>(loaf).await
}

/// [`build_router`] for the server of instance `I`: its own events
/// (`I::ROUTES`, `I::LAYERS`, `I::PRE_ROUTING`) and the options of the
/// loaded `AxumSlice<I>`.
pub async fn build_router_for<I: AxumInstance>(loaf: &Loaf) -> Result<Router, Error> {
    let routes = loaf.execute(I::ROUTES, Router::new(), ()).await?;
    #[cfg(feature = "utoipa")]
    let routes = openapi::merge::<I>(loaf, routes).await?;
    let app = routes.with_state(loaf.clone());
    let app = loaf.execute(I::LAYERS, app, ()).await?;
    let slice = loaf.get::<AxumSlice<I>>();
    let app = match slice.as_ref().and_then(|a| a.sessions.current()) {
        Some(apply) => apply(app),
        None => app,
    };
    let app = match slice.as_ref().and_then(|a| a.compression.as_ref()) {
        Some(c) => c.apply(app),
        None => app,
    };
    // An empty router with the app as its fallback: layers on it run before
    // the app matches a route, so they can rewrite the URI.
    let outer = Router::new().fallback_service(app);
    let outer = match slice.as_ref().and_then(|a| a.pre_routing.clone()) {
        Some(wrap) => wrap(outer),
        None => outer,
    };
    let outer = loaf.execute(I::PRE_ROUTING, outer, ()).await?;
    let outer = match slice.as_ref().and_then(|a| a.error_formatter.clone()) {
        Some(formatter) => format_errors(outer, formatter),
        None => outer,
    };
    let trusted = slice
        .as_ref()
        .map(|a| a.settings().trusted_proxies)
        .unwrap_or_else(|| Vec::new().into());
    Ok(client::layer(outer, trusted))
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_come_from_the_builder_then_the_section() {
        let none = AxumConfig::default();
        let s = AxumSlice::bind("127.0.0.1:0").settle(&none).unwrap();
        assert!(s.trusted_proxies.is_empty());
        assert_eq!(s.max_connections, DEFAULT_MAX_CONNECTIONS);
        assert_eq!(s.idle_timeout, Some(DEFAULT_IDLE_TIMEOUT));

        let config = AxumConfig {
            trusted_proxies: Some(Cidr::parse_list("127.0.0.1, ::1").unwrap()),
            max_connections: Some(0),
            idle_timeout: Some(Duration::ZERO),
            redis_url: None,
            addr: None,
        };
        let s = AxumSlice::bind("127.0.0.1:0").settle(&config).unwrap();
        assert_eq!(s.trusted_proxies.len(), 2);
        assert_eq!(s.max_connections, 0);
        assert_eq!(s.idle_timeout, None);

        // the builder wins over the section
        let s = AxumSlice::bind("127.0.0.1:0")
            .trusted_proxies(Vec::new())
            .max_connections(3)
            .idle_timeout(Duration::from_secs(5))
            .settle(&config)
            .unwrap();
        assert!(s.trusted_proxies.is_empty());
        assert_eq!(s.max_connections, 3);
        assert_eq!(s.idle_timeout, Some(Duration::from_secs(5)));

        // the builder's values are checked at start, and the error names
        // the builder method (the section's were checked at load)
        let err = AxumSlice::bind("127.0.0.1:0")
            .max_connections(usize::MAX)
            .settle(&none)
            .unwrap_err();
        assert!(err.starts_with("AxumSlice::max_connections:"), "{err}");
        let err = AxumSlice::bind("127.0.0.1:0")
            .idle_timeout(Duration::MAX)
            .settle(&none)
            .unwrap_err();
        assert!(err.starts_with("AxumSlice::idle_timeout:"), "{err}");
        assert!(AxumSlice::bind("127.0.0.1:0")
            .max_connections(MAX_CONNECTIONS_LIMIT)
            .idle_timeout(MAX_IDLE_TIMEOUT)
            .settle(&none)
            .is_ok());
    }
}

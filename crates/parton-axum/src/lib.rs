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
//!      wrap the whole app in middleware.
//!
//!   Then [`HTTP_SERVING`] is emitted with the bound address.
//! - **`SHUTDOWN`**: the server stops accepting connections and drains
//!   in-flight requests (up to [`AxumSlice::shutdown_timeout`]) **before any
//!   slice's `SHUTDOWN` handler runs**, so no request sees a half-stopped app.
//!   Requests still running at the timeout whose response has not started
//!   are answered `503` (`Connection: close`), given [`DRAIN_GRACE`] to be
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
//! **Connections.** At most [`AxumSlice::max_connections`] at once
//! (default [`DEFAULT_MAX_CONNECTIONS`], `PARTON_HTTP_MAX_CONNECTIONS`, `0`
//! for no limit, at most [`MAX_CONNECTIONS_LIMIT`]): at the limit, new
//! connections wait to be accepted; an upgraded connection (a websocket)
//! keeps its slot until it closes. A
//! connection with no request in flight for [`AxumSlice::idle_timeout`]
//! (default [`DEFAULT_IDLE_TIMEOUT`], `PARTON_HTTP_IDLE_TIMEOUT` in
//! seconds, `0` for none, at most [`MAX_IDLE_TIMEOUT`]) is closed; a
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
//! The environment variables are read at `INITIALIZE`, each only when its
//! builder method was not called; a value that does not parse fails
//! `start()`.
//!
//! **Sessions:** [`AxumSlice::sessions`] (any tower-sessions store, such as
//! [`MemoryStore`]) or, with the `redis` feature,
//! [`AxumSlice::redis_sessions`]; [`AxumSlice::sessions_from_env`] picks
//! Redis when `REDIS_URL` is set and memory otherwise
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
mod error;
mod extract;
mod server;
mod sessions;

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
pub use error::HttpError;
pub use extract::{Inject, InjectRejection};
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

/// The slice name.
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

/// The trusted proxies (CIDR blocks, comma- or space-separated).
pub const ENV_TRUSTED_PROXIES: &str = "PARTON_TRUSTED_PROXIES";
/// Read when [`ENV_TRUSTED_PROXIES`] is not set (the name apps used with
/// `parton-auth-local`).
pub const ENV_TRUSTED_PROXIES_FALLBACK: &str = "TRUSTED_PROXIES";
/// The connection limit; `0`: none.
pub const ENV_MAX_CONNECTIONS: &str = "PARTON_HTTP_MAX_CONNECTIONS";
/// The idle timeout in seconds; `0`: none.
pub const ENV_IDLE_TIMEOUT: &str = "PARTON_HTTP_IDLE_TIMEOUT";

/// What the builder and the environment settled on.
#[derive(Clone, Debug)]
struct Settings {
    trusted_proxies: Arc<[Cidr]>,
    max_connections: usize,
    idle_timeout: Option<Duration>,
}

enum Bind {
    Addr(String),
    Std(Mutex<Option<std::net::TcpListener>>),
}

struct Running {
    stop: oneshot::Sender<()>,
    task: JoinHandle<std::io::Result<()>>,
}

/// The slice. Build it with [`AxumSlice::bind`] or
/// [`AxumSlice::from_listener`] and add it to the `Jam`.
pub struct AxumSlice {
    bind: Bind,
    shutdown_timeout: Duration,
    listener: Mutex<Option<TcpListener>>,
    local_addr: Mutex<Option<SocketAddr>>,
    running: Mutex<Option<Running>>,
    drain_registered: AtomicBool,
    sessions: sessions::Sessions,
    compression: Option<compression::Compression>,
    trusted_proxies: Option<Vec<Cidr>>,
    max_connections: Option<usize>,
    idle_timeout: Option<Duration>,
    settings: Mutex<Option<Settings>>,
}

#[slice(name = NAME, allow(HTTP_ROUTES, HTTP_LAYERS, HTTP_SERVING))]
impl AxumSlice {
    /// Serve on `addr` (`"0.0.0.0:8080"`, `"localhost:3000"`; port `0` picks
    /// a free port, see [`AxumSlice::local_addr`]). The address is bound
    /// during `INITIALIZE`, and again on each restart.
    pub fn bind(addr: impl Into<String>) -> Self {
        Self::with(Bind::Addr(addr.into()))
    }

    /// Serve on a listener the app already bound. It is used once: a restart
    /// after `SHUTDOWN` fails with `Error::NotReady`.
    pub fn from_listener(listener: std::net::TcpListener) -> Self {
        Self::with(Bind::Std(Mutex::new(Some(listener))))
    }

    fn with(bind: Bind) -> Self {
        AxumSlice {
            bind,
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
            listener: Mutex::new(None),
            local_addr: Mutex::new(None),
            running: Mutex::new(None),
            drain_registered: AtomicBool::new(false),
            sessions: sessions::Sessions::Off,
            compression: None,
            trusted_proxies: None,
            max_connections: None,
            idle_timeout: None,
            settings: Mutex::new(None),
        }
    }

    /// The proxies (address blocks: only the proxies' own, since a client
    /// inside one can choose its address) whose `X-Forwarded-For` is
    /// believed for [`ClientIp`]. Empty: the peer always. Without this,
    /// `PARTON_TRUSTED_PROXIES` (or `TRUSTED_PROXIES`) is read at
    /// `INITIALIZE`; default none.
    pub fn trusted_proxies(mut self, blocks: Vec<Cidr>) -> Self {
        self.trusted_proxies = Some(blocks);
        self
    }

    /// At most `n` connections at once; at the limit, new connections wait
    /// to be accepted, and an upgraded connection (a websocket) keeps its
    /// slot until it closes. `0`: no limit; more than
    /// [`MAX_CONNECTIONS_LIMIT`] fails `start()`. Without this,
    /// `PARTON_HTTP_MAX_CONNECTIONS` is read at `INITIALIZE`; default
    /// [`DEFAULT_MAX_CONNECTIONS`].
    pub fn max_connections(mut self, n: usize) -> Self {
        self.max_connections = Some(n);
        self
    }

    /// Close a connection that has had no request in flight for `timeout`
    /// (`Duration::ZERO`: never; longer than [`MAX_IDLE_TIMEOUT`] fails
    /// `start()`). A running request, a response still being
    /// written (an event stream) and an upgraded connection (a websocket)
    /// are never idle. Without this, `PARTON_HTTP_IDLE_TIMEOUT` (seconds) is
    /// read at `INITIALIZE`; default [`DEFAULT_IDLE_TIMEOUT`].
    pub fn idle_timeout(mut self, timeout: Duration) -> Self {
        self.idle_timeout = Some(timeout);
        self
    }

    /// The builder's settings, with the environment (`var`) for those the
    /// builder left out.
    fn settle(&self, var: impl Fn(&str) -> Option<String>) -> Result<Settings, String> {
        let var = |name: &str| var(name).filter(|v| !v.trim().is_empty());
        let trusted_proxies = match &self.trusted_proxies {
            Some(t) => t.clone(),
            None => match var(ENV_TRUSTED_PROXIES)
                .map(|v| (ENV_TRUSTED_PROXIES, v))
                .or_else(|| {
                    var(ENV_TRUSTED_PROXIES_FALLBACK).map(|v| (ENV_TRUSTED_PROXIES_FALLBACK, v))
                }) {
                Some((name, v)) => Cidr::parse_list(&v).map_err(|e| format!("{name}: {e}"))?,
                None => Vec::new(),
            },
        };
        let max_connections = match self.max_connections {
            Some(n) => n,
            None => match var(ENV_MAX_CONNECTIONS) {
                Some(v) => v.trim().parse().map_err(|_| {
                    format!("{ENV_MAX_CONNECTIONS}: `{v}` is not a number of connections")
                })?,
                None => DEFAULT_MAX_CONNECTIONS,
            },
        };
        let idle_timeout = match self.idle_timeout {
            Some(t) => t,
            None => match var(ENV_IDLE_TIMEOUT) {
                Some(v) => Duration::from_secs(v.trim().parse().map_err(|_| {
                    format!("{ENV_IDLE_TIMEOUT}: `{v}` is not a number of seconds")
                })?),
                None => DEFAULT_IDLE_TIMEOUT,
            },
        };
        // name where an out-of-range value came from
        if max_connections > MAX_CONNECTIONS_LIMIT {
            let from = match self.max_connections {
                Some(_) => "AxumSlice::max_connections",
                None => ENV_MAX_CONNECTIONS,
            };
            return Err(format!(
                "{from}: {max_connections} connections is more than {MAX_CONNECTIONS_LIMIT}"
            ));
        }
        if idle_timeout > MAX_IDLE_TIMEOUT {
            let from = match self.idle_timeout {
                Some(_) => "AxumSlice::idle_timeout",
                None => ENV_IDLE_TIMEOUT,
            };
            return Err(format!(
                "{from}: {idle_timeout:?} is longer than {MAX_IDLE_TIMEOUT:?}"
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
        self.settle(|_| None).unwrap_or_else(|_| Settings {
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

    /// Sessions from the environment: in Redis at `REDIS_URL` when it is set
    /// and not empty (which needs the `redis` feature: without it, `start()`
    /// fails rather than quietly keeping sessions in memory), else in memory
    /// ([`MemoryStore`]: per replica, lost on restart; a warning is logged).
    pub fn sessions_from_env(self) -> Self {
        self.sessions_from_env_with(SessionCookie::default())
    }

    /// [`AxumSlice::sessions_from_env`], with `cookie` applied to whichever
    /// store it picks (`SessionCookie::default().secure(false)` for plain
    /// `http` in development).
    pub fn sessions_from_env_with(self, cookie: SessionCookie) -> Self {
        let url = std::env::var("REDIS_URL")
            .ok()
            .filter(|v| !v.trim().is_empty());
        self.sessions_from_with(url, cookie)
    }

    /// [`AxumSlice::sessions_from_env`] with the URL given: Redis at `url`,
    /// or memory for `None`.
    pub fn sessions_from(self, redis_url: Option<String>) -> Self {
        self.sessions_from_with(redis_url, SessionCookie::default())
    }

    /// [`AxumSlice::sessions_from`], with `cookie` applied to the store's
    /// layer.
    pub fn sessions_from_with(self, redis_url: Option<String>, cookie: SessionCookie) -> Self {
        match redis_url {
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
        }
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
        self.sessions_with(store, |layer| layer)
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
        self
    }

    /// Sessions in Redis at `url` (`redis://host:6379/0`,
    /// `rediss://user:pass@host`). The pool connects during `INITIALIZE`, so
    /// an unreachable Redis fails `start()`, and it is closed on `SHUTDOWN`.
    /// Sessions outlive app restarts and are shared by every replica.
    #[cfg(feature = "redis")]
    pub fn redis_sessions(self, url: impl Into<String>) -> Self {
        self.redis_sessions_with(url, |layer| layer)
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
            Ok(Err(join)) => Err(Error::msg(format!("the axum server task failed: {join}"))),
            Err(_elapsed) => {
                tracing::warn!("axum: the server did not stop in time; aborting it");
                task.abort();
                Ok(())
            }
        }
    }

    #[on(events::INITIALIZE)]
    async fn initialize(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let settings = self
            .settle(|name| std::env::var(name).ok())
            .map_err(Error::msg)?;
        *lock(&self.settings) = Some(settings);
        let listener = match &self.bind {
            Bind::Addr(addr) => TcpListener::bind(addr.as_str()).await.handler_err()?,
            Bind::Std(std) => {
                let std = lock(std)
                    .take()
                    .ok_or_else(|| Error::NotReady("the axum listener (already used)".into()))?;
                std.set_nonblocking(true).handler_err()?;
                TcpListener::from_std(std).handler_err()?
            }
        };
        *lock(&self.local_addr) = Some(listener.local_addr().handler_err()?);
        *lock(&self.listener) = Some(listener);
        self.sessions.connect().await?;

        // Drain the server before every other SHUTDOWN handler. Slice
        // handlers run in reverse dependency order, which would stop the
        // slices behind our routes first; a runtime handler at the front of
        // the chain runs before all of them.
        if !self.drain_registered.swap(true, Ordering::SeqCst) {
            let me = Arc::downgrade(&self);
            loaf.unshift_signal(events::SHUTDOWN, "axum:drain", move |_cx| {
                let me = me.upgrade();
                async move {
                    match me {
                        Some(me) => me.stop().await,
                        None => Ok(()),
                    }
                }
            })?;
        }
        Ok(())
    }

    #[on(events::READY)]
    async fn ready(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let app = build_router(&loaf).await?;
        let listener = lock(&self.listener)
            .take()
            .ok_or_else(|| Error::NotReady("the axum listener".into()))?;
        let addr = listener.local_addr().handler_err()?;

        let settings = self.settings();
        let limits = server::Limits {
            max_connections: settings.max_connections,
            idle_timeout: settings.idle_timeout,
            shutdown_timeout: self.shutdown_timeout,
        };
        let (stop, stopped) = oneshot::channel::<()>();
        // the peer address is a request extension (`ConnectInfo<SocketAddr>`)
        let task = tokio::spawn(server::serve(listener, app, limits, stopped));
        *lock(&self.running) = Some(Running { stop, task });
        tracing::info!(
            %addr,
            max_connections = limits.max_connections,
            idle_timeout = ?limits.idle_timeout,
            trusted_proxies = settings.trusted_proxies.len(),
            "axum: serving"
        );
        loaf.emit(HTTP_SERVING, addr).await
    }

    /// Stops the server if the drain handler was removed (`loaf.clear`),
    /// then closes the session store. This runs after the slices that
    /// depend on this one have shut down.
    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>) -> Result<(), Error> {
        let stopped = self.stop().await;
        self.sessions.close().await;
        stopped
    }
}

/// Build the app the way `READY` does, without serving it: run
/// [`HTTP_ROUTES`], attach the `Loaf` as state, run [`HTTP_LAYERS`], then
/// wrap everything in the session layer if sessions are configured (a Redis
/// store only after `INITIALIZE` has connected it), and that in the
/// compression layer if [`AxumSlice::compression`] is on, and that in the
/// layer that gives every request its [`ClientIp`].
///
/// Useful in tests (`tower::ServiceExt::oneshot`) or to serve the app
/// yourself.
pub async fn build_router(loaf: &Loaf) -> Result<Router, Error> {
    let routes = loaf.execute(HTTP_ROUTES, Router::new(), ()).await?;
    let app = routes.with_state(loaf.clone());
    let app = loaf.execute(HTTP_LAYERS, app, ()).await?;
    let me = loaf.get::<AxumSlice>();
    let sessions = me.as_ref().and_then(|a| a.sessions.current());
    let app = match sessions {
        Some(apply) => apply(app),
        None => app,
    };
    let app = match me.as_ref().and_then(|a| a.compression.as_ref()) {
        Some(c) => c.apply(app),
        None => app,
    };
    let trusted = me
        .as_ref()
        .map(|a| a.settings().trusted_proxies)
        .unwrap_or_else(|| Vec::new().into());
    Ok(client::layer(app, trusted))
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env<'a>(vars: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
        move |name| {
            vars.iter()
                .find(|(k, _)| *k == name)
                .map(|(_, v)| v.to_string())
        }
    }

    #[test]
    fn settings_come_from_the_builder_then_the_environment() {
        let s = AxumSlice::bind("127.0.0.1:0").settle(env(&[])).unwrap();
        assert!(s.trusted_proxies.is_empty());
        assert_eq!(s.max_connections, DEFAULT_MAX_CONNECTIONS);
        assert_eq!(s.idle_timeout, Some(DEFAULT_IDLE_TIMEOUT));

        let vars = [
            (ENV_TRUSTED_PROXIES_FALLBACK, "10.0.0.0/8"),
            (ENV_MAX_CONNECTIONS, "0"),
            (ENV_IDLE_TIMEOUT, " 0 "),
        ];
        let s = AxumSlice::bind("127.0.0.1:0").settle(env(&vars)).unwrap();
        assert_eq!(s.trusted_proxies.len(), 1, "TRUSTED_PROXIES is read");
        assert_eq!(s.max_connections, 0);
        assert_eq!(s.idle_timeout, None);

        // the PARTON_ name wins over the fallback
        let vars = [
            (ENV_TRUSTED_PROXIES, "127.0.0.1, ::1"),
            (ENV_TRUSTED_PROXIES_FALLBACK, "10.0.0.0/8"),
            (ENV_IDLE_TIMEOUT, "5"),
        ];
        let s = AxumSlice::bind("127.0.0.1:0").settle(env(&vars)).unwrap();
        assert_eq!(s.trusted_proxies.len(), 2);
        assert_eq!(s.idle_timeout, Some(Duration::from_secs(5)));

        // the builder wins over the environment
        let s = AxumSlice::bind("127.0.0.1:0")
            .trusted_proxies(Vec::new())
            .max_connections(3)
            .idle_timeout(Duration::ZERO)
            .settle(env(&vars))
            .unwrap();
        assert!(s.trusted_proxies.is_empty());
        assert_eq!(s.max_connections, 3);
        assert_eq!(s.idle_timeout, None);

        // bad values are errors that name the variable
        let too_many = (MAX_CONNECTIONS_LIMIT + 1).to_string();
        let too_long = u64::MAX.to_string();
        for (k, v) in [
            (ENV_TRUSTED_PROXIES, "10.0.0.0/8,nope"),
            (ENV_MAX_CONNECTIONS, "-1"),
            (ENV_IDLE_TIMEOUT, "1.5"),
            (ENV_MAX_CONNECTIONS, too_many.as_str()),
            (ENV_IDLE_TIMEOUT, too_long.as_str()),
        ] {
            let err = AxumSlice::bind("127.0.0.1:0")
                .settle(env(&[(k, v)]))
                .unwrap_err();
            assert!(err.starts_with(k), "{err}");
        }
        // the builder's values are checked too, and the error names the
        // builder method, not the variable
        let err = AxumSlice::bind("127.0.0.1:0")
            .max_connections(usize::MAX)
            .settle(env(&[]))
            .unwrap_err();
        assert!(err.starts_with("AxumSlice::max_connections:"), "{err}");
        let err = AxumSlice::bind("127.0.0.1:0")
            .idle_timeout(Duration::MAX)
            .settle(env(&[]))
            .unwrap_err();
        assert!(err.starts_with("AxumSlice::idle_timeout:"), "{err}");
        assert!(AxumSlice::bind("127.0.0.1:0")
            .max_connections(MAX_CONNECTIONS_LIMIT)
            .idle_timeout(MAX_IDLE_TIMEOUT)
            .settle(env(&[]))
            .is_ok());
    }
}

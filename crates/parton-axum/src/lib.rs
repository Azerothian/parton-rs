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
//!
//! **Sessions:** [`AxumSlice::sessions`] (any tower-sessions store, such as
//! [`MemoryStore`]) or, with the `redis` feature,
//! [`AxumSlice::redis_sessions`]. Handlers then take a [`Session`].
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

mod error;
mod extract;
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

pub use error::{default_code, format_errors, ErrorFormatter, ErrorInfo, HttpError};
pub use extract::{Inject, InjectRejection};
pub use sandwich::FromCall;
#[cfg(feature = "redis")]
pub use sessions::redis::RedisSessionLayer;
pub use sessions::{default_layer as default_session_layer, DEFAULT_SESSION_COOKIE};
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
    connect_info: bool,
    pre_routing: Option<WrapRouter>,
    error_formatter: Option<ErrorFormatter>,
}

type WrapRouter = Arc<dyn Fn(Router) -> Router + Send + Sync>;

#[slice(name = NAME, allow(HTTP_ROUTES, HTTP_LAYERS, HTTP_PRE_ROUTING, HTTP_SERVING))]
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
            connect_info: false,
            pre_routing: None,
            error_formatter: None,
        }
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

    /// How long `SHUTDOWN` waits for in-flight requests before it aborts
    /// them (default [`DEFAULT_SHUTDOWN_TIMEOUT`]).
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
    /// shutdown timeout, then abort the rest. Idempotent. `SHUTDOWN` calls
    /// it for you.
    pub async fn stop(&self) -> Result<(), Error> {
        // drop a listener that was bound but never served (start failed
        // between INITIALIZE and READY)
        lock(&self.listener).take();
        let Some(Running { stop, mut task }) = lock(&self.running).take() else {
            return Ok(());
        };
        let _ = stop.send(());
        match tokio::time::timeout(self.shutdown_timeout, &mut task).await {
            Ok(Ok(result)) => result.handler_err(),
            Ok(Err(join)) if join.is_cancelled() => Ok(()),
            Ok(Err(join)) => Err(Error::msg(format!("the axum server task failed: {join}"))),
            Err(_elapsed) => {
                tracing::warn!(
                    timeout = ?self.shutdown_timeout,
                    "axum: in-flight requests did not finish in time; aborting them"
                );
                task.abort();
                Ok(())
            }
        }
    }

    #[on(events::INITIALIZE)]
    async fn initialize(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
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

        let (stop, stopped) = oneshot::channel::<()>();
        let stopped = async {
            let _ = stopped.await;
        };
        let task = if self.connect_info {
            let app = app.into_make_service_with_connect_info::<SocketAddr>();
            tokio::spawn(async move {
                axum::serve(listener, app)
                    .with_graceful_shutdown(stopped)
                    .await
            })
        } else {
            tokio::spawn(async move {
                axum::serve(listener, app)
                    .with_graceful_shutdown(stopped)
                    .await
            })
        };
        *lock(&self.running) = Some(Running { stop, task });
        tracing::info!(%addr, "axum: serving");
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
/// [`HTTP_ROUTES`], attach the `Loaf` as state, run [`HTTP_LAYERS`], wrap
/// everything in the session layer if sessions are configured (a Redis
/// store only after `INITIALIZE` has connected it), then make that the
/// fallback of an empty router and run [`AxumSlice::pre_routing`] and
/// [`HTTP_PRE_ROUTING`] on it. Last, the [`AxumSlice::error_formatter`] (if
/// any) wraps it all, so it renders errors from every layer.
///
/// Useful in tests (`tower::ServiceExt::oneshot`) or to serve the app
/// yourself.
pub async fn build_router(loaf: &Loaf) -> Result<Router, Error> {
    let routes = loaf.execute(HTTP_ROUTES, Router::new(), ()).await?;
    let app = routes.with_state(loaf.clone());
    let app = loaf.execute(HTTP_LAYERS, app, ()).await?;
    let slice = loaf.get::<AxumSlice>();
    let app = match slice.as_ref().and_then(|a| a.sessions.current()) {
        Some(apply) => apply(app),
        None => app,
    };
    // An empty router with the app as its fallback: layers on it run before
    // the app matches a route, so they can rewrite the URI.
    let outer = Router::new().fallback_service(app);
    let outer = match slice.as_ref().and_then(|a| a.pre_routing.clone()) {
        Some(wrap) => wrap(outer),
        None => outer,
    };
    let outer = loaf.execute(HTTP_PRE_ROUTING, outer, ()).await?;
    Ok(match slice.and_then(|a| a.error_formatter.clone()) {
        Some(formatter) => format_errors(outer, formatter),
        None => outer,
    })
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

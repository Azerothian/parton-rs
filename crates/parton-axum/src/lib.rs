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
mod instance;
#[cfg(feature = "utoipa")]
mod openapi;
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

pub use error::{default_code, format_errors, ErrorFormatter, ErrorInfo, HttpError};
pub use extract::{Inject, InjectRejection};
#[doc(hidden)]
pub use instance::__private;
pub use instance::{AxumInstance, Primary};
#[cfg(feature = "utoipa")]
pub use openapi::{openapi_document, openapi_document_for, HTTP_OPENAPI, HTTP_OPENAPI_DOC};
pub use sandwich::FromCall;
#[cfg(feature = "redis")]
pub use sessions::redis::RedisSessionLayer;
pub use sessions::{default_layer as default_session_layer, DEFAULT_SESSION_COOKIE};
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
    sessions: sessions::Sessions,
    connect_info: bool,
    pre_routing: Option<WrapRouter>,
    error_formatter: Option<ErrorFormatter>,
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

    /// Serve on a listener the app already bound. It is used once: a restart
    /// after `SHUTDOWN` fails with `Error::NotReady`.
    pub fn from_listener(listener: std::net::TcpListener) -> Self {
        Self::with(Bind::Std(Mutex::new(Some(listener))))
    }
}

#[slice(name = I::NAME, allow(I::ROUTES, I::LAYERS, I::PRE_ROUTING, I::SERVING))]
impl<I: AxumInstance> AxumSlice<I> {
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
            #[cfg(feature = "utoipa")]
            openapi: Default::default(),
            _instance: PhantomData,
        }
    }

    /// Declares this instance's OpenAPI events (`utoipa` feature).
    #[register]
    fn register_openapi(&self, r: &mut sandwich::Registrar<Self>) {
        #[cfg(feature = "utoipa")]
        r.allow(I::OPENAPI).allow(I::OPENAPI_DOC);
        #[cfg(not(feature = "utoipa"))]
        let _ = r;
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
            sessions: self.sessions,
            connect_info: self.connect_info,
            pre_routing: self.pre_routing,
            error_formatter: self.error_formatter,
            #[cfg(feature = "utoipa")]
            openapi: self.openapi,
            _instance: PhantomData,
        }
    }

    /// The instance's slice name (`"axum"` for [`Primary`]).
    pub fn instance_name(&self) -> &'static str {
        I::NAME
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
            Ok(Err(join)) => Err(Error::msg(format!(
                "the {} server task failed: {join}",
                I::NAME
            ))),
            Err(_elapsed) => {
                tracing::warn!(
                    instance = I::NAME,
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
                let std = lock(std).take().ok_or_else(|| {
                    Error::NotReady(format!("the {} listener (already used)", I::NAME))
                })?;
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
            let label = format!("{}:drain", I::NAME);
            loaf.unshift_signal(events::SHUTDOWN, &label, move |_cx| {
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
        let app = build_router_for::<I>(&loaf).await?;
        let listener = lock(&self.listener)
            .take()
            .ok_or_else(|| Error::NotReady(format!("the {} listener", I::NAME)))?;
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
        tracing::info!(instance = I::NAME, %addr, "axum: serving");
        loaf.emit(I::SERVING, addr).await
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
/// [`HTTP_ROUTES`] (and with the `utoipa` feature, `HTTP_OPENAPI` and
/// `HTTP_OPENAPI_DOC`, merging the documented routes), attach the `Loaf` as state, run [`HTTP_LAYERS`], wrap
/// everything in the session layer if sessions are configured (a Redis
/// store only after `INITIALIZE` has connected it), then make that the
/// fallback of an empty router and run [`AxumSlice::pre_routing`] and
/// [`HTTP_PRE_ROUTING`] on it. Last, the [`AxumSlice::error_formatter`] (if
/// any) wraps it all, so it renders errors from every layer.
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
    // An empty router with the app as its fallback: layers on it run before
    // the app matches a route, so they can rewrite the URI.
    let outer = Router::new().fallback_service(app);
    let outer = match slice.as_ref().and_then(|a| a.pre_routing.clone()) {
        Some(wrap) => wrap(outer),
        None => outer,
    };
    let outer = loaf.execute(I::PRE_ROUTING, outer, ()).await?;
    Ok(match slice.and_then(|a| a.error_formatter.clone()) {
        Some(formatter) => format_errors(outer, formatter),
        None => outer,
    })
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

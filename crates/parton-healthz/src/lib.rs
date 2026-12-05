//! # parton-healthz
//!
//! The TS `healthz` module: a [`HealthzSlice`] serving `GET /healthz` on its
//! own listener (default [`DEFAULT_ADDR`]), apart from the app's HTTP server,
//! so a probe works whatever the app's routes, layers and authentication do.
//!
//! - **`INITIALIZE`** binds the listener, so a port in use fails
//!   `loaf.start()`.
//! - **`READY`** starts serving.
//! - **`SHUTDOWN`**: `/healthz` answers "Not OK" from the very start of
//!   shutdown (a handler unshifted to the front of `SHUTDOWN`, so load
//!   balancers stop sending traffic while the other slices stop), and the
//!   server stops in the slice's own `SHUTDOWN` handler. (The TS module's
//!   shutdown handler was never registered, so its server outlived the app.)
//!
//! The answer is the [`HEALTHZ_CHECK`] chain: each handler gets `true` and
//! returns whether its part of the app is healthy. The chain stops at the
//! first `false`, and an error counts as unhealthy. `200 OK` when every
//! handler said `true` (or there are none), else `500 Not OK`. Why a check
//! failed is logged, never answered.
//!
//! ```ignore
//! #[on(HEALTHZ_CHECK)]
//! async fn healthy(self: Arc<Self>, db: Db, ok: bool) -> Result<bool, Error> {
//!     Ok(ok && db.ping().await.is_ok())
//! }
//! ```

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use axum::Router;
use sandwich::{events, slice, Error, Event, Loaf, ResultExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// The slice name.
pub const NAME: &str = "healthz";

/// The default listen address.
pub const DEFAULT_ADDR: &str = "127.0.0.1:9876";

/// The path served.
pub const PATH: &str = "/healthz";

/// `condition` chain, once per request: return `ok && <your check>`. The
/// first `false` ends the chain and makes the answer "Not OK".
pub const HEALTHZ_CHECK: Event<bool> = Event::new("healthz:check");

struct Running {
    stop: oneshot::Sender<()>,
    task: JoinHandle<std::io::Result<()>>,
}

/// The slice. Build it with [`HealthzSlice::new`] (on [`DEFAULT_ADDR`]) or
/// [`HealthzSlice::bind`].
pub struct HealthzSlice {
    addr: String,
    listener: Mutex<Option<TcpListener>>,
    local_addr: Mutex<Option<SocketAddr>>,
    running: Mutex<Option<Running>>,
    stopping: Arc<AtomicBool>,
    stopping_registered: AtomicBool,
}

impl Default for HealthzSlice {
    fn default() -> Self {
        Self::bind(DEFAULT_ADDR)
    }
}

/// Run the [`HEALTHZ_CHECK`] chain: `true` when every handler said so. An
/// error is logged and counts as unhealthy.
pub async fn check(loaf: &Loaf) -> bool {
    match loaf.condition(HEALTHZ_CHECK, |ok| !*ok, true, ()).await {
        Ok(ok) => ok,
        Err(e) => {
            tracing::warn!(error = %e, "healthz: a check failed");
            false
        }
    }
}

#[derive(Clone)]
struct AppState {
    loaf: Loaf,
    stopping: Arc<AtomicBool>,
}

async fn healthz(State(st): State<AppState>) -> (StatusCode, &'static str) {
    if !st.stopping.load(Ordering::SeqCst) && check(&st.loaf).await {
        (StatusCode::OK, "OK")
    } else {
        (StatusCode::INTERNAL_SERVER_ERROR, "Not OK")
    }
}

#[slice(name = NAME, allow(HEALTHZ_CHECK))]
impl HealthzSlice {
    /// Serve on [`DEFAULT_ADDR`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Serve on `addr` (`"0.0.0.0:9876"`; port `0` picks a free port, see
    /// [`HealthzSlice::local_addr`]).
    pub fn bind(addr: impl Into<String>) -> Self {
        HealthzSlice {
            addr: addr.into(),
            listener: Mutex::new(None),
            local_addr: Mutex::new(None),
            running: Mutex::new(None),
            stopping: Arc::new(AtomicBool::new(false)),
            stopping_registered: AtomicBool::new(false),
        }
    }

    /// The bound address, from `INITIALIZE` on.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        *lock(&self.local_addr)
    }

    /// Whether the server task is running.
    pub fn is_serving(&self) -> bool {
        lock(&self.running)
            .as_ref()
            .is_some_and(|r| !r.task.is_finished())
    }

    /// Stop serving (in-flight probes finish). Idempotent; `SHUTDOWN` calls it.
    pub async fn stop(&self) -> Result<(), Error> {
        lock(&self.listener).take();
        let Some(Running { stop, task }) = lock(&self.running).take() else {
            return Ok(());
        };
        let _ = stop.send(());
        match task.await {
            Ok(result) => result.handler_err(),
            Err(join) if join.is_cancelled() => Ok(()),
            Err(join) => Err(Error::msg(format!(
                "the healthz server task failed: {join}"
            ))),
        }
    }

    #[on(events::INITIALIZE)]
    async fn initialize(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let listener = TcpListener::bind(self.addr.as_str()).await.handler_err()?;
        *lock(&self.local_addr) = Some(listener.local_addr().handler_err()?);
        *lock(&self.listener) = Some(listener);
        if !self.stopping_registered.swap(true, Ordering::SeqCst) {
            let stopping = self.stopping.clone();
            loaf.unshift_signal(events::SHUTDOWN, "healthz:stopping", move |_cx| {
                stopping.store(true, Ordering::SeqCst);
                async { Ok(()) }
            })?;
        }
        Ok(())
    }

    #[on(events::READY)]
    async fn ready(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let listener = lock(&self.listener)
            .take()
            .ok_or_else(|| Error::NotReady("the healthz listener".into()))?;
        let addr = listener.local_addr().handler_err()?;
        self.stopping.store(false, Ordering::SeqCst);
        let app = Router::new()
            .route(PATH, get(healthz))
            .with_state(AppState {
                loaf,
                stopping: self.stopping.clone(),
            });
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = stopped.await;
                })
                .await
        });
        *lock(&self.running) = Some(Running { stop, task });
        tracing::info!(%addr, "healthz: serving {PATH}");
        Ok(())
    }

    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>) -> Result<(), Error> {
        self.stopping.store(true, Ordering::SeqCst);
        self.stop().await
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

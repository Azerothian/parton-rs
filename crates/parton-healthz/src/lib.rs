//! # parton-healthz
//!
//! The probe port: a [`HealthzSlice`] serving the Kubernetes probes on its
//! own listener (default [`DEFAULT_ADDR`]), apart from the app's HTTP server,
//! so a probe works whatever the app's routes, layers and authentication do.
//! It answers from its own `INITIALIZE` (as soon as the port is bound, while
//! the rest of the app is still starting) until every other slice's
//! `SHUTDOWN` has run, so the probes answer through startup and shutdown.
//!
//! - **`GET /startupz`** ([`STARTUP_PATH`], `startupProbe`): `200` once the
//!   app has started (sandwich's [`Phase::Running`]), `503` while it starts
//!   (connecting, the startup DDL, ...) or stops.
//! - **`GET /livez`** ([`LIVENESS_PATH`], `livenessProbe`): sandwich's
//!   liveness report ([`Probe::Liveness`]): `200` unless the app is stopping
//!   or a liveness check fails. parton's slices register no dependency as a
//!   liveness check, so an outage of the database, SpiceDB, Temporal or the
//!   bucket never restarts the process.
//! - **`GET /readyz`** ([`READINESS_PATH`], `readinessProbe`): `200` when the
//!   app is running and ready to take work: sandwich's readiness report
//!   (every slice loaded, none degraded, every readiness check passing: the
//!   database's, SpiceDB's, the bucket's, Temporal's, the app's own) and the
//!   [`HEALTHZ_CHECK`] chain (parton-sea-orm: unhealthy while a security
//!   startup DDL is deferred). `503` otherwise.
//! - **`GET /healthz`** ([`PATH`]): `/readyz` answered as before
//!   (`200 OK` / `500 Not OK`), for probes configured before the others.
//!
//! The bodies name the phase and each check with `ok` or `not ok`; why a
//! check failed is logged (at `warn`), never answered. Each probe's checks
//! have [`HealthzSlice::probe_timeout`] (default [`PROBE_TIMEOUT`]) to
//! answer; a slower one counts as failed.
//!
//! - **`INITIALIZE`** binds the listener (a port in use fails
//!   `loaf.start()`) and starts serving. Only the slices initialised after
//!   it (those added after it in the `Jam`, or depending on it) start while
//!   the probes answer: **add it first**. If `start()` then fails, it keeps
//!   serving until [`HealthzSlice::stop`] or `SHUTDOWN`.
//! - **`SHUTDOWN`**: `/readyz` and `/healthz` fail from the very start (the
//!   loaf is [`Phase::Stopping`]), so load balancers stop sending traffic,
//!   and the server stops last (`healthz:drain`, pushed to the end of the
//!   `SHUTDOWN` chain), after every other slice has stopped.
//!
//! The [`HEALTHZ_CHECK`] chain: each handler gets `true` and returns whether
//! its part of the app is healthy. The chain stops at the first `false`, and
//! an error counts as unhealthy. A new check is better a sandwich readiness
//! check (`r.readiness(..)` in a `#[register]` method), which `/readyz` runs
//! with the others and names in its answer.
//!
//! ```ignore
//! #[register]
//! fn checks(self: &Arc<Self>, r: &mut Registrar<Self>) {
//!     r.readiness("queue", |me| async move { me.queue.ping().await.map_err(|e| e.to_string()) });
//! }
//! ```

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use axum::Router;
use sandwich::{events, slice, Error, Event, HealthReport, Loaf, Phase, Probe, ResultExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// The slice name.
pub const NAME: &str = "healthz";

/// The default listen address.
pub const DEFAULT_ADDR: &str = "127.0.0.1:9876";

/// The readiness probe under its first name (`200 OK` / `500 Not OK`).
pub const PATH: &str = "/healthz";

/// The startup probe's path.
pub const STARTUP_PATH: &str = "/startupz";

/// The liveness probe's path.
pub const LIVENESS_PATH: &str = "/livez";

/// The readiness probe's path.
pub const READINESS_PATH: &str = "/readyz";

/// Every path the probe port serves.
pub const PATHS: [&str; 4] = [STARTUP_PATH, LIVENESS_PATH, READINESS_PATH, PATH];

/// How long a probe's checks may take before they count as failed (below
/// Kubernetes' default probe timeout, 1 s).
pub const PROBE_TIMEOUT: Duration = Duration::from_millis(750);

/// `condition` chain, once per `/readyz` / `/healthz` request: return
/// `ok && <your check>`. The first `false` ends the chain and fails the
/// probe.
pub const HEALTHZ_CHECK: Event<bool> = Event::new("healthz:check");

struct Running {
    stop: oneshot::Sender<()>,
    task: JoinHandle<std::io::Result<()>>,
}

/// The slice. Build it with [`HealthzSlice::new`] (on [`DEFAULT_ADDR`]) or
/// [`HealthzSlice::bind`], and add it to the `Jam` before any other slice.
pub struct HealthzSlice {
    addr: String,
    timeout: Duration,
    local_addr: Mutex<Option<SocketAddr>>,
    running: Mutex<Option<Running>>,
    drain_registered: AtomicBool,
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

/// The probes' routes ([`PATHS`]) on `loaf`, with the loaded
/// [`HealthzSlice`]'s timeout (else [`PROBE_TIMEOUT`]): what the probe
/// port serves, to call in-process (`tower::ServiceExt::oneshot`) or to
/// serve yourself.
pub fn router(loaf: Loaf) -> Router {
    let timeout = loaf
        .get::<HealthzSlice>()
        .map_or(PROBE_TIMEOUT, |h| h.timeout);
    routes(Probes { loaf, timeout })
}

#[derive(Clone)]
struct Probes {
    loaf: Loaf,
    timeout: Duration,
}

fn routes(state: Probes) -> Router {
    Router::new()
        .route(STARTUP_PATH, get(startupz))
        .route(LIVENESS_PATH, get(livez))
        .route(READINESS_PATH, get(readyz))
        .route(PATH, get(healthz))
        .with_state(state)
}

fn phase_name(phase: Phase) -> &'static str {
    match phase {
        Phase::Loaded => "loaded",
        Phase::Starting => "starting",
        Phase::Running => "running",
        Phase::Stopping => "stopping",
        Phase::Stopped => "stopped",
        _ => "unknown",
    }
}

fn ok_text(ok: bool) -> &'static str {
    if ok {
        "ok"
    } else {
        "not ok"
    }
}

fn status(ok: bool) -> StatusCode {
    if ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

/// The report as an answer: the phase and each check, `ok` or `not ok`;
/// why each failed goes to the log.
fn body(what: &str, report: &HealthReport, extra: &[(&str, bool)], ok: bool) -> String {
    let mut out = format!(
        "{what}: {}\nphase: {}",
        ok_text(ok),
        phase_name(report.phase)
    );
    for c in &report.checks {
        out.push_str(&format!("\n{}: {}", c.name, ok_text(c.is_ok())));
        if let Err(why) = &c.result {
            tracing::warn!(probe = what, check = %c.name, reason = %why, "healthz: a probe check failed");
        }
    }
    for (name, passed) in extra {
        out.push_str(&format!("\n{name}: {}", ok_text(*passed)));
    }
    out.push('\n');
    out
}

/// Whether the app is ready, and the answer's body.
async fn readiness(p: &Probes) -> (bool, String) {
    let (report, chain) = tokio::join!(
        p.loaf.probe_within(Probe::Readiness, p.timeout),
        // the chain (it logs why it failed)
        async {
            tokio::time::timeout(p.timeout, check(&p.loaf))
                .await
                .unwrap_or_else(|_| {
                    tracing::warn!("healthz: the healthz:check chain timed out");
                    false
                })
        }
    );
    let ok = report.is_ok() && chain;
    (ok, body("ready", &report, &[("healthz-checks", chain)], ok))
}

async fn startupz(State(p): State<Probes>) -> (StatusCode, String) {
    let phase = p.loaf.phase();
    let ok = phase == Phase::Running;
    (
        status(ok),
        format!("started: {}\nphase: {}\n", ok_text(ok), phase_name(phase)),
    )
}

async fn livez(State(p): State<Probes>) -> (StatusCode, String) {
    let report = p.loaf.probe_within(Probe::Liveness, p.timeout).await;
    let ok = report.is_ok();
    (status(ok), body("live", &report, &[], ok))
}

async fn readyz(State(p): State<Probes>) -> (StatusCode, String) {
    let (ok, text) = readiness(&p).await;
    (status(ok), text)
}

async fn healthz(State(p): State<Probes>) -> (StatusCode, &'static str) {
    if readiness(&p).await.0 {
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
            timeout: PROBE_TIMEOUT,
            local_addr: Mutex::new(None),
            running: Mutex::new(None),
            drain_registered: AtomicBool::new(false),
        }
    }

    /// How long a probe's checks may take (default [`PROBE_TIMEOUT`]); a
    /// check still running then fails the probe. Keep it below the
    /// probes' `timeoutSeconds`.
    pub fn probe_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// The probes' time limit ([`HealthzSlice::probe_timeout`]).
    pub fn probe_timeout_value(&self) -> Duration {
        self.timeout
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

    /// Stop serving (in-flight probes finish). Idempotent; the end of
    /// `SHUTDOWN` calls it.
    pub async fn stop(&self) -> Result<(), Error> {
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

    /// Bind and serve at once, so the probes answer while the slices after
    /// this one initialise; stop at the end of `SHUTDOWN`.
    #[on(events::INITIALIZE)]
    async fn initialize(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        // a server left from a start that failed
        self.stop().await?;
        let listener = TcpListener::bind(self.addr.as_str()).await.handler_err()?;
        let addr = listener.local_addr().handler_err()?;
        *lock(&self.local_addr) = Some(addr);
        if !self.drain_registered.swap(true, Ordering::SeqCst) {
            // after every slice's SHUTDOWN handler: the probes answer
            // (stopping) until the rest of the app has stopped
            let me = Arc::downgrade(&self);
            loaf.push_signal(events::SHUTDOWN, "healthz:drain", move |_cx| {
                let me = me.upgrade();
                async move {
                    match me {
                        Some(me) => me.stop().await,
                        None => Ok(()),
                    }
                }
            })?;
        }
        let app = routes(Probes {
            loaf,
            timeout: self.timeout,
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
        tracing::info!(%addr, "healthz: serving {}", PATHS.join(", "));
        Ok(())
    }

    /// Stops the server if the drain handler was removed (`loaf.clear`);
    /// otherwise the drain at the end of the chain does.
    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>) -> Result<(), Error> {
        if self.drain_registered.load(Ordering::SeqCst) {
            return Ok(());
        }
        self.stop().await
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

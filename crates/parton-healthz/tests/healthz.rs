//! `HealthzSlice` on a real listener at 127.0.0.1:0: `/healthz` and the
//! `healthz:check` chain, and the probes (`/startupz`, `/livez`, `/readyz`)
//! answering from the slice's own `INITIALIZE` through the end of
//! `SHUTDOWN`, from sandwich's readiness and liveness checks.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parton_healthz::{HealthzSlice, HEALTHZ_CHECK, PATHS};
use sandwich::{events, slice, testing, Dep, Error, Jam, Loaf, Registrar};
use tokio::sync::Notify;

/// A check whose answer the test controls.
struct Check {
    healthy: AtomicBool,
    fail: AtomicBool,
}

#[slice(name = "check")]
impl Check {
    #[on(HEALTHZ_CHECK)]
    async fn check(self: Arc<Self>, ok: bool) -> Result<bool, Error> {
        if self.fail.load(Ordering::SeqCst) {
            return Err(Error::msg("database down: secret detail"));
        }
        Ok(ok && self.healthy.load(Ordering::SeqCst))
    }
}

/// Always healthy; counts its calls (the chain stops before it on `false`).
#[derive(Default)]
struct Later {
    calls: AtomicUsize,
    probe_during_shutdown: std::sync::Mutex<Option<u16>>,
}

#[slice(name = "later", depends(Check))]
impl Later {
    #[on(HEALTHZ_CHECK)]
    async fn check(self: Arc<Self>, ok: bool) -> Result<bool, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(ok)
    }

    /// Probes while the app shuts down: already "Not OK", and the port
    /// still answers.
    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>, h: Dep<HealthzSlice>) -> Result<(), Error> {
        let (status, _) = get(&format!("http://{}/healthz", h.local_addr().unwrap())).await;
        *self.probe_during_shutdown.lock().unwrap() = Some(status);
        Ok(())
    }
}

async fn get(url: &str) -> (u16, String) {
    let res = reqwest::get(url).await.unwrap();
    (res.status().as_u16(), res.text().await.unwrap())
}

async fn start(check: Arc<Check>, later: Arc<Later>) -> (Loaf, String) {
    let (loaf, report) = Jam::new("t")
        .slice(HealthzSlice::bind("127.0.0.1:0"))
        .slice_arc(check)
        .slice_arc(later)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    let addr = loaf.get::<HealthzSlice>().unwrap().local_addr().unwrap();
    (loaf, format!("http://{addr}/healthz"))
}

#[tokio::test(flavor = "multi_thread")]
async fn answers_ok_then_not_ok_and_stops_on_shutdown() {
    let check = Arc::new(Check {
        healthy: AtomicBool::new(true),
        fail: AtomicBool::new(false),
    });
    let later = Arc::new(Later::default());
    let (loaf, url) = start(check.clone(), later.clone()).await;

    assert_eq!(get(&url).await, (200, "OK".into()));
    assert_eq!(later.calls.load(Ordering::SeqCst), 1);

    check.healthy.store(false, Ordering::SeqCst);
    assert_eq!(get(&url).await, (500, "Not OK".into()));
    // the chain stopped at the first `false`
    assert_eq!(later.calls.load(Ordering::SeqCst), 1);

    // an error is unhealthy, and its message is not answered
    check.healthy.store(true, Ordering::SeqCst);
    check.fail.store(true, Ordering::SeqCst);
    assert_eq!(get(&url).await, (500, "Not OK".into()));

    check.fail.store(false, Ordering::SeqCst);
    assert_eq!(get(&url).await.0, 200);

    let healthz = loaf.get::<HealthzSlice>().unwrap();
    assert!(healthz.is_serving());
    loaf.shutdown().await.unwrap();
    assert_eq!(*later.probe_during_shutdown.lock().unwrap(), Some(500));
    assert!(!healthz.is_serving());
    assert!(reqwest::get(&url).await.is_err(), "the server stopped");

    // a restart serves again, healthy
    loaf.start().await.unwrap();
    let url = format!("http://{}/healthz", healthz.local_addr().unwrap());
    assert_eq!(get(&url).await, (200, "OK".into()));
    loaf.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn ok_without_checks() {
    let jam = Jam::new("t").slice(HealthzSlice::bind("127.0.0.1:0"));
    testing::run(jam, |loaf: Loaf| async move {
        let addr = loaf.get::<HealthzSlice>().unwrap().local_addr().unwrap();
        assert_eq!(
            get(&format!("http://{addr}/healthz")).await,
            (200, "OK".into())
        );
        assert_eq!(get(&format!("http://{addr}/other")).await.0, 404);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_busy_port_fails_start() {
    let busy = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = busy.local_addr().unwrap();
    let e = testing::start_fails(Jam::new("t").slice(HealthzSlice::bind(addr.to_string()))).await;
    assert!(
        matches!(&e, Error::Handler { slice, event, .. } if slice == "healthz" && *event == "loaf:init"),
        "{e}"
    );
}

// ----- the probes -------------------------------------------------------------

/// A slice whose `INITIALIZE` waits until it is let go, with a readiness
/// check and a liveness check the test controls (the readiness check's
/// reason is a secret: never answered).
#[derive(Default)]
struct Dependency {
    open: Notify,
    down: AtomicBool,
    slow: AtomicBool,
    dead: AtomicBool,
    probed_in_shutdown: std::sync::Mutex<Vec<(String, u16)>>,
}

#[slice(name = "dependency")]
impl Dependency {
    #[on(events::INITIALIZE)]
    async fn initialize(self: Arc<Self>) -> Result<(), Error> {
        self.open.notified().await;
        Ok(())
    }

    #[register]
    fn checks(self: &Arc<Self>, r: &mut Registrar<Self>) {
        r.readiness("dependency", |me| async move {
            if me.slow.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
            if me.down.load(Ordering::SeqCst) {
                Err("connection refused at postgres://user:secret@db".into())
            } else {
                Ok(())
            }
        });
        r.liveness_sync("wedged", |me| {
            if me.dead.load(Ordering::SeqCst) {
                Err("wedged".into())
            } else {
                Ok(())
            }
        });
    }

    /// The probes while this slice stops: the port still answers (it
    /// stops at the end of the `SHUTDOWN` chain), and nothing passes.
    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let addr = loaf.get::<HealthzSlice>().unwrap().local_addr().unwrap();
        for path in PATHS {
            let (status, _) = get(&format!("http://{addr}{path}")).await;
            self.probed_in_shutdown
                .lock()
                .unwrap()
                .push((path.to_string(), status));
        }
        Ok(())
    }
}

/// The probe port answers while the app starts (not started, alive, not
/// ready), and once started: a failing readiness check is not ready (its
/// reason logged, not answered) but alive; a slow check fails within the
/// probe timeout; a failing liveness check fails `/livez`; during the
/// shutdown and after it, nothing passes but the port answers to the end.
#[tokio::test(flavor = "multi_thread")]
async fn the_probes_answer_through_the_start_an_outage_and_the_shutdown() {
    let dep = Arc::new(Dependency::default());
    let (loaf, report) = Jam::new("t")
        .slice(HealthzSlice::bind("127.0.0.1:0").probe_timeout(Duration::from_millis(300)))
        .slice_arc(dep.clone())
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let starting = loaf.clone();
    let start = tokio::spawn(async move { starting.start().await });
    // bound (and serving) at its own INITIALIZE, before the dependency's
    let deadline = Instant::now() + Duration::from_secs(10);
    let addr = loop {
        if let Some(a) = loaf.get::<HealthzSlice>().and_then(|h| h.local_addr()) {
            break a;
        }
        assert!(Instant::now() < deadline, "the probe port never bound");
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    let url = |path: &str| format!("http://{addr}{path}");
    let (status, body) = get(&url("/startupz")).await;
    assert_eq!(status, 503, "{body}");
    assert_eq!(body, "started: not ok\nphase: starting\n");
    assert_eq!(get(&url("/livez")).await.0, 200);
    let (status, body) = get(&url("/readyz")).await;
    assert_eq!(status, 503, "{body}");
    assert!(
        body.starts_with("ready: not ok\nphase: starting\n"),
        "{body}"
    );
    assert_eq!(get(&url("/healthz")).await, (500, "Not OK".into()));

    dep.open.notify_one();
    start.await.unwrap().unwrap();
    assert_eq!(
        get(&url("/startupz")).await,
        (200, "started: ok\nphase: running\n".into())
    );
    assert_eq!(
        get(&url("/livez")).await,
        (200, "live: ok\nphase: running\nwedged: ok\n".into())
    );
    assert_eq!(
        get(&url("/readyz")).await,
        (
            200,
            "ready: ok\nphase: running\ndependency: ok\nhealthz-checks: ok\n".into()
        )
    );
    assert_eq!(get(&url("/healthz")).await, (200, "OK".into()));

    // a dependency down: not ready, still alive; the reason is not answered
    dep.down.store(true, Ordering::SeqCst);
    let (status, body) = get(&url("/readyz")).await;
    assert_eq!(status, 503);
    assert_eq!(
        body,
        "ready: not ok\nphase: running\ndependency: not ok\nhealthz-checks: ok\n"
    );
    assert!(!body.contains("secret"), "{body}");
    assert_eq!(get(&url("/healthz")).await, (500, "Not OK".into()));
    assert_eq!(get(&url("/livez")).await.0, 200);
    assert_eq!(get(&url("/startupz")).await.0, 200);
    dep.down.store(false, Ordering::SeqCst);

    // a check that hangs fails within the probe timeout
    dep.slow.store(true, Ordering::SeqCst);
    let t0 = Instant::now();
    let (status, body) = get(&url("/readyz")).await;
    assert_eq!(status, 503, "{body}");
    assert!(body.contains("dependency: not ok"), "{body}");
    assert!(t0.elapsed() < Duration::from_secs(5), "{:?}", t0.elapsed());
    dep.slow.store(false, Ordering::SeqCst);

    // a failing liveness check fails /livez
    dep.dead.store(true, Ordering::SeqCst);
    assert_eq!(
        get(&url("/livez")).await,
        (503, "live: not ok\nphase: running\nwedged: not ok\n".into())
    );
    dep.dead.store(false, Ordering::SeqCst);
    assert_eq!(get(&url("/readyz")).await.0, 200);

    loaf.shutdown().await.unwrap();
    let during = dep.probed_in_shutdown.lock().unwrap().clone();
    assert_eq!(
        during,
        vec![
            ("/startupz".to_string(), 503),
            ("/livez".to_string(), 503),
            ("/readyz".to_string(), 503),
            ("/healthz".to_string(), 500),
        ]
    );
    assert!(!loaf.get::<HealthzSlice>().unwrap().is_serving());
    assert!(reqwest::get(url("/livez")).await.is_err(), "stopped last");

    // the routes in-process, after the shutdown: nothing passes
    let r = parton_healthz::router(loaf.clone());
    for (path, want) in [
        ("/startupz", 503),
        ("/livez", 503),
        ("/readyz", 503),
        ("/healthz", 500),
    ] {
        assert_eq!(call(&r, path).await, want, "{path}");
    }
}

/// A slice that failed to load and a degraded one are not ready (sandwich
/// reports them as failed readiness checks).
#[tokio::test(flavor = "multi_thread")]
async fn a_slice_that_did_not_load_is_not_ready() {
    struct Missing;
    #[slice(name = "missing", depends("nowhere"))]
    impl Missing {}

    let jam = Jam::new("t")
        .slice(HealthzSlice::bind("127.0.0.1:0"))
        .slice(Missing);
    let (loaf, report) = jam.load().await.unwrap();
    assert_eq!(report.failures.len(), 1);
    loaf.start().await.unwrap();
    let r = parton_healthz::router(loaf.clone());
    assert_eq!(call(&r, "/startupz").await, 200);
    assert_eq!(call(&r, "/livez").await, 200);
    let (status, body) = call_body(&r, "/readyz").await;
    assert_eq!(status, 503);
    assert!(body.contains("missing: not ok"), "{body}");
    loaf.shutdown().await.unwrap();
}

async fn call_body(r: &axum::Router, path: &str) -> (u16, String) {
    use tower::ServiceExt;
    let res = r
        .clone()
        .oneshot(
            axum::http::Request::get(path)
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = res.status().as_u16();
    let body = axum::body::to_bytes(res.into_body(), 1 << 16)
        .await
        .unwrap();
    (status, String::from_utf8_lossy(&body).into_owned())
}

async fn call(r: &axum::Router, path: &str) -> u16 {
    call_body(r, path).await.0
}

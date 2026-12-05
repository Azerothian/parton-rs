//! `HealthzSlice` on a real listener at 127.0.0.1:0.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use parton_healthz::{HealthzSlice, HEALTHZ_CHECK};
use sandwich::{events, slice, Dep, Error, Jam, Loaf};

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

    /// Probes while the app shuts down: already "Not OK".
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
    let (loaf, _) = Jam::new("t")
        .slice(HealthzSlice::bind("127.0.0.1:0"))
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let addr = loaf.get::<HealthzSlice>().unwrap().local_addr().unwrap();
    assert_eq!(
        get(&format!("http://{addr}/healthz")).await,
        (200, "OK".into())
    );
    assert_eq!(get(&format!("http://{addr}/other")).await.0, 404);
    loaf.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_busy_port_fails_start() {
    let busy = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = busy.local_addr().unwrap();
    let (loaf, _) = Jam::new("t")
        .slice(HealthzSlice::bind(addr.to_string()))
        .load()
        .await
        .unwrap();
    let e = loaf.start().await.unwrap_err();
    assert!(
        matches!(&e, Error::Handler { slice, event, .. } if slice == "healthz" && *event == "loaf:init"),
        "{e}"
    );
}

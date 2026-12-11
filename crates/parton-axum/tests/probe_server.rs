//! A probe server (`AxumSlice::probe_server`): an instance that serves from
//! its own `INITIALIZE`, while later slices are still initialising, and
//! drains after every other slice's `SHUTDOWN`.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::routing::get;
use axum::Router;
use parton_axum::{axum_instance, AxumSlice, HTTP_ROUTES};
use sandwich::{events, slice, Error, Jam, Loaf};
use tokio::sync::{mpsc, oneshot};

axum_instance!(
    /// The probe port.
    pub struct Health = "health"
);

type Hold = Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>;

/// Routes on both servers. Its `INITIALIZE` and `SHUTDOWN` tell the test
/// they started and wait for it to let them go.
#[derive(Default)]
struct Gate {
    init: Hold,
    shutdown: Hold,
}

async fn hold(h: &Hold) {
    let gate = h.lock().unwrap().take();
    if let Some((entered, release)) = gate {
        let _ = entered.send(());
        let _ = release.await;
    }
}

#[slice(name = "gate", depends(AxumSlice<Health>))]
impl Gate {
    #[on(HTTP_ROUTES)]
    async fn api(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route("/api", get(|| async { "api" })))
    }

    #[on(Health::ROUTES)]
    async fn probes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route("/livez", get(|| async { "live" })))
    }

    #[on(events::INITIALIZE)]
    async fn initialize(self: Arc<Self>) -> Result<(), Error> {
        hold(&self.init).await;
        Ok(())
    }

    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>) -> Result<(), Error> {
        hold(&self.shutdown).await;
        Ok(())
    }
}

/// A slice with no tie to the health instance, loaded first: in plain
/// reverse dependency order it shuts down *after* the health slice. It
/// records whether the health server was still serving then.
struct Early(mpsc::UnboundedSender<bool>);

#[slice(name = "early")]
impl Early {
    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let serving = loaf
            .get::<AxumSlice<Health>>()
            .is_some_and(|h| h.is_serving());
        let _ = self.0.send(serving);
        Ok(())
    }
}

async fn get_status(addr: SocketAddr, path: &str) -> Option<u16> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let res = client
        .get(format!("http://{addr}{path}"))
        .send()
        .await
        .ok()?;
    Some(res.status().as_u16())
}

#[test]
fn probe_server_turns_both_options_on() {
    let s = AxumSlice::bind("127.0.0.1:0")
        .probe_server()
        .instance::<Health>();
    assert!(s.serves_from_initialize() && s.drains_last());
    let s = AxumSlice::bind("127.0.0.1:0");
    assert!(!s.serves_from_initialize() && !s.drains_last());
}

#[tokio::test]
async fn a_probe_server_answers_while_another_slice_is_still_initializing() {
    let gate = Arc::new(Gate::default());
    let (entered_tx, entered) = oneshot::channel();
    let (release, release_rx) = oneshot::channel();
    *gate.init.lock().unwrap() = Some((entered_tx, release_rx));
    let (loaf, report) = Jam::new("t")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(
            AxumSlice::bind("127.0.0.1:0")
                .probe_server()
                .instance::<Health>(),
        )
        .slice_arc(gate.clone())
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);

    let start = tokio::spawn({
        let loaf = loaf.clone();
        async move { loaf.start().await }
    });
    tokio::time::timeout(Duration::from_secs(5), entered)
        .await
        .expect("gate's INITIALIZE ran")
        .unwrap();

    // gate is blocked in INITIALIZE: the probe port answers, the API not yet
    let health = loaf.get::<AxumSlice<Health>>().unwrap();
    let api = loaf.get::<AxumSlice>().unwrap();
    assert!(health.is_serving());
    assert_eq!(
        get_status(health.local_addr().unwrap(), "/livez").await,
        Some(200)
    );
    assert!(!api.is_serving(), "the primary still waits for READY");
    assert!(!start.is_finished());

    release.send(()).unwrap();
    start.await.unwrap().unwrap();
    assert_eq!(
        get_status(api.local_addr().unwrap(), "/api").await,
        Some(200)
    );
    assert_eq!(
        get_status(health.local_addr().unwrap(), "/livez").await,
        Some(200)
    );
    loaf.shutdown().await.unwrap();
    assert!(!health.is_serving() && !api.is_serving());
}

#[tokio::test]
async fn a_probe_server_answers_until_every_other_slice_has_shut_down() {
    let gate = Arc::new(Gate::default());
    let (entered_tx, entered) = oneshot::channel();
    let (release, release_rx) = oneshot::channel();
    *gate.shutdown.lock().unwrap() = Some((entered_tx, release_rx));
    let (early_tx, mut early_rx) = mpsc::unbounded_channel();
    let (loaf, report) = Jam::new("t")
        .slice(Early(early_tx))
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(
            AxumSlice::bind("127.0.0.1:0")
                .probe_server()
                .shutdown_timeout(Duration::from_secs(2))
                .instance::<Health>(),
        )
        .slice_arc(gate.clone())
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    let health = loaf.get::<AxumSlice<Health>>().unwrap();
    let api = loaf.get::<AxumSlice>().unwrap();
    let (health_addr, api_addr) = (health.local_addr().unwrap(), api.local_addr().unwrap());

    let shutdown = tokio::spawn({
        let loaf = loaf.clone();
        async move { loaf.shutdown().await }
    });
    tokio::time::timeout(Duration::from_secs(5), entered)
        .await
        .expect("gate's SHUTDOWN ran")
        .unwrap();

    // gate's SHUTDOWN is held open: the API drained first (the default),
    // the probe port still answers
    assert!(!api.is_serving());
    assert_eq!(get_status(api_addr, "/api").await, None);
    assert!(health.is_serving());
    assert_eq!(get_status(health_addr, "/livez").await, Some(200));
    assert_eq!(get_status(health_addr, "/livez").await, Some(200));

    release.send(()).unwrap();
    shutdown.await.unwrap().unwrap();
    assert_eq!(
        early_rx.recv().await,
        Some(true),
        "still serving when `early` (after the health slice in reverse dependency order) shut down"
    );
    assert!(!health.is_serving(), "drained at the end");
    assert_eq!(get_status(health_addr, "/livez").await, None);
}

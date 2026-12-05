//! `MetricsSlice` on a real server at 127.0.0.1:0.

use std::sync::Arc;

use parton_axum::AxumSlice;
use parton_metrics::prometheus::{IntCounter, Opts};
use parton_metrics::{Metrics, MetricsSlice, Registry, METRICS_REGISTRY};
use sandwich::{events, slice, Error, Jam, LoadError, ResultExt};

/// Registers a counter through the signal, and a gauge from its own
/// INITIALIZE with the `Metrics` parameter.
struct Orders {
    placed: IntCounter,
}

#[slice(name = "orders", depends(MetricsSlice))]
impl Orders {
    #[on(METRICS_REGISTRY)]
    async fn register(self: Arc<Self>, registry: Arc<Registry>) -> Result<(), Error> {
        registry
            .register(Box::new(self.placed.clone()))
            .handler_err()
    }

    #[on(events::INITIALIZE)]
    async fn init(self: Arc<Self>, metrics: Metrics) -> Result<(), Error> {
        let up = parton_metrics::prometheus::IntGauge::new("orders_up", "orders slice up")
            .handler_err()?;
        up.set(1);
        metrics.register(Box::new(up)).handler_err()
    }
}

/// `name{..} value` with the labels `app="shop"` and `region="bne"`, in
/// any order (the registry's label order is not fixed).
fn has(body: &str, name: &str, value: i64) -> bool {
    body.lines().any(|l| {
        l.strip_prefix(name)
            .and_then(|rest| rest.strip_prefix('{'))
            .and_then(|rest| rest.split_once("} "))
            .is_some_and(|(labels, v)| {
                let mut labels: Vec<&str> = labels.split(',').collect();
                labels.sort_unstable();
                labels == [r#"app="shop""#, r#"region="bne""#] && v == value.to_string()
            })
    })
}

async fn scrape(addr: std::net::SocketAddr, path: &str) -> (u16, Option<String>, String) {
    let res = reqwest::get(format!("http://{addr}{path}")).await.unwrap();
    let ct = res
        .headers()
        .get("content-type")
        .map(|v| v.to_str().unwrap().to_string());
    (res.status().as_u16(), ct, res.text().await.unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_registered_counter_shows_up_at_metrics() {
    let placed = IntCounter::with_opts(Opts::new("orders_placed_total", "orders placed")).unwrap();
    let (loaf, report) = Jam::new("shop")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(MetricsSlice::new().label("region", "bne"))
        .slice(Orders {
            placed: placed.clone(),
        })
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    placed.inc();
    placed.inc();

    let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
    let (status, ct, body) = scrape(addr, "/metrics").await;
    assert_eq!(status, 200);
    assert_eq!(ct.as_deref(), Some("text/plain; version=0.0.4"));
    assert!(has(&body, "orders_placed_total", 2), "{body}");
    assert!(has(&body, "orders_up", 1), "{body}");
    #[cfg(target_os = "linux")]
    assert!(body.contains("process_cpu_seconds_total{"), "{body}");

    // a restart builds a new registry and registers the counter again
    loaf.shutdown().await.unwrap();
    loaf.start().await.unwrap();
    placed.inc();
    let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
    let (_, _, body) = scrape(addr, "/metrics").await;
    assert!(has(&body, "orders_placed_total", 3), "{body}");
    loaf.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn custom_path_without_process_metrics() {
    let (loaf, _) = Jam::new("t")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(MetricsSlice::new().path("/m").process_metrics(false))
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
    let (status, _, body) = scrape(addr, "/m").await;
    assert_eq!(status, 200);
    assert!(!body.contains("process_"), "{body}");
    assert_eq!(scrape(addr, "/metrics").await.0, 404);
    loaf.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bad_label_fails_start_and_needs_axum() {
    let (loaf, _) = Jam::new("t")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(MetricsSlice::new().label("bad label", "x"))
        .load()
        .await
        .unwrap();
    assert!(loaf.start().await.is_err());

    let (_, report) = Jam::new("t")
        .slice(MetricsSlice::new())
        .load()
        .await
        .unwrap();
    assert!(matches!(
        report.failure("metrics"),
        Some(LoadError::MissingDependency { .. })
    ));
}

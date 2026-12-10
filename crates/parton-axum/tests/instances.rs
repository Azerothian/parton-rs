//! Several axum servers in one app: the primary `AxumSlice` and an instance
//! declared with `axum_instance!`, each with its own events and options.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::extract::{ConnectInfo, Request};
use axum::http::StatusCode;
use axum::routing::get;
use axum::Router;
use parton_axum::{
    axum_instance, build_router, build_router_for, AxumInstance, AxumSlice, Primary, HTTP_ROUTES,
    HTTP_SERVING,
};
use sandwich::{events, slice, Dep, Error, Jam, Loaf};
use tower::ServiceExt;

axum_instance!(
    /// The health port.
    pub struct Health = "health"
);

/// Routes on both servers, and records what it sees at SHUTDOWN.
#[derive(Default)]
struct Probes {
    serving: Mutex<Vec<(&'static str, SocketAddr)>>,
    stopped_at_shutdown: Mutex<Option<(bool, bool)>>,
}

#[slice(name = "probes", depends(AxumSlice, AxumSlice::<Health>))]
impl Probes {
    #[on(HTTP_ROUTES)]
    async fn api(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route("/api", get(|| async { "api" })))
    }

    #[on(Health::ROUTES)]
    async fn health(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route("/healthz", get(|| async { "ok" })).route(
            "/peer",
            get(|ConnectInfo(a): ConnectInfo<SocketAddr>| async move { a.ip().to_string() }),
        ))
    }

    #[on(HTTP_SERVING)]
    async fn api_serving(self: Arc<Self>, addr: Arc<SocketAddr>) -> Result<(), Error> {
        self.serving.lock().unwrap().push(("axum", *addr));
        Ok(())
    }

    #[on(Health::SERVING)]
    async fn health_serving(self: Arc<Self>, addr: Arc<SocketAddr>) -> Result<(), Error> {
        self.serving.lock().unwrap().push(("health", *addr));
        Ok(())
    }

    #[on(events::SHUTDOWN)]
    async fn shutdown(
        self: Arc<Self>,
        api: Dep<AxumSlice>,
        health: Dep<AxumSlice<Health>>,
    ) -> Result<(), Error> {
        *self.stopped_at_shutdown.lock().unwrap() = Some((!api.is_serving(), !health.is_serving()));
        Ok(())
    }
}

async fn get_text(addr: SocketAddr, path: &str) -> (u16, String) {
    let res = reqwest::get(format!("http://{addr}{path}")).await.unwrap();
    (res.status().as_u16(), res.text().await.unwrap())
}

#[tokio::test]
async fn two_servers_serve_their_own_routes_and_both_drain_first() {
    let probes = Arc::new(Probes::default());
    let (loaf, report) = Jam::new("t")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(
            AxumSlice::bind("127.0.0.1:0")
                .with_connect_info()
                .shutdown_timeout(Duration::from_secs(2))
                .instance::<Health>(),
        )
        .slice_arc(probes.clone())
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();

    let api = loaf.get::<AxumSlice>().unwrap();
    let health = loaf.get::<AxumSlice<Health>>().unwrap();
    assert_eq!(api.instance_name(), "axum");
    assert_eq!(health.instance_name(), "health");
    assert!(health.connect_info_enabled(), "options survive .instance()");
    assert!(!api.connect_info_enabled());
    let (api_addr, health_addr) = (api.local_addr().unwrap(), health.local_addr().unwrap());
    assert_ne!(api_addr, health_addr);

    assert_eq!(get_text(api_addr, "/api").await, (200, "api".into()));
    assert_eq!(get_text(api_addr, "/healthz").await.0, 404);
    assert_eq!(get_text(health_addr, "/healthz").await, (200, "ok".into()));
    assert_eq!(get_text(health_addr, "/api").await.0, 404);
    assert_eq!(
        get_text(health_addr, "/peer").await,
        (200, "127.0.0.1".into())
    );

    let mut serving = probes.serving.lock().unwrap().clone();
    serving.sort();
    assert_eq!(serving, [("axum", api_addr), ("health", health_addr)]);

    loaf.shutdown().await.unwrap();
    assert_eq!(
        *probes.stopped_at_shutdown.lock().unwrap(),
        Some((true, true)),
        "both servers drained before the dependent slice shut down"
    );
}

#[tokio::test]
async fn build_router_for_builds_each_instance() {
    let (loaf, _) = Jam::new("t")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(AxumSlice::bind("127.0.0.1:0").instance::<Health>())
        .slice(Probes::default())
        .load()
        .await
        .unwrap();
    let call = |app: Router, path: &'static str| async move {
        app.oneshot(Request::get(path).body(Body::empty()).unwrap())
            .await
            .unwrap()
            .status()
    };
    let api = build_router(&loaf).await.unwrap();
    assert!(build_router_for::<Primary>(&loaf).await.is_ok());
    let health = build_router_for::<Health>(&loaf).await.unwrap();
    assert_eq!(call(api.clone(), "/api").await, StatusCode::OK);
    assert_eq!(call(api, "/healthz").await, StatusCode::NOT_FOUND);
    assert_eq!(call(health.clone(), "/healthz").await, StatusCode::OK);
    assert_eq!(call(health, "/api").await, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn an_instance_alone_needs_no_primary() {
    let (loaf, report) = Jam::new("t")
        .slice(AxumSlice::bind("127.0.0.1:0").instance::<Health>())
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.push(Health::ROUTES, "test", |_cx, r: Router<Loaf>| async move {
        Ok(r.route("/healthz", get(|| async { "alone" })))
    })
    .unwrap();
    loaf.start().await.unwrap();
    assert!(loaf.get::<AxumSlice>().is_none());
    let addr = loaf
        .get::<AxumSlice<Health>>()
        .unwrap()
        .local_addr()
        .unwrap();
    assert_eq!(get_text(addr, "/healthz").await, (200, "alone".into()));
    loaf.shutdown().await.unwrap();
}

#[test]
fn instance_events_are_named_after_the_instance() {
    assert_eq!(<Health as AxumInstance>::NAME, "health");
    assert_eq!(Health::ROUTES.name(), "health:routes");
    assert_eq!(Health::LAYERS.name(), "health:layers");
    assert_eq!(Health::PRE_ROUTING.name(), "health:pre-routing");
    assert_eq!(Health::SERVING.name(), "health:serving");
    assert_eq!(Primary::ROUTES.name(), "axum:routes");
    assert_eq!(<Primary as AxumInstance>::NAME, "axum");
}

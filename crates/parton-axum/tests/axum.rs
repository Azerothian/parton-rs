//! Lifecycle tests for `AxumSlice` with a real server on 127.0.0.1:0.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::Request;
use axum::http::{HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::routing::get;
use axum::Router;
use parton_axum::{
    build_router, AxumSlice, HttpError, Inject, HTTP_LAYERS, HTTP_ROUTES, HTTP_SERVING,
};
use sandwich::{events, slice, Context, Dep, Error, Jam, Loaf};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

struct Greeting(String);

/// Holds state the routes read through `Inject<Dep<Counter>>`.
#[derive(Default)]
struct Counter {
    hits: Mutex<u32>,
    shut_down: AtomicBool,
    server_stopped_at_shutdown: Mutex<Option<bool>>,
    slow_entered: tokio::sync::Notify,
}

#[slice(name = "counter", depends(AxumSlice))]
impl Counter {
    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route("/hit", get(hit))
            .route("/greet", get(greet))
            .route("/slow", get(slow)))
    }

    /// Runs after the drain (which is unshifted to the front of SHUTDOWN).
    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>, axum: Dep<AxumSlice>) -> Result<(), Error> {
        *self.server_stopped_at_shutdown.lock().unwrap() = Some(!axum.is_serving());
        self.shut_down.store(true, Ordering::SeqCst);
        Ok(())
    }
}

async fn hit(Inject(c): Inject<Dep<Counter>>) -> Result<String, HttpError> {
    if c.shut_down.load(Ordering::SeqCst) {
        return Err(HttpError::internal(
            "request served after counter shut down",
        ));
    }
    let mut hits = c.hits.lock().unwrap();
    *hits += 1;
    Ok(hits.to_string())
}

async fn greet(Inject(g): Inject<Context<Greeting>>) -> String {
    g.0.clone()
}

async fn slow(Inject(c): Inject<Dep<Counter>>) -> Result<&'static str, HttpError> {
    c.slow_entered.notify_one();
    tokio::time::sleep(Duration::from_millis(150)).await;
    if c.shut_down.load(Ordering::SeqCst) {
        return Err(HttpError::internal("counter shut down mid-request"));
    }
    Ok("done")
}

/// Adds a header to every response, and records `HTTP_SERVING`.
#[derive(Default)]
struct Stamp {
    serving: Mutex<Option<SocketAddr>>,
}

#[slice(name = "stamp")]
impl Stamp {
    #[on(HTTP_LAYERS)]
    async fn layers(self: Arc<Self>, app: Router) -> Result<Router, Error> {
        Ok(
            app.layer(middleware::from_fn(|req: Request, next: Next| async move {
                let mut res = next.run(req).await;
                res.headers_mut()
                    .insert("x-stamp", HeaderValue::from_static("yes"));
                res
            })),
        )
    }

    #[on(HTTP_SERVING)]
    async fn serving(self: Arc<Self>, addr: Arc<SocketAddr>) -> Result<(), Error> {
        *self.serving.lock().unwrap() = Some(*addr);
        Ok(())
    }
}

/// A minimal HTTP/1.1 GET: (status, headers + body as text).
async fn get_raw(addr: SocketAddr, path: &str) -> std::io::Result<(u16, String)> {
    let mut s = TcpStream::connect(addr).await?;
    s.write_all(format!("GET {path} HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n").as_bytes())
        .await?;
    let mut out = String::new();
    s.read_to_string(&mut out).await?;
    let status = out
        .split(' ')
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    Ok((status, out))
}

async fn app(counter: Arc<Counter>, stamp: Arc<Stamp>) -> (Loaf, SocketAddr) {
    let (loaf, report) = Jam::new("t")
        .context(Greeting("hi there".into()))
        .slice(AxumSlice::bind("127.0.0.1:0").shutdown_timeout(Duration::from_secs(5)))
        .slice_arc(counter)
        .slice_arc(stamp)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
    (loaf, addr)
}

#[tokio::test]
async fn serves_routes_from_slices_with_injection_and_layers() {
    let stamp = Arc::new(Stamp::default());
    let (loaf, addr) = app(Arc::default(), stamp.clone()).await;
    assert_eq!(*stamp.serving.lock().unwrap(), Some(addr));

    let (status, body) = get_raw(addr, "/hit").await.unwrap();
    assert_eq!(status, 200);
    assert!(body.ends_with("\r\n\r\n1"), "{body}");
    assert!(
        body.contains("x-stamp: yes"),
        "layers wrap every route: {body}"
    );

    let (_, body) = get_raw(addr, "/hit").await.unwrap();
    assert!(body.ends_with("2"));
    let (_, body) = get_raw(addr, "/greet").await.unwrap();
    assert!(body.ends_with("hi there"));
    let (status, body) = get_raw(addr, "/nope").await.unwrap();
    assert_eq!(status, 404);
    assert!(body.contains("x-stamp: yes"));

    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn shutdown_drains_the_server_before_dependents_shut_down() {
    let counter = Arc::new(Counter::default());
    let (loaf, addr) = app(counter.clone(), Arc::default()).await;

    // a request in flight when shutdown starts still completes, and the
    // counter slice is still up while it runs
    let slow = tokio::spawn(get_raw(addr, "/slow"));
    counter.slow_entered.notified().await;
    loaf.shutdown().await.unwrap();
    let (status, body) = slow.await.unwrap().unwrap();
    assert_eq!(status, 200, "{body}");
    assert!(body.ends_with("done"));

    assert_eq!(
        *counter.server_stopped_at_shutdown.lock().unwrap(),
        Some(true)
    );
    assert!(get_raw(addr, "/hit").await.is_err(), "no longer listening");
}

#[tokio::test]
async fn restart_binds_and_serves_again() {
    let (loaf, _) = app(Arc::default(), Arc::default()).await;
    loaf.shutdown().await.unwrap();
    loaf.start().await.unwrap();
    let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
    assert_eq!(get_raw(addr, "/greet").await.unwrap().0, 200);
    loaf.shutdown().await.unwrap();
    // the drain handler was registered once, not once per start
    assert_eq!(loaf.handler_count(events::SHUTDOWN), 3);
}

#[tokio::test]
async fn port_in_use_fails_start() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap();
    let (loaf, _) = Jam::new("t")
        .slice(AxumSlice::bind(addr.to_string()))
        .load()
        .await
        .unwrap();
    let e = loaf.start().await.unwrap_err();
    assert!(
        matches!(&e, Error::Handler { slice, .. } if slice == "axum"),
        "{e}"
    );
    assert!(!loaf.get::<AxumSlice>().unwrap().is_serving());
}

#[tokio::test]
async fn from_listener_serves_on_it() {
    let std = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = std.local_addr().unwrap();
    let (loaf, _) = Jam::new("t")
        .context(Greeting("from listener".into()))
        .slice(AxumSlice::from_listener(std))
        .slice(Counter::default())
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let (_, body) = get_raw(addr, "/greet").await.unwrap();
    assert!(body.ends_with("from listener"));
    loaf.shutdown().await.unwrap();
    // the listener was consumed: a restart can't serve
    let restart = loaf.start().await;
    assert!(matches!(restart, Err(Error::NotReady(_))), "{restart:?}");
}

#[tokio::test]
async fn missing_context_and_slices_map_to_status_codes() {
    // no Greeting context, and the routes are built without the Counter
    // slice being loaded through the loaf (a free-standing route handler)
    let (loaf, _) = Jam::new("t")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .load()
        .await
        .unwrap();
    loaf.push(HTTP_ROUTES, "test", |_cx, r: Router<Loaf>| async move {
        Ok(r.route("/greet", get(greet)).route("/hit", get(hit)))
    })
    .unwrap();
    loaf.start().await.unwrap();
    let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();

    let (status, body) = get_raw(addr, "/greet").await.unwrap();
    assert_eq!(status, 500);
    assert!(
        !body.contains("Greeting"),
        "server errors don't leak details: {body}"
    );
    assert_eq!(get_raw(addr, "/hit").await.unwrap().0, 503);
    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn build_router_works_without_serving() {
    use tower::ServiceExt;
    let (loaf, _) = Jam::new("t")
        .context(Greeting("oneshot".into()))
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(Counter::default())
        .slice(Stamp::default())
        .load()
        .await
        .unwrap();
    // no start(): nothing is bound or served
    let app = build_router(&loaf).await.unwrap();
    let res = app
        .oneshot(
            Request::get("/greet")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.headers()["x-stamp"], "yes");
    assert!(loaf.get::<AxumSlice>().unwrap().local_addr().is_none());
}

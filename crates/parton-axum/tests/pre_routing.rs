//! `HTTP_PRE_ROUTING` and `AxumSlice::pre_routing`: middleware that runs
//! before route matching, so it can rewrite the URI.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::Request;
use axum::http::{HeaderValue, StatusCode, Uri};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::get;
use axum::{Extension, Router};
use parton_axum::{build_router, AxumSlice, HTTP_LAYERS, HTTP_PRE_ROUTING, HTTP_ROUTES};
use sandwich::{slice, Error, Jam, Loaf};
use tower::ServiceExt;

#[derive(Clone)]
struct Tenant(String);

/// Strips `/o/<slug>` from the path and records the slug, like core's
/// `address::resolve`.
async fn strip_tenant(mut req: Request, next: Next) -> Response {
    let path = req.uri().path().to_owned();
    if let Some(rest) = path.strip_prefix("/o/") {
        let (slug, tail) = rest.split_once('/').unwrap_or((rest, ""));
        let mut parts = req.uri().clone().into_parts();
        let pq = match req.uri().query() {
            Some(q) => format!("/{tail}?{q}"),
            None => format!("/{tail}"),
        };
        parts.path_and_query = Some(pq.parse().unwrap());
        *req.uri_mut() = Uri::from_parts(parts).unwrap();
        req.extensions_mut().insert(Tenant(slug.to_owned()));
    }
    next.run(req).await
}

async fn whoami(tenant: Option<Extension<Tenant>>) -> String {
    match tenant {
        Some(Extension(Tenant(t))) => format!("org {t}"),
        None => "platform".into(),
    }
}

struct Api;

#[slice(name = "api", depends(AxumSlice))]
impl Api {
    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route("/whoami", get(whoami)))
    }
}

/// Adds the tenant rewrite in `HTTP_PRE_ROUTING`.
struct Address;

#[slice(name = "address", depends(AxumSlice))]
impl Address {
    #[on(HTTP_PRE_ROUTING)]
    async fn pre(self: Arc<Self>, app: Router) -> Result<Router, Error> {
        Ok(app.layer(middleware::from_fn(strip_tenant)))
    }
}

async fn call(app: &Router, path: &str) -> (StatusCode, String, Option<HeaderValue>) {
    let res = app
        .clone()
        .oneshot(Request::get(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let order = res.headers().get("x-order").cloned();
    let body = axum::body::to_bytes(res.into_body(), 1 << 16)
        .await
        .unwrap();
    (status, String::from_utf8(body.to_vec()).unwrap(), order)
}

#[tokio::test]
async fn pre_routing_layers_rewrite_the_uri_before_matching() {
    let (loaf, report) = Jam::new("t")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(Api)
        .slice(Address)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let app = build_router(&loaf).await.unwrap();

    let (status, body, _) = call(&app, "/whoami").await;
    assert_eq!((status, body.as_str()), (StatusCode::OK, "platform"));
    let (status, body, _) = call(&app, "/o/acme/whoami").await;
    assert_eq!((status, body.as_str()), (StatusCode::OK, "org acme"));
    let (status, _, _) = call(&app, "/o/acme/nope").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn http_layers_run_after_matching_so_they_cannot_rewrite() {
    // The same middleware in HTTP_LAYERS sees the request only after axum
    // picked a route: `/o/acme/whoami` matches nothing.
    let (loaf, _) = Jam::new("t")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(Api)
        .load()
        .await
        .unwrap();
    loaf.push(HTTP_LAYERS, "test", |_cx, app: Router| async move {
        Ok(app.layer(middleware::from_fn(strip_tenant)))
    })
    .unwrap();
    let app = build_router(&loaf).await.unwrap();
    assert_eq!(call(&app, "/o/acme/whoami").await.0, StatusCode::NOT_FOUND);
}

fn tag(name: &'static str) -> impl Fn(Router) -> Router + Clone + Send + Sync + 'static {
    move |app: Router| {
        app.layer(middleware::from_fn(
            move |req: Request, next: Next| async move {
                let mut res = next.run(req).await;
                let prev = res
                    .headers()
                    .get("x-order")
                    .map(|v| v.to_str().unwrap().to_owned());
                let now = match prev {
                    Some(p) => format!("{p},{name}"),
                    None => name.to_owned(),
                };
                res.headers_mut()
                    .insert("x-order", HeaderValue::from_str(&now).unwrap());
                res
            },
        ))
    }
}

#[tokio::test]
async fn builder_wraps_first_and_runs_on_the_served_app() {
    // order: the builder is innermost, then HTTP_PRE_ROUTING handlers; a
    // response passes inner layers first, so the header reads inner→outer.
    let inner = tag("builder");
    let outer = tag("slice");
    let (loaf, _) = Jam::new("t")
        .slice(
            AxumSlice::bind("127.0.0.1:0")
                .pre_routing(move |app| inner(app.layer(middleware::from_fn(strip_tenant)))),
        )
        .slice(Api)
        .load()
        .await
        .unwrap();
    loaf.push(HTTP_PRE_ROUTING, "test", move |_cx, app: Router| {
        let outer = outer.clone();
        async move { Ok(outer(app)) }
    })
    .unwrap();

    let app = build_router(&loaf).await.unwrap();
    let (status, body, order) = call(&app, "/o/beta/whoami").await;
    assert_eq!((status, body.as_str()), (StatusCode::OK, "org beta"));
    assert_eq!(order.unwrap(), "builder,slice");

    // and the served app is the same
    loaf.start().await.unwrap();
    let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
    let res = reqwest::get(format!("http://{addr}/o/beta/whoami"))
        .await
        .unwrap();
    assert_eq!(res.headers()["x-order"], "builder,slice");
    assert_eq!(res.text().await.unwrap(), "org beta");
    loaf.shutdown().await.unwrap();
}

//! OpenAPI composition (`utoipa` feature): slices contribute documented
//! routes and specs through `HTTP_OPENAPI`, the app gets one merged document.
#![cfg(feature = "utoipa")]

use std::sync::Arc;

use axum::body::Body;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::routing::get;
use axum::Router;
use parton_axum::utoipa::openapi::OpenApi as OpenApiDoc;
use parton_axum::utoipa::{OpenApi, ToSchema};
use parton_axum::utoipa_axum::router::OpenApiRouter;
use parton_axum::utoipa_axum::routes;
use parton_axum::{
    axum_instance, build_router, openapi_document, openapi_document_for, AxumSlice, Inject,
    HTTP_OPENAPI, HTTP_OPENAPI_DOC, HTTP_ROUTES,
};
use sandwich::{slice, Context, Error, Jam, Loaf};
use serde_json::Value;
use tower::ServiceExt;

struct Greeting(String);

#[derive(ToSchema)]
#[allow(dead_code)]
struct Todo {
    id: i32,
    title: String,
}

/// List the todos.
#[utoipa::path(get, path = "/todos", responses((status = 200, body = [Todo])))]
async fn list_todos() -> &'static str {
    "[]"
}

/// Say hello.
#[utoipa::path(get, path = "/hello", responses((status = 200, body = String)))]
async fn hello(Inject(g): Inject<Context<Greeting>>) -> String {
    g.0.clone()
}

/// A plugin's own spec, contributed without routes (like core's plugins).
#[derive(OpenApi)]
#[openapi(components(schemas(Todo)))]
struct PluginSpec;

/// The base document: title and version.
#[derive(OpenApi)]
#[openapi(info(title = "Test API", version = "1.2.3"))]
struct BaseDoc;

struct Todos;

#[slice(name = "todos", depends(AxumSlice))]
impl Todos {
    #[on(HTTP_OPENAPI)]
    async fn openapi(
        self: Arc<Self>,
        r: OpenApiRouter<Loaf>,
    ) -> Result<OpenApiRouter<Loaf>, Error> {
        let api = OpenApiRouter::new().routes(routes!(list_todos));
        Ok(r.nest("/api/v1", api)
            .merge(OpenApiRouter::with_openapi(PluginSpec::openapi())))
    }
}

struct Greeter;

#[slice(name = "greeter", depends(AxumSlice))]
impl Greeter {
    #[on(HTTP_OPENAPI)]
    async fn openapi(
        self: Arc<Self>,
        r: OpenApiRouter<Loaf>,
    ) -> Result<OpenApiRouter<Loaf>, Error> {
        Ok(r.routes(routes!(hello)))
    }

    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route("/plain", get(|| async { "undocumented" })))
    }

    #[on(HTTP_OPENAPI_DOC)]
    async fn doc(self: Arc<Self>, mut doc: OpenApiDoc) -> Result<OpenApiDoc, Error> {
        doc.info.description = Some("merged by parton-axum".into());
        Ok(doc)
    }
}

async fn load(axum: AxumSlice) -> Loaf {
    let (loaf, report) = Jam::new("t")
        .context(Greeting("hi".into()))
        .slice(axum)
        .slice(Todos)
        .slice(Greeter)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf
}

async fn call(app: &Router, path: &str) -> (StatusCode, String) {
    let res = app
        .clone()
        .oneshot(Request::get(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let body = axum::body::to_bytes(res.into_body(), 1 << 20)
        .await
        .unwrap();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

#[tokio::test]
async fn slices_contribute_routes_and_specs_to_one_document() {
    let loaf = load(
        AxumSlice::bind("127.0.0.1:0")
            .openapi(BaseDoc::openapi())
            .serve_openapi("/api/v1/openapi.json"),
    )
    .await;
    let app = build_router(&loaf).await.unwrap();

    // documented and plain routes are all served
    assert_eq!(
        call(&app, "/api/v1/todos").await,
        (StatusCode::OK, "[]".into())
    );
    assert_eq!(call(&app, "/hello").await, (StatusCode::OK, "hi".into()));
    assert_eq!(
        call(&app, "/plain").await,
        (StatusCode::OK, "undocumented".into())
    );

    let (status, body) = call(&app, "/api/v1/openapi.json").await;
    assert_eq!(status, StatusCode::OK);
    let doc: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(doc["info"]["title"], "Test API");
    assert_eq!(doc["info"]["version"], "1.2.3");
    assert_eq!(doc["info"]["description"], "merged by parton-axum");
    let paths = doc["paths"].as_object().unwrap();
    let mut names: Vec<_> = paths.keys().cloned().collect();
    names.sort();
    assert_eq!(names, ["/api/v1/todos", "/hello"], "only documented routes");
    assert!(doc["components"]["schemas"]["Todo"].is_object());

    // the slice keeps the document it built
    let kept = loaf.get::<AxumSlice>().unwrap().openapi_doc().unwrap();
    assert_eq!(kept.info.title, "Test API");
}

#[tokio::test]
async fn the_served_app_serves_the_document() {
    let loaf = load(AxumSlice::bind("127.0.0.1:0").serve_openapi("/openapi.json")).await;
    assert!(loaf.get::<AxumSlice>().unwrap().openapi_doc().is_none());
    loaf.start().await.unwrap();
    let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
    let res = reqwest::get(format!("http://{addr}/openapi.json"))
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.headers()["content-type"], "application/json");
    let doc: Value = serde_json::from_str(&res.text().await.unwrap()).unwrap();
    assert!(doc["paths"]["/hello"]["get"].is_object());
    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn the_document_is_available_without_building_the_app() {
    let loaf = load(AxumSlice::bind("127.0.0.1:0")).await;
    let doc = openapi_document(&loaf).await.unwrap();
    assert!(doc.paths.paths.contains_key("/api/v1/todos"));
    assert!(doc.paths.paths.contains_key("/hello"));
    // nothing is served unless asked
    let app = build_router(&loaf).await.unwrap();
    assert_eq!(
        call(&app, "/api/v1/openapi.json").await.0,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn clashing_routes_fail_the_build_instead_of_panicking() {
    let loaf = load(AxumSlice::bind("127.0.0.1:0")).await;
    loaf.push(HTTP_ROUTES, "clash", |_cx, r: Router<Loaf>| async move {
        Ok(r.route("/hello", get(|| async { "again" })))
    })
    .unwrap();
    let err = build_router(&loaf).await.unwrap_err();
    assert!(err.to_string().contains("OpenAPI routes"), "{err}");
    let started = loaf.start().await;
    assert!(started.is_err(), "start fails: {started:?}");
}

#[tokio::test]
async fn doc_handlers_can_refuse_the_document() {
    let loaf = load(AxumSlice::bind("127.0.0.1:0")).await;
    loaf.push(
        HTTP_OPENAPI_DOC,
        "check",
        |_cx, doc: OpenApiDoc| async move {
            if doc.paths.paths.contains_key("/hello") {
                return Err(Error::msg("duplicate operation"));
            }
            Ok(doc)
        },
    )
    .unwrap();
    let Err(err) = openapi_document(&loaf).await else {
        panic!("the doc handler should refuse the document");
    };
    assert!(err.to_string().contains("duplicate operation"), "{err}");
}

axum_instance!(pub struct Admin = "admin");

#[tokio::test]
async fn each_instance_has_its_own_document() {
    let (loaf, _) = Jam::new("t")
        .context(Greeting("hi".into()))
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(AxumSlice::bind("127.0.0.1:0").instance::<Admin>())
        .slice(Greeter)
        .load()
        .await
        .unwrap();
    loaf.push(
        Admin::OPENAPI,
        "admin",
        |_cx, r: OpenApiRouter<Loaf>| async move { Ok(r.routes(routes!(list_todos))) },
    )
    .unwrap();
    assert_eq!(Admin::OPENAPI.name(), "admin:openapi");
    let main = openapi_document(&loaf).await.unwrap();
    let admin = openapi_document_for::<Admin>(&loaf).await.unwrap();
    assert!(main.paths.paths.contains_key("/hello"));
    assert!(!main.paths.paths.contains_key("/todos"));
    assert!(admin.paths.paths.contains_key("/todos"));
    assert!(!admin.paths.paths.contains_key("/hello"));
}

//! `AxumSlice::error_formatter`: `HttpError`, `Inject<T>` rejections and
//! other `ErrorInfo` responses rendered as JSON envelopes.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::Request;
use axum::http::header::{CONTENT_TYPE, RETRY_AFTER, SET_COOKIE};
use axum::http::{HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use parton_axum::{
    build_router, default_code, AxumSlice, ErrorInfo, HttpError, Inject, HTTP_LAYERS,
    HTTP_PRE_ROUTING, HTTP_ROUTES,
};
use sandwich::{slice, Context, Dep, Error, Jam, Loaf};
use serde_json::{json, Value};
use tower::ServiceExt;

struct Missing;

/// Never loaded: `Inject<Dep<NotLoaded>>` fails with 503.
struct NotLoaded;

#[slice(name = "not-loaded")]
impl NotLoaded {}

struct Api;

#[slice(name = "api", depends(AxumSlice))]
impl Api {
    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route("/invalid", get(invalid))
            .route("/limited", get(limited))
            .route("/boom", get(boom))
            .route("/context", get(context))
            .route("/dep", get(dep))
            .route("/ok", get(|| async { "fine" }))
            .route("/custom", get(custom)))
    }
}

async fn invalid() -> Result<(), HttpError> {
    Err(
        HttpError::new(StatusCode::UNPROCESSABLE_ENTITY, "the request is invalid")
            .with_code("validation_failed")
            .with_details(json!([{ "field": "/name", "code": "required" }])),
    )
}

async fn limited() -> Result<(), HttpError> {
    Err(HttpError::new(StatusCode::TOO_MANY_REQUESTS, "slow down")
        .with_header(RETRY_AFTER, HeaderValue::from_static("7")))
}

async fn boom() -> Result<(), HttpError> {
    Err(HttpError::internal("password=hunter2 in the database URL")
        .with_details(json!({ "secret": true })))
}

async fn context(Inject(_m): Inject<Context<Missing>>) -> &'static str {
    "unreachable"
}

async fn dep(Inject(_d): Inject<Dep<NotLoaded>>) -> &'static str {
    "unreachable"
}

/// An app error type that opts in through `ErrorInfo`.
async fn custom() -> Response {
    ErrorInfo::new(StatusCode::CONFLICT, "stale", "the record changed").into_response()
}

fn envelope(e: ErrorInfo) -> Response {
    let mut body = json!({ "code": e.code, "message": e.message });
    if let Some(fields) = e.details {
        body["fields"] = fields;
    }
    (e.status, Json(body)).into_response()
}

async fn load(axum: AxumSlice) -> Loaf {
    let (loaf, report) = Jam::new("t").slice(axum).slice(Api).load().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf
}

async fn call(app: &Router, path: &str) -> Response {
    app.clone()
        .oneshot(Request::get(path).body(Body::empty()).unwrap())
        .await
        .unwrap()
}

async fn json_of(res: Response) -> Value {
    assert_eq!(res.headers()[CONTENT_TYPE], "application/json");
    let body = axum::body::to_bytes(res.into_body(), 1 << 16)
        .await
        .unwrap();
    serde_json::from_slice(&body).unwrap()
}

async fn text_of(res: Response) -> String {
    let body = axum::body::to_bytes(res.into_body(), 1 << 16)
        .await
        .unwrap();
    String::from_utf8(body.to_vec()).unwrap()
}

#[tokio::test]
async fn formatter_renders_http_errors_with_code_details_and_headers() {
    let loaf = load(AxumSlice::bind("127.0.0.1:0").error_formatter(envelope)).await;
    let app = build_router(&loaf).await.unwrap();

    let res = call(&app, "/invalid").await;
    assert_eq!(res.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        json_of(res).await,
        json!({
            "code": "validation_failed",
            "message": "the request is invalid",
            "fields": [{ "field": "/name", "code": "required" }],
        })
    );

    let res = call(&app, "/limited").await;
    assert_eq!(res.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        res.headers()[RETRY_AFTER],
        "7",
        "headers survive formatting"
    );
    assert_eq!(
        json_of(res).await,
        json!({ "code": "rate_limited", "message": "slow down" })
    );

    let res = call(&app, "/custom").await;
    assert_eq!(res.status(), StatusCode::CONFLICT);
    assert_eq!(
        json_of(res).await,
        json!({ "code": "stale", "message": "the record changed" })
    );

    // successful responses are untouched
    let res = call(&app, "/ok").await;
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(text_of(res).await, "fine");
}

#[tokio::test]
async fn server_errors_hide_message_and_details() {
    let loaf = load(AxumSlice::bind("127.0.0.1:0").error_formatter(envelope)).await;
    let app = build_router(&loaf).await.unwrap();
    let res = call(&app, "/boom").await;
    assert_eq!(res.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        json_of(res).await,
        json!({ "code": "internal", "message": "Internal Server Error" })
    );
}

#[tokio::test]
async fn inject_rejections_use_the_formatter() {
    let loaf = load(AxumSlice::bind("127.0.0.1:0").error_formatter(envelope)).await;
    let app = build_router(&loaf).await.unwrap();

    let res = call(&app, "/context").await;
    assert_eq!(res.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let body = json_of(res).await;
    assert_eq!(body["code"], "internal");
    assert!(!body.to_string().contains("Missing"), "no details: {body}");

    let res = call(&app, "/dep").await;
    assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        json_of(res).await,
        json!({ "code": "unavailable", "message": "Service Unavailable" })
    );
}

#[tokio::test]
async fn errors_from_middleware_are_formatted_and_their_headers_kept() {
    let loaf = load(AxumSlice::bind("127.0.0.1:0").error_formatter(envelope)).await;
    // a pre-routing guard refusing requests, and an HTTP_LAYERS middleware
    // adding two cookies to every response
    loaf.push(HTTP_PRE_ROUTING, "test", |_cx, app: Router| async move {
        Ok(
            app.layer(middleware::from_fn(|req: Request, next: Next| async move {
                if req.uri().path() == "/blocked" {
                    return HttpError::new(StatusCode::FORBIDDEN, "origin refused")
                        .with_code("csrf")
                        .into_response();
                }
                next.run(req).await
            })),
        )
    })
    .unwrap();
    loaf.push(HTTP_LAYERS, "test", |_cx, app: Router| async move {
        Ok(
            app.layer(middleware::from_fn(|req: Request, next: Next| async move {
                let mut res = next.run(req).await;
                res.headers_mut()
                    .append(SET_COOKIE, HeaderValue::from_static("a=1"));
                res.headers_mut()
                    .append(SET_COOKIE, HeaderValue::from_static("b=2"));
                res
            })),
        )
    })
    .unwrap();
    let app = build_router(&loaf).await.unwrap();

    let res = call(&app, "/blocked").await;
    assert_eq!(res.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        json_of(res).await,
        json!({ "code": "csrf", "message": "origin refused" })
    );

    let res = call(&app, "/limited").await;
    let cookies: Vec<_> = res.headers().get_all(SET_COOKIE).iter().collect();
    assert_eq!(cookies, ["a=1", "b=2"], "every value of a header is kept");
    assert_eq!(json_of(res).await["code"], "rate_limited");
}

#[tokio::test]
async fn without_a_formatter_errors_stay_plain_text() {
    let loaf = load(AxumSlice::bind("127.0.0.1:0")).await;
    let app = build_router(&loaf).await.unwrap();

    let res = call(&app, "/invalid").await;
    assert_eq!(res.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert!(res.headers()[CONTENT_TYPE]
        .to_str()
        .unwrap()
        .starts_with("text/plain"));
    assert_eq!(text_of(res).await, "the request is invalid");

    let res = call(&app, "/dep").await;
    assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(text_of(res).await, "Service Unavailable");

    let res = call(&app, "/limited").await;
    assert_eq!(res.headers()[RETRY_AFTER], "7");
}

#[tokio::test]
async fn formatter_applies_to_the_served_app() {
    let loaf = load(AxumSlice::bind("127.0.0.1:0").error_formatter(envelope)).await;
    loaf.start().await.unwrap();
    let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
    let res = reqwest::get(format!("http://{addr}/dep")).await.unwrap();
    assert_eq!(res.status(), 503);
    let body: Value = serde_json::from_str(&res.text().await.unwrap()).unwrap();
    assert_eq!(body["code"], "unavailable");
    loaf.shutdown().await.unwrap();
}

#[test]
fn error_codes() {
    assert_eq!(default_code(StatusCode::NOT_FOUND), "not_found");
    assert_eq!(default_code(StatusCode::BAD_GATEWAY), "internal");
    assert_eq!(default_code(StatusCode::IM_A_TEAPOT), "error");
    let e = HttpError::not_found("x");
    assert_eq!(e.code(), "not_found");
    assert_eq!(e.with_code("no_todo").code(), "no_todo");
    let e = HttpError::from(Error::NotReady("db".into()));
    assert_eq!(
        (e.status(), e.code()),
        (StatusCode::SERVICE_UNAVAILABLE, "unavailable")
    );
}

//! `AxumSlice::compression` and `AxumSlice::sessions_from`.

use std::io::Read;
use std::sync::Arc;

use axum::body::Body;
use axum::http::header::{ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_TYPE};
use axum::http::{Request, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use http_body_util::BodyExt;
use parton_axum::{build_router, AxumSlice, HTTP_ROUTES};
use sandwich::{slice, Error, Jam, Loaf};
use tower::ServiceExt;

struct Routes;

fn big_text() -> String {
    "parton compresses text. ".repeat(200)
}

#[slice(name = "routes", depends(AxumSlice))]
impl Routes {
    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        let typed = |ct: &'static str| {
            move || async move { ([(CONTENT_TYPE, ct)], big_text()).into_response() }
        };
        Ok(r.route("/text", get(|| async { big_text() }))
            .route("/json", get(typed("application/json")))
            .route("/image", get(typed("image/jpeg")))
            .route("/zip", get(typed("application/zip")))
            .route("/custom", get(typed("application/x-custom"))))
    }
}

async fn app(axum: AxumSlice) -> (Loaf, Router) {
    let (loaf, report) = Jam::new("t")
        .slice(axum)
        .slice(Routes)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let router = build_router(&loaf).await.unwrap();
    (loaf, router)
}

/// (content-encoding, body as sent)
async fn get_with(app: &Router, path: &str, accept: Option<&str>) -> (Option<String>, Vec<u8>) {
    let mut req = Request::get(path);
    if let Some(a) = accept {
        req = req.header(ACCEPT_ENCODING, a);
    }
    let res = app
        .clone()
        .oneshot(req.body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let enc = res
        .headers()
        .get(CONTENT_ENCODING)
        .map(|v| v.to_str().unwrap().to_string());
    let body = res.into_body().collect().await.unwrap().to_bytes().to_vec();
    (enc, body)
}

#[tokio::test]
async fn responses_are_compressed_when_asked_and_media_is_not() {
    let (_loaf, app) = app(AxumSlice::bind("127.0.0.1:0").compression(true)).await;
    let text = big_text().into_bytes();

    let (enc, body) = get_with(&app, "/text", Some("gzip")).await;
    assert_eq!(enc.as_deref(), Some("gzip"));
    assert!(body.len() < text.len() / 4, "{} bytes", body.len());
    let mut plain = Vec::new();
    flate2::read::GzDecoder::new(&body[..])
        .read_to_end(&mut plain)
        .unwrap();
    assert_eq!(plain, text);

    let (enc, _) = get_with(&app, "/json", Some("br")).await;
    assert_eq!(enc.as_deref(), Some("br"));
    let (enc, _) = get_with(&app, "/json", Some("gzip, deflate, br")).await;
    assert!(enc.is_some());

    // not asked: as is
    let (enc, body) = get_with(&app, "/text", None).await;
    assert_eq!((enc, body), (None, text.clone()));
    // already compressed media and archives (the zip download): untouched
    for path in ["/image", "/zip"] {
        let (enc, body) = get_with(&app, path, Some("gzip, br")).await;
        assert_eq!(enc, None, "{path}");
        assert_eq!(body, text, "{path}");
    }
}

#[tokio::test]
async fn compression_is_off_by_default_and_skips_are_configurable() {
    let (_loaf, plain) = app(AxumSlice::bind("127.0.0.1:0")).await;
    assert_eq!(get_with(&plain, "/text", Some("gzip")).await.0, None);

    let (_loaf, app) =
        app(AxumSlice::bind("127.0.0.1:0").compression_skip("application/x-custom")).await;
    assert_eq!(get_with(&app, "/custom", Some("gzip")).await.0, None);
    assert_eq!(
        get_with(&app, "/text", Some("gzip")).await.0.as_deref(),
        Some("gzip")
    );
}

#[tokio::test]
async fn sessions_from_no_redis_url_are_in_memory() {
    let axum = AxumSlice::bind("127.0.0.1:0").sessions_from(None);
    assert!(axum.sessions_enabled());
}

/// Without the `redis` feature, a `REDIS_URL` fails start instead of
/// keeping sessions in memory unnoticed.
#[cfg(not(feature = "redis"))]
#[tokio::test]
async fn a_redis_url_without_the_feature_fails_start() {
    let (loaf, report) = Jam::new("t")
        .slice(AxumSlice::bind("127.0.0.1:0").sessions_from(Some("redis://127.0.0.1:1".into())))
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty());
    let err = loaf.start().await.unwrap_err().to_string();
    assert!(err.contains("redis"), "{err}");
}

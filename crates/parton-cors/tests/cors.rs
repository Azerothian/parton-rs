//! `CorsSlice` on a real server at 127.0.0.1:0.

use std::sync::Arc;

use axum::routing::get;
use axum::Router;
use parton_axum::{AxumSlice, HTTP_ROUTES};
use parton_cors::{CorsOptions, CorsSlice, CORS_CONFIGURE};
use reqwest::Method;
use sandwich::{slice, testing, Error, Jam, Loaf};

/// A route, and an origin added through `CORS_CONFIGURE`.
struct App;

#[slice(name = "app", depends(CorsSlice))]
impl App {
    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route("/hello", get(|| async { "hi" })))
    }

    #[on(CORS_CONFIGURE)]
    async fn cors(self: Arc<Self>, mut o: CorsOptions) -> Result<CorsOptions, Error> {
        o.origins.push("https://added.example".into());
        Ok(o)
    }
}

async fn start(cors: CorsSlice) -> Result<(Loaf, String), Error> {
    let (loaf, report) = Jam::new("t")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(cors)
        .slice(App)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await?;
    let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
    Ok((loaf, format!("http://{addr}/hello")))
}

async fn preflight(url: &str, origin: &str) -> reqwest::Response {
    reqwest::Client::new()
        .request(Method::OPTIONS, url)
        .header("origin", origin)
        .header("access-control-request-method", "POST")
        .header("access-control-request-headers", "content-type")
        .send()
        .await
        .unwrap()
}

fn header(res: &reqwest::Response, name: &str) -> Option<String> {
    res.headers()
        .get(name)
        .map(|v| v.to_str().unwrap().to_string())
}

#[tokio::test(flavor = "multi_thread")]
async fn preflight_from_an_allowed_origin_gets_the_headers_and_others_do_not() {
    let (loaf, url) = start(
        CorsSlice::new()
            .origin("https://app.example")
            .credentials(true)
            .max_age(std::time::Duration::from_secs(600)),
    )
    .await
    .unwrap();

    let res = preflight(&url, "https://app.example").await;
    assert!(res.status().is_success(), "{}", res.status());
    assert_eq!(
        header(&res, "access-control-allow-origin").as_deref(),
        Some("https://app.example")
    );
    assert_eq!(
        header(&res, "access-control-allow-credentials").as_deref(),
        Some("true")
    );
    assert!(header(&res, "access-control-allow-methods")
        .unwrap()
        .contains("POST"));
    assert_eq!(
        header(&res, "access-control-allow-headers").as_deref(),
        Some("content-type")
    );
    assert_eq!(
        header(&res, "access-control-max-age").as_deref(),
        Some("600")
    );

    // added by another slice through CORS_CONFIGURE
    let res = preflight(&url, "https://added.example").await;
    assert_eq!(
        header(&res, "access-control-allow-origin").as_deref(),
        Some("https://added.example")
    );

    // not on the list: no allow-origin, so the browser refuses
    for origin in [
        "https://evil.example",
        "http://app.example",
        "https://app.example:8443",
    ] {
        let res = preflight(&url, origin).await;
        // no CORS header at all: not the methods, headers or credentials
        // the server would allow either
        let cors: Vec<&str> = res
            .headers()
            .keys()
            .map(|k| k.as_str())
            .filter(|k| k.starts_with("access-control-"))
            .collect();
        assert!(cors.is_empty(), "{origin}: {cors:?}");
        // nor on the request itself
        let res = reqwest::Client::new()
            .get(&url)
            .header("origin", origin)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 200);
        assert!(
            !res.headers()
                .keys()
                .any(|k| k.as_str().starts_with("access-control-")),
            "{origin}"
        );
    }

    // a simple GET from an allowed origin is tagged too
    let res = reqwest::Client::new()
        .get(&url)
        .header("origin", "https://app.example")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(
        header(&res, "access-control-allow-origin").as_deref(),
        Some("https://app.example")
    );
    assert_eq!(res.text().await.unwrap(), "hi");
    loaf.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn no_origin_by_default() {
    let jam = Jam::new("t")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(CorsSlice::new());
    testing::run(jam, |loaf: Loaf| async move {
        let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
        let res = preflight(&format!("http://{addr}/"), "https://app.example").await;
        assert!(!res
            .headers()
            .keys()
            .any(|k| k.as_str().starts_with("access-control-")));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn credentials_with_a_wildcard_origin_fail_start() {
    let jam = Jam::new("t")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(CorsSlice::new().origin("*").credentials(true));
    let e = testing::start_fails(jam).await;
    assert!(e.to_string().contains("wildcard"), "{e}");
}

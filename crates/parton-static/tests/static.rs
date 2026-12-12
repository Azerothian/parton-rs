//! `StaticSlice` on a real server at 127.0.0.1:0, with a folder of its own.

use std::path::PathBuf;
use std::sync::Arc;

use axum::routing::{get, post};
use axum::Router;
use parton_axum::{AxumSlice, HTTP_ROUTES};
use parton_static::{StaticSlice, IMMUTABLE, NO_CACHE};
use sandwich::{slice, Error, Jam, Loaf};

/// Routes another slice adds: they win over the files.
struct App;

#[slice(name = "app", depends(StaticSlice))]
impl App {
    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route("/graphql.api", post(|| async { "graphql" }))
            .route("/hello", get(|| async { "hi" })))
    }
}

/// A built app: index, a hashed bundle, a top-level file.
fn site(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("parton-static-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("assets")).unwrap();
    std::fs::write(dir.join("index.html"), "<!doctype html><title>app</title>").unwrap();
    std::fs::write(dir.join("assets/app-abc123.js"), "console.log(1)").unwrap();
    std::fs::write(dir.join("favicon.svg"), "<svg/>").unwrap();
    dir
}

async fn start(s: StaticSlice) -> Result<(Loaf, String), Error> {
    let (loaf, report) = Jam::new("t")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(s)
        .slice(App)
        .load()
        .await?;
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await?;
    let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
    Ok((loaf, format!("http://{addr}")))
}

struct Got {
    status: u16,
    cache: Option<String>,
    body: String,
}

async fn get_(base: &str, path: &str) -> Got {
    let res = reqwest::get(format!("{base}{path}")).await.unwrap();
    Got {
        status: res.status().as_u16(),
        cache: res
            .headers()
            .get("cache-control")
            .map(|v| v.to_str().unwrap().to_string()),
        body: res.text().await.unwrap(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn files_pages_and_api_paths() {
    let dir = site("main");
    let (loaf, base) = start(StaticSlice::new(&dir).exclude("/docs"))
        .await
        .unwrap();

    // routes win
    assert_eq!(get_(&base, "/hello").await.body, "hi");
    // files, with their cache rules
    let js = get_(&base, "/assets/app-abc123.js").await;
    assert_eq!((js.status, js.cache.as_deref()), (200, Some(IMMUTABLE)));
    assert_eq!(js.body, "console.log(1)");
    let icon = get_(&base, "/favicon.svg").await;
    assert_eq!((icon.status, icon.cache.as_deref()), (200, Some(NO_CACHE)));
    // the index for `/` and for every page path
    for p in ["/", "/portal", "/portal/locations/view/12", "/portal/"] {
        let g = get_(&base, p).await;
        assert_eq!(g.status, 200, "{p}");
        assert_eq!(g.cache.as_deref(), Some(NO_CACHE), "{p}");
        assert!(g.body.contains("<title>app</title>"), "{p}");
    }
    // missing files and API paths are 404s, never the index
    for p in [
        "/assets/gone.js",
        "/robots.txt",
        "/graphql.api/nope",
        "/auth.api/login",
        "/file.api/documents/download",
        "/startupz",
        "/livez",
        "/readyz",
        "/healthz",
        "/metrics",
        "/docs/page",
        "/../Cargo.toml",
    ] {
        let g = get_(&base, p).await;
        assert_eq!(g.status, 404, "{p}");
        assert!(!g.body.contains("<title>app</title>"), "{p}");
    }
    // a GET on a POST route is the route's 405, not the index
    assert_eq!(get_(&base, "/graphql.api").await.status, 405);
    // other methods on unrouted paths: 404
    let res = reqwest::Client::new()
        .post(format!("{base}/portal"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status().as_u16(), 404);
    // HEAD on a page: the index's headers, no body
    let res = reqwest::Client::new()
        .head(format!("{base}/portal"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status().as_u16(), 200);
    assert_eq!(res.text().await.unwrap(), "");
    loaf.shutdown().await.unwrap();

    // without the fallback: only files
    let (loaf, base) = start(StaticSlice::new(&dir).spa(false)).await.unwrap();
    assert_eq!(get_(&base, "/portal").await.status, 404);
    assert_eq!(get_(&base, "/").await.status, 200);
    loaf.shutdown().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_folder_without_its_index_fails_the_start() {
    let dir = site("noindex");
    std::fs::remove_file(dir.join("index.html")).unwrap();
    let err = match start(StaticSlice::new(&dir)).await {
        Ok(_) => panic!("started without an index"),
        Err(e) => e.to_string(),
    };
    assert!(err.contains("index.html"), "{err}");
    let _ = std::fs::remove_dir_all(&dir);
}

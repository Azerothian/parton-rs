//! # parton-static
//!
//! Serves a built web app (a folder, such as a Vite `dist/`) from the axum
//! slice, behind every route the other slices add: a [`StaticSlice`] sets
//! the router's fallback through [`HTTP_ROUTES`], so a request reaches it
//! only when no route matched.
//!
//! - **Files** are served as they are (tower-http's `ServeDir`: content
//!   type, `Last-Modified` / `If-Modified-Since`, ranges; no path escapes
//!   the folder). Files under an immutable prefix (`/assets/` by default,
//!   where Vite puts its hashed bundles) get `Cache-Control: public,
//!   max-age=31536000, immutable`; everything else `no-cache`.
//! - **Single-page app**: a `GET` / `HEAD` for a page path (no file there,
//!   and no `.` in its last segment) answers the folder's `index.html`
//!   (`no-cache`), so the app's router (`@parton/ui`: pages are items) takes
//!   over. A missing file with an extension (`/assets/gone.js`) is a `404`.
//! - **API paths are never pages**: a path whose first segment ends in
//!   `.api` (`/graphql.api`, `/auth.api/...`, parton's convention) or starts
//!   with an excluded prefix ([`StaticSlice::exclude`]; the probes,
//!   `/startupz`, `/livez`, `/readyz` and `/healthz`, and `/metrics` by
//!   default: [`DEFAULT_EXCLUDE`]) is a plain `404` when no route took it,
//!   never `index.html`.
//! - Other methods on an unrouted path are a `404`.
//!
//! The folder must hold the index file when the app is built (`READY`):
//! otherwise building the router fails with an [`Error`] (and so does
//! `loaf.start()`), rather than serving a broken app.
//!
//! ```no_run
//! use parton_axum::AxumSlice;
//! use parton_static::StaticSlice;
//! # async fn run() -> Result<(), sandwich::Error> {
//! let (loaf, _) = sandwich::Jam::new("app")
//!     .slice(AxumSlice::bind("0.0.0.0:3000"))
//!     .slice(StaticSlice::new("web/dist"))
//!     .load()
//!     .await?;
//! loaf.start().await
//! # }
//! ```

use std::path::PathBuf;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::Request;
use axum::http::header::CACHE_CONTROL;
use axum::http::{HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Router;
use parton_axum::{AxumSlice, HTTP_ROUTES};
use sandwich::{slice, Error, Loaf};
use tower::ServiceExt;
use tower_http::services::{ServeDir, ServeFile};

/// The slice name.
pub const NAME: &str = "static";

/// `Cache-Control` for content-hashed files.
pub const IMMUTABLE: &str = "public, max-age=31536000, immutable";
/// `Cache-Control` for everything else (`index.html` above all).
pub const NO_CACHE: &str = "no-cache";

/// Serves a folder behind every other route (see the [crate docs](crate)).
#[derive(Debug, Clone)]
pub struct StaticSlice {
    dir: PathBuf,
    index: String,
    spa: bool,
    api_suffix: Option<String>,
    exclude: Vec<String>,
    immutable: Vec<String>,
}

fn prefix(p: &str) -> String {
    format!("/{}", p.trim_matches('/'))
}

fn under(path: &str, prefix: &str) -> bool {
    path == prefix
        || path
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with('/'))
}

/// The prefixes excluded from the single-page-app fallback by default:
/// `parton-healthz`'s probes and `parton-metrics`' `/metrics`.
pub const DEFAULT_EXCLUDE: [&str; 5] = ["/startupz", "/livez", "/readyz", "/healthz", "/metrics"];

impl StaticSlice {
    /// Serve `dir`, with the single-page-app fallback to `index.html`.
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        StaticSlice {
            dir: dir.into(),
            index: "index.html".into(),
            spa: true,
            api_suffix: Some(".api".into()),
            exclude: DEFAULT_EXCLUDE.iter().map(|p| p.to_string()).collect(),
            immutable: vec!["/assets".into()],
        }
    }

    /// The index file in the folder (default `index.html`).
    pub fn index(mut self, file: impl Into<String>) -> Self {
        self.index = file.into();
        self
    }

    /// Answer page paths with the index file (default on). Off: only files.
    pub fn spa(mut self, on: bool) -> Self {
        self.spa = on;
        self
    }

    /// Never answer a path under `prefix` (`/docs`) with the index file.
    pub fn exclude(mut self, prefix: impl AsRef<str>) -> Self {
        self.exclude.push(self::prefix(prefix.as_ref()));
        self
    }

    /// The first-segment suffix that marks an API path (default `.api`);
    /// `None` turns the rule off.
    pub fn api_suffix(mut self, suffix: Option<&str>) -> Self {
        self.api_suffix = suffix.map(str::to_string);
        self
    }

    /// Files under `prefix` are content-hashed: cache them for a year
    /// (default `/assets`).
    pub fn immutable(mut self, prefix: impl AsRef<str>) -> Self {
        self.immutable.push(self::prefix(prefix.as_ref()));
        self
    }

    /// The folder served.
    pub fn dir(&self) -> &PathBuf {
        &self.dir
    }

    /// Whether `path` is an API path (never the index file).
    pub fn is_api(&self, path: &str) -> bool {
        let first = path.trim_start_matches('/').split('/').next().unwrap_or("");
        if let Some(s) = &self.api_suffix {
            if first.ends_with(s.as_str()) {
                return true;
            }
        }
        self.exclude.iter().any(|p| under(path, p))
    }

    /// Whether a missing file at `path` is a page the index file answers.
    pub fn is_page(&self, path: &str) -> bool {
        if !self.spa || self.is_api(path) {
            return false;
        }
        let last = path.rsplit('/').next().unwrap_or("");
        !last.contains('.')
    }

    fn cache_for(&self, path: &str) -> &'static str {
        if self.immutable.iter().any(|p| under(path, p)) {
            IMMUTABLE
        } else {
            NO_CACHE
        }
    }

    async fn serve(self: Arc<Self>, files: ServeDir, index: ServeFile, req: Request) -> Response {
        if req.method() != Method::GET && req.method() != Method::HEAD {
            return StatusCode::NOT_FOUND.into_response();
        }
        if self.is_api(req.uri().path()) {
            return StatusCode::NOT_FOUND.into_response();
        }
        let path = req.uri().path().to_string();
        if path.ends_with('/') {
            return if path == "/" || self.is_page(path.trim_end_matches('/')) {
                self.file(index, req, NO_CACHE).await
            } else {
                StatusCode::NOT_FOUND.into_response()
            };
        }
        let is_page = self.is_page(&path);
        // Preserve conditional/negotiation headers for SPA fallback so
        // `If-Modified-Since` / `If-None-Match` can still answer `304`.
        let fallback_req = if is_page {
            let mut b = Request::builder().method(req.method().clone()).uri("/");
            for h in [
                axum::http::header::IF_MODIFIED_SINCE,
                axum::http::header::IF_UNMODIFIED_SINCE,
                axum::http::header::IF_NONE_MATCH,
                axum::http::header::IF_MATCH,
                axum::http::header::ACCEPT_ENCODING,
            ] {
                if let Some(v) = req.headers().get(&h) {
                    b = b.header(h, v);
                }
            }
            Some(b.body(Body::empty()).unwrap_or_default())
        } else {
            None
        };
        let res = match files.oneshot(req.map(|_| Body::empty())).await {
            Ok(res) => res.map(Body::new),
            Err(e) => match e {},
        };
        if res.status() != StatusCode::NOT_FOUND {
            return with_cache(res, self.cache_for(&path));
        }
        if let Some(fallback_req) = fallback_req {
            return self.file(index, fallback_req, NO_CACHE).await;
        }
        StatusCode::NOT_FOUND.into_response()
    }

    async fn file(&self, file: ServeFile, req: Request, cache: &'static str) -> Response {
        match file.oneshot(req).await {
            Ok(res) => with_cache(res.map(Body::new), cache),
            Err(e) => match e {},
        }
    }
}

fn with_cache(mut res: Response, cache: &'static str) -> Response {
    if res.status().is_success() || res.status() == StatusCode::NOT_MODIFIED {
        res.headers_mut()
            .insert(CACHE_CONTROL, HeaderValue::from_static(cache));
    }
    res
}

#[slice(name = NAME, depends(AxumSlice))]
impl StaticSlice {
    /// Sets the router's fallback: the folder, behind every route.
    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        let index = self.dir.join(&self.index);
        if !index.is_file() {
            return Err(Error::msg(format!(
                "static: no {} to serve (build the web app first)",
                index.display()
            )));
        }
        tracing::debug!(dir = %self.dir.display(), "static: serving");
        let files = ServeDir::new(&self.dir).append_index_html_on_directories(false);
        let index_file = ServeFile::new(index);
        let me = self.clone();
        Ok(
            r.fallback(move |req: Request| {
                me.clone().serve(files.clone(), index_file.clone(), req)
            }),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn api_paths_and_pages() {
        let s = StaticSlice::new("dist").exclude("docs/");
        for p in [
            "/graphql.api",
            "/auth.api/login",
            "/file.api/documents/download",
            "/startupz",
            "/livez",
            "/readyz",
            "/healthz",
            "/metrics",
            "/docs",
            "/docs/x",
        ] {
            assert!(s.is_api(p), "{p}");
            assert!(!s.is_page(p), "{p}");
        }
        for p in [
            "/",
            "/portal",
            "/portal/locations/view/12",
            "/healthzz",
            "/readyzz",
            "/livezz",
            "/api",
        ] {
            assert!(!s.is_api(p), "{p}");
            assert!(s.is_page(p), "{p}");
        }
        assert!(!s.is_page("/assets/app.js"));
        assert!(!s.clone().spa(false).is_page("/portal"));
        assert!(!s.clone().api_suffix(None).is_api("/graphql.api/x"));
        assert!(s.clone().api_suffix(Some("-api")).is_api("/v1-api/x"));
        assert_eq!(s.cache_for("/assets/app-1.js"), IMMUTABLE);
        assert_eq!(s.cache_for("/assetsx/a.js"), NO_CACHE);
        assert_eq!(s.cache_for("/favicon.svg"), NO_CACHE);
    }
}

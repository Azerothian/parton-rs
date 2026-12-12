//! Response compression (tower-http), opt-in.

use axum::Router;
use tower_http::compression::predicate::{NotForContentType, Predicate, SizeAbove};
use tower_http::compression::CompressionLayer;

/// Content types [`crate::AxumSlice::compression`] leaves alone (prefixes):
/// compressed already, or streamed downloads. Images are skipped too
/// (except `image/svg+xml`), as are `text/event-stream` and gRPC.
pub const DEFAULT_SKIP: &[&str] = &[
    "application/zip",
    "application/gzip",
    "application/x-gzip",
    "application/x-zip-compressed",
    "application/x-7z-compressed",
    "application/x-rar-compressed",
    "application/x-bzip2",
    "application/x-xz",
    "application/zstd",
    "application/pdf",
    "application/octet-stream",
    "video/",
    "audio/",
    "font/woff",
];

#[derive(Debug, Clone, Default)]
pub(crate) struct Compression {
    /// More prefixes to skip, besides [`DEFAULT_SKIP`].
    pub(crate) skip: Vec<String>,
}

impl Compression {
    pub(crate) fn apply(&self, app: Router) -> Router {
        let mut skip: Vec<String> = DEFAULT_SKIP.iter().map(|s| s.to_string()).collect();
        skip.extend(self.skip.iter().cloned());
        let predicate = SizeAbove::new(32)
            .and(NotForContentType::GRPC)
            .and(NotForContentType::IMAGES)
            .and(NotForContentType::SSE)
            .and(SkipTypes(skip));
        app.layer(
            CompressionLayer::new()
                .gzip(true)
                .br(true)
                .compress_when(predicate),
        )
    }
}

/// No compression for content types starting with any of these.
#[derive(Clone)]
struct SkipTypes(Vec<String>);

impl Predicate for SkipTypes {
    fn should_compress<B>(&self, response: &axum::http::Response<B>) -> bool
    where
        B: axum::body::HttpBody,
    {
        let Some(ct) = response
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
        else {
            return true;
        };
        let ct = ct.trim().as_bytes();
        !self.0.iter().any(|s| {
            let prefix = s.as_bytes();
            ct.len() >= prefix.len() && ct[..prefix.len()].eq_ignore_ascii_case(prefix)
        })
    }
}

//! `PartonContext` as an axum extractor.

use axum::extract::{FromRef, FromRequestParts};
use axum::http::{header, request::Parts, StatusCode};
use axum::response::{IntoResponse, Response};
use sandwich::Loaf;

use crate::{ContextRequest, PartonContext, UserRef};

/// The request's host without the port.
pub fn hostname(parts: &Parts) -> Option<String> {
    let host = parts
        .headers
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .or_else(|| parts.uri.host())?;
    let host = match host.strip_prefix('[') {
        // [::1]:3000
        Some(rest) => rest.split(']').next().unwrap_or(rest),
        None => host.split(':').next().unwrap_or(host),
    };
    Some(host.to_ascii_lowercase())
}

/// Builds the caller's context: the [`UserRef`] an auth layer put in the
/// request extensions (if any) and the `Host` header, through
/// [`crate::CONTEXT_CREATE`]. Needs the `Loaf` as router state.
///
/// A failing waterfall answers `500` without saying why (it is logged).
impl<S> FromRequestParts<S> for PartonContext
where
    Loaf: FromRef<S>,
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        if let Some(ctx) = parts.extensions.get::<PartonContext>() {
            return Ok(ctx.clone());
        }
        let loaf = Loaf::from_ref(state);
        let base = match parts.extensions.get::<UserRef>() {
            Some(u) => PartonContext::user(u.clone()),
            None => PartonContext::anonymous(),
        };
        let request = ContextRequest {
            hostname: hostname(parts),
            site_id: None,
        };
        match base.create(&loaf, request).await {
            Ok(ctx) => {
                parts.extensions.insert(ctx.clone());
                Ok(ctx)
            }
            Err(e) => {
                tracing::error!(error = %e, "parton: building the request context failed");
                Err(StatusCode::INTERNAL_SERVER_ERROR.into_response())
            }
        }
    }
}

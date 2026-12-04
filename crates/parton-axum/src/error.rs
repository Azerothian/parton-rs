//! [`HttpError`]: an error type for HTTP handlers.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use sandwich::Error;

/// An error an HTTP handler can return.
///
/// `?` converts a `sandwich::Error` (and so anything wrapped with
/// `sandwich::ResultExt::handler_err`): a missing or not-ready slice is
/// `503`, anything else `500`. Server errors are logged with `tracing` and
/// answered with the bare status text, so internals don't leak to clients.
/// Client errors (`4xx`) send their message.
///
/// ```ignore
/// async fn get(Path(id): Path<i32>, Inject(db): Inject<Db>) -> Result<Json<Todo>, HttpError> {
///     let todo = Todo::find_by_id(id).one(&*db).await.handler_err()?;
///     todo.map(Json).ok_or_else(|| HttpError::not_found("no such todo"))
/// }
/// ```
#[derive(Debug)]
pub struct HttpError {
    status: StatusCode,
    message: String,
    source: Option<Error>,
}

impl HttpError {
    pub fn new(status: StatusCode, message: impl Into<String>) -> Self {
        HttpError {
            status,
            message: message.into(),
            source: None,
        }
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, message)
    }

    pub fn status(&self) -> StatusCode {
        self.status
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    /// The sandwich error this came from, if any.
    pub fn source_error(&self) -> Option<&Error> {
        self.source.as_ref()
    }
}

impl std::fmt::Display for HttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.status, self.message)
    }
}

impl std::error::Error for HttpError {}

impl From<Error> for HttpError {
    fn from(e: Error) -> Self {
        let status = match &e {
            Error::SliceNotFound(_) | Error::NotReady(_) => StatusCode::SERVICE_UNAVAILABLE,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        HttpError {
            status,
            message: e.to_string(),
            source: Some(e),
        }
    }
}

impl IntoResponse for HttpError {
    fn into_response(self) -> Response {
        if self.status.is_server_error() {
            tracing::error!(status = %self.status, error = %self.message, "http handler failed");
            let text = self.status.canonical_reason().unwrap_or("error");
            (self.status, text).into_response()
        } else {
            (self.status, self.message).into_response()
        }
    }
}

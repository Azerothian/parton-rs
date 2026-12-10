//! [`HttpError`]: an error type for HTTP handlers, and [`ErrorFormatter`]:
//! how the app renders errors.

use std::borrow::Cow;
use std::sync::Arc;

use axum::http::header::{CONTENT_LENGTH, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Router;
use sandwich::Error;

/// An error an HTTP handler can return.
///
/// `?` converts a `sandwich::Error` (and so anything wrapped with
/// `sandwich::ResultExt::handler_err`): a missing or not-ready slice is
/// `503`, anything else `500`. Server errors are logged with `tracing` and
/// answered with the bare status text, so internals don't leak to clients.
/// Client errors (`4xx`) send their message.
///
/// The response is plain text unless the app sets an [`ErrorFormatter`]
/// ([`crate::AxumSlice::error_formatter`]), which gets an [`ErrorInfo`] with
/// the status, a machine [`code`](HttpError::with_code), the (safe) message
/// and any [`details`](HttpError::with_details).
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
    /// Boxed, so `Result<T, HttpError>` stays small.
    extra: Option<Box<Extra>>,
    source: Option<Error>,
}

#[derive(Debug, Default)]
struct Extra {
    code: Option<Cow<'static, str>>,
    details: Option<serde_json::Value>,
    headers: HeaderMap,
}

impl HttpError {
    pub fn new(status: StatusCode, message: impl Into<String>) -> Self {
        HttpError {
            status,
            message: message.into(),
            extra: None,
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

    /// A machine-readable code for [`ErrorInfo::code`] (default:
    /// [`default_code`] for the status).
    pub fn with_code(mut self, code: impl Into<Cow<'static, str>>) -> Self {
        self.extra().code = Some(code.into());
        self
    }

    /// Structured details for [`ErrorInfo::details`], such as which fields of
    /// a request are wrong. Only a custom [`ErrorFormatter`] sends them; the
    /// plain-text response doesn't. Like the message, they are not sent for
    /// server errors.
    pub fn with_details(mut self, details: serde_json::Value) -> Self {
        self.extra().details = Some(details);
        self
    }

    /// A header for the response (`Retry-After`, `WWW-Authenticate`). It is
    /// kept when an [`ErrorFormatter`] renders the error.
    pub fn with_header(mut self, name: HeaderName, value: HeaderValue) -> Self {
        self.extra().headers.append(name, value);
        self
    }

    fn extra(&mut self) -> &mut Extra {
        self.extra.get_or_insert_with(Default::default)
    }

    pub fn status(&self) -> StatusCode {
        self.status
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    /// The code set with [`HttpError::with_code`], else the status's
    /// [`default_code`].
    pub fn code(&self) -> &str {
        self.extra
            .as_ref()
            .and_then(|e| e.code.as_deref())
            .unwrap_or_else(|| default_code(self.status))
    }

    pub fn details(&self) -> Option<&serde_json::Value> {
        self.extra.as_ref().and_then(|e| e.details.as_ref())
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
            message: e.to_string(),
            source: Some(e),
            ..HttpError::new(status, "")
        }
    }
}

impl IntoResponse for HttpError {
    fn into_response(self) -> Response {
        let Extra {
            code,
            details,
            headers,
        } = self.extra.map(|e| *e).unwrap_or_default();
        let code = code.unwrap_or(Cow::Borrowed(default_code(self.status)));
        let info = if self.status.is_server_error() {
            tracing::error!(status = %self.status, error = %self.message, "http handler failed");
            let text = self.status.canonical_reason().unwrap_or("error");
            ErrorInfo::new(self.status, code, text)
        } else {
            ErrorInfo {
                details,
                ..ErrorInfo::new(self.status, code, self.message)
            }
        };
        let mut res = info.into_response();
        res.headers_mut().extend(headers);
        res
    }
}

/// The machine code [`HttpError`] uses when none is set: `bad_request`,
/// `unauthenticated`, `forbidden`, `not_found`, `method_not_allowed`,
/// `conflict`, `invalid` (422), `rate_limited` (429), `unavailable` (503),
/// `internal` (other 5xx) or `error`.
pub fn default_code(status: StatusCode) -> &'static str {
    match status.as_u16() {
        400 => "bad_request",
        401 => "unauthenticated",
        403 => "forbidden",
        404 => "not_found",
        405 => "method_not_allowed",
        409 => "conflict",
        422 => "invalid",
        429 => "rate_limited",
        503 => "unavailable",
        500..=599 => "internal",
        _ => "error",
    }
}

/// An error on its way to the client: what an [`ErrorFormatter`] gets.
///
/// [`HttpError`], [`crate::InjectRejection`] and parton-axum-oauth's
/// rejections respond with an `ErrorInfo`. As a response it is plain text
/// (`message`), tagged so that, when the app has an [`ErrorFormatter`], the
/// formatter renders it instead. Its own [`IntoResponse`] lets your own
/// errors opt in the same way.
#[derive(Debug, Clone)]
pub struct ErrorInfo {
    pub status: StatusCode,
    /// A stable machine code (`not_found`, `unavailable`, …).
    pub code: Cow<'static, str>,
    /// A message for people. For server errors this is only the status text.
    pub message: String,
    /// Structured details ([`HttpError::with_details`]), for client errors.
    pub details: Option<serde_json::Value>,
}

impl ErrorInfo {
    pub fn new(
        status: StatusCode,
        code: impl Into<Cow<'static, str>>,
        message: impl Into<String>,
    ) -> Self {
        ErrorInfo {
            status,
            code: code.into(),
            message: message.into(),
            details: None,
        }
    }
}

impl IntoResponse for ErrorInfo {
    fn into_response(self) -> Response {
        let mut res = (self.status, self.message.clone()).into_response();
        res.extensions_mut().insert(self);
        res
    }
}

/// Renders an [`ErrorInfo`] (for example as a JSON envelope). Set it with
/// [`crate::AxumSlice::error_formatter`].
pub type ErrorFormatter = Arc<dyn Fn(ErrorInfo) -> Response + Send + Sync>;

/// Wrap `app` so that every response carrying an [`ErrorInfo`] is rendered
/// by `formatter`. Headers of the original response (other than
/// `Content-Type` and `Content-Length`) are kept unless the formatter set
/// them. [`crate::build_router`] does this for you when the slice has a
/// formatter.
pub fn format_errors(app: Router, formatter: ErrorFormatter) -> Router {
    app.layer(axum::middleware::map_response(move |res: Response| {
        let formatter = formatter.clone();
        async move { apply_formatter(res, &formatter) }
    }))
}

fn apply_formatter(mut res: Response, formatter: &ErrorFormatter) -> Response {
    let Some(info) = res.extensions_mut().remove::<ErrorInfo>() else {
        return res;
    };
    let mut out = formatter(info);
    let set_by_formatter = out.headers().clone();
    for (name, value) in res.headers() {
        if name == CONTENT_TYPE || name == CONTENT_LENGTH || set_by_formatter.contains_key(name) {
            continue;
        }
        out.headers_mut().append(name.clone(), value.clone());
    }
    out
}

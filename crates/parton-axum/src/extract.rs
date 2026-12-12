//! [`Inject<T>`]: sandwich handler parameters as axum extractors.

use std::sync::{Arc, LazyLock};

use axum::extract::FromRef;
use axum::extract::FromRequestParts;
use axum::http::request::Parts;
use axum::response::{IntoResponse, Response};
use sandwich::{Error, FromCall, Loaf};

use crate::HttpError;

/// An axum extractor for anything a sandwich handler can take as a
/// parameter: `Dep<S>` (a slice), `Context<T>` (an app value from
/// `Jam::context`), `Loaf`, or your own [`FromCall`] type (for example
/// `parton_sea_orm::Db`).
///
/// ```ignore
/// async fn list(Inject(db): Inject<Db>, Inject(users): Inject<Dep<Users>>) -> ... { }
/// ```
///
/// It needs the `Loaf` as router state (every router from
/// [`crate::HTTP_ROUTES`] has it), or any state with `Loaf: FromRef<S>`.
/// If the value can't be built, the request fails with [`InjectRejection`]:
/// `503 Service Unavailable` for a missing or not-ready slice, `500`
/// otherwise.
#[derive(Debug, Clone)]
pub struct Inject<T>(pub T);

impl<T> std::ops::Deref for Inject<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

static UNIT: LazyLock<Arc<()>> = LazyLock::new(|| Arc::new(()));

impl<T, S> FromRequestParts<S> for Inject<T>
where
    T: FromCall<()>,
    Loaf: FromRef<S>,
    S: Send + Sync,
{
    type Rejection = InjectRejection;

    async fn from_request_parts(_parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let loaf = Loaf::from_ref(state);
        T::from_call(&loaf, &UNIT)
            .map(Inject)
            .map_err(InjectRejection)
    }
}

/// Why [`Inject<T>`] failed. It responds like [`HttpError`] does for the
/// same `sandwich::Error`.
#[derive(Debug)]
pub struct InjectRejection(pub Error);

impl std::fmt::Display for InjectRejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for InjectRejection {}

impl IntoResponse for InjectRejection {
    fn into_response(self) -> Response {
        HttpError::from(self.0).into_response()
    }
}

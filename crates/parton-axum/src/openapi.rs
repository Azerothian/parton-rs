//! OpenAPI composition with [utoipa-axum](https://docs.rs/utoipa-axum)
//! (`utoipa` feature).

use std::panic::AssertUnwindSafe;

use axum::http::header::CONTENT_TYPE;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use sandwich::{Error, Event, Loaf};
use utoipa::openapi::OpenApi;
use utoipa_axum::router::OpenApiRouter;

use crate::{AxumInstance, AxumSlice, Primary};

/// Waterfall, before [`crate::HTTP_ROUTES`] are merged into the app: each
/// slice adds documented routes (`router.routes(routes!(handler))`), merges
/// or nests its own `OpenApiRouter`, or contributes a spec without routes
/// (`router.merge(OpenApiRouter::with_openapi(MySpec::openapi()))`). The
/// routes join the app like `HTTP_ROUTES` (the state is the [`Loaf`]); the
/// paths and schemas go into the app's document.
pub const HTTP_OPENAPI: Event<OpenApiRouter<Loaf>> = Event::new("axum:openapi");

/// Waterfall, after [`HTTP_OPENAPI`]: adjust the merged document (title,
/// servers, security schemes, checks for clashing schemas), or return an
/// error to fail the build.
pub const HTTP_OPENAPI_DOC: Event<OpenApi> = Event::new("axum:openapi-doc");

#[doc(hidden)]
#[macro_export]
macro_rules! __axum_instance_openapi_consts {
    ($name:literal) => {
        /// This server's OpenAPI routes waterfall (`utoipa` feature).
        pub const OPENAPI: $crate::__private::Event<
            $crate::__private::OpenApiRouter<$crate::__private::Loaf>,
        > = $crate::__private::Event::new(::core::concat!($name, ":openapi"));
        /// This server's OpenAPI document waterfall (`utoipa` feature).
        pub const OPENAPI_DOC: $crate::__private::Event<$crate::__private::OpenApi> =
            $crate::__private::Event::new(::core::concat!($name, ":openapi-doc"));
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __axum_instance_openapi_impl {
    ($ty:ident) => {
        const OPENAPI: $crate::__private::Event<
            $crate::__private::OpenApiRouter<$crate::__private::Loaf>,
        > = $ty::OPENAPI;
        const OPENAPI_DOC: $crate::__private::Event<$crate::__private::OpenApi> = $ty::OPENAPI_DOC;
    };
}

/// Run [`HTTP_OPENAPI`] and [`HTTP_OPENAPI_DOC`] and return the document,
/// without building or serving the app (to write `openapi.json` in a build
/// step or check it in a test).
pub async fn openapi_document(loaf: &Loaf) -> Result<OpenApi, Error> {
    openapi_document_for::<Primary>(loaf).await
}

/// [`openapi_document`] for instance `I`.
pub async fn openapi_document_for<I: AxumInstance>(loaf: &Loaf) -> Result<OpenApi, Error> {
    Ok(collect::<I>(loaf).await?.1)
}

/// Runs both waterfalls, starting from the slice's base document.
async fn collect<I: AxumInstance>(loaf: &Loaf) -> Result<(Router<Loaf>, OpenApi), Error> {
    let base = loaf
        .get::<AxumSlice<I>>()
        .and_then(|a| a.openapi.base.clone());
    let start = match base {
        Some(doc) => OpenApiRouter::with_openapi(doc),
        None => OpenApiRouter::default(),
    };
    let router = loaf.execute(I::OPENAPI, start, ()).await?;
    let (routes, doc) = router.split_for_parts();
    let doc = loaf.execute(I::OPENAPI_DOC, doc, ()).await?;
    Ok((routes, doc))
}

/// Per-slice OpenAPI options and the last document built.
#[derive(Default)]
pub(crate) struct OpenApiOptions {
    pub(crate) base: Option<OpenApi>,
    pub(crate) serve_at: Option<String>,
    pub(crate) last: std::sync::Mutex<Option<OpenApi>>,
}

/// Merge the documented routes into `routes`, serve the document if asked,
/// and remember it on the slice.
pub(crate) async fn merge<I: AxumInstance>(
    loaf: &Loaf,
    routes: Router<Loaf>,
) -> Result<Router<Loaf>, Error> {
    let (documented, doc) = collect::<I>(loaf).await?;
    let slice = loaf.get::<AxumSlice<I>>();
    let serve_at = slice.as_ref().and_then(|a| a.openapi.serve_at.clone());
    let json = match &serve_at {
        Some(_) => Some(axum::body::Bytes::from(doc.to_json().map_err(|e| {
            Error::msg(format!("{}: the OpenAPI document: {e}", I::NAME))
        })?)),
        None => None,
    };
    if let Some(slice) = &slice {
        *crate::lock(&slice.openapi.last) = Some(doc);
    }
    // axum panics on clashing routes; report it as an error instead
    std::panic::catch_unwind(AssertUnwindSafe(move || {
        let mut app = routes.merge(documented);
        if let (Some(path), Some(json)) = (serve_at, json) {
            app = app.route(
                &path,
                get(move || {
                    let json = json.clone();
                    async move { ([(CONTENT_TYPE, "application/json")], json).into_response() }
                }),
            );
        }
        app
    }))
    .map_err(|panic| {
        let why = panic
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| panic.downcast_ref::<&str>().copied())
            .unwrap_or("a route clashes");
        Error::msg(format!("{}: merging the OpenAPI routes: {why}", I::NAME))
    })
}

//! Several axum servers in one app: [`AxumInstance`] and [`axum_instance!`].

use std::net::SocketAddr;

use axum::Router;
use sandwich::{Event, Loaf, Signal};

/// Names one axum server of an app and the events that build it.
///
/// [`Primary`] is the default instance (`AxumSlice` is
/// `AxumSlice<Primary>`). Declare more with [`axum_instance!`](crate::axum_instance);
/// implementing this trait by hand works too, as long as every name is
/// unique in the app.
pub trait AxumInstance: Send + Sync + 'static {
    /// The slice name, unique in the `Jam`.
    const NAME: &'static str;
    /// Like [`crate::HTTP_ROUTES`], for this server.
    const ROUTES: Event<Router<Loaf>>;
    /// Like [`crate::HTTP_LAYERS`], for this server.
    const LAYERS: Event<Router>;
    /// Like [`crate::HTTP_PRE_ROUTING`], for this server.
    const PRE_ROUTING: Event<Router>;
    /// Like [`crate::HTTP_SERVING`], for this server.
    const SERVING: Signal<SocketAddr>;
    /// Like `HTTP_OPENAPI`, for this server (`utoipa` feature).
    #[cfg(feature = "utoipa")]
    const OPENAPI: Event<utoipa_axum::router::OpenApiRouter<Loaf>>;
    /// Like `HTTP_OPENAPI_DOC`, for this server (`utoipa` feature).
    #[cfg(feature = "utoipa")]
    const OPENAPI_DOC: Event<utoipa::openapi::OpenApi>;
}

/// The default instance: slice `axum`, with [`crate::HTTP_ROUTES`],
/// [`crate::HTTP_LAYERS`], [`crate::HTTP_PRE_ROUTING`] and
/// [`crate::HTTP_SERVING`].
pub struct Primary;

impl AxumInstance for Primary {
    const NAME: &'static str = crate::NAME;
    const ROUTES: Event<Router<Loaf>> = crate::HTTP_ROUTES;
    const LAYERS: Event<Router> = crate::HTTP_LAYERS;
    const PRE_ROUTING: Event<Router> = crate::HTTP_PRE_ROUTING;
    const SERVING: Signal<SocketAddr> = crate::HTTP_SERVING;
    #[cfg(feature = "utoipa")]
    const OPENAPI: Event<utoipa_axum::router::OpenApiRouter<Loaf>> = crate::HTTP_OPENAPI;
    #[cfg(feature = "utoipa")]
    const OPENAPI_DOC: Event<utoipa::openapi::OpenApi> = crate::HTTP_OPENAPI_DOC;
}

/// Declare an axum server instance: a unit struct, its slice name, and its
/// events `<name>:routes`, `<name>:layers`, `<name>:pre-routing` and
/// `<name>:serving` (and with the `utoipa` feature `<name>:openapi` and
/// `<name>:openapi-doc`). The events are also inherent constants
/// (`Health::ROUTES`), so `#[on(Health::ROUTES)]` works without importing
/// [`AxumInstance`]. In `#[slice(depends(..))]`, write the slice type with a
/// turbofish: `AxumSlice::<Health>`.
///
/// ```
/// use std::sync::Arc;
/// use axum::{routing::get, Router};
/// use parton_axum::{axum_instance, AxumSlice};
/// use sandwich::{slice, Error, Loaf};
///
/// axum_instance!(
///     /// The health and metrics port.
///     pub struct Health = "health"
/// );
///
/// struct Probes;
///
/// #[slice(name = "probes", depends(AxumSlice::<Health>))]
/// impl Probes {
///     #[on(Health::ROUTES)]
///     async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
///         Ok(r.route("/healthz", get(|| async { "ok" })))
///     }
/// }
///
/// let health = AxumSlice::bind("0.0.0.0:9000").instance::<Health>();
/// ```
#[macro_export]
macro_rules! axum_instance {
    ($(#[$meta:meta])* $vis:vis struct $ty:ident = $name:literal $(;)?) => {
        $(#[$meta])*
        $vis struct $ty;

        #[allow(dead_code)]
        impl $ty {
            /// The slice name.
            pub const NAME: &'static str = $name;
            /// This server's routes waterfall.
            pub const ROUTES: $crate::__private::Event<
                $crate::__private::Router<$crate::__private::Loaf>,
            > = $crate::__private::Event::new(::core::concat!($name, ":routes"));
            /// This server's layers waterfall (after route matching).
            pub const LAYERS: $crate::__private::Event<$crate::__private::Router> =
                $crate::__private::Event::new(::core::concat!($name, ":layers"));
            /// This server's pre-routing waterfall (before route matching).
            pub const PRE_ROUTING: $crate::__private::Event<$crate::__private::Router> =
                $crate::__private::Event::new(::core::concat!($name, ":pre-routing"));
            /// Emitted once this server is accepting connections.
            pub const SERVING: $crate::__private::Signal<::std::net::SocketAddr> =
                $crate::__private::Signal::new(::core::concat!($name, ":serving"));
            $crate::__axum_instance_openapi_consts!($name);
        }

        impl $crate::AxumInstance for $ty {
            const NAME: &'static str = $ty::NAME;
            const ROUTES: $crate::__private::Event<
                $crate::__private::Router<$crate::__private::Loaf>,
            > = $ty::ROUTES;
            const LAYERS: $crate::__private::Event<$crate::__private::Router> = $ty::LAYERS;
            const PRE_ROUTING: $crate::__private::Event<$crate::__private::Router> =
                $ty::PRE_ROUTING;
            const SERVING: $crate::__private::Signal<::std::net::SocketAddr> = $ty::SERVING;
            $crate::__axum_instance_openapi_impl!($ty);
        }
    };
}

// Without the `utoipa` feature, instances have no OpenAPI events.
#[cfg(not(feature = "utoipa"))]
#[doc(hidden)]
#[macro_export]
macro_rules! __axum_instance_openapi_consts {
    ($name:literal) => {};
}

#[cfg(not(feature = "utoipa"))]
#[doc(hidden)]
#[macro_export]
macro_rules! __axum_instance_openapi_impl {
    ($ty:ident) => {};
}

#[doc(hidden)]
pub mod __private {
    pub use axum::Router;
    pub use sandwich::{Event, Loaf, Signal};
    #[cfg(feature = "utoipa")]
    pub use utoipa::openapi::OpenApi;
    #[cfg(feature = "utoipa")]
    pub use utoipa_axum::router::OpenApiRouter;
}

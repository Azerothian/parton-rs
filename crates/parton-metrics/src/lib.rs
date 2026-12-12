//! # parton-metrics
//!
//! The TS `metrics` module: a [`MetricsSlice`] that owns a
//! [Prometheus](https://docs.rs/prometheus) [`Registry`] and serves it at
//! `GET /metrics` (text format) through `parton-axum`'s [`HTTP_ROUTES`].
//!
//! - Every metric carries the label `app=<the jam's name>`, plus the labels
//!   given to [`MetricsSlice::label`].
//! - On Linux the registry includes the process metrics
//!   (`process_cpu_seconds_total`, `process_resident_memory_bytes`, open
//!   file descriptors, ...), unless [`MetricsSlice::process_metrics`] turns
//!   them off.
//! - **`INITIALIZE`** builds a fresh registry (so a restart can register the
//!   same collectors again) and emits [`METRICS_REGISTRY`] with it: slices
//!   register their collectors there. Slices that depend on `MetricsSlice`
//!   can also take a [`Metrics`] handler parameter in their own
//!   `INITIALIZE`, which runs after this one.
//! - HTTP handlers take `Inject<Metrics>`.
//!
//! ```ignore
//! #[on(METRICS_REGISTRY)]
//! async fn metrics(self: Arc<Self>, registry: Arc<Registry>) -> Result<(), Error> {
//!     registry.register(Box::new(self.requests.clone())).handler_err()
//! }
//! ```
//!
//! The endpoint is unauthenticated, like the TS one: put it behind your
//! network policy, or add a layer.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use parton_axum::{AxumSlice, Inject, HTTP_ROUTES};
use sandwich::{events, slice, Error, FromCall, Loaf, ResultExt, Signal};

pub use prometheus::{self, Encoder, Registry, TextEncoder};

/// The slice name.
pub const NAME: &str = "metrics";

/// The default path.
pub const DEFAULT_PATH: &str = "/metrics";

/// Emitted in `INITIALIZE` with the new registry: register your collectors
/// (`registry.register(Box::new(counter.clone()))`).
pub const METRICS_REGISTRY: Signal<Registry> = Signal::new("metrics:registry");

/// The slice. Build it with [`MetricsSlice::new`].
pub struct MetricsSlice {
    labels: HashMap<String, String>,
    process: bool,
    path: String,
    registry: Mutex<Option<Registry>>,
}

impl Default for MetricsSlice {
    fn default() -> Self {
        MetricsSlice {
            labels: HashMap::new(),
            process: true,
            path: DEFAULT_PATH.into(),
            registry: Mutex::new(None),
        }
    }
}

#[slice(name = NAME, depends(AxumSlice), allow(METRICS_REGISTRY))]
impl MetricsSlice {
    /// `GET /metrics`, the `app` label, process metrics on Linux.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a label to every metric (`app` is set for you; giving it here
    /// replaces the jam's name).
    pub fn label(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.labels.insert(name.into(), value.into());
        self
    }

    /// Include the process metrics (Linux only; default `true`).
    pub fn process_metrics(mut self, on: bool) -> Self {
        self.process = on;
        self
    }

    /// Serve at `path` instead of [`DEFAULT_PATH`].
    pub fn path(mut self, path: impl Into<String>) -> Self {
        self.path = path.into();
        self
    }

    /// The registry, from `INITIALIZE` on (`Error::NotReady` before, and
    /// after `SHUTDOWN`).
    pub fn registry(&self) -> Result<Registry, Error> {
        lock(&self.registry)
            .clone()
            .ok_or_else(|| Error::NotReady("the metrics registry".into()))
    }

    /// Render the registry in the Prometheus text format.
    pub fn render(&self) -> Result<String, Error> {
        TextEncoder::new()
            .encode_to_string(&self.registry()?.gather())
            .handler_err()
    }

    #[on(events::INITIALIZE)]
    async fn initialize(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let mut labels = HashMap::from([("app".to_string(), loaf.name().to_string())]);
        labels.extend(self.labels.clone());
        if let Some(bad) = labels.keys().find(|k| !label_name_ok(k)) {
            return Err(Error::msg(format!("metrics: `{bad}` is not a label name")));
        }
        let registry = Registry::new_custom(None, Some(labels)).handler_err()?;
        if self.process {
            register_process(&registry)?;
        }
        *lock(&self.registry) = Some(registry.clone());
        loaf.emit(METRICS_REGISTRY, registry).await
    }

    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route(&self.path, get(serve)))
    }

    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>) -> Result<(), Error> {
        lock(&self.registry).take();
        Ok(())
    }
}

/// `[a-zA-Z_][a-zA-Z0-9_]*`, not reserved (`__` prefix).
fn label_name_ok(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !name.starts_with("__")
}

#[cfg(target_os = "linux")]
fn register_process(registry: &Registry) -> Result<(), Error> {
    registry
        .register(Box::new(
            prometheus::process_collector::ProcessCollector::for_self(),
        ))
        .handler_err()
}

#[cfg(not(target_os = "linux"))]
fn register_process(_registry: &Registry) -> Result<(), Error> {
    Ok(())
}

async fn serve(Inject(m): Inject<Metrics>) -> Response {
    // ProcessCollector on Linux performs synchronous `/proc` reads; offload
    // gathering + text encoding to the blocking pool so Tokio workers stay free.
    let encoded =
        tokio::task::spawn_blocking(move || TextEncoder::new().encode_to_string(&m.gather())).await;
    match encoded {
        Ok(Ok(body)) => ([(header::CONTENT_TYPE, prometheus::TEXT_FORMAT)], body).into_response(),
        Ok(Err(e)) => {
            tracing::error!(error = %e, "metrics: could not encode the registry");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
        Err(e) => {
            tracing::error!(error = %e, "metrics: encoding task failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

/// A handler parameter holding the registry (cheap to clone):
/// `async fn h(self: Arc<Self>, metrics: Metrics)`, or `Inject<Metrics>` in
/// an HTTP handler. Fails the call when there is no registry.
#[derive(Clone)]
pub struct Metrics(Registry);

impl Metrics {
    pub fn into_inner(self) -> Registry {
        self.0
    }
}

impl std::ops::Deref for Metrics {
    type Target = Registry;
    fn deref(&self) -> &Registry {
        &self.0
    }
}

impl<A: Send + Sync + 'static> FromCall<A> for Metrics {
    fn from_call(loaf: &Loaf, _args: &Arc<A>) -> Result<Self, Error> {
        loaf.get::<MetricsSlice>()
            .ok_or_else(|| Error::missing(NAME))?
            .registry()
            .map(Metrics)
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

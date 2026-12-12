//! # parton-gqlize
//!
//! `GqlizeSlice`: [gqlize](https://github.com/Azerothian/gqlize-rs) (the Rust
//! port of gqlize, over [ormize](https://github.com/Azerothian/ormize-rs))
//! served over HTTP by the parton SeaORM and axum slices. The schema, the
//! executor and the model layer live in those crates, re-exported here as
//! [`gqlize`] and [`gqlize::ormize`]; this crate is only the slice.
//!
//! - **`DB_SCHEMA`** registers every model's SeaORM entity (and each plain
//!   `belongsToMany` join table) with the SeaORM slice's schema builder;
//! - **`DB_READY`** builds the schema (with the slice's [`SchemaOptions`]) and
//!   the executor over the connection;
//! - **`HTTP_ROUTES`** serves it at [`GqlizeSlice::path`] (default
//!   `/graphql`): `POST` with a JSON body `{query, variables, operationName}`,
//!   `GET` with the same as query parameters (queries only), and GraphiQL on a
//!   browser `GET` when [`GqlizeSlice::graphiql`] is on. A `POST` must be
//!   `application/json`, or `multipart/form-data` for file uploads (the
//!   GraphQL multipart request spec: `operations`, `map`, then the files,
//!   whose text takes the place of each mapped `null`). A multipart request
//!   also needs a non-empty `GraphQL-Require-Preflight` header (or Apollo's
//!   `Apollo-Require-Preflight`), so a cross-site form cannot forge one.
//!   Subscriptions (and any operation) run over a websocket on the same path
//!   with the `graphql-transport-ws` protocol (the `graphql-ws` client); a
//!   browser's `Origin` must be the server's own or one
//!   [`GqlizeSlice::ws_origins`] lists.
//!
//! The request context `permission.scope` reads (gqlize's GraphQL context) is
//! built by [`GqlizeSlice::context`] from the request: an auth layer puts the
//! user in the request extensions, and the closure turns it into
//! `{"user": {...}}`.
//!
//! ```no_run
//! # use parton_gqlize::GqlizeSlice;
//! # use gqlize::Models;
//! # use parton_axum::AxumSlice;
//! # use parton_sea_orm::SeaOrmSlice;
//! # use sandwich::{Error, Jam};
//! # async fn run(models: Models) -> Result<(), Error> {
//! let gqlize = GqlizeSlice::new(models)
//!     .map_err(Error::handler)?
//!     .graphiql(true);
//! let (loaf, _) = Jam::new("app")
//!     .slice(SeaOrmSlice::from_url("sqlite::memory:"))
//!     .slice(AxumSlice::bind("127.0.0.1:3000"))
//!     .slice(gqlize)
//!     .load()
//!     .await?;
//! loaf.start().await
//! # }
//! ```

use std::sync::{Arc, RwLock};

use axum::body::Bytes;
use axum::extract::{Query, Request};
use axum::http::{header, request::Parts, Method, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use gqlize::ormize::scope::ScopeMiss;
use parton_axum::{AxumSlice, Inject, HTTP_ROUTES};
use parton_sea_orm::{SeaOrmSlice, DB_READY, DB_SCHEMA};
use sandwich::{slice, Dep, Error, Loaf};
use sea_orm::SchemaBuilder;
use serde_json::{json, Map, Value};

pub use gqlize;

use gqlize::engine::Engine;
use gqlize::exec::{Executor, Request as GqlRequest};
use gqlize::{DefinitionError, Models, Registry, SchemaOptions};

/// Builds a request's context (gqlize's GraphQL context) from its parts.
pub type ContextFn = Arc<dyn Fn(&Parts) -> Value + Send + Sync>;

/// Builds the models from the jam (see [`GqlizeSlice::deferred`]).
pub type DeferredModels = Arc<
    dyn Fn(
            Loaf,
        )
            -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Models, Error>> + Send>>
        + Send
        + Sync,
>;

/// Builds a resolved registry from the jam (see
/// [`GqlizeSlice::deferred_registry`]).
pub type DeferredRegistry = Arc<
    dyn Fn(
            Loaf,
        )
            -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Registry, Error>> + Send>>
        + Send
        + Sync,
>;

/// Lists the schema variants, `(key, options)` (see [`GqlizeSlice::variants`]).
pub type VariantsFn = Arc<
    dyn Fn(
            Loaf,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = Result<Vec<(String, SchemaOptions)>, Error>>
                    + Send,
            >,
        > + Send
        + Sync,
>;

/// Picks a request's variant key from its parts.
pub type SelectFn = Arc<dyn Fn(&Parts) -> Option<String> + Send + Sync>;

/// How many operations one batched `POST` may carry.
pub const MAX_BATCH: usize = 20;

pub struct GqlizeSlice {
    registry: RwLock<Option<Arc<Registry>>>,
    deferred: Option<DeferredModels>,
    deferred_registry: Option<DeferredRegistry>,
    variants: Option<VariantsFn>,
    select: Option<SelectFn>,
    executors: RwLock<std::collections::HashMap<String, Arc<Executor>>>,
    options: SchemaOptions,
    path: String,
    graphiql: bool,
    on_scope_miss: ScopeMiss,
    context: Option<ContextFn>,
    rls: Option<gqlize::ormize::rls::runtime::RlsConfig>,
    ws_origins: Vec<String>,
    executor: RwLock<Option<Arc<Executor>>>,
    /// Serializes variant rebuilds.
    rebuilding: tokio::sync::Mutex<()>,
    /// Counts the variant builds (see [`GqlizeSlice::rebuilt`]).
    generation: tokio::sync::watch::Sender<u64>,
}

impl GqlizeSlice {
    /// gqlize over `models` (their registry is derived here, so a definition
    /// problem is an error now rather than at request time).
    pub fn new(models: Models) -> Result<Self, DefinitionError> {
        Ok(GqlizeSlice {
            registry: RwLock::new(Some(Arc::new(models.registry()?))),
            deferred: None,
            deferred_registry: None,
            variants: None,
            select: None,
            executors: RwLock::new(Default::default()),
            options: SchemaOptions::default(),
            path: "/graphql".into(),
            graphiql: false,
            on_scope_miss: ScopeMiss::Silent,
            context: None,
            rls: None,
            ws_origins: Vec::new(),
            executor: RwLock::new(None),
            rebuilding: tokio::sync::Mutex::new(()),
            generation: tokio::sync::watch::channel(0).0,
        })
    }

    /// gqlize over models the jam supplies: `models` runs on `DB_SCHEMA`
    /// (for example over every slice's contribution to an event).
    pub fn deferred<F, Fut>(models: F) -> Self
    where
        F: Fn(Loaf) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Models, Error>> + Send + 'static,
    {
        GqlizeSlice {
            registry: RwLock::new(None),
            deferred: Some(Arc::new(move |l| Box::pin(models(l)))),
            deferred_registry: None,
            variants: None,
            select: None,
            executors: RwLock::new(Default::default()),
            options: SchemaOptions::default(),
            path: "/graphql".into(),
            graphiql: false,
            on_scope_miss: ScopeMiss::Silent,
            context: None,
            rls: None,
            ws_origins: Vec::new(),
            executor: RwLock::new(None),
            rebuilding: tokio::sync::Mutex::new(()),
            generation: tokio::sync::watch::channel(0).0,
        }
    }

    /// gqlize over a resolved registry the jam supplies: `registry` runs on
    /// `DB_SCHEMA` (for example after collecting models and model extensions).
    pub fn deferred_registry<F, Fut>(registry: F) -> Self
    where
        F: Fn(Loaf) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Registry, Error>> + Send + 'static,
    {
        GqlizeSlice {
            registry: RwLock::new(None),
            deferred: None,
            deferred_registry: Some(Arc::new(move |l| Box::pin(registry(l)))),
            variants: None,
            select: None,
            executors: RwLock::new(Default::default()),
            options: SchemaOptions::default(),
            path: "/graphql".into(),
            graphiql: false,
            on_scope_miss: ScopeMiss::Silent,
            context: None,
            rls: None,
            ws_origins: Vec::new(),
            executor: RwLock::new(None),
            rebuilding: tokio::sync::Mutex::new(()),
            generation: tokio::sync::watch::channel(0).0,
        }
    }

    /// One schema and executor per variant (say, per role), each with its
    /// own options, built on `READY` (after every slice's `DB_READY`
    /// seeding). [`Self::select`] picks a request's; with no match the
    /// request is refused (`403`). The slice's own options are not used.
    pub fn variants<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(Loaf) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Vec<(String, SchemaOptions)>, Error>>
            + Send
            + 'static,
    {
        self.variants = Some(Arc::new(move |l| Box::pin(f(l))));
        self
    }

    /// The variant key for a request (see [`Self::variants`]).
    pub fn select<F>(mut self, f: F) -> Self
    where
        F: Fn(&Parts) -> Option<String> + Send + Sync + 'static,
    {
        self.select = Some(Arc::new(f));
        self
    }

    /// The registry, once known.
    pub fn registry(&self) -> Result<Arc<Registry>, Error> {
        self.registry
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| Error::NotReady("the gqlize models".into()))
    }

    /// Each variant's key and SDL (with no variants, one `""` entry), once
    /// built.
    pub fn sdls(&self) -> Vec<(String, String)> {
        if self.variants.is_some() {
            // Snapshot handles under the read lock, then format SDLs outside it.
            let snapshot: Vec<(String, Arc<Executor>)> = self
                .executors
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .map(|(k, e)| (k.clone(), e.clone()))
                .collect();
            let mut out: Vec<(String, String)> = snapshot
                .into_iter()
                .map(|(k, e)| (k, e.schema.sdl()))
                .collect();
            out.sort();
            return out;
        }
        self.executor()
            .map(|e| vec![(String::new(), e.schema.sdl())])
            .unwrap_or_default()
    }

    /// The executor for a request: its variant's, or the single one.
    pub fn executor_for(&self, parts: &Parts) -> Result<Arc<Executor>, Error> {
        if self.variants.is_none() {
            return self.executor();
        }
        let key = self.select.as_ref().and_then(|f| f(parts));
        let found = key.and_then(|k| {
            self.executors
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .get(&k)
                .cloned()
        });
        found.ok_or_else(|| Error::msg("no schema for this caller"))
    }

    fn build(
        &self,
        conn: sea_orm::DatabaseConnection,
        options: &SchemaOptions,
    ) -> Result<Arc<Executor>, Error> {
        let registry = self.registry()?;
        let schema = gqlize::try_build(&registry, options).map_err(Error::msg)?;
        let mut engine = Engine::new(registry, conn);
        engine.on_scope_miss = self.on_scope_miss;
        engine.rls = self.rls.clone();
        Ok(Arc::new(Executor::new(schema, Arc::new(engine))))
    }

    /// The schema options (`permission`, `extend`).
    pub fn options(mut self, options: SchemaOptions) -> Self {
        self.options = options;
        self
    }

    /// Where to serve (default `/graphql`).
    pub fn path(mut self, path: impl Into<String>) -> Self {
        self.path = path.into();
        self
    }

    /// Serve GraphiQL to a browser `GET` (default off).
    pub fn graphiql(mut self, on: bool) -> Self {
        self.graphiql = on;
        self
    }

    /// gqlize `onScopeMiss: "throw"`: a write the scope denies outright fails
    /// loudly instead of matching nothing.
    pub fn on_scope_miss(mut self, miss: ScopeMiss) -> Self {
        self.on_scope_miss = miss;
        self
    }

    /// Build each request's context from its parts (headers, extensions).
    pub fn context<F>(mut self, f: F) -> Self
    where
        F: Fn(&Parts) -> Value + Send + Sync + 'static,
    {
        self.context = Some(Arc::new(f));
        self
    }

    /// Postgres row-level security: every request runs in one transaction
    /// with the role and settings this finds in its context (Postgres only;
    /// gqlize activates it from the config alone, whatever the models'
    /// `rls` options say).
    pub fn rls(mut self, config: gqlize::ormize::rls::runtime::RlsConfig) -> Self {
        self.rls = Some(config);
        self
    }

    /// Rebuild every variant's schema and executor now (say, after the
    /// permissions they were built from changed), then swap them in. Requests
    /// keep the executors they already picked; rebuilds run one at a time.
    /// Without variants this does nothing.
    pub async fn rebuild_variants(&self, loaf: Loaf) -> Result<(), Error> {
        let Some(f) = &self.variants else {
            return Ok(());
        };
        let _one = self.rebuilding.lock().await;
        let conn = SeaOrmSlice::from_loaf(&loaf)?;
        let registry = self.registry()?;
        let on_scope_miss = self.on_scope_miss;
        let rls = self.rls.clone();
        let variant_opts = f(loaf).await?;
        let built = tokio::task::spawn_blocking(move || {
            let mut built = std::collections::HashMap::with_capacity(variant_opts.len());
            for (key, options) in variant_opts {
                let schema = gqlize::try_build(&registry, &options).map_err(Error::msg)?;
                let mut engine = Engine::new(registry.clone(), conn.clone());
                engine.on_scope_miss = on_scope_miss;
                engine.rls = rls.clone();
                built.insert(key, Arc::new(Executor::new(schema, Arc::new(engine))));
            }
            Ok::<_, Error>(built)
        })
        .await
        .map_err(Error::handler)??;
        *self.executors.write().unwrap_or_else(|e| e.into_inner()) = built;
        self.generation.send_modify(|g| *g += 1);
        Ok(())
    }

    /// Moves each time the variants are (re)built: something derived from
    /// [`Self::sdls`] (the JTD documents) rebuilds on it.
    pub fn rebuilt(&self) -> tokio::sync::watch::Receiver<u64> {
        self.generation.subscribe()
    }

    /// Origins (`https://app.example`) besides the server's own that may
    /// open the websocket. A browser sends its page's origin; a page on
    /// another site must not ride the user's cookies into a subscription.
    pub fn ws_origins<I, S>(mut self, origins: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.ws_origins = origins.into_iter().map(Into::into).collect();
        self
    }

    /// The executor, once `DB_READY` has built it.
    pub fn executor(&self) -> Result<Arc<Executor>, Error> {
        self.executor
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| Error::NotReady("the gqlize executor".into()))
    }

    /// Run one request (what the HTTP routes do).
    pub async fn execute(&self, req: GqlRequest) -> Result<Value, Error> {
        Ok(self.executor()?.execute(req).await.to_json())
    }
}

#[slice(name = "gqlize", depends(SeaOrmSlice, AxumSlice))]
impl GqlizeSlice {
    #[on(DB_SCHEMA)]
    async fn schema(
        self: Arc<Self>,
        loaf: Loaf,
        mut b: SchemaBuilder,
    ) -> Result<SchemaBuilder, Error> {
        if let Some(f) = &self.deferred_registry {
            let registry = f(loaf).await?;
            *self.registry.write().unwrap_or_else(|e| e.into_inner()) = Some(Arc::new(registry));
        } else if let Some(f) = &self.deferred {
            let models = f(loaf).await?;
            let registry = models.registry().map_err(|e| Error::msg(e.0))?;
            *self.registry.write().unwrap_or_else(|e| e.into_inner()) = Some(Arc::new(registry));
        }
        let registry = self.registry()?;
        let mut joins = std::collections::BTreeMap::new();
        for m in registry.models.values() {
            if let Some(e) = &m.entity {
                b = e.0.register_schema(b);
            }
            for a in m.associations.values() {
                if let Some(e) = a.join.as_ref().and_then(|j| j.entity.clone()) {
                    joins.insert(e.0.table().to_string(), e);
                }
            }
        }
        for e in joins.into_values() {
            b = e.0.register_schema(b);
        }
        Ok(b)
    }

    #[on(DB_READY)]
    async fn ready(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        if self.variants.is_some() {
            return Ok(());
        }
        let executor = self.build(SeaOrmSlice::from_loaf(&loaf)?, &self.options)?;
        *self.executor.write().unwrap_or_else(|e| e.into_inner()) = Some(executor);
        Ok(())
    }

    #[on(sandwich::events::READY)]
    async fn variants_ready(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        self.rebuild_variants(loaf).await
    }

    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route(&self.path, get(serve).post(serve)))
    }
}

fn error_body(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({ "errors": [{ "message": message }] }))).into_response()
}

fn starts_with_ignore_ascii_case(s: &str, prefix: &str) -> bool {
    s.len() >= prefix.len() && s.as_bytes()[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes())
}

/// GraphQL over HTTP: a JSON body on `POST`, query parameters on `GET`.
async fn serve(Inject(slice): Inject<Dep<GqlizeSlice>>, request: Request) -> Response {
    let (mut parts, body) = request.into_parts();
    let upgrade = parts
        .headers
        .get(header::UPGRADE)
        .and_then(|u| u.to_str().ok())
        .is_some_and(|u| u.eq_ignore_ascii_case("websocket"));
    if upgrade && parts.method == Method::GET {
        return websocket(slice, &mut parts).await;
    }
    let wants_html = parts
        .headers
        .get(header::ACCEPT)
        .and_then(|a| a.to_str().ok())
        .is_some_and(|a| a.contains("text/html"));
    let content_type = parts
        .headers
        .get(header::CONTENT_TYPE)
        .and_then(|c| c.to_str().ok())
        .unwrap_or_default();
    let mut preloaded_executor: Option<Arc<Executor>> = None;
    let mut params: Map<String, Value> = if parts.method == Method::POST
        && starts_with_ignore_ascii_case(content_type, "multipart/form-data")
    {
        // multipart is a CORS "simple" request: insist on a header a
        // cross-site form cannot send, so a cookie-authenticated upload
        // cannot be forged
        let preflighted = [
            "graphql-require-preflight",
            "apollo-require-preflight",
            "x-apollo-operation-name",
        ]
        .iter()
        .any(|h| parts.headers.get(*h).is_some_and(|v| !v.is_empty()));
        if !preflighted {
            return error_body(
                StatusCode::BAD_REQUEST,
                "A multipart request needs a non-empty `GraphQL-Require-Preflight` header.",
            );
        }
        let mut request = Request::new(body);
        *request.headers_mut() = parts.headers.clone();
        // a file is kept up to the largest CSV limit (and a byte over,
        // so the reader reports `CSV_TOO_LARGE` as gqlize does)
        preloaded_executor = slice.executor_for(&parts).ok();
        let file_cap = preloaded_executor
            .as_ref()
            .and_then(|e| {
                e.engine
                    .registry
                    .models
                    .keys()
                    .filter_map(|m| e.engine.csv_limits(m).map(|l| l.max_bytes))
                    .max()
            })
            .unwrap_or(MAX_BODY);
        match multipart_params(request, file_cap).await {
            Ok(p) => p,
            Err((status, message)) => return error_body(status, &message),
        }
    } else if parts.method == Method::POST {
        // JSON only: a `text/plain` or form body is what a cross-site page
        // can send without a preflight
        if !(starts_with_ignore_ascii_case(content_type, "application/json")
            || starts_with_ignore_ascii_case(content_type, "application/graphql-response+json"))
        {
            return error_body(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "Send the request as application/json, or as multipart/form-data for uploads.",
            );
        }
        let bytes: Bytes = match axum::body::to_bytes(body, MAX_BODY).await {
            Ok(b) => b,
            Err(_) => {
                return error_body(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "The request body is too large.",
                )
            }
        };
        match serde_json::from_slice::<Value>(&bytes) {
            Ok(Value::Object(o)) => o,
            // a batch: each operation in turn, the answers in order
            Ok(Value::Array(ops)) => return batch(&slice, &parts, ops).await,
            _ => {
                return error_body(
                    StatusCode::BAD_REQUEST,
                    "The request body must be a JSON object, or an array of them.",
                )
            }
        }
    } else {
        let Query(q): Query<std::collections::HashMap<String, String>> =
            match Query::try_from_uri(&parts.uri) {
                Ok(q) => q,
                Err(_) => return error_body(StatusCode::BAD_REQUEST, "Bad query string."),
            };
        if !q.contains_key("query") && wants_html && slice.graphiql {
            return Html(graphiql_page(&slice.path)).into_response();
        }
        let mut o = Map::new();
        for (k, v) in q {
            let value = if k == "variables" {
                serde_json::from_str(&v).unwrap_or(Value::Null)
            } else {
                Value::String(v)
            };
            o.insert(k, value);
        }
        o
    };
    let executor = match preloaded_executor {
        Some(e) => e,
        None => match slice.executor_for(&parts) {
            Ok(e) => e,
            Err(e) => return refused(&slice, e),
        },
    };
    let Some(query) = params.get("query").and_then(|q| q.as_str()) else {
        return error_body(StatusCode::BAD_REQUEST, "Must provide query string.");
    };
    if parts.method == Method::GET {
        // graphql-over-http: GET runs queries only
        if let Ok(doc) = gqlize::gql::parser::parse(query) {
            let op_name = params.get("operationName").and_then(|o| o.as_str());
            let is_mutation = doc.definitions.iter().any(|d| match d {
                gqlize::gql::parser::Definition::Operation(op) => {
                    op.operation == gqlize::gql::parser::OperationType::Mutation
                        && op_name.is_none_or(|n| op.name.as_ref().is_some_and(|x| x.value == n))
                }
                _ => false,
            });
            if is_mutation {
                return error_body(
                    StatusCode::METHOD_NOT_ALLOWED,
                    "Can only perform a mutation operation from a POST request.",
                );
            }
        }
    }
    let mut req = GqlRequest::new(query);
    if let Some(op) = params.get("operationName").and_then(|o| o.as_str()) {
        req = req.operation_name(op);
    }
    if let Some(Value::Object(vars)) = params.remove("variables") {
        req = req.variables(vars);
    }
    if let Some(f) = &slice.context {
        req = req.context(f(&parts));
    }
    Json(executor.execute(req).await.to_json()).into_response()
}

/// No executor for the request: not ready yet, or (with variants) none for
/// this caller.
fn refused(slice: &GqlizeSlice, e: Error) -> Response {
    if slice.variants.is_some() && !matches!(e, Error::NotReady(_)) {
        error_body(StatusCode::FORBIDDEN, "No GraphQL schema for this caller.")
    } else {
        error_body(StatusCode::SERVICE_UNAVAILABLE, &e.to_string())
    }
}

/// A batched `POST`: up to [`MAX_BATCH`] operations, answered in order.
async fn batch(slice: &GqlizeSlice, parts: &Parts, ops: Vec<Value>) -> Response {
    if ops.is_empty() || ops.len() > MAX_BATCH {
        return error_body(
            StatusCode::BAD_REQUEST,
            &format!("A batch carries 1 to {MAX_BATCH} operations."),
        );
    }
    let executor = match slice.executor_for(parts) {
        Ok(e) => e,
        Err(e) => return refused(slice, e),
    };
    let context = slice.context.as_ref().map(|f| f(parts));
    let mut out = Vec::with_capacity(ops.len());
    for mut op in ops {
        let Some(query) = op.get("query").and_then(|q| q.as_str()) else {
            out.push(json!({ "errors": [{ "message": "Must provide query string." }] }));
            continue;
        };
        let mut req = GqlRequest::new(query);
        if let Some(name) = op.get("operationName").and_then(|o| o.as_str()) {
            req = req.operation_name(name);
        }
        if let Some(Value::Object(vars)) = op.as_object_mut().and_then(|o| o.remove("variables")) {
            req = req.variables(vars);
        }
        if let Some(c) = &context {
            req = req.context(c.clone());
        }
        out.push(executor.execute(req).await.to_json());
    }
    Json(Value::Array(out)).into_response()
}

// ----- subscriptions over a websocket (graphql-transport-ws) -------------------

const WS_PROTOCOL: &str = "graphql-transport-ws";

/// Whether the request's `Origin` (if a browser sent one) is the server's
/// own or one [`GqlizeSlice::ws_origins`] allows.
fn origin_allowed(slice: &GqlizeSlice, parts: &Parts) -> bool {
    let Some(origin) = parts
        .headers
        .get(header::ORIGIN)
        .and_then(|o| o.to_str().ok())
    else {
        return true;
    };
    if slice.ws_origins.iter().any(|o| o == origin) {
        return true;
    }
    let host = parts
        .headers
        .get(header::HOST)
        .and_then(|h| h.to_str().ok());
    let origin_host = origin.split_once("://").map(|(_, h)| h).unwrap_or(origin);
    host.is_some_and(|h| h.eq_ignore_ascii_case(origin_host))
}

async fn websocket(slice: Dep<GqlizeSlice>, parts: &mut Parts) -> Response {
    use axum::extract::ws::WebSocketUpgrade;
    use axum::extract::FromRequestParts;
    if !origin_allowed(&slice, parts) {
        return error_body(
            StatusCode::FORBIDDEN,
            "This origin may not open a GraphQL websocket.",
        );
    }
    let ws = match WebSocketUpgrade::from_request_parts(parts, &()).await {
        Ok(ws) => ws,
        Err(e) => return e.into_response(),
    };
    let offered = parts
        .headers
        .get(header::SEC_WEBSOCKET_PROTOCOL)
        .and_then(|p| p.to_str().ok())
        .is_some_and(|p| p.split(',').any(|x| x.trim() == WS_PROTOCOL));
    let context = slice
        .context
        .as_ref()
        .map(|f| f(parts))
        .unwrap_or(Value::Null);
    let executor = slice.executor_for(parts);
    ws.protocols([WS_PROTOCOL])
        .on_upgrade(move |socket| async move {
            match executor {
                Ok(e) => ws_session(socket, e, context, offered).await,
                Err(_) => {
                    let _ = close(socket, 1011, "The GraphQL executor is not ready").await;
                }
            }
        })
}

async fn close(
    mut socket: axum::extract::ws::WebSocket,
    code: u16,
    reason: &str,
) -> Result<(), axum::Error> {
    use axum::extract::ws::{CloseFrame, Message};
    socket
        .send(Message::Close(Some(CloseFrame {
            code,
            reason: reason.to_string().into(),
        })))
        .await
}

/// One graphql-transport-ws connection: `connection_init` / `connection_ack`,
/// `ping` / `pong`, and per operation `subscribe` → `next`… `complete` (or
/// `error`); a client `complete` stops it.
async fn ws_session(
    socket: axum::extract::ws::WebSocket,
    executor: Arc<Executor>,
    context: Value,
    offered: bool,
) {
    use axum::extract::ws::Message;
    use futures_util::{SinkExt, StreamExt};
    if !offered {
        let _ = close(socket, 4406, "Subprotocol not acceptable").await;
        return;
    }
    let (mut sink, mut stream) = socket.split();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Message>();
    let writer = tokio::spawn(async move {
        while let Some(m) = rx.recv().await {
            let closing = matches!(m, Message::Close(_));
            if sink.send(m).await.is_err() || closing {
                break;
            }
        }
    });
    let send = |tx: &tokio::sync::mpsc::UnboundedSender<Message>, v: Value| {
        let _ = tx.send(Message::Text(v.to_string().into()));
    };
    let shut = |tx: &tokio::sync::mpsc::UnboundedSender<Message>, code: u16, reason: &str| {
        let _ = tx.send(Message::Close(Some(axum::extract::ws::CloseFrame {
            code,
            reason: reason.to_string().into(),
        })));
    };
    let mut acked = false;
    let mut running: std::collections::HashMap<String, tokio::task::JoinHandle<()>> =
        Default::default();
    let init_deadline = tokio::time::sleep(std::time::Duration::from_secs(3));
    tokio::pin!(init_deadline);
    loop {
        let next = tokio::select! {
            m = stream.next() => m,
            _ = &mut init_deadline, if !acked => {
                shut(&tx, 4408, "Connection initialisation timeout");
                break;
            }
        };
        let Some(Ok(msg)) = next else { break };
        let text = match msg {
            Message::Text(t) => t.to_string(),
            Message::Binary(b) => String::from_utf8_lossy(&b).into_owned(),
            Message::Close(_) => break,
            _ => continue,
        };
        let Ok(Value::Object(m)) = serde_json::from_str::<Value>(&text) else {
            shut(&tx, 4400, "Invalid message received");
            break;
        };
        running.retain(|_, h| !h.is_finished());
        match m.get("type").and_then(|t| t.as_str()) {
            Some("connection_init") => {
                if acked {
                    shut(&tx, 4429, "Too many initialisation requests");
                    break;
                }
                acked = true;
                send(&tx, json!({ "type": "connection_ack" }));
            }
            Some("ping") => send(&tx, json!({ "type": "pong" })),
            Some("pong") => {}
            Some("subscribe") => {
                if !acked {
                    shut(&tx, 4401, "Unauthorized");
                    break;
                }
                let (Some(id), Some(Value::Object(payload))) =
                    (m.get("id").and_then(|i| i.as_str()), m.get("payload"))
                else {
                    shut(&tx, 4400, "Invalid message received");
                    break;
                };
                if running.contains_key(id) {
                    shut(&tx, 4409, &format!("Subscriber for {id} already exists"));
                    break;
                }
                let Some(query) = payload.get("query").and_then(|q| q.as_str()) else {
                    shut(&tx, 4400, "Invalid message received");
                    break;
                };
                let mut req = GqlRequest::new(query).context(context.clone());
                if let Some(op) = payload.get("operationName").and_then(|o| o.as_str()) {
                    req = req.operation_name(op);
                }
                if let Some(Value::Object(vars)) = payload.get("variables") {
                    req = req.variables(vars.clone());
                }
                let (tx2, id2, exec) = (tx.clone(), id.to_string(), executor.clone());
                running.insert(
                    id.to_string(),
                    tokio::spawn(async move {
                        match exec.subscribe(req).await {
                            Err(r) => {
                                let errors = r.to_json()["errors"].clone();
                                send(&tx2, json!({ "id": id2, "type": "error", "payload": errors }));
                            }
                            Ok(mut responses) => {
                                while let Some(r) = responses.next().await {
                                    send(&tx2, json!({ "id": id2, "type": "next", "payload": r.to_json() }));
                                }
                                send(&tx2, json!({ "id": id2, "type": "complete" }));
                            }
                        }
                    }),
                );
            }
            Some("complete") => {
                if let Some(h) = m
                    .get("id")
                    .and_then(|i| i.as_str())
                    .and_then(|id| running.remove(id))
                {
                    h.abort();
                }
            }
            _ => {
                shut(&tx, 4400, "Invalid message received");
                break;
            }
        }
    }
    for (_, h) in running {
        h.abort();
    }
    drop(tx);
    let _ = writer.await;
}

/// The largest request body read (JSON, or a multipart request's
/// `operations` and `map` parts together).
const MAX_BODY: usize = 16 * 1024 * 1024;

/// The most files one multipart request may carry.
const MAX_FILES: usize = 100;

type HttpFailure = (StatusCode, String);

fn bad(message: impl Into<String>) -> HttpFailure {
    (StatusCode::BAD_REQUEST, message.into())
}

/// The GraphQL multipart request spec: an `operations` JSON part, a `map`
/// part (`{"0": ["variables.file"]}`) and the files. Each file takes its
/// places in the operation's variables, which is what a `GQLTUpload`
/// argument reads: its text, or `{"$base64": ...}` when it is not UTF-8.
/// A file is read up to `file_cap` bytes and one more (the rest is
/// drained), so an oversized CSV fails as gqlize's does, on its size.
async fn multipart_params(
    request: Request,
    file_cap: usize,
) -> Result<Map<String, Value>, HttpFailure> {
    use axum::extract::{FromRequest, Multipart};
    let mut multipart = Multipart::from_request(request, &())
        .await
        .map_err(|e| bad(e.body_text()))?;
    let mut operations: Option<Value> = None;
    let mut map: Option<Map<String, Value>> = None;
    let mut files: std::collections::HashMap<String, Value> = Default::default();
    let mut total = 0usize;
    while let Some(mut field) = multipart
        .next_field()
        .await
        .map_err(|e| bad(e.body_text()))?
    {
        let name = field.name().unwrap_or_default().to_string();
        let is_file = name != "operations" && name != "map";
        if is_file && files.len() >= MAX_FILES {
            return Err(bad(format!("A request carries at most {MAX_FILES} files.")));
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = field.chunk().await.map_err(|e| bad(e.body_text()))? {
            if is_file {
                let room = (file_cap + 1).saturating_sub(bytes.len());
                bytes.extend_from_slice(&chunk[..chunk.len().min(room)]);
                continue;
            }
            total += chunk.len();
            if total > MAX_BODY {
                return Err((
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "The request body is too large.".into(),
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        match name.as_str() {
            "operations" => {
                operations = Some(
                    serde_json::from_slice(&bytes)
                        .map_err(|_| bad("The `operations` part must be JSON."))?,
                )
            }
            "map" => match serde_json::from_slice::<Value>(&bytes) {
                Ok(Value::Object(m)) => map = Some(m),
                _ => return Err(bad("The `map` part must be a JSON object.")),
            },
            _ => {
                let value = match String::from_utf8(bytes) {
                    Ok(text) => Value::String(text),
                    Err(e) => {
                        use base64::Engine;
                        json!({ "$base64": base64::engine::general_purpose::STANDARD.encode(e.into_bytes()) })
                    }
                };
                files.insert(name, value);
            }
        }
    }
    let mut operations = match operations {
        Some(Value::Object(o)) => Value::Object(o),
        Some(Value::Array(_)) => return Err(bad("Batched operations are not supported.")),
        _ => return Err(bad("Missing the `operations` part.")),
    };
    for (key, paths) in map.ok_or_else(|| bad("Missing the `map` part."))? {
        let text = files.get(&key).ok_or_else(|| {
            bad(format!(
                "File \"{key}\" is in the map but not in the request."
            ))
        })?;
        let paths = paths.as_array().ok_or_else(|| {
            bad(format!(
                "The map entry for \"{key}\" must be a list of paths."
            ))
        })?;
        for path in paths {
            let path = path.as_str().unwrap_or_default();
            let slot = path
                .split('.')
                .try_fold(&mut operations, |at, segment| match at {
                    Value::Object(o) => o.get_mut(segment),
                    Value::Array(a) => segment.parse::<usize>().ok().and_then(|i| a.get_mut(i)),
                    _ => None,
                });
            match slot {
                // the client sends `null` where a file goes
                Some(v) if v.is_null() => *v = text.clone(),
                _ => {
                    return Err(bad(format!(
                        "The map path \"{path}\" names no `null` in the operation."
                    )))
                }
            }
        }
    }
    match operations {
        Value::Object(o) => Ok(o),
        _ => Err(bad("Missing the `operations` part.")),
    }
}

/// A GraphiQL page posting to `path`.
fn graphiql_page(path: &str) -> String {
    let endpoint = serde_json::to_string(path).unwrap_or_else(|_| "\"/graphql\"".into());
    format!(
        r#"<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>GraphiQL</title>
  <link rel="stylesheet" href="https://unpkg.com/graphiql@3.8.3/graphiql.min.css">
  <style>body {{ margin: 0; height: 100vh; }} #graphiql {{ height: 100vh; }}</style>
</head>
<body>
  <div id="graphiql">Loading…</div>
  <script crossorigin src="https://unpkg.com/react@18.3.1/umd/react.production.min.js"></script>
  <script crossorigin src="https://unpkg.com/react-dom@18.3.1/umd/react-dom.production.min.js"></script>
  <script crossorigin src="https://unpkg.com/graphiql@3.8.3/graphiql.min.js"></script>
  <script>
    const fetcher = GraphiQL.createFetcher({{ url: {endpoint} }});
    ReactDOM.createRoot(document.getElementById("graphiql"))
      .render(React.createElement(GraphiQL, {{ fetcher }}));
  </script>
</body>
</html>"#
    )
}

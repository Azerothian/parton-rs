# parton-rs

Slice crates for [sandwich-rs](https://github.com/Azerothian/sandwich-rs):
a SeaORM database, an axum HTTP server (with OpenID Connect authentication)
and Temporal workers, each a sandwich slice that other slices plug into
through events.

| Crate | What it does |
| --- | --- |
| [`parton-sea-orm`](crates/parton-sea-orm) | Connects on `INITIALIZE`, collects entities from the `DB_SCHEMA` waterfall, applies the schema, then emits `DB_READY`. Handlers take a `Db` parameter. Closes the pool on `SHUTDOWN`. |
| [`parton-axum`](crates/parton-axum) | Binds on `INITIALIZE`, so a port in use fails `start()`. Builds the app from the `HTTP_ROUTES` and `HTTP_LAYERS` waterfalls (plus `HTTP_PRE_ROUTING`, and `HTTP_OPENAPI` with the `utoipa` feature) and serves it on `READY`. On `SHUTDOWN` it drains requests *before* any slice shuts down. Optional server-side sessions (tower-sessions), in memory or in Redis (`redis` feature), peer addresses (`ConnectInfo`), pluggable error formatting, and more than one server per app. |
| [`parton-axum-oauth`](crates/parton-axum-oauth) | OpenID Connect on top of the axum slice (depends on it). Validates `Authorization: Bearer` JWTs against the provider's JWKS, and adds a browser login (authorization code + PKCE) that keeps the user in the axum slice's sessions. Handlers take `AuthUser` / `MaybeAuthUser`. |
| [`parton-temporal`](crates/parton-temporal) | Connects a Temporal client on `INITIALIZE`. On `READY` it builds one worker per task queue from the `TEMPORAL_WORKER` waterfall and starts it. On `SHUTDOWN` the workers finish in-flight tasks *before* any slice shuts down. Handlers take a `TemporalClient` parameter. |
| [`todo-api`](examples/todo-api) | Example: a CRUD REST API built on SeaORM and axum. |
| [`greetings`](examples/greetings) | Example: `POST /greetings` runs a Temporal workflow whose activity writes to the database. Uses all three slices. |

sandwich is pinned to commit `b1aede6` in the workspace `Cargo.toml`.

## Writing a slice that uses both

```rust
#[slice(name = "todos", depends(SeaOrmSlice, AxumSlice))]
impl TodosSlice {
    #[on(DB_SCHEMA)]
    async fn schema(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
        Ok(b.register(todo::Entity))
    }

    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route("/todos", get(list)))
    }
}

// HTTP handlers reach anything a sandwich handler can take:
// Db, Dep<Slice>, Context<Config>, Loaf, or your own FromCall type.
async fn list(Inject(db): Inject<Db>) -> Result<Json<Vec<todo::Model>>, HttpError> {
    Ok(Json(todo::Entity::find().all(&*db).await.handler_err()?))
}
```

```rust
let (loaf, report) = Jam::new("app")
    .slice(SeaOrmSlice::from_url("sqlite://app.sqlite?mode=rwc"))
    .slice(AxumSlice::bind("0.0.0.0:3000"))
    .slice(TodosSlice)
    .load()
    .await?;
loaf.start().await?;
tokio::signal::ctrl_c().await.ok();
loaf.shutdown().await?;
```

### Events

| Key | Kind | Owner | Use |
| --- | --- | --- | --- |
| `DB_SCHEMA` | `Event<SchemaBuilder>` | sea-orm | `b.register(Entity)`; order doesn't matter (SeaORM sorts foreign keys) |
| `DB_READY` | `Signal` | sea-orm | seed data after the schema exists |
| `HTTP_ROUTES` | `Event<Router<Loaf>>` | axum | add routes |
| `HTTP_LAYERS` | `Event<Router>` | axum | wrap the whole app in middleware (after state is attached; runs after route matching) |
| `HTTP_PRE_ROUTING` | `Event<Router>` | axum | wrap the whole app in middleware that runs *before* route matching (rewrite the URI) |
| `HTTP_SERVING` | `Signal<SocketAddr>` | axum | the server is accepting connections |
| `HTTP_OPENAPI` | `Event<OpenApiRouter<Loaf>>` | axum (`utoipa`) | add documented utoipa-axum routes or specs |
| `HTTP_OPENAPI_DOC` | `Event<OpenApi>` | axum (`utoipa`) | adjust or refuse the merged OpenAPI document |
| `I::ROUTES`, `I::LAYERS`, `I::PRE_ROUTING`, `I::SERVING` | as above | `AxumSlice<I>` | the same, for an instance declared with `axum_instance!` |
| `OAUTH_LOGIN` | `Event<AuthUser>` | axum-oauth | after a browser login: record or adjust the user, or return an error to refuse it (`403`) |
| `OAUTH_AUTHENTICATE` | `Event<AuthUser>` | axum-oauth | on every authenticated request (bearer or session): live authz/enrichment, or return an error (`403`) |
| `TEMPORAL_CONNECTED` | `Signal` | temporal | the client is connected |
| `TEMPORAL_WORKER` | `Event<WorkerOptions>` | temporal | once per task queue: `register_workflow::<W>()`, `register_activities(..)`; check `opts.task_queue` |
| `TEMPORAL_WORKERS_STARTED` | `Signal<Vec<String>>` | temporal | the workers are polling |

### Sessions

```rust
AxumSlice::bind("0.0.0.0:3000").sessions(MemoryStore::default())   // one process
AxumSlice::bind("0.0.0.0:3000").redis_sessions("redis://redis:6379/0")  // `redis` feature

async fn count(session: Session) -> String { /* session.get / insert / flush */ }
```

Any tower-sessions store works with `.sessions(store)`; `.sessions_with(store,
|layer| ..)` adjusts the cookie. The defaults are cookie `parton.sid`,
`HttpOnly`, `Secure`, `SameSite=Lax`, and expiry after 24 h without changes.
For plain `http` in development, use `|l| l.with_secure(false)`. The session
layer wraps every route and `HTTP_LAYERS` middleware. A Redis pool connects
during `INITIALIZE` (so an unreachable Redis fails `start()`) and closes on
`SHUTDOWN`. Redis sessions survive restarts and are shared by replicas.

### Server options

```rust
AxumSlice::bind("0.0.0.0:3000")
    .with_connect_info()                                     // handlers can take ConnectInfo<SocketAddr>
    .pre_routing(|app| app.layer(from_fn(strip_tenant)))     // runs before route matching
```

`with_connect_info()` serves with
`into_make_service_with_connect_info::<SocketAddr>()` (for `bind` and
`from_listener`), so rate limiters and loggers can read the peer address.
`build_router` doesn't know the peer: add axum's `MockConnectInfo` layer in
`oneshot` tests.

In axum, `Router::layer` middleware (`HTTP_LAYERS`) runs after a route has
been picked, so it can't change which route a request reaches.
`pre_routing(..)` and the `HTTP_PRE_ROUTING` waterfall wrap an empty router
whose fallback is the whole app (routes, `HTTP_LAYERS`, sessions); their
layers run first and can rewrite the URI (strip `/o/<slug>`, say). The
builder's function is innermost, then each `HTTP_PRE_ROUTING` handler.

### Several servers in one app

`AxumSlice` is the primary instance (slice `axum`, `HTTP_ROUTES`, …). For a
second port, such as health checks next to the API, declare an instance and
turn a slice into it with `.instance::<I>()`:

```rust
axum_instance!(pub struct Health = "health");   // slice "health", events "health:routes", …

Jam::new("app")
    .slice(AxumSlice::bind("0.0.0.0:8080").with_connect_info())
    .slice(AxumSlice::bind("0.0.0.0:9000").instance::<Health>())
    .slice(Probes)

#[slice(name = "probes", depends(AxumSlice::<Health>))]
impl Probes {
    #[on(Health::ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> { .. }
}
```

Each instance is its own slice type (`AxumSlice<Health>`, found with
`loaf.get::<AxumSlice<Health>>()` or `Dep<AxumSlice<Health>>`) with its own
events (`Health::ROUTES`, `LAYERS`, `PRE_ROUTING`, `SERVING`), sessions and
options, and each drains at the front of `SHUTDOWN`.
`build_router_for::<Health>(&loaf)` builds its app.
parton-axum-oauth works with the primary instance.

### OpenAPI (`utoipa` feature)

```rust
#[on(HTTP_OPENAPI)]   // in any slice
async fn openapi(self: Arc<Self>, r: OpenApiRouter<Loaf>) -> Result<OpenApiRouter<Loaf>, Error> {
    Ok(r.routes(routes!(list_todos, create_todo))                       // documented routes
        .merge(OpenApiRouter::with_openapi(PluginSpec::openapi())))     // or a spec alone
}

AxumSlice::bind("0.0.0.0:3000")
    .openapi(ApiDoc::openapi())                 // base document: info, servers, ...
    .serve_openapi("/api/v1/openapi.json")
```

With the `utoipa` feature, `HTTP_OPENAPI` (`Event<OpenApiRouter<Loaf>>`)
lets slices add utoipa-axum routes next to `HTTP_ROUTES`; their routes join
the app and their paths and schemas are merged into one document, which
`HTTP_OPENAPI_DOC` (`Event<OpenApi>`) can then adjust or refuse (security
schemes, duplicate checks). `serve_openapi(path)` serves it as JSON,
`AxumSlice::openapi_doc()` returns the last one built, and
`openapi_document(&loaf)` builds it without the app (to write
`openapi.json` in CI). Clashing routes fail `start()` instead of panicking.
`parton_axum::{utoipa, utoipa_axum}` are re-exported; instances get
`I::OPENAPI` / `I::OPENAPI_DOC`.

### Authentication

```rust
let oauth = OAuthSlice::new("https://auth.example.com/realms/main", "my-app")
    .client_secret(secret)                                  // confidential client
    .login("https://app.example.com/auth/callback")?;       // omit for bearer-only APIs

Jam::new("app")
    .slice(AxumSlice::bind("0.0.0.0:3000").redis_sessions(redis_url))  // login needs sessions
    .slice(oauth)
    .slice(Api)

async fn admin(user: AuthUser) -> Result<String, HttpError> {
    user.require_role("admin")?;                            // 403 without it
    Ok(format!("hello {}", user.display_name()))
}
```

Routes: `GET /auth/login?return_to=/path`, the callback (the redirect URL's
path), `POST /auth/logout` (opt in to `GET` with `.allow_get_logout(true)`),
and `GET /auth/me` (a `PublicUser` JSON view without raw token claims; disable
with `.disable_me()`).
Bearer tokens must name the client id in `aud`; Keycloak access tokens need
an audience mapper for that, or use `.audiences([..])` / `.any_audience()`.
Roles come from `roles`, `realm_access.roles` and
`resource_access.<client>.roles`. A login keeps the user in the axum
slice's session, so browser login needs `.sessions(..)` or
`.redis_sessions(..)` there (`start()` fails without). The session id is
replaced at login, and logout deletes the session from the store (passing
`id_token_hint` to `end_session_endpoint` when `.after_logout(..)` is set).
Logins last 8 h (`.session_ttl`) and optionally enforce an idle timeout
(`.idle_timeout`), transparently refresh server-side tokens & propagate remote
logout / back-channel logout (`.refresh_tokens(true)`), fetch `userinfo`
(`.fetch_userinfo(true)`), customize role extraction (`.role_extractor(..)`),
support step-up MFA (`.step_up_acrs(..)` / `OAuthSlice::start_step_up`), and
support lazy discovery (`.lazy_discovery(true)`). For multi-tenant or custom
auth setups, use `OAuthSlice::with_resolver(..)` (`ProviderResolver`),
`.bearer_verifier(..)` (`BearerVerifier`), `.session_backend(..)`
(`SessionBackend`), and `.error_formatter(..)`. The crate defaults to
jsonwebtoken's `aws-lc-rs` backend (feature `aws-lc-rs`; pass
`--no-default-features --features rust-crypto` for the pure-Rust backend).

### Temporal workflows and activities

```rust
#[slice(name = "greeter", depends(TemporalSlice))]
impl Greeter {
    #[on(TEMPORAL_WORKER)]
    async fn worker(self: Arc<Self>, loaf: Loaf, mut opts: WorkerOptions) -> Result<WorkerOptions, Error> {
        if opts.task_queue == "greetings" {
            opts.register_workflow::<GreetWorkflow>().handler_err()?;
            // activities are registered by instance: hand them the Loaf to reach other slices
            opts.register_activities(GreetActivities { loaf });
        }
        Ok(opts)
    }
}

Jam::new("app")
    .slice(TemporalSlice::from_env()?.worker("greetings"))   // TEMPORAL_ADDRESS, TEMPORAL_NAMESPACE, ...
    .slice(Greeter)
```

Crates that use `#[workflow]` / `#[activities]` need `temporalio-macros`,
`temporalio-workflow`, `temporalio-common` and `futures` as direct
dependencies (the macros expand to paths in them). See
[`examples/greetings`](examples/greetings) for a complete app. Temporal workflows are `!Send`, so each worker runs on a
tokio blocking thread: use a multi-thread runtime.

### Behaviour worth knowing

- **Shutdown order.** sandwich runs `SHUTDOWN` in reverse dependency order,
  which would stop the slices behind your routes and activities while the
  server or workers still take work. `AxumSlice` and `TemporalSlice` each add
  a drain handler at the *front* of the `SHUTDOWN` chain
  (`loaf.unshift_signal`), so in-flight requests and activities finish (up to
  `shutdown_timeout`, default 30 s) before any slice shuts down.
- **Errors.** `HttpError: From<sandwich::Error>`: a missing or not-ready
  slice gives `503`, anything else `500`. 5xx bodies are just the status text
  (the details are logged with `tracing`); 4xx bodies carry your message.
  Responses are plain text unless you set
  `AxumSlice::error_formatter(|e: ErrorInfo| ..)`, which renders every
  `HttpError`, `Inject<T>` rejection and parton-axum-oauth rejection
  (`ErrorInfo { status, code, message, details }`) — for example as a JSON
  `{code, message, fields?}` envelope. `HttpError::with_code`,
  `with_details` and `with_header` (kept through formatting, e.g.
  `Retry-After`) fill it in; your own error types can respond with an
  `ErrorInfo` to opt in. `OAuthSlice::error_formatter` still overrides it
  for OAuth errors only.
- **Schema modes.** `SchemaMode::Apply` (default: create tables, for fresh
  databases), `Sync` (`schema-sync` feature: diff against an existing DB),
  `None` (migrations live elsewhere).
- **Database drivers.** Features `sqlite` (default), `postgres`, `mysql` on
  `parton-sea-orm`.
- `parton_axum::build_router(&loaf)` builds the app without serving it, for
  `tower::ServiceExt::oneshot` tests.

## Commands

Building `parton-temporal` needs `protoc` and the protobuf includes
(Debian: `protobuf-compiler libprotobuf-dev`).

```sh
cargo test --workspace                       # Temporal server tests are skipped
TEMPORAL_ADDRESS=localhost:7233 TEMPORAL_NAMESPACE=default \
  cargo test -p parton-temporal              # with `temporal server start-dev`
REDIS_URL=redis://127.0.0.1:6379/0 \
  cargo test -p parton-axum -p parton-axum-oauth --features parton-axum/redis,parton-axum-oauth/redis
cargo clippy --workspace --all-targets -- -D warnings
cargo run -p todo-api      # ADDR=127.0.0.1:3000, DATABASE_URL=sqlite::memory:
cargo run -p greetings     # also needs Temporal (TEMPORAL_ADDRESS, default localhost:7233)
```

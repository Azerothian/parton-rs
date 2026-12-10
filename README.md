# parton-rs

Slice crates for [sandwich-rs](https://github.com/Azerothian/sandwich-rs):
a SeaORM database, an axum HTTP server (with OpenID Connect authentication)
and Temporal workers, each a sandwich slice that other slices plug into
through events.

| Crate | What it does |
| --- | --- |
| [`parton-sea-orm`](crates/parton-sea-orm) | Connects on `INITIALIZE`, collects entities from the `DB_SCHEMA` waterfall, applies the schema, then emits `DB_READY`. Handlers take a `Db` parameter. Closes the pool on `SHUTDOWN`. |
| [`parton-axum`](crates/parton-axum) | Binds on `INITIALIZE`, so a port in use fails `start()`. Builds the app from the `HTTP_ROUTES` and `HTTP_LAYERS` waterfalls and serves it on `READY`. On `SHUTDOWN` it drains requests *before* any slice shuts down. Optional server-side sessions (tower-sessions), in memory or in Redis (`redis` feature). |
| [`parton-axum-oauth`](crates/parton-axum-oauth) | OpenID Connect on top of the axum slice (depends on it). Validates `Authorization: Bearer` JWTs against the provider's JWKS, and adds a browser login (authorization code + PKCE) that keeps the user in the axum slice's sessions. Handlers take `AuthUser` / `MaybeAuthUser`. |
| [`parton-temporal`](crates/parton-temporal) | Connects a Temporal client on `INITIALIZE`. On `READY` it builds one worker per task queue from the `TEMPORAL_WORKER` waterfall and starts it. On `SHUTDOWN` the workers finish in-flight tasks *before* any slice shuts down. Handlers take a `TemporalClient` (or `TemporalConnection`) parameter. Optional: background connect with back-off, `RuntimeOptions`, and readiness status for `/readyz`. |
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
| `HTTP_LAYERS` | `Event<Router>` | axum | wrap the whole app in middleware (after state is attached) |
| `HTTP_SERVING` | `Signal<SocketAddr>` | axum | the server is accepting connections |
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

**The raw connection.** Code that builds on `temporalio_client::Connection`
rather than `Client` (raw gRPC calls through `workflow_service()`, its own
namespaced clients) takes a `TemporalConnection` handler parameter
(`Inject<TemporalConnection>` over HTTP), or calls
`TemporalSlice::connection_from_loaf(&loaf)`. It is the client's connection,
with the same lifetime: `Error::NotReady` before connecting and after
`SHUTDOWN`.

**Runtime options.** The workers share one SDK `Runtime`, made when the first
worker starts. `.runtime_options(RuntimeOptions)` sets its options, for
example `TelemetryOptions::metrics(meter)` to feed the SDK's worker and poll
metrics to your Prometheus or OpenTelemetry meter:

```rust
let options = RuntimeOptions::builder()
    .telemetry_options(TelemetryOptions::builder().metrics(meter).build())
    .build()
    .map_err(Error::msg)?;
TemporalSlice::from_env()?.worker("orders").runtime_options(options)
```

The client's own request metrics go on `ConnectionOptions::metrics_meter`
(pass it to `TemporalSlice::new`).

**Connecting in the background.** By default `INITIALIZE` connects, so an
unreachable Temporal fails `loaf.start()`. With
`.lazy_connect(ConnectRetry::default())` it doesn't wait: a background task
connects, retrying with exponential back-off (500 ms doubling to 10 s by
default) until it connects or the loaf shuts down. Then it emits
`TEMPORAL_CONNECTED`, and the workers start once both that and `READY` have
happened. Until then `client()` / `TemporalClient` / `TemporalConnection`
are `Error::NotReady` ("the temporal client (not connected) is not ready",
a `503` over HTTP). Errors after `start()` has returned (a failing
`TEMPORAL_CONNECTED` handler, a worker that can't be built) are logged.

**Readiness.** `temporal.status()` (or `subscribe_status()`, a
`tokio::sync::watch` receiver) reports whether the client is connected, when
Temporal last answered, the last failure reason, and each task queue's
`WorkerState` (`Starting`, `Polling`, `Stopped { error }`).
`temporal.readiness()` turns that into `Ok(())` or a reason for `/readyz`:
connected and every worker polling. Add `.health_check(HealthCheck::default())`
to call the frontend (`DescribeNamespace`) every 5 s and also require an
answer within the last 15 s; that also catches a missing namespace, which
connecting doesn't. Reasons never contain the address or credentials.

```rust
async fn readyz(State(loaf): State<Loaf>) -> (StatusCode, String) {
    match loaf.get::<TemporalSlice>().map(|t| t.readiness()) {
        Some(Ok(())) => (StatusCode::OK, "ok".into()),
        Some(Err(why)) => (StatusCode::SERVICE_UNAVAILABLE, why),
        None => (StatusCode::SERVICE_UNAVAILABLE, "no temporal slice".into()),
    }
}
```

`WorkerState::Polling` means the worker is built and its polling loop runs;
for poll *success* use the SDK's poll metrics via `runtime_options`.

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

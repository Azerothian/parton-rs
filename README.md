# parton-rs

Slice crates for [sandwich-rs](https://github.com/Azerothian/sandwich-rs):
a SeaORM database, an axum HTTP server and Temporal workers, each a sandwich
slice that other slices plug into through events.

| Crate | What it does |
| --- | --- |
| [`parton-sea-orm`](crates/parton-sea-orm) | Connects on `INITIALIZE`, collects entities from the `DB_SCHEMA` waterfall, applies the schema, then emits `DB_READY`. Handlers take a `Db` parameter. Closes the pool on `SHUTDOWN`. |
| [`parton-axum`](crates/parton-axum) | Binds on `INITIALIZE`, so a port in use fails `start()`. Builds the app from the `HTTP_ROUTES` and `HTTP_LAYERS` waterfalls and serves it on `READY`. On `SHUTDOWN` it drains requests *before* any slice shuts down. |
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
| `HTTP_LAYERS` | `Event<Router>` | axum | wrap the whole app in middleware (after state is attached) |
| `HTTP_SERVING` | `Signal<SocketAddr>` | axum | the server is accepting connections |
| `TEMPORAL_CONNECTED` | `Signal` | temporal | the client is connected |
| `TEMPORAL_WORKER` | `Event<WorkerOptions>` | temporal | once per task queue: `register_workflow::<W>()`, `register_activities(..)`; check `opts.task_queue` |
| `TEMPORAL_WORKERS_STARTED` | `Signal<Vec<String>>` | temporal | the workers are polling |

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
cargo clippy --workspace --all-targets -- -D warnings
cargo run -p todo-api      # ADDR=127.0.0.1:3000, DATABASE_URL=sqlite::memory:
cargo run -p greetings     # also needs Temporal (TEMPORAL_ADDRESS, default localhost:7233)
```

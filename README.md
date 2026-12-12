# parton-rs

Slice crates for [sandwich-rs](https://github.com/Azerothian/sandwich-rs):
a SeaORM database, an axum HTTP server (with OpenID Connect authentication)
and Temporal workers, each a sandwich slice that other slices plug into
through events.

Apps that pin parton-rs by `rev`: [UPGRADING.md](UPGRADING.md) lists every
change to check when you move the `rev` forward.

| Crate | What it does |
| --- | --- |
| [`parton-core`](crates/parton-core) | parton's shared types and events, no database: roles (`RoleRef`), the per-request `PartonContext` (user, role, site, site role, system override) built by the `CONTEXT_CREATE` waterfall, and `ROLES`. `CoreSlice` allows them; the `axum` feature makes `PartonContext` an extractor. |
| [`parton-clock`](crates/parton-clock) | Not a slice: the one time source parton's security expiries read (temporalize's signed `iat` / `exp`, auth-local's reset links and rate-limit windows, axum-oauth's session end, idle timeout and login-flow limit, the files store's presigned URLs). `Clock::system()` by default; an app may provide one with `Jam::context(clock)`, and each slice also takes `.clock(..)`. Tests move a `FakeClock` (`travel`, `travel_to`, `freeze`, `resume`) instead of sleeping; a fake is only ever made by an explicit `FakeClock::new`. |
| [`parton-config`](crates/parton-config) | Not a slice: the app-level config every slice and app reads (`AppConfig`: `PARTON_ENV` = `local` / `staging` / `production` (the default) / `testing`, `PARTON_DEBUG`, `PARTON_URL`, `PARTON_SIGNING_KEY`), the `PARTON_*` naming policy (unprefixed names stay accepted as aliases; the mapping is in the crate docs), and startup checks any slice or app contributes (`parton_config::check` in `LOAD`): they run once at the front of `INITIALIZE`, and production refuses to start on an unsafe setting, listing every problem together. Apps call `parton_config::enforce` before `start()`. |
| [`parton-shared`](crates/parton-shared) | Not a slice: pure low-level utilities shared across parton crates with no slice dependencies (identifier validation, hex/SHA-256, duration parsing, non-security timestamps & unique IDs, and optional Temporal `ActivityError` helpers behind the `temporal` feature). |
| [`parton-cli`](crates/parton-cli) | An app's command line (clap): slices add subcommands (`CLI_CONFIGURE`) and run them (`CLI_RUN`). Built in, answered before `initialize` so nothing connects: `slices`, `events`, and `config show [SECTION] [--json]` (every section's variables, values with secrets as `***`, and where each came from), `config check` (every config error and startup check for `PARTON_ENV`, deprecated names in use, unknown `PARTON_*` variables; exit 1 on an error or refusal) and `config example` (a `.env.example` from the sections' metadata). `CliSlice::section::<T>()` lists the sections of slices an app may leave off. |
| [`parton-data`](crates/parton-data) | parton's data module: roles, users, sites, site roles and configs on the SeaORM slice; the `DATA_MODELS` waterfall of gqlize models and `DATA_MODEL_EXTENSIONS` for composable cross-slice extensions (columns, relationships, hooks, methods, field flags) on any model (`parton_data::registry`); site by hostname and role (from a `RoleResolver`, SpiceDB in `parton-spicedb`, else the site's default) for `CONTEXT_CREATE`; app columns on core models (`DataSlice::core_model`); `classMethods.User.getCurrentUser` for every role (the caller's own user, `with_current_user`); the row-level security helpers (`rls_config`, `request_txn`, `SystemDb`). Also `RoleUpsertSlice` and `FieldHashSlice`. What a role may do is SpiceDB's. |
| [`parton-temporalize`](crates/parton-temporalize) | [temporalize](https://github.com/Azerothian/temporalize-rs) (Temporal activities and generic workflows over ormize) as a slice: every gqlize model's operations as temporalize's per-model activities (`<model-service>.<op>`: `user.count`, `note.mutate`), each model on a queue of its own (`parton.<Model>`), the generic workflows on the one workflow queue (`parton.workflows`); named functions (`TEMPORALIZE_FUNCTIONS`, called by roles granted `function:<service>/<verb>#call`) and after-call hooks (`TEMPORALIZE_AFTER`). Every call runs under row-level security as `parton_app` (the system as the owner). Caller contexts travel **signed** and expire (24 h by default; `TemporalizeSlice::sign`); the worker verifies them, reloads the user and rebuilds role and site through `CONTEXT_CREATE`, then runs the `TEMPORALIZE_REQUEST` waterfall so slices can validate or refuse each request. |
| [`parton-spicedb`](crates/parton-spicedb) | SpiceDB as the source of authorization, Postgres row-level security as the enforcement. `SpiceDbSlice` (client generated from the official protos, schema declared by slices through `SPICEDB_SCHEMA` as a typed model), `MaterializerSlice` (follows SpiceDB's change stream into `authz_grant` / `authz_member`, which the policies read; provisional rows for read-your-writes), `RlsPolicies` (the policy DDL: item-style row grants, checks through foreign keys and on other objects with trusted per-permission conditions OR-ed together, and model tables gated by the role's model grants), `RelationCopy` (rows mirrored into a SpiceDB relation; row triggers queue every write and a `CopyFollower` syncs it, so the relation follows the rows at run time), `ChangeWatcher` (refresh what you derived from SpiceDB when it changes), `structure::sync` (copy a row's structural relationship to SpiceDB), `SpiceDbRoles` (a user's one role per site from `site_role#member`), and `SpiceDbPermission(s)`: SpiceDB as ormize's permission plugin (which models a role reaches: `model:<Name>#query` / `#mutate`; fields hidden or read-only per role: `model_field:<Model>/<field>#hide` / `#readonly`). There are no role documents. `SpiceDbSlice`'s settings come through the `SpiceDbConfig` section (`PARTON_SPICEDB_ENDPOINT`, `PARTON_SPICEDB_PRESHARED_KEY` as a `Secret`, `PARTON_SPICEDB_CONNECT_TIMEOUT`; the old `SPICEDB_*` names still work); `SpiceDbSlice::from_env` reads them from the jam at `LOAD`. |
| [`parton-workflows`](crates/parton-workflows) | Core mutations as Temporal workflows, system-only (a signed system context): grants (provisional rows, then SpiceDB), per-site role assignment, user provisioning at OIDC login (`OAUTH_LOGIN`), and `syncStructureWorkflow` (a row's structure, such as an item's parent, copied to SpiceDB with retries). `WorkflowMutationsSlice`: workflow injection as an ormize mutation plugin (claimed models' writes and CSV uploads, from GraphQL or any writer, run as temporalize's `mutateWorkflow` / `csvWorkflow` with the caller's context signed). |
| [`parton-files`](crates/parton-files) | `/file.api` on S3-compatible storage (RustFS): files attached to items, read, added and removed under RLS as their item allows, streamed from a private bucket. `Store` for apps and workers: presigned GET / PUT (expiry, content-disposition / content-type), list and delete by prefix, streamed GET. `Store::memory()` / `FilesSlice::memory()` for tests: the same operations in memory, presigned URLs resolved (and their signature, expiry and method checked) by `Store::resolve_presigned`. Settings through the `FilesConfig` section (`PARTON_S3_*`, old `S3_*` names as aliases; `FilesSlice::from_env()` reads it, `new(config)` never does); production refuses a plain-http store off this machine. |
| [`parton-authz`](crates/parton-authz) | A deployment's authorization as one YAML file (roles, site roles, model / field / item grants, extra SpiceDB definitions, static relationships, relationships copied from rows, row policies with conditions and foreign keys), checked with the place of every problem and applied idempotently to SpiceDB and Postgres: on `INITIALIZE` (`AuthzFileSlice`) or `authz apply [--dry-run]`. It only removes what it wrote. Its copies follow their rows at run time (any writer). `AuthzFileSlice::from_env_or(builtin)` applies `PARTON_AUTHZ_FILE` (alias `AUTHZ_FILE`) instead of the built-in file. |
| [`parton-auth-local`](crates/parton-auth-local) | Local login (the TS `auth-local` module): `POST /auth.api/login` with a user name or email and a password (argon2id; the old app's bcrypt hashes verify once and are rehashed) into the **same** session as the OIDC login, logout, forgot / reset password by a mailed single-use link (through `parton-email`), per-account and per-address rate limits, one answer to every failed login, and the admins' `setPassword` as a system-only workflow. `AuthLocalSlice::from_env()` takes the reset page from `PARTON_RESET_URL` (alias `RESET_URL`); production refuses one that is not https off this machine. |
| [`parton-email`](crates/parton-email) | Email templates (MJML rendered with mrml, `{{ value }}` placeholders HTML-escaped), attachments and the email queue as tables and gqlize models; `sendEmail`, a Temporal workflow per email (waits for `schedule`, SMTP through lettre with retries, marks sent / failed), a sweep for unsent ones, `EmailSlice::enqueue` for other slices, and template seeding from a directory. `EmailSlice::fake()` for tests: a `RecordingMailer` takes the rendered messages (with `assert_sent`, `assert_nothing_sent`, `fail_next` / `reject_next` for the retry path), and `deliver` / `send_queued` send without Temporal. Settings through the `EmailConfig` section (`PARTON_SMTP_*`, `PARTON_EMAIL_FROM`, `PARTON_EMAIL_TEMPLATES`, old names as aliases; `EmailSlice::from_env()` reads it, `new()` never does); production refuses SMTP without TLS off this machine. |
| [`parton-migrate`](crates/parton-migrate) | Migrations over ormize's adapter interface (`Sql`, `Tables` from ormize's DDL, or your own `Migration`), recorded in `parton_migrations`, run before any other `DB_READY` handler; `before_schema` ones run before the schema step (`DB_CONNECTED`), for what it needs first (`CREATE EXTENSION postgis`). |
| [`parton-graphql`](crates/parton-graphql) | The TS `yoga` module: `/graphql.api` with one schema per role (model visibility from SpiceDB, rebuilt when it changes), each request's `PartonContext` from its login and host, RLS on every request, batching, and the admin roles' `grant` / `assignRole` mutations (grantable relations only; role membership and site admins on sites the caller manages). `GRAPHQL_OPTIONS` lets slices add extensions per role. |
| [`parton-gqljdt`](crates/parton-gqljdt) | The TS `gqljdt` module: each role's schema as minified JTD 4.0 (CBOR or JSON) at `/gqljdt.api/<roleHex>`, for the caller's own role. |
| [`parton-items`](crates/parton-items) | The TS `items` module: the item tree as rows under RLS (folder grants in SpiceDB, inherited through `ancestor_ids`), the import (subtree globs only), private values, `getPage` (with dynamic paths) and a cache keyed by the caller's set memberships and the grants' version, and subtree moves under RLS (`moveItem`; SpiceDB's parent follows through a workflow). |
| [`parton-event-log`](crates/parton-event-log) | Append-only `<table>_log` per listed table, written by triggers with the request's `app.user_id`. |
| [`parton-sea-orm`](crates/parton-sea-orm) | Connects on `INITIALIZE` (from `ConnectOptions`, or your own sqlx pool or connector), emits `DB_CONNECTED` and `DB_MIGRATE`, collects entities from the `DB_SCHEMA` waterfall, applies the schema (or runs a `sea_orm_migration` migrator with the `migration` feature), then emits `DB_READY`. Handlers take a `Db` parameter (`db.pool::<sqlx::PgPool>()`). Closes the pool on `SHUTDOWN`. Settings from the environment through config sections: `DbConfig` (`PARTON_DATABASE_URL`, or the old `DATABASE_URL`, as a `Secret`, read from the jam at `LOAD` by `SeaOrmSlice::from_env`; `PARTON_DB_CONNECT_TIMEOUT`) and `DdlConfig` (`PARTON_DDL_DEADLINE`, `PARTON_DDL_ALLOW_STALE`, `PARTON_DDL_ALLOW_DOWNGRADE`; a bad value fails the slice at load, and the startup DDL reads them from the process environment only, never a jam's). |
| [`parton-axum`](crates/parton-axum) | Binds on `INITIALIZE`, so a port in use fails `start()`. Builds the app from the `HTTP_ROUTES` and `HTTP_LAYERS` waterfalls (plus `HTTP_PRE_ROUTING`, and `HTTP_OPENAPI` with the `utoipa` feature) and serves it on `READY`. On `SHUTDOWN` it drains requests *before* any slice shuts down (an instance marked `probe_server()` serves from its own `INITIALIZE` and drains last instead, for Kubernetes probes); requests still running at `shutdown_timeout` are answered `503` (through the app's `error_formatter`, or its own `drain_response`). At most 8,192 connections at once (`max_connections`, `PARTON_HTTP_MAX_CONNECTIONS`), and a connection with no request in flight for 75 s is closed (`idle_timeout`, `PARTON_HTTP_IDLE_TIMEOUT`; never a running request, an event stream or a websocket). Every request carries its `ClientIp`: the peer, or behind `trusted_proxies` (`PARTON_TRUSTED_PROXIES`, or `TRUSTED_PROXIES`) the rightmost `X-Forwarded-For` entry that is not a proxy. Optional server-side sessions (tower-sessions), in memory or in Redis (`redis` feature; `sessions_from_env` reads `PARTON_REDIS_URL`, or `REDIS_URL`), peer addresses (`ConnectInfo`), pluggable error formatting, and more than one server per app (`AxumInstance`). The settings are the `AxumConfig` config section (a bad value fails the load); in production it refuses a session cookie that is not `Secure` and a `/0` trusted proxy block. An app that configures the server itself can turn those checks off (`config_checks(false)`) and read only the `PARTON_*` names, not `ADDR`, `TRUSTED_PROXIES` or `REDIS_URL` (`parton_names_only()`, section `AxumPartonConfig`). |
| [`parton-axum-oauth`](crates/parton-axum-oauth) | OpenID Connect on top of the axum slice (depends on it). Validates `Authorization: Bearer` JWTs against the provider's JWKS, and adds a browser login (authorization code + PKCE) that keeps the user in the axum slice's sessions. Handlers take `AuthUser` / `MaybeAuthUser`. `OAuthSlice::from_env` reads the provider from `PARTON_OIDC_ISSUER`, `PARTON_OIDC_CLIENT_ID`, `PARTON_OIDC_CLIENT_SECRET` and `PARTON_OIDC_REDIRECT` (the `OIDC_*` names are aliases); in production a plain `http` issuer or redirect off this machine is refused. |
| [`parton-gqlize`](crates/parton-gqlize) | Serves [gqlize-rs](https://github.com/Azerothian/gqlize-rs) (a wire-compatible Rust port of [gqlize](https://github.com/Azerothian/gqlize), over its model layer [ormize-rs](https://github.com/Azerothian/ormize-rs)) as a slice: `DB_SCHEMA` registers the models' entities, `DB_READY` builds the schema, `HTTP_ROUTES` serves `POST`/`GET`, multipart uploads, GraphiQL and `graphql-transport-ws` subscriptions. Re-exports the `gqlize` crate. |
| [`parton-static`](crates/parton-static) | A built web app (a folder, such as a `@parton/ui` app's `dist/`) behind every route: files with cache headers (`/assets` immutable), and the folder's `index.html` for page paths (single-page app), never for API paths (`*.api`, the probes `/startupz`, `/livez`, `/readyz`, `/healthz`, and `/metrics`). |
| [`parton-temporal`](crates/parton-temporal) | Connects a Temporal client on `INITIALIZE`. On `READY` it builds one worker per task queue from the `TEMPORAL_WORKER` waterfall and starts it. On `SHUTDOWN` the workers finish in-flight tasks *before* any slice shuts down. Handlers take a `TemporalClient` (or `TemporalConnection`) parameter. Optional: background connect with back-off (`lazy_connect`), `RuntimeOptions`, and readiness status for `/readyz`. Settings from the environment through the `TemporalConfig` section (`PARTON_TEMPORAL_ADDRESS`, `PARTON_TEMPORAL_NAMESPACE` (or the old `TEMPORAL_*` names), `PARTON_TEMPORAL_QUEUES`, `PARTON_TEMPORAL_CALL_TIMEOUT`, `PARTON_TEMPORAL_CONNECT_TIMEOUT`, `PARTON_TEMPORAL_WORKER_THREADS`); `TemporalSlice::from_env` applies the section from the jam at `LOAD` (`poll_from_env` / `poll_from_config` for a slice built otherwise). |
| [`todo-api`](examples/todo-api) | Example: a CRUD REST API built on SeaORM and axum. |
| [`greetings`](examples/greetings) | Example: `POST /greetings` runs a Temporal workflow whose activity writes to the database. Uses all three slices. |
| [`parton-server`](examples/parton-server) | Example: the TS parton `apps/server` on these slices (admin and public roles, RLS, SpiceDB, Temporal, OIDC), as a `parton-cli` app: no subcommand (or `serve`) serves, `config show` / `check` / `example` answer without connecting. Settings come from the process and a `.env` file (the process wins); [`.env.example`](examples/parton-server/.env.example) lists every one (generated by `parton-server config example`, kept current by a test). |
| [`library-graphql`](examples/library-graphql) | Example: a gqlize GraphQL API (authors and books) with GraphiQL and a row scope from a request header. |
| [`@parton/ui`](packages/ui) | The React client (TypeScript): the caller's role's JTD from `/gqljdt.api`, pages from `getPage` rendered with the app's layouts and sublayouts, GraphQL at `/graphql.api`, the signed-in user from `getCurrentUser`, login / logout and forgot / reset password at `/auth.api`. Both sides of the wire live in this repository. |

sandwich is pinned to commit `bbce342` (tokio-based handlers, typed config sections, `.env`
files, aliases, field metadata, the `testing` harness, health checks, degraded starts and
shutdown deadlines) in the workspace `Cargo.toml`; crates' tests take `features = ["testing"]`
as a dev-dependency only.
temporalize-rs is pinned by `rev` there too, on the same ormize rev as gqlize.
gqlize-rs (`1183772`), ormize-rs (`760ad2c`, through gqlize) and
temporalize-rs (`6d617f5`) are pinned to their `postgis` branches (PostGIS
geometry columns read and written as GeoJSON, Postgres only), and
graphql-jtd-rs (`7c238e7`, 0.3.0, used by `parton-gqljdt`), until those
merge.
gqlize-rs is pinned by `rev` there too. The schema, the executor, the CLI and
the gqlize conformance tests live in gqlize-rs; the GraphQL-free model layer
(filters, reads, writes, permissions, scopes, RLS, hooks, CSV, the read cache)
and the RLS goldens live in ormize-rs.

The TS [parton](https://github.com/Azerothian/parton) modules are ported to
slice crates here; see [docs/porting-plan.md](docs/porting-plan.md). Tests that
need Postgres, SpiceDB, Temporal and RustFS run with
`test-support/spicedb-stack.sh [-p <crate>]` (reusing established services/foundations
when present, or starting throwaway local Docker containers torn down on exit);
they skip without those services.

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
| `CONTEXT_CREATE` | `Event<PartonContext, ContextRequest>` | core | fill in a request's site, role and site role |
| `ROLES` | `Event<Vec<RoleRef>>` | core | append the roles you know (data: the database's) |
| `DATA_MODELS` | `Event<Models>` | data | add your gqlize models and global hooks |
| `DATA_MODEL_EXTENSIONS` | `Event<ModelExtensions>` | data | extend any registered model (core or domain) with extra columns, relationships, hooks, methods, or field flags |
| `TEMPORALIZE_REQUEST` | `Event<Request, RequestInfo>` | temporalize | validate, rewrite or refuse a temporalize request (with the rebuilt `PartonContext` and its origin) |
| `DB_CONNECTED` | `Signal` | sea-orm | connected, before the schema step (what it needs first: a database extension; `MigrateSlice::before_schema`) |
| `DB_MIGRATE` | `Signal` | sea-orm | right after connecting, before `DB_SCHEMA`: run your own migrations (raw SQL, a `MigratorTrait` under an advisory lock) with a `Db` |
| `DB_SCHEMA` | `Event<SchemaBuilder>` | sea-orm | `b.register(Entity)`; order doesn't matter (SeaORM sorts foreign keys) |
| `DB_READY` | `Signal` | sea-orm | seed data after the schema exists |
| `HTTP_ROUTES` | `Event<Router<Loaf>>` | axum | add routes |
| `HTTP_LAYERS` | `Event<Router>` | axum | wrap the whole app in middleware (after state is attached; runs after route matching) |
| `HTTP_PRE_ROUTING` | `Event<Router>` | axum | wrap the whole app in middleware that runs *before* route matching (rewrite the URI) |
| `HTTP_SERVING` | `Signal<SocketAddr>` | axum | the server is accepting connections |
| `HTTP_OPENAPI` | `Event<OpenApiRouter<Loaf>>` | axum (`utoipa`) | add documented utoipa-axum routes or specs |
| `HTTP_OPENAPI_DOC` | `Event<OpenApi>` | axum (`utoipa`) | adjust or refuse the merged OpenAPI document |
| `I::ROUTES`, `I::LAYERS`, `I::PRE_ROUTING`, `I::SERVING` | as above | `AxumSlice<I>` | the same, for an instance declared with `axum_instance!` |
| `OAUTH_LOGIN` | `Event<AuthUser, AuthContext>` | axum-oauth | after a browser login: record or adjust the user, or return an error to refuse it (`403`) |
| `OAUTH_AUTHENTICATE` | `Event<AuthUser, AuthContext>` | axum-oauth | on every authenticated request (bearer or session): live authz/enrichment, or return an error (`403`) |
| `OAUTH_LOGOUT` | `Signal<AuthContext>` | axum-oauth | at logout, before the session is deleted: end what the session started |
| `TEMPORAL_CONNECTED` | `Signal` | temporal | the client is connected |
| `TEMPORAL_WORKER` | `Event<WorkerOptions>` | temporal | once per task queue: `register_workflow::<W>()`, `register_activities(..)`; check `opts.task_queue` |
| `TEMPORAL_WORKERS_STARTED` | `Signal<Vec<String>>` | temporal | the workers are polling |

### Sessions

```rust
AxumSlice::bind("0.0.0.0:3000").sessions(MemoryStore::default())   // one process
AxumSlice::bind("0.0.0.0:3000").redis_sessions("redis://redis:6379/0")  // `redis` feature
AxumSlice::bind("0.0.0.0:3000").sessions_from_env()   // Redis at REDIS_URL if set, else memory
AxumSlice::bind("0.0.0.0:3000").sessions_from_env_with(SessionCookie::default().secure(false))  // plain http
    .compression(true)                                  // gzip / br; media and archives untouched

async fn count(session: Session) -> String { /* session.get / insert / flush */ }
```

Any tower-sessions store works with `.sessions(store)`; `.sessions_with(store,
|layer| ..)` adjusts the cookie. The defaults are cookie `parton.sid`,
`HttpOnly`, `Secure`, `SameSite=Lax`, and expiry after 24 h without changes.
For plain `http` in development, use `|l| l.with_secure(false)`. The session
layer wraps every route and `HTTP_LAYERS` middleware. A Redis pool connects
during `INITIALIZE` (so an unreachable Redis fails `start()`) and closes on
`SHUTDOWN`. Redis sessions survive restarts and are shared by replicas.
`sessions_from_env()` picks Redis when `REDIS_URL` is set (a URL without the
`redis` feature fails `start()`), memory otherwise. `.compression(true)`
compresses responses the client accepts gzip or brotli for, except
already-compressed media, archives (`application/zip`), binary streams and
event streams (`.compression_skip(prefix)` adds more).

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

#[slice(name = "probes", depends(AxumSlice<Health>))]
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
`OAuthSlice::on_instance::<I>()` mounts parton-axum-oauth on another
instance (its routes, extractors and sessions are that server's).

**Probe servers.** By default an instance starts serving at `READY` (after
every slice's `INITIALIZE`) and drains at the front of `SHUTDOWN`, so
Kubernetes startup and liveness probes on it would fail while the app starts
and drains. Opt in per instance:

```rust
AxumSlice::bind("0.0.0.0:9000").probe_server().instance::<Health>()
```

- `.serve_from_initialize()`: serves as soon as it is bound, at its own
  `INITIALIZE`, while the slices after it (those that depend on it, or come
  later in the `Jam`) are still initialising. Its routes, layers and
  `SERVING` handlers are built then, so **they must not rely on any other
  slice being initialised**: report readiness from shared state the other
  slices fill in (`/readyz` answering `503` until then), never by calling
  into them. Add the instance early.
- `.drain_last()`: its drain (`health:drain`) goes at the *end* of the
  `SHUTDOWN` chain, after every slice's `SHUTDOWN` (reverse dependency
  order), so it answers until the rest of the app has stopped. A shutdown
  cut short before the end leaves it to the runtime.
- `.probe_server()`: both.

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
path), `POST /auth/logout`, `GET /auth/me` (the caller as a `PublicUser`:
no raw token claims; `.disable_me()` drops it) and, with `.step_up_acrs(..)`,
`GET /auth/step-up?acr=..&return_to=..`. Logout takes only a `POST` as JSON
(or with `X-Requested-With`), so no other site can log a user out (a `GET` is
`405`; `.allow_get_logout(true)` adds a `GET` that still needs that header);
it answers `303` to where to go next, or `{"redirect": url}` to
`Accept: application/json` (with `.after_logout(..)`, the provider's
end-session URL with `id_token_hint`: the page navigates there).
Bearer tokens must name the client id in `aud`; Keycloak access tokens need
an audience mapper for that, or use `.audiences([..])` / `.any_audience()`.
Roles come from `roles`, `realm_access.roles` and
`resource_access.<client>.roles`. A login keeps the user in the axum
slice's session, so browser login needs `.sessions(..)` or
`.redis_sessions(..)` there (`start()` fails without). The session id is
replaced at login, and logout deletes the session from the store. Logins
last 8 h (`.session_ttl`), or less without activity (`.idle_timeout`). With
`.refresh_tokens(true)` the provider's tokens stay server-side in the
session and are refreshed before they expire; a refresh the provider refuses
(logged out elsewhere) ends the session, and logout revokes the refresh
token (back-channel). Also: `.fetch_userinfo(true)`, `.role_extractor(..)`,
step-up MFA (`.step_up_acrs(..)` / `OAuthSlice::start_step_up`),
`.lazy_discovery(true)`, and for multi-tenant or custom setups
`OAuthSlice::with_resolver(..)` (`ProviderResolver`; a session is bound to
its issuer and tenant), `.bearer_verifier(..)` (`BearerVerifier`, for opaque
tokens; it never sees an `HS*` / `none` JWT, which is refused first),
`.session_backend(..)` (`SessionBackend`) and `.error_formatter(..)` (renders
the same generic errors: never why a token or a login failed). JWTs are
checked by jsonwebtoken on the crypto backend a feature picks:

| Feature | JWT crypto | Pulls in | Use |
|---|---|---|---|
| `aws-lc-rs` (default) | jsonwebtoken's `aws_lc_rs` provider | `aws-lc-rs`, `aws-lc-sys` | the default |
| `ring` | `parton_axum_oauth::RING_PROVIDER`, this crate's jsonwebtoken `CryptoProvider` on `ring` | `ring` only (no `aws-lc-*`, no `rsa`) | `--no-default-features --features ring`, for apps whose `deny.toml` allows only `ring` |
| `rust-crypto` | jsonwebtoken's `rust_crypto` provider | RustCrypto, including `rsa` (RUSTSEC-2023-0071) | `--no-default-features --features rust-crypto`, pure Rust |
| `redis` | | `parton-axum/redis` | Redis sessions on the axum slice |

With more than one backend on, `aws-lc-rs` wins, then `ring`. The slice installs
the backend itself; under `ring`, code that uses jsonwebtoken before the
slice starts calls `parton_axum_oauth::install_crypto_provider()` first
(jsonwebtoken cannot pick ring on its own). `reqwest`'s rustls (discovery, JWKS, token calls) runs on
`ring` under every feature.

Local passwords (`parton-auth-local`) log into the same session
(`parton_axum_oauth::begin_session_with` on `request_session`, whichever
backend keeps it), so the rest of parton sees the same
user either way, and a user may have both:

```rust
Jam::new("app")
    .slice(AxumSlice::bind("0.0.0.0:3000").redis_sessions(redis_url))
    .slice(EmailSlice::new().smtp(SmtpConfig::from_env()?).seed_dir("data/emails"))
    .slice(AuthLocalSlice::new()
        .admin_roles(["admin"])                              // GraphQL `setPassword`
        .reset_url("https://app.example.com/reset-password")) // forgot / reset password
```

`POST /auth.api/login` takes `{"username", "password"}` as JSON and answers
the user, or `401 {"error": "Invalid username or password"}` for every kind of
failure; `/auth.api/forgot-password` always answers `200`. Rate limits
(5 failures per account and 30 per address in 15 minutes) are counted in the
database, so they hold across replicas and restarts. Migrations carry the
old bcrypt hashes with `parton_auth_local::import_hash`. `seed_dir` adds
missing email templates and updates the ones nobody has edited since they
were seeded; an admin's edit is never overwritten.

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

Workflows already running must survive a deploy. Each crate that
registers workflows replays committed histories in `tests/replay.rs`
(`parton_temporal::replay`, feature `replay`, offline). For which changes
are safe, patch markers, versioned workflow types and re-recording with
`PARTON_RECORD_HISTORIES`, see
[docs/specifications.md §6.5](docs/specifications.md#65-changing-a-workflow-with-runs-in-flight).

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

`RuntimeOptions` can be used only once, so prefer
`.runtime_options_with(|| RuntimeOptions::builder()...build())`: it builds
the options for each attempt, so a start that failed (the error shows in
`status()` as each worker's `Stopped { error }`) is retried with the same
options after a restart. A failed `.runtime_options(..)` never falls back
to the defaults: the next attempt fails, saying so.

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
connecting doesn't. With `lazy_connect` the health check is **on by
default** (a slice that tolerates Temporal being down should also notice it
going down later); `.no_health_check()` turns it off. Reasons never contain
the address or credentials.

**Polls succeeding.** `.track_polls(window)` also requires the workers'
polls to be active: a poll in flight, one finished within `window`, or every
task slot busy. The SDK keeps its last successful poll time to itself (it
only sends it to the server in worker heartbeats), so the slice reads the
SDK's poll metrics through its `poll_meter`, the runtime's meter by default.
With your own runtime options, wrap your meter:
`slice.poll_meter(Some(meter))` in their `TelemetryOptions`; otherwise
`readiness()` says the meter isn't wired. `poll_tracker()` gives
`last_poll()`, `polls_finished()` and `polls_in_flight()`.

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
`track_polls` adds whether its polls get answered.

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
  `Migrate` (`migration` feature, on by default:
  `SchemaMode::migrate::<Migrator>()` runs a `sea_orm_migration::MigratorTrait`'s
  pending migrations instead of the entities), `None` (migrations live elsewhere, or in `DB_MIGRATE`).
- **Migrations.** `DB_MIGRATE` handlers run before the schema step, with the
  connection already available as `Db`. Use it when migrating takes more than
  `Migrator::up`: an advisory lock so instances starting together take turns
  (`db.begin()`, `pg_advisory_xact_lock`, `Migrator::up(&txn, None)`,
  `commit`), a check that the database isn't newer than the binary. If
  `DB_MIGRATE`, `DB_SCHEMA` or the schema mode fails, the connection is
  closed and `start` returns the error.
- **Database drivers.** Features `sqlite` (default), `postgres`, `mysql` on
  `parton-sea-orm`.
- **Your own pool.** `SeaOrmSlice::from_connector(|| async { .. })` builds
  the connection on every `INITIALIZE`, so the app controls things
  `ConnectOptions` can't, such as sqlx's `after_connect` / `after_release`
  hooks (`SET ROLE`, resetting session settings between checkouts).
  `SeaOrmSlice::from_pool(pool)` takes a `PgPool` / `SqlitePool` /
  `MySqlPool` you already built; the slice closes it on `SHUTDOWN`, so it
  can't start again (use `from_connector` for that). Schema modes work the
  same with either.
- **The raw sqlx pool.** `db.pool::<sqlx::PgPool>()` on a `Db`, or
  `slice.pool::<sqlx::PgPool>()`, gives the pool back for code on plain sqlx
  (`None` / an error, never a panic, if the connection is another kind).
  `parton_sea_orm::sqlx` is the sqlx SeaORM was built with.
- `parton_axum::build_router(&loaf)` builds the app without serving it, for
  `tower::ServiceExt::oneshot` tests.
- **Role changes apply at once.** `SpiceDbRoles` reads a user's role at
  least as fresh as their last role-membership write (its ZedToken, kept in
  Postgres by every parton writer: `parton_spicedb::record_role_writes`), so
  requests right after `assignRole` never see the old role; an app writing
  `site_role#member` itself calls `record_role_writes` after the write.
- **SpiceDB connection.** `SpiceDbSlice::options(AuthzOptions)`: 5 s
  connect, 10 s per call (not the Watch stream), keepalive while calls are
  open, 2 retries of `UNAVAILABLE` / `CANCELLED`; it reconnects by itself.
- **Schedules.** A schedule turned off must still be returned, disabled
  (`ScheduleSpec::new(..).enabled(false)` or `ScheduleSpec::removed(id)`):
  the next start deletes it. One a slice simply stops returning keeps
  running.
- **Stable file URLs.** `Store::presign_get_stable(key, &options)` gives the
  same presigned URL for 15 minutes (valid at least 45 more), so a polling
  page keeps its cached thumbnails (`Store::stable_signing(..)` to tune).
- **Items re-import.** `parton_items::import_site_with(db, authz, &site,
  ImportMode::Sync { remove_missing })` brings a deployed site up to a
  changed file on every start: ids of existing paths kept, grants only
  added, removal opt-in.

## Commands

Building `parton-temporal` needs `protoc` and the protobuf includes
(Debian: `protobuf-compiler libprotobuf-dev`).

```sh
cargo test --workspace                       # Temporal server tests are skipped
TEMPORAL_ADDRESS=localhost:7233 TEMPORAL_NAMESPACE=default \
  cargo test -p parton-temporal              # with `temporal server start-dev`
TEMPORAL_ADDRESS=... TEMPORAL_NAMESPACE=... MAILHOG_SMTP=127.0.0.1:1025 \
  MAILHOG_API=http://127.0.0.1:8025 cargo test -p parton-email   # your own MailHog
POSTGRES_URL=postgres://postgres:pw@127.0.0.1:5432/postgres \
  cargo test -p parton-sea-orm --features postgres   # makes and drops its own databases and roles
MYSQL_URL=mysql://root:pw@127.0.0.1:3306/mysql \
  cargo test -p parton-sea-orm --features mysql      # makes and drops its own databases
REDIS_URL=redis://127.0.0.1:6379/0 \
  cargo test -p parton-axum -p parton-axum-oauth --features parton-axum/redis,parton-axum-oauth/redis
cargo clippy --workspace --all-targets -- -D warnings
cargo run -p todo-api      # ADDR=127.0.0.1:3000, DATABASE_URL=sqlite::memory:
cargo run -p greetings     # also needs Temporal (TEMPORAL_ADDRESS, default localhost:7233)
cargo run -p library-graphql  # GraphiQL on http://127.0.0.1:3000/graphql
```

The UI (`packages/ui`, node >= 24, pnpm 9; run inside that directory):

```sh
pnpm install && pnpm build && pnpm type-check && pnpm lint && pnpm test
# the UI's data layer against a real server, on the stack:
test-support/spicedb-stack.sh -p parton-server --test ui_live
```

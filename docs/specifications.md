# parton-rs specification

This document describes how parton-rs **behaves today**: the slice crates
built on [sandwich-rs](https://github.com/Azerothian/sandwich-rs), the ported
TypeScript [parton](https://github.com/Azerothian/parton) modules, how they
compose, their events, HTTP routes and wire formats, the authorization model,
and the security rules the code enforces. The overview is in the
[README](../README.md), the working rules in [AGENTS.md](../AGENTS.md) and the
porting decisions in [`porting-plan.md`](porting-plan.md). If this document
and the code disagree, the code and its tests (`crates/*/tests`,
`examples/*/tests`, and the `#[cfg(test)]` modules) decide.

- **Engine:** sandwich-rs, pinned in the workspace `Cargo.toml` to `rev
  c715ca46695cd9a37925c629be2f373257a4adba`. The engine's own rules
  (keys, slices, dependency sorting, chains, crumbs, errors) are in
  sandwich-rs's `docs/specifications.md`; this document only restates what a
  parton crate relies on.
- **Upstream model layer:** gqlize-rs `rev 11837727…` (it re-exports
  ormize-rs, which it pins at `760ad2c`), temporalize-rs `rev 6d617f58…`
  (on the same ormize rev), graphql-jtd-rs `rev 7c238e76…` (0.3.0; only
  `parton-gqljdt`). gqlize-rs, ormize-rs and temporalize-rs are on their
  `postgis` branches (PostGIS geometry columns in ormize / gqlize) until
  those merge.
- **Scope:** the 23 crates under `crates/`, the four examples under
  `examples/`, the `@parton/ui` client in `packages/ui` (§31), and
  `test-support/spicedb-stack.sh`. The behaviour of gqlize,
  ormize and temporalize themselves (schema generation, filters, guards,
  CSV parsing, the generic workflows) is specified in those repositories and
  is only described here where a parton crate depends on it.
- **Toolchain:** Rust 2021, `rust-version = 1.85` for the workspace;
  `parton-temporal` declares `1.92` (the Temporal Rust SDK needs it).
  `clippy::await_holding_lock` is denied workspace-wide.

## Contents

1. [Conventions](#1-conventions)
2. [Architecture](#2-architecture)
3. [parton-sea-orm](#3-parton-sea-orm)
4. [parton-axum](#4-parton-axum)
5. [parton-axum-oauth](#5-parton-axum-oauth)
6. [parton-temporal](#6-parton-temporal)
7. [parton-gqlize](#7-parton-gqlize)
8. [parton-core](#8-parton-core)
9. [parton-data](#9-parton-data)
10. [parton-spicedb](#10-parton-spicedb)
11. [parton-temporalize](#11-parton-temporalize)
12. [parton-workflows](#12-parton-workflows)
13. [parton-graphql](#13-parton-graphql)
14. [parton-gqljdt](#14-parton-gqljdt)
15. [parton-items](#15-parton-items)
16. [parton-files](#16-parton-files)
17. [parton-event-log](#17-parton-event-log)
18. [parton-migrate](#18-parton-migrate)
19. [parton-cors](#19-parton-cors)
20. [parton-healthz](#20-parton-healthz)
21. [parton-metrics](#21-parton-metrics)
22. [parton-cli](#22-parton-cli)
23. [Examples](#23-examples)
24. [Authorization model, end to end](#24-authorization-model-end-to-end)
25. [Security invariants](#25-security-invariants)
26. [Configuration and environment variables](#26-configuration-and-environment-variables)
27. [Tests and stack tests](#27-tests-and-stack-tests)
28. [Known gaps and deliberate differences](#28-known-gaps-and-deliberate-differences)
29. [parton-auth-local](#29-parton-auth-local)
30. [parton-email](#30-parton-email)
31. [packages/ui (`@parton/ui`)](#31-packagesui-partonui)
32. [parton-static](#32-parton-static)

---

## 1. Conventions

- **Slice:** a type with a `#[slice(name = ..., depends(...), allow(...))]`
  impl. Handlers take `self: Arc<Self>` plus any sandwich handler parameter
  (`Loaf`, `Dep<S>`, `Context<T>`, a `FromCall` type such as `Db`,
  `TemporalClient`, `Authz`, `SystemDb`, `Metrics`), and for an
  `Event<T, A>` the shared args `Arc<A>` and the previous value `T`.
- **Event:** `Event<T, A>` is a waterfall (each handler returns the next
  `T`); `Signal<A>` is a notification. A custom key only runs once some
  loaded slice lists it in `allow(...)`. Each key below is given as
  `CONST` = `"name"`: type.
- **Lifecycle:** `INITIALIZE` and `READY` run handlers in dependency order;
  `SHUTDOWN` runs them in **reverse** dependency order. A runtime handler
  added with `loaf.unshift_signal` runs before every slice's handler of that
  key.
- **Errors:** a bad slice fails into `LoadReport::failures` or returns a
  `sandwich::Error`; no crate panics on bad input. HTTP handlers answer with
  `parton_axum::HttpError` (§4.4) or their own JSON bodies.
- **Locks:** every `std::sync::Mutex` / `RwLock` guard is taken and dropped
  without an `.await` in between; poisoned locks are recovered with
  `into_inner`.
- "The system" means `PartonContext::system()` (`override_ = true`, user and
  role id `-1`), which skips permission checks and runs on the connecting
  database role, outside row-level security.

---

## 2. Architecture

### 2.1 How the slices compose

An application is one `Jam` listing slice values. The infrastructure slices
own a resource and expose events that other slices extend:

| Slice (crate) | Owns | Extended through |
| --- | --- | --- |
| `SeaOrmSlice` (`parton-sea-orm`) | the SeaORM connection | `DB_CONNECTED`, `DB_SCHEMA`, `DB_READY` |
| `AxumSlice` (`parton-axum`) | the HTTP listener, router, sessions | `HTTP_ROUTES`, `HTTP_LAYERS`, `HTTP_SERVING` |
| `OAuthSlice` (`parton-axum-oauth`) | the OpenID provider metadata and JWKS | `OAUTH_LOGIN` |
| `TemporalSlice` (`parton-temporal`) | the Temporal client and workers | `TEMPORAL_WORKER`, `TEMPORAL_SCHEDULES`, … |
| `GqlizeSlice` (`parton-gqlize`) | gqlize executors | builder closures |
| `SpiceDbSlice` (`parton-spicedb`) | the SpiceDB connection and schema | `SPICEDB_SCHEMA`, `SPICEDB_READY` |

The ported parton modules sit on top: `parton-core` (types and the
`CONTEXT_CREATE` / `ROLES` events, no slice of substance), `parton-data`
(`DataSlice`: core tables, `DATA_MODELS`, the context waterfall),
`parton-spicedb` (authorization), `parton-temporalize` (model operations as
Temporal activities), `parton-workflows` (system-only core mutations and the
workflow mutation plugin), `parton-graphql` (`/graphql.api`),
`parton-gqljdt` (`/gqljdt.api`), `parton-items`, `parton-files`, and the
small modules (`parton-event-log`, `parton-migrate`, `parton-cors`,
`parton-healthz`, `parton-metrics`, `parton-cli`).

HTTP handlers reach slices through `parton_axum::Inject<T: FromCall<()>>`
(any sandwich handler parameter as an axum extractor). Cross-slice access
over HTTP goes through `Inject`; there is no other service locator.

### 2.2 Crate dependency rules

From AGENTS.md, and as the `[dependencies]` sections stand:

- The infrastructure crates (`parton-sea-orm`, `parton-axum`,
  `parton-temporal`, `parton-cli`, `parton-healthz`, `parton-core`) depend on
  no other parton crate.
- `parton-axum-oauth` → `parton-axum` (it extends the axum slice:
  `depends(AxumSlice)`, `HTTP_ROUTES`, `HttpError`, `Session`).
- `parton-gqlize` → `parton-sea-orm`, `parton-axum` (and gqlize-rs).
- `parton-cors`, `parton-metrics`, `parton-static` → `parton-axum`. `parton-event-log`,
  `parton-migrate` → `parton-sea-orm` (`parton-migrate` also uses ormize's
  adapter interface through gqlize).
- Ported modules may depend on `parton-core` and `parton-data`; the rest
  build on the slices they extend and on each other in the order
  temporalize → workflows → graphql → gqljdt → items:

| Crate | parton dependencies |
| --- | --- |
| `parton-data` | core, sea-orm (+ gqlize) |
| `parton-spicedb` | core, data, sea-orm (+ gqlize) |
| `parton-temporalize` | core, data, spicedb, sea-orm, temporal (+ temporalize, gqlize) |
| `parton-workflows` | core, data, sea-orm, spicedb, temporal, temporalize, axum-oauth (+ gqlize) |
| `parton-graphql` | core (`axum` feature), data, sea-orm, axum, axum-oauth, gqlize, spicedb, temporalize, workflows |
| `parton-gqljdt` | core (`axum`), axum, gqlize (+ graphql-jtd) |
| `parton-items` | core, data, sea-orm (`postgres`), spicedb, graphql, temporalize, workflows (+ gqlize) |
| `parton-files` | core (`axum`), data, sea-orm (`postgres`), axum, spicedb |
| `parton-authz` | core, data, sea-orm (`postgres`), spicedb, cli (+ gqlize, serde_norway) |
| `parton-email` | core, data, sea-orm, temporal (+ gqlize) |
| `parton-auth-local` | core (`axum`), data, sea-orm, axum, axum-oauth, temporal, temporalize, workflows, graphql, email (+ gqlize) |

- gqlize/ormize/temporalize behaviour is fixed upstream and the `rev`
  bumped; `parton-sea-orm` depends on none of them.

### 2.3 Slice names and `depends`

| Slice | Name | `depends` | `allow` |
| --- | --- | --- | --- |
| `SeaOrmSlice` | `sea-orm` | — | `DB_CONNECTED`, `DB_SCHEMA`, `DB_READY` |
| `AxumSlice` | `axum` | — | `HTTP_ROUTES`, `HTTP_LAYERS`, `HTTP_SERVING` |
| `OAuthSlice` | `axum-oauth` | `AxumSlice` | `OAUTH_LOGIN` |
| `TemporalSlice` | `temporal` | — | `TEMPORAL_CONNECTED`, `TEMPORAL_WORKER`, `TEMPORAL_WORKERS_STARTED`, `TEMPORAL_SCHEDULES` |
| `GqlizeSlice` | `gqlize` | `SeaOrmSlice`, `AxumSlice` | — |
| `CoreSlice` | `core` | — | `CONTEXT_CREATE`, `ROLES` |
| `DataSlice` | `data` | `SeaOrmSlice` | `DATA_MODELS`, `CONTEXT_CREATE`, `ROLES` |
| `RoleUpsertSlice` | `core-role-upsert` | `DataSlice` | — |
| `FieldHashSlice` | `core-field-hash` | `DataSlice` | — |
| `SpiceDbSlice` | `spicedb` | — | `SPICEDB_SCHEMA`, `SPICEDB_READY` |
| `MaterializerSlice` | `spicedb-materializer` | `SeaOrmSlice`, `SpiceDbSlice` | — |
| `PartonAuthzSlice` | `parton-authz` | — | — |
| `TemporalizeSlice` | `temporalize` | `SeaOrmSlice`, `DataSlice` | `TEMPORALIZE_REQUEST` |
| `WorkflowsSlice` | `parton-workflows` | `TemporalizeSlice` | `OAUTH_LOGIN` |
| `WorkflowMutationsSlice` | `workflow-mutations` | `TemporalizeSlice` | — |
| `ModelSchemaSlice` | `parton-graphql-schema` | — | — |
| `ContextSlice` (`ContextSlice::new()`) | `parton-context` | `DataSlice` | `GRAPHQL_OPTIONS` |
| `GqljdtSlice` | `gqljdt` | `GqlizeSlice` | — |
| `ItemsSlice` | `items` | `DataSlice` | `ITEM_PROCESS` |
| `AuthzFileSlice` | `authz-file` | `DataSlice`, `SpiceDbSlice` | — |
| `FilesSlice` | `files` | `SeaOrmSlice` | — |
| `EventLogSlice` | `event-log` | `SeaOrmSlice` | — |
| `MigrateSlice` | `migrate` | `SeaOrmSlice` | — |
| `CorsSlice` | `cors` | `AxumSlice` | `CORS_CONFIGURE` |
| `HealthzSlice` | `healthz` | — | `HEALTHZ_CHECK` |
| `MetricsSlice` | `metrics` | `AxumSlice` | `METRICS_REGISTRY` |
| `CliSlice` | `cli` | — | `CLI_CONFIGURE`, `CLI_RUN` |
| `EmailSlice` | `email` | `DataSlice` | — |
| `AuthLocalSlice` | `auth-local` | `DataSlice`, `AxumSlice`; on `HTTP_LAYERS` optionally after `parton-context` | — |

A slice whose handlers use another slice it does not `depends` on finds it
at call time (`loaf.get::<S>()`) and fails with `Error::missing` /
`NotReady` (never a panic) when it is absent. Examples:
`TemporalizeSlice::refresh_roles` needs `SpiceDbSlice` unless
`.permissions(..)` was given; `WorkflowsSlice` needs `TemporalSlice` and
`SpiceDbSlice` for its activities.

### 2.4 Lifecycle ordering

**`LOAD`.** `MigrateSlice` unshifts a `DB_READY` handler labelled
`migrate:up`, so migrations run before any other `DB_READY` handler, and
(with `before_schema` migrations) a `DB_CONNECTED` handler labelled
`migrate:before-schema` (§18).

**`INITIALIZE`** (dependency order):

1. `SeaOrmSlice` connects, stores the connection and emits `DB_CONNECTED`
   (`migrate:before-schema` first), runs the `DB_SCHEMA` waterfall, applies
   the schema per its `SchemaMode`, **then emits `DB_READY` from inside its
   own `INITIALIZE`**. So every `DB_READY`
   handler runs during `SeaOrmSlice`'s initialize: `migrate:up` first, then
   slice handlers in dependency order (`DataSlice`-dependent seeding such as
   `RoleUpsertSlice`, `TemporalizeSlice` building its engine, a non-variant
   `GqlizeSlice` building its executor, `EventLogSlice` writing triggers).
   The schema is collected **before** migrations run; with migrations, use
   `SchemaMode::None`.
2. `AxumSlice` binds its listener (a busy port fails `start()`), connects
   Redis sessions when configured, and unshifts `axum:drain` on `SHUTDOWN`.
3. `TemporalSlice` connects its client, unshifts `temporal:drain`, emits
   `TEMPORAL_CONNECTED`.
4. `SpiceDbSlice` connects, runs `SPICEDB_SCHEMA`, validates it, writes it
   (unless `write_schema(false)` or empty), emits `SPICEDB_READY`.
5. `OAuthSlice` fetches discovery and JWKS; `FilesSlice` ensures its bucket
   (up to 20 tries, 500 ms apart); `HealthzSlice` binds, serves the probes
   and pushes `healthz:drain` to the end of `SHUTDOWN`; `MetricsSlice` builds its registry and emits
   `METRICS_REGISTRY`; `AuthzFileSlice` (which depends on `DataSlice`
   and `SpiceDbSlice`, so it runs after both, and after the `DB_READY`
   seeding) applies the authorization file (roles, site roles, grants,
   copies and their triggers, row policies), so they exist before any
   `READY` handler reads them (§10.13, §23.4).

**`READY`** (dependency order): `AxumSlice` builds the router
(`HTTP_ROUTES`, then `HTTP_LAYERS`, then the session layer) and serves, then
emits `HTTP_SERVING`; `TemporalSlice` runs `TEMPORAL_WORKER` once per task
queue, starts each worker, emits `TEMPORAL_WORKERS_STARTED`, then applies
`TEMPORAL_SCHEDULES`; `MaterializerSlice` creates its index and the
`authz_version` sequence and triggers, compiles its plan and starts its
follower task; `AuthzFileSlice` starts following its copies' queue
(§10.12); `TemporalizeSlice` refreshes every role's permissions from
SpiceDB and starts following SpiceDB's `model` / `model_field` changes;
`ContextSlice` starts following the same changes to rebuild the GraphQL
schemas; a variant `GqlizeSlice` builds one executor per variant (so after
all `DB_READY` seeding); `GqljdtSlice` (which depends on `GqlizeSlice`)
builds its documents and follows gqlize's rebuilds.

**`SHUTDOWN`**: the unshifted runtime handlers run first (the last one
unshifted runs first): `axum:drain` (stop accepting, wait for in-flight
requests up to `shutdown_timeout`, default 30 s, then abort), `temporal:drain`
(stop polling, wait for in-flight tasks up to 30 s per worker, then leave
them); every probe already fails (the loaf is `Stopping`). Then slice handlers
run in reverse dependency order, so dependents shut down while the database,
Temporal client and SpiceDB connection still exist; `SeaOrmSlice` closes the
pool last among its dependents. AGENTS.md requires that axum and temporal
stop taking work before any other slice's `SHUTDOWN`; the tests
`shutdown_drains_the_server_before_dependents_shut_down` and
`shutdown_finishes_activities_before_dependents_shut_down` prove it.

### 2.5 Event index

| Constant | Key | Type | Owner |
| --- | --- | --- | --- |
| `DB_CONNECTED` | `sea-orm:connected` | `Signal` | sea-orm |
| `DB_SCHEMA` | `sea-orm:schema` | `Event<SchemaBuilder>` | sea-orm |
| `DB_READY` | `sea-orm:ready` | `Signal` | sea-orm |
| `HTTP_ROUTES` | `axum:routes` | `Event<Router<Loaf>>` | axum |
| `HTTP_LAYERS` | `axum:layers` | `Event<Router>` | axum |
| `HTTP_SERVING` | `axum:serving` | `Signal<SocketAddr>` | axum |
| `OAUTH_LOGIN` | `axum-oauth:login` | `Event<AuthUser, AuthContext>` | axum-oauth |
| `OAUTH_AUTHENTICATE` | `axum-oauth:authenticate` | `Event<AuthUser, AuthContext>` | axum-oauth |
| `OAUTH_LOGOUT` | `axum-oauth:logout` | `Signal<AuthContext>` | axum-oauth |
| `TEMPORAL_CONNECTED` | `temporal:connected` | `Signal` | temporal |
| `TEMPORAL_WORKER` | `temporal:worker` | `Event<WorkerOptions>` | temporal |
| `TEMPORAL_WORKERS_STARTED` | `temporal:workers-started` | `Signal<Vec<String>>` | temporal |
| `TEMPORAL_SCHEDULES` | `temporal:schedules` | `Event<Vec<ScheduleSpec>>` | temporal |
| `CONTEXT_CREATE` | `core:context:create` | `Event<PartonContext, ContextRequest>` | core |
| `ROLES` | `core:roles` | `Event<Vec<RoleRef>>` | core |
| `DATA_MODELS` | `data:models` | `Event<Models>` | data |
| `SPICEDB_SCHEMA` | `spicedb:schema` | `Event<AuthzSchema>` | spicedb |
| `SPICEDB_READY` | `spicedb:ready` | `Signal` | spicedb |
| `TEMPORALIZE_REQUEST` | `temporalize:request` | `Event<Request, RequestInfo>` | temporalize |
| `GRAPHQL_OPTIONS` | `graphql:options` | `Event<SchemaOptions, RoleRef>` | graphql |
| `ITEM_PROCESS` | `item:process` | `Event<Value, Value>` | items |
| `CORS_CONFIGURE` | `cors:configure` | `Event<CorsOptions>` | cors |
| `HEALTHZ_CHECK` | `healthz:check` | `Event<bool>` (run with `condition`) | healthz |
| `METRICS_REGISTRY` | `metrics:registry` | `Signal<Registry>` | metrics |
| `CLI_CONFIGURE` | `cli:configure` | `Event<Command>` | cli |
| `CLI_RUN` | `cli:run` | `Event<CliOutcome, ArgMatches>` (run with `condition`) | cli |

Runtime handler labels: `axum:drain`, `temporal:drain`, `healthz:drain`
(the last one, pushed; all on `SHUTDOWN`), `migrate:up` (on `DB_READY`) and
`migrate:before-schema` (on `DB_CONNECTED`).

### 2.6 A request's path through a full parton app

For `examples/parton-server` (§23.4):

1. axum receives the request. Layers, outermost first, are those added
   last to `HTTP_LAYERS`; the session layer wraps everything.
2. `ContextSlice`'s layer (§13.2) determines the caller (an outer layer's
   `UserRef`, else the OIDC login, else anonymous), runs `CONTEXT_CREATE`
   for the `Host`, and stores the `PartonContext` in the request
   extensions.
3. `/graphql.api` picks the role's executor (key: the role's hex id);
   gqlize/ormize check the role's `SpiceDbPermission`, run the whole request
   in one transaction as `parton_app` under the ormize `RlsConfig` from
   `parton_data::rls_config` (gqlize opens it from the config alone), and
   hand writes of
   claimed models to the workflow mutation plugin (§12.6).
4. The plugin signs the caller (user id, site id, issued-at and expiry;
   never the role) and runs temporalize's `mutateWorkflow` / `csvWorkflow`;
   the worker verifies, reloads and rebuilds the caller (§11.3) and writes
   as `parton_app` under RLS.
5. Grants go through `parton-workflows` (provisional `authz_*` rows, then
   SpiceDB); the materializer follows SpiceDB's change stream and confirms
   them (§10.6).

---

## 3. parton-sea-orm

**Purpose.** Owns one SeaORM `DatabaseConnection`; other slices register
entities and seed data.

**Events.** `DB_CONNECTED` = `"sea-orm:connected"`: `Signal`, emitted right
after connecting (the connection is already available to `Db` and `db()`),
before `DB_SCHEMA` runs: for what the schema step needs first (a database
extension a column type comes from). `DB_SCHEMA` = `"sea-orm:schema"`: `Event<SchemaBuilder>`
(contributors call `.register(Entity)`; SeaORM orders tables by foreign key,
so contribution order does not matter). `DB_READY` = `"sea-orm:ready"`:
`Signal`, emitted right after the schema is applied, inside `INITIALIZE`.

**Builder.**

| Method | Effect |
| --- | --- |
| `SeaOrmSlice::new(opts: impl Into<ConnectOptions>)` | connect with these options |
| `SeaOrmSlice::from_url(url)` | default pool options, SQL logging off |
| `.schema_mode(SchemaMode)` | `Apply` (default: create every table; fails if one exists), `Sync` (feature `schema-sync`: diff and add), `None` (leave the schema; `DB_SCHEMA` still runs) |
| `.connect_timeout(d)` | how long `INITIALIZE` retries a connection reset or dropped while connecting (default 30 s, `DEFAULT_CONNECT_TIMEOUT`; unset: `PARTON_DB_CONNECT_TIMEOUT` when set; `connect_timeout_value()`) |
| `.db()` | the connection, from `DB_CONNECTED` on; `Error::NotReady` before `INITIALIZE` or after `SHUTDOWN` |
| `SeaOrmSlice::from_loaf(&loaf)` | `loaf.get::<SeaOrmSlice>()?.db()`; `Error::missing("sea-orm")` without the slice |

**Handler parameter.** `Db` (`FromCall<A>` for every `A`), derefs to
`DatabaseConnection`. With no connection the call fails and the handler does
not run.

**Behaviour.** `INITIALIZE`: connect (sqlx waits out a refused connection
and a server starting up for the pool's acquire timeout; a connection reset,
aborted, closed early or a broken pipe is retried with backoff, 100 ms
doubling to 2 s, until the connect timeout, then start fails with "still
failing after …" and the last error; anything else fails at once, a TLS or
certificate failure included: sqlx's `Tls` error, or an I/O error whose
chain is a certificate refused or a failed handshake) → store → emit `DB_CONNECTED` →
`DB_SCHEMA` → apply per mode → emit `DB_READY`. `SHUTDOWN`: take and close the connection. A restart
after shutdown reconnects.

**Features.** `sqlite` (default), `postgres`, `mysql` (both with
`runtime-tokio-rustls`), `schema-sync`.

---

## 4. parton-axum

**Purpose.** Runs an axum HTTP server for the jam.

### 4.1 Events

- `HTTP_ROUTES` = `"axum:routes"`: `Event<Router<Loaf>>`. Router state is
  the `Loaf`.
- `HTTP_LAYERS` = `"axum:layers"`: `Event<Router>`, after the `Loaf` is
  attached as state; layers apply to every route. **The first slice in the
  chain is the innermost layer.**
- `HTTP_SERVING` = `"axum:serving"`: `Signal<SocketAddr>`.

### 4.2 Builder

| Method | Effect |
| --- | --- |
| `AxumSlice::bind(addr)` | bound during each `INITIALIZE` (port `0` picks one; see `local_addr()`) |
| `AxumSlice::from_listener(std::net::TcpListener)` | used once; a restart fails `NotReady` |
| `.sessions(store)` / `.sessions_with(store, configure)` | tower-sessions with any `SessionStore + Clone` |
| `.redis_sessions(url)` / `.redis_sessions_with(url, configure)` | feature `redis`: a `fred` pool (4 connections, exponential reconnect), connected in `INITIALIZE` with a 10 s timeout (unreachable Redis fails `start()`), closed on `SHUTDOWN` |
| `.sessions_from_env()` / `.sessions_from(Option<url>)` | Redis at `REDIS_URL` when it is set and not empty, else `MemoryStore` (warning logged). A URL without the `redis` feature fails `start()` instead of falling back to memory |
| `.sessions_from_env_with(SessionCookie)` / `.sessions_from_with(Option<url>, SessionCookie)` | the same, with cookie options applied to whichever store is picked (`SessionCookie::default().secure(false)` for plain `http`; default `Secure` on) |
| `.compression(bool)` / `.compression_skip(content_type)` | off by default. On: tower-http gzip and brotli as `Accept-Encoding` asks, outermost (around the session layer). Not compressed: `COMPRESSION_SKIP` prefixes (`application/zip`, gzip, 7z, rar, bzip2, xz, zstd, `application/pdf`, `application/octet-stream`, `video/`, `audio/`, `font/woff`), images except SVG, `text/event-stream`, gRPC, bodies under 32 bytes, responses with a `Content-Encoding`; `compression_skip` adds a prefix (and turns it on) |
| `.shutdown_timeout(Duration)` | default `DEFAULT_SHUTDOWN_TIMEOUT` = 30 s |
| `.local_addr()`, `.is_serving()`, `.sessions_enabled()`, `.stop()` | inspection; `stop()` is idempotent |
| `build_router(&loaf)` | the app as `READY` builds it, without serving (for `oneshot` tests) |

The server is served with `into_make_service_with_connect_info::<SocketAddr>()`,
so requests carry the peer address as `ConnectInfo<SocketAddr>` (absent in
`oneshot` tests unless inserted).

### 4.3 Sessions

`default_session_layer(store)` (also `DEFAULT_SESSION_COOKIE` =
`"parton.sid"`): cookie `parton.sid`, `HttpOnly` and `Secure`
(tower-sessions defaults), **`SameSite=Lax`**, expiry
`OnInactivity(24 h)`. `Strict` is avoided because it drops the cookie on the
identity provider's redirect back to the login callback. Over plain `http`,
apps use `sessions_with(store, |l| l.with_secure(false))`. The session layer
wraps every route and every `HTTP_LAYERS` middleware; a Redis store is only
applied once connected.

### 4.4 `HttpError` and `Inject`

- `HttpError::{new, bad_request, not_found, internal}`; `From<sandwich::Error>`
  maps `SliceNotFound` / `NotReady` to `503`, anything else to `500`.
- `IntoResponse`: a 5xx is logged (`tracing::error!`) and answered with only
  the canonical status text; a 4xx carries its message.
- `Inject<T>` (`T: FromCall<()>`, state with `Loaf: FromRef<S>`): rejection
  `InjectRejection`, answered like `HttpError` for the same error (503 / 500).

### 4.5 Shutdown

`INITIALIZE` unshifts `axum:drain` on `SHUTDOWN` once (guarded by an
`AtomicBool`; it holds a `Weak` to the slice). It sends the graceful-stop
signal and waits up to `shutdown_timeout`, then aborts the task with a
warning. The slice's own `SHUTDOWN` handler calls `stop()` again (in case the
drain was removed) and closes the session store.

---

## 5. parton-axum-oauth

**Purpose.** OpenID Connect for the axum slice: bearer-token validation for
APIs and a browser login (authorization code + PKCE) kept in the axum
slice's server-side session (or a custom `SessionBackend`). Depends on
`AxumSlice`. One provider (`OAuthSlice::new`) or one per request
(`OAuthSlice::with_resolver`, multi-tenant).

### 5.1 Events

Each event's args are an `AuthContext`: the request (`method`, `uri`,
`headers`, a copy of its `extensions`), the `client` the caller was
authenticated with (`ClientConfig`; `None` for a `BearerVerifier`'s user)
and the `session` (`Option<Arc<dyn SessionHandle>>`; `None` for a bearer
token), with `session_id()` and `tenant()`. `AuthContext::new(parts,
client, session)` and `AuthContext::detached()` (no request) build one
outside a request. Its `Debug` shows no header and no secret.

`OAUTH_LOGIN` = `"axum-oauth:login"`: `Event<AuthUser, AuthContext>`, after
a browser login is verified and before the session is created; the context
has the address's client and the session being logged in (values a
handler sets in it survive the id's replacement). A handler can record or
adjust the user, or keep its own values in the session; an error refuses
the login with `403 login refused` (the error is logged at `info`, not
returned) and, when the provider gave a refresh token, revokes it at the
provider (back-channel), so a refused login leaves no provider session.

`OAUTH_AUTHENTICATE` = `"axum-oauth:authenticate"`: `Event<AuthUser,
AuthContext>`, on every authenticated request (bearer or session) before
the extractor returns the user: live checks or enrichment; an error
answers `403 forbidden` (the error is logged at `info`, not returned).
`AuthContext::insert(value)` hands the request's handlers a value: it is
added to the request's extensions once every handler accepted.

`OAUTH_LOGOUT` = `"axum-oauth:logout"`: `Signal<AuthContext>`, at
`{prefix}/logout` after the preflight check and before the session is
deleted, when the session has a user; the context has the session (whole)
and the client it is bound to. A handler's error is logged at `warn`; the
logout goes on.

### 5.2 Builder

| Method | Default | Notes |
| --- | --- | --- |
| `OAuthSlice::new(issuer, client_id)` | — | discovery at `{issuer}/.well-known/openid-configuration` |
| `.client_secret(s)` | none | sent as HTTP Basic (`client_secret_basic`), both parts form-encoded first (RFC 6749 §2.3.1) |
| `.audiences([..])` | `[client_id]` | bearer `aud` must contain one |
| `.any_audience()` | — | do not check `aud` on bearer tokens |
| `.leeway(d)` | 30 s | `exp` / `nbf` skew |
| `.jwks_refresh_interval(d)` | 60 s | minimum time between JWKS refetches |
| `.http_client(c)` | reqwest, 10 s timeout | proxies, CAs |
| `.login(redirect_url)` | off | must be `http(s)`; its path is served as the callback; requires axum sessions or `INITIALIZE` fails |
| `.scopes([..])` | `openid profile email` | `openid` always added |
| `.route_prefix(p)` | `/auth` | trailing `/` trimmed (parton uses `/auth.api`) |
| `.after_login(path)` | `/` | where a login without `return_to` lands |
| `.after_logout(url)` | none | with an `end_session_endpoint`, logout also ends the provider session (`id_token_hint` sent when the session has the ID token) |
| `.session_ttl(d)` | 8 h | login lifetime (absolute) |
| `.idle_timeout(d)` | none | a session unused for `d` ends; activity is recorded at most every `d/4` (1–60 s) |
| `.refresh_tokens(true)` / `.token_refresh(RefreshConfig {margin, backchannel_logout})` | off | keep the provider's access / refresh tokens in the session (server-side only), refresh the access token `margin` (30 s) before it expires (single-flight per session: reload, re-check, refresh, save); a refresh the provider refuses (`400` / `401`) ends the session (logged out elsewhere), a failing provider answers `503`; on logout the refresh token is revoked (`revocation_endpoint`, else a `POST` to `end_session_endpoint`), best effort, when `backchannel_logout` (default) |
| `.lazy_discovery(true)` | off | `INITIALIZE` doesn't fail when the provider is unreachable; requests answer `503` until discovery succeeds |
| `.metadata_ttl(Option<d>)` | 10 min | rediscover after that on next use (the cached one is kept if that fails); `None`: never |
| `.fetch_userinfo(true)` | off | at login, fill missing `name` / `email` / `preferred_username` from `userinfo_endpoint`; its `sub` must match (else `401 login failed`) |
| `.role_extractor(f)` | `default_roles` | `f(claims, access_claims, client_id) -> Vec<String>` |
| `.step_up_acrs([..])` | none | serves `GET {prefix}/step-up?acr=&return_to=` for these `acr` values (§5.5) |
| `.backchannel_end_session(true)` | off | back-channel logout (at logout, and for a refused login) posts the refresh token to the `end_session_endpoint` (ending the provider's whole session, as Keycloak's does) instead of the `revocation_endpoint`; the revocation endpoint when there is no end-session one |
| `.step_up_leeway(d)` | `.leeway` | how much earlier than the step-up's start its `auth_time` may be and still be fresh; `Duration::ZERO`: at or after the start |
| `.step_up_failure_returns(true)` | off | a step-up the person gave up on at the provider, or that comes back at another `acr` or without a fresh `auth_time`, redirects to its `return_to` with the session unchanged instead of `401 login failed`; another subject or session is refused either way |
| `.bearer_verifier(v)` | none | a `BearerVerifier` tried before JWT verification: `Ok(Some(user))` accepts, `Ok(None)` falls through, `Err` refuses; **never sees an `HS*` / `none` JWT** (§5.3) |
| `.disable_jwt_bearer()` | — | only the verifier accepts bearer tokens |
| `.session_backend(b)` | axum sessions | a `SessionBackend` (`resolve(parts) -> SessionHandle`) instead of the axum slice's tower-sessions; then the axum slice needs no sessions |
| `.error_formatter(f)` | plain text | renders every rejection and route error from an `OAuthError {status, code, message, www_authenticate}` — the same generic message the default answers (§5.4), never the reason |
| `.allow_get_logout(true)` | off | also a `GET {prefix}/logout`, which still needs the preflight header (§5.5) |
| `.disable_me()` | — | no `GET {prefix}/me` |
| `OAuthSlice::with_resolver(r)` + `.login_path(p)` | — | a `ProviderResolver` gives each request its `ClientConfig {issuer, client_id, client_secret, audiences, redirect_url, scopes, tenant}`; providers are discovered on first use and cached per issuer (256); a session is bound to its issuer and tenant and is accepted only where that client is allowed: `ProviderResolver::session_clients(parts, own)` (default `[own]`, the address's own) decides per request which clients' sessions count; the session is refreshed and logged out with the client it matched, and logins and step-ups always use `resolve`'s |

`session_deadline(handle)` is a read-only liveness check: the session's user and when it stops being live unless used again (the earlier of its end and its last activity plus the idle timeout), recording no activity, for a long-lived request (a stream) checking again and again. `LoginUnavailable(reason)`, returned by an `OAUTH_LOGIN` handler (`Error::handler(..)`), is not a refusal: the login answers `503 unavailable` and the provider's session is left alone.

`verify_token(token)`, `authenticate(headers, session)` and
`authenticate_parts(parts)` are public, for middleware; `prefix()` returns
the route prefix; `start_step_up(parts, acr, return_to)` starts a step-up
from a handler.

**Shared session.** `begin_session(session, user, expires)` /
`begin_session_with(handle, SessionUser)` is what the callback does after
`OAUTH_LOGIN` (cycle the id, store the `SessionUser` under
`SESSION_USER_KEY` = `"parton.oauth.user"`, expiry `AtDateTime(expires)`);
`parton-auth-local` calls it too, on `request_session(loaf, parts)` (the
`OAuthSlice`'s `SessionBackend` when it has one, else the axum session), so
both logins leave the same session whatever keeps it. `SessionUser` has
public `user` and `expires` (`SessionUser::new(user, expires)`); the ID
token, provider tokens, issuer / tenant and the idle clock are private.
`session_user(handle)` reads it.

### 5.3 Token validation

- `INITIALIZE`: discovery must succeed and its `issuer` (trailing `/`
  ignored) must equal the configured issuer; the JWKS must contain at least
  one usable signing key (keys that fail to parse, and `use: enc` keys, are
  skipped). With login on, the provider must have authorization and token
  endpoints. Any failure fails `start()`.
- Allowed algorithms: `RS256/384/512`, `PS256/384/512`, `ES256`, `ES384`,
  `EdDSA`. **`HS*` and `none` are never accepted** (`UnsupportedAlgorithm`):
  a bearer token whose JWT header names `none`, `HS*` (any case), an empty
  or a non-string `alg` is refused before a `BearerVerifier` or anything
  else sees it.
- Key choice: keys whose `kid` matches (all keys when the token has no
  `kid`) and whose type and `alg` fit the token's algorithm. An unknown key
  triggers one JWKS refresh (single-flight, at most once per
  `jwks_refresh_interval`), then a retry.
- Checks: signature, `iss` = the discovered issuer, required `exp`, `iss`,
  `sub`, `aud` per the audiences option, leeway.
- `TokenError`: `Malformed`, `UnsupportedAlgorithm`, `UnknownKey`,
  `Expired`, `Invalid(reason)`.

### 5.4 `AuthUser`, extractors and rejections

`AuthUser { subject, name, email, username (preferred_username), roles,
expires_at, auth_time, acr, source: Bearer | Session, claims }`; roles from `roles`,
`realm_access.roles` and `resource_access.<client_id>.roles`, deduplicated;
`has_role`, `require_role` (403 `requires the \`role\` role`),
`display_name` (name → username → email → sub).

Extractors `AuthUser` and `MaybeAuthUser` read, in order, an
`Authorization` header (must be `Bearer <token>`), else the session user
(only with login enabled and an unexpired `expires`). The result is cached
in the request extensions. `AuthRejection`:

| Variant | Status | Body / header |
| --- | --- | --- |
| `Missing` | 401 | `authentication required`, `WWW-Authenticate: Bearer` |
| `Invalid(_)` | 401 | **`invalid token`** only (reason logged at `debug`), `WWW-Authenticate: Bearer error="invalid_token"` |
| `BadHeader` | 400 | header format message |
| `Forbidden(_)` | 403 | **`forbidden`** only (`OAUTH_AUTHENTICATE` or a verifier / resolver refused; reason logged) |
| `Unavailable` | 503 | no `OAuthSlice`, provider not connected, or session store error |
| `Custom{..}` | any | already rendered by the `error_formatter` |

With an `error_formatter`, each of these (and every route error) is
rendered by it from an `OAuthError` carrying the same status and generic
message and a code (`unauthenticated`, `invalid_token`,
`bad_authorization_header`, `forbidden`, `unavailable`, `login_failed`,
`login_refused`, `bad_request`, `unsupported_media_type`, ...): it cannot
learn why a token or a login failed.

`MaybeAuthUser` is `None` without credentials but still rejects an invalid
bearer token.

### 5.5 Routes (`{prefix}` = `route_prefix`)

| Route | When | Behaviour |
| --- | --- | --- |
| `GET {prefix}/me` | unless `disable_me` | the caller as a `PublicUser` (`subject, name, email, username, roles, expires_at, auth_time, acr, source`; no `claims`: no raw protocol claims or tokens reach the browser) |
| `GET {prefix}/login?return_to=` (`returnTo` also read) | login on | adds a `Flow {state, nonce, verifier, return_to, created, step_up_acr}` to the pending flows under session key `parton.oauth.flow` (at most 4, so several tabs can log in at once; expired ones dropped; state/nonce 24 random bytes, verifier 32, base64url) and redirects to the authorization endpoint with `response_type=code`, `client_id`, `redirect_uri`, `scope`, `state`, `nonce`, `code_challenge` (S256), `code_challenge_method=S256` |
| `GET <redirect path>` | login on | the callback (below) |
| `GET {prefix}/step-up?acr=&return_to=` | `step_up_acrs` set | `acr` must be listed (else `400`) and the caller signed in for this issuer / tenant (else `401`); a login with `max_age=0` and `acr_values=acr`. Its callback needs the same `sub`, `acr` = the requested one and an `auth_time` not before the flow started (each else `401 login failed`, or with `step_up_failure_returns` a redirect to `return_to` for the `acr`, `auth_time` and provider-`error` cases), then gives the session a **new id** (`cycle_id()`, as at login) and updates it (`auth_time`, `acr`, ID token, tokens) |
| `POST {prefix}/logout` | login on | **`POST` only** (a `GET` is `405`: with `SameSite=Lax` the cookie goes with any site's top-level `GET`, so a link or an image could log users out; `allow_get_logout` adds a `GET` held to the same header rule), and only as `application/json` or with a non-empty `X-Requested-With` / `GraphQL-Require-Preflight` header (`is_preflighted_post`; else `415`, before anything is read or deleted: an HTML form from another site sends neither). Then `OAUTH_LOGOUT` (when the session has a user), `session.flush()` (deletes it from the store), the refresh token revoked at the provider (with token refresh and `backchannel_logout`), both at the provider of the client the session is bound to (`session_clients`, else the address's), and where to go next: the provider's end-session URL with `client_id`, `post_logout_redirect_uri` and `id_token_hint` (if `after_logout` and the endpoint exist), else `after_logout`, else `/`; as `200 {"redirect": url}` when the request accepts `application/json` (the page then navigates there: RP-initiated logout), else `303` to it. `end_session(session, headers, location)` / `end_session_with(handle, ..)` is the same, shared with `parton-auth-local` |

`return_to` is accepted only if it is `/`, or `/` followed by a character
that is neither `/` nor `\`, made of printable ASCII only (no space, tab,
newline, CR or other control character, which browsers strip from a
`Location`, turning `/\t/evil` into `//evil`; no non-ASCII lookalike such
as `／`), with no `\` anywhere; and the same holds after each round of
percent-decoding (until it stops changing; a fourth layer is refused),
where only an encoded space and non-ASCII letters or digits are allowed
beyond printable ASCII (`/%2Fevil`, `/%5Cevil`, `/%09/evil` are refused;
`/Zo%C3%AB` is accepted). Otherwise `after_login` is used (no open
redirect). `safe_return_to` / `is_safe_return_to` are public, for other
slices that redirect to a path from input.

Callback steps: the flow matching `state` (compared in constant time) is
**removed** from the session first (single use; an unknown or missing
`state` drops every pending flow); no pending flow → 400; provider `error`
→ 401 `login failed` (the provider's value is logged at `info`, never
echoed); state mismatch → 400; flow older than 10 minutes → 400; no code → 400; code
exchange (form POST with `code_verifier`, Basic auth when confidential;
unreachable → 502, refused → 401 `login failed`, bad body → 502); no ID
token → 502; ID token verified with `aud = client_id`, `nonce` must match,
`azp` if present must be the client id, and present when `aud` has several
(each failure → 401 `login failed`, reason logged at `warn`); roles also
taken from the access token when it verifies against the cached keys;
userinfo (when on); `expires_at = now + session_ttl`; `OAUTH_LOGIN`
waterfall; `begin_session_with`: **`cycle_id()`** (new session id at login,
against fixation), store the `SessionUser` (with the ID token, the issuer
and tenant, and the provider tokens with token refresh) under
`parton.oauth.user`, session expiry `AtDateTime(expires)`; redirect to
`return_to`. Session store failures answer 503 `sessions are unavailable`.

---

## 6. parton-temporal

**Purpose.** Owns a Temporal client and runs workers.

### 6.1 Events

- `TEMPORAL_CONNECTED` = `"temporal:connected"`: `Signal`, inside
  `INITIALIZE`.
- `TEMPORAL_WORKER` = `"temporal:worker"`: `Event<WorkerOptions>`, once per
  task queue; handlers check `opts.task_queue` and register workflows and
  activities.
- `TEMPORAL_WORKERS_STARTED` = `"temporal:workers-started"`:
  `Signal<Vec<String>>`.
- `TEMPORAL_SCHEDULES` = `"temporal:schedules"`: `Event<Vec<ScheduleSpec>>`
  on `READY` after the workers start.
- `TEMPORAL_QUEUES` = `"temporal:queues"`: `Event<Vec<String>>` on `READY`
  before the workers start: each slice adds the activity queues it serves
  (only run with a queue set other than `Listed`, §6.3).
- `WORKFLOW_QUEUE` = `"parton.workflows"`; `workflow_queue(&loaf)`: the
  jam's `TemporalSlice` workflow queue (that default without one).
- `TEMPORAL_AWAITED` = `"temporal:awaited"`: `Event<Vec<String>>` on
  `READY` after the workers start: each slice adds the queues a request of
  it starts work on and waits for (temporalize: the functions' queues;
  parton-workflows: `parton.core`); the workflow queue is added for it.
- `QUEUES_ENV` = `"PARTON_TEMPORAL_QUEUES"`, `WORKER_THREADS_ENV` =
  `"PARTON_TEMPORAL_WORKER_THREADS"`, `CALL_TIMEOUT_ENV` =
  `"PARTON_TEMPORAL_CALL_TIMEOUT"` (`parse_duration`: `30`, `30s`,
  `500ms`, `2m`), `DEFAULT_CALL_TIMEOUT` = 30 s; `call_timeout(&loaf)`: the
  jam's slice's (that default without one).
- `bounded_start(opts, timeout)`: the start options with the execution
  timeout `timeout`; `timed_out(&WorkflowGetResultError)`: the execution
  timeout or a timeout in the failure chain; `NO_WORKER`: what the caller
  is told then.

### 6.2 Builder

| Method | Effect |
| --- | --- |
| `TemporalSlice::new(ConnectionOptions, ClientOptions)` | explicit |
| `TemporalSlice::connect(address, namespace)` | `http://` added when no scheme; only URL errors fail here |
| `TemporalSlice::from_env()` | Temporal's config loading: `TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE`, `TEMPORAL_API_KEY`, `TEMPORAL_TLS_*`, `TEMPORAL_PROFILE`, `temporal.toml`; default `localhost:7233` / `default` |
| `.worker(queue)` | a listed queue: always polled (when the set matches it); nothing registered on it fails `READY` |
| `.workflow_queue(q)` | every parton workflow's queue (default `WORKFLOW_QUEUE`) |
| `.poll(QueueSet)` | `Listed` (default: only `.worker` queues; none → client only), `All` (also the workflow queue and every `TEMPORAL_QUEUES` queue), `Only(patterns)` (of those, the matching ones: a name, `prefix*`, `*`; `!pattern` excludes), `None` (nothing: an API-only process) |
| `.poll_from_env()` | `QueueSet::from_env()` (`PARTON_TEMPORAL_QUEUES`: unset / `all` / `*` → `All`, `listed` → `Listed`, `none` → `None`, else comma-separated patterns), `.worker_threads(PARTON_TEMPORAL_WORKER_THREADS)` and `.call_timeout(PARTON_TEMPORAL_CALL_TIMEOUT)` when set |
| `.connect_timeout(d)` | how long `INITIALIZE` retries a transient connection failure (default 30 s, `DEFAULT_CONNECT_TIMEOUT`; unset: `PARTON_TEMPORAL_CONNECT_TIMEOUT` when set; `connect_timeout_value()`): no TCP connection (refused, reset, dropped mid-handshake, DNS), `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `ABORTED`, or `UNKNOWN` / `CANCELLED` / `INTERNAL` caused by the transport (a broken pipe); backoff 100 ms doubling to 2 s, each attempt cut off at the deadline; after it start fails with "still failing after …" and the last error; anything else (a bad address, bad credentials, and a TLS or certificate failure anywhere in the error's source chain: a certificate refused, a handshake failed on garbage, TLS asked of a client without it) fails at once |
| `.call_timeout(d)` | how long a request waits for a workflow or function it starts (default 30 s; `call_timeout_value()`) |
| `.worker_threads(n)` | blocking threads the workers share (default 1, at least 1); queues dealt out in turn |
| `.shutdown_timeout(d)` | default 30 s, for all workers together |
| `.client()`, `client_from_loaf`, `.task_queues()`, `.workflow_queue_name()`, `.queue_set()`, `.queues_to_poll(&loaf)`, `.running_workers()`, `.running_threads()`, `.stop_workers()` | |

Handler parameter `TemporalClient` (`FromCall`), derefs to `Client`.

### 6.3 Workers

**Queues.** Every parton workflow runs on the workflow queue; activities on
activity queues of their own (`parton.<Model>`, `parton.functions`,
`parton.core`, `parton.email`, an app's own), named in each workflow's input
(`activity_queue`) or temporalize's request (`activityQueue`) and scheduled
with `ActivityOptions::task_queue`. A slice registers its workflows when
`opts.task_queue == workflow_queue(&loaf)` and its activities on its
activity queue; the SDK polls only the task types a worker has
registrations for. `queues_to_poll`: the listed queues the set matches,
then (set not `Listed`) the workflow queue and the `TEMPORAL_QUEUES`
queues it matches, each once. A contributed queue with nothing registered
here is skipped (`At least one workflow or activity must be registered`);
a listed one fails `READY`. Work on a queue no process polls waits on the
server; a request waiting on it fails after the call timeout (below).

**Warnings** (`queue_warnings`, logged on `READY`): each
`PARTON_TEMPORAL_QUEUES` pattern (an exclusion too) that matches no
candidate queue; a process that polls no queue; and one that polls none of
the queues its requests wait on (`TEMPORAL_AWAITED`), each unless the set
is `None` (an explicitly API-only process, logged at info). The process
still starts: another process may poll them.

**Waiting.** A workflow a request starts and waits for (temporalize's
`call_function`, parton-workflows' `grant` / `assignRole` /
`provisionUser`, parton-auth-local's `setPassword`) has the call timeout as
its execution timeout (`bounded_start`): when no worker runs it in time the
server closes it and the request fails with `NO_WORKER` (temporalize's
`ErrorType::Unavailable` / `OUT_OF_TIME` for a function), and it never runs
afterwards. temporalize also bounds a function's activity by what is left
of that timeout and refuses to commit past the activity's deadline, so a
caller told it failed never finds it done.

Temporal workers are `!Send`. They run on `worker_threads` blocking
threads (`tokio::task::spawn_blocking`, each driving its workers with
`Handle::current().block_on` and `join_all`), against one SDK `Runtime` per
slice (created from the current tokio runtime on first use) and the
slice's one client (one connection). Activities run as tokio tasks on the
runtime, so one thread carries any number of workers; workflow code is the
only work on it. `spawn_workers` waits until each worker is created, so bad
options fail `READY` (the workers already made are stopped); later errors
end that worker and are logged. The runtime must be multi-threaded.

**Cost** (`tests/cost.rs`, a workflow queue and 20 activity queues in one
process): one connection to Temporal either way; with the default one
worker thread the process grows by 22 OS threads (the shared worker thread;
the rest are the tokio runtime's and the SDK's, the same for any number of
queues), with a thread per worker by 43. Each worker long-polls with the
SDK's default pollers (5 per task type it serves) over that connection.

`INITIALIZE` unshifts `temporal:drain` once; it calls `stop_workers()`:
signal every worker to stop polling at once, wait up to `shutdown_timeout`
in all, leave a slow worker to finish (warning), return the first worker
error after stopping all. The slice's own `SHUTDOWN` stops workers again and drops the
client.

### 6.4 Schedules (cron)

`ScheduleSpec { id, cron, workflow_type, task_queue, input: Value, enabled:
bool }`; `ScheduleSpec::new(..)`, `.input(v)`, `.enabled(bool)` (default
`true`), `ScheduleSpec::removed(id)` (disabled, only the id), `.validate()`
(no empty field; a disabled spec needs only its id), `.trigger()`,
`.action()` (no input when `Null`), `.create_options()` (overlap policy
**skip**). `apply_schedules(client, specs)` first checks all specs (valid,
no duplicate id; otherwise nothing is applied), then creates each enabled
one, updating spec/action/overlap on `AlreadyExists`, and **deletes each
disabled one** (`NotFound` is fine), tries all and returns the first error.
A schedule a slice stops returning is left alone (it keeps running): turn
one off by returning it disabled, so the next start of any replica deletes
it. There is no `parton-cron` crate: cron is Temporal
schedules.

### 6.5 Changing a workflow with runs in flight

A deploy replaces the workflow code under every run still open. A worker
that picks one up replays its history through the new code, and the code
must issue the same commands (activities, timers, child workflows,
markers), in the same order, with the same types, as the history
recorded. If it doesn't, the run fails with a non-determinism error and
stays stuck until a fixed worker replays it.

**Replay tests.** Every crate that registers workflows commits one history
per workflow and main branch (`tests/histories/<workflow>-<case>.json`)
and replays them offline in `tests/replay.rs`
(`parton_temporal::replay::Replay`, feature `replay`; no server, part of
`cargo test`). A replay fails on a non-deterministic history, a workflow
task failure, a registered workflow with no history, and a history of an
unregistered workflow. Each crate registers through one function generic
over `parton_temporal::WorkflowRegistry` (`register_workflows`), called by
both its `TEMPORAL_WORKER` handler and its replay test, so the two can't
drift. temporalize's generic workflows are listed in the test and pinned
to temporalize's own registration (`Replay::expect_types_of`).

| Crate | Workflows | Histories recorded by |
|---|---|---|
| parton-temporal | `steps` (the helper's own test) | `tests/replay.rs` `records_the_steps_history` |
| parton-email | `sendEmail`, `sweepEmails` | `tests/email.rs` `queued_emails_go_out_through_the_workflow` |
| parton-workflows | `grantWorkflow`, `assignRoleWorkflow`, `provisionUserWorkflow`, `syncStructureWorkflow` | `tests/stack.rs` |
| parton-auth-local | `setPassword` | `tests/auth_local.rs` `set_password_is_a_system_only_workflow` |
| parton-temporalize | temporalize's 12 generic workflows and `functionWorkflow` | `tests/temporalize.rs` `records_every_generic_workflow` |

**What is safe** for runs in flight:

- Changing an activity's implementation, or its options (timeouts,
  retries, queue). The history records only that the activity was
  scheduled and what it returned.
- Changing code after the last command, or code paths no recorded run
  has reached, when no open run can reach them either.
- Adding a workflow type, or a field to an input or output that
  deserializes with a default (`#[serde(default)]`).

**What breaks them:** adding, removing or reordering an activity, timer
or child workflow before a point a run has passed; changing an activity's
type (name) or a timer's duration source; branching on anything other
than workflow state, inputs and recorded results (the wall clock,
randomness, the environment, a database read outside an activity).

**Such a change** needs one of the following:

1. *A patch marker.* Branch on `ctx.patched("<change-id>")`: true for new
   runs (the marker is recorded), false for runs already past that point.
   Keep both branches until no open run predates the patch. Then replace
   `patched` with `ctx.deprecate_patch("<change-id>")` for a deploy. Then
   drop the old branch.
2. *A new workflow type.* Register `fooV2` next to `foo`, start new runs on
   `fooV2`, and remove `foo` once its last run has closed (the workflows'
   execution timeouts bound how long that takes). Prefer this for a large
   rewrite.
3. *Letting the runs finish.* Drain the workflow queue first, deploy
   after. This only works for short workflows on a queue you can stop.

**Recording.** `PARTON_RECORD_HISTORIES=<dir>` makes the recording tests
above write the history of every closed workflow that ran on the test's
own task queue(s) to `<dir>/<workflowType>-<workflowId>.json`
(`parton_temporal::replay::record_from_env(client, task_queues)`).
Recording is refused unless `TEMPORAL_NAMESPACE` explicitly names the
client's namespace. A fallback to `default` on a shared server is never
accepted, so other projects' histories can't land in `tests/histories`.
Register workflows only through the crate's `register_workflows`: a
direct `opts.register_workflow::<X>()` bypasses the replay test's drift
check. Run the recording tests on the stack, which gives each run a
namespace of its own, with the directory inside the checkout:

```text
PARTON_DOCKER_EXTRA="-e PARTON_RECORD_HISTORIES=$PWD/.histories-rec" \
  test-support/spicedb-stack.sh -p parton-auth-local --test auth_local set_password_is_a_system_only_workflow
```

(parton-email's also needs `MAILHOG_SMTP` / `MAILHOG_API` for a MailHog of
your own.) Keep a few histories per workflow that cover its branches,
named `<workflow>-<case>.json`, and check them for secrets before you
commit them. Regenerate a crate's histories **only** for a deliberate,
incompatible change, made with one of the three ways above. A replay test
that fails for any other reason means the change would break production
runs.

---

## 7. parton-gqlize

**Purpose.** Serves gqlize-rs (over ormize-rs) through the SeaORM and axum
slices: entity registration, HTTP, uploads, GraphiQL, websocket. Re-exports
`gqlize` (and through it `gqlize::ormize`).

### 7.1 Builder

| Method | Effect |
| --- | --- |
| `GqlizeSlice::new(models) -> Result<_, DefinitionError>` | registry derived now |
| `GqlizeSlice::deferred(|loaf| async { Models })` | models computed on `DB_SCHEMA` |
| `.variants(|loaf| async { Vec<(key, SchemaOptions)> })` | one schema + executor per key, built on `READY`; the slice's own `options` are then unused |
| `.select(|parts| Option<key>)` | picks a request's variant |
| `.options(SchemaOptions)` | permission, extensions, CSV limits |
| `.path(p)` | default `/graphql` |
| `.graphiql(bool)` | default off |
| `.on_scope_miss(ScopeMiss)` | default `Silent` |
| `.context(|parts| Value)` | the GraphQL context per request (default none) |
| `.rls(RlsConfig)` | ormize Postgres RLS: every request runs in one transaction with the config's role and settings (Postgres; gqlize activates it from the config alone, whatever the models' `rls` options say) |
| `.ws_origins([..])` | extra origins allowed to open the websocket |
| `.rebuild_variants(loaf).await` | build every variant again and swap the map in; requests keep the executor they picked; rebuilds are serialized; no-op without variants |
| `.rebuilt()` | a `watch::Receiver<u64>` that moves on every variant build |
| `.registry()`, `.executor()`, `.executor_for(parts)`, `.sdls()`, `.execute(req)` | |

### 7.2 Lifecycle

`DB_SCHEMA`: (deferred) build the registry, then register every model's
entity and each `belongsToMany` join entity (deduplicated by table).
`DB_READY`: without variants, build the single executor. `READY`: with
variants, build each (`rebuild_variants`), and again whenever
`rebuild_variants` is called (parton-graphql does after a grant and on
SpiceDB changes). Without a match (`select` → `None`, or unknown key),
requests are refused with **403** `No GraphQL schema for this caller.`; not
yet built → 503.

### 7.3 HTTP wire format (on `path`, `GET` and `POST`)

- `GET` with `Upgrade: websocket` → the websocket (§7.4).
- `GET` without `query` and `Accept: text/html` and `graphiql(true)` → the
  GraphiQL page (graphiql 3.8.3, react 18.3.1 from unpkg).
- `GET ?query=&variables=&operationName=`: queries only; a mutation
  (respecting `operationName`) → **405** `Can only perform a mutation
  operation from a POST request.`
- `POST application/json` (or `application/graphql-response+json`): body
  ≤ 16 MiB (`413` otherwise); a JSON object, or an array (a **batch** of 1 to
  `MAX_BATCH` = 20 operations, answered as an array in order, sharing one
  context); anything else 400.
- `POST multipart/form-data` (GraphQL multipart request spec):
  `operations` (object; batched operations refused), `map`, files. Requires
  a non-empty `GraphQL-Require-Preflight`, `Apollo-Require-Preflight` or
  `X-Apollo-Operation-Name` header, else **400**. At most 100 files;
  `operations` + `map` ≤ 16 MiB together; each file is read up to the
  largest CSV `max_bytes` of the request's executor plus one byte (so
  ormize reports `CSV_TOO_LARGE`), the rest drained. A file's text replaces
  each mapped `null` (non-UTF-8 as `{"$base64": …}`); a map path that names
  no `null` is 400.
- Any other `POST` content type → **415** `Send the request as
  application/json, or as multipart/form-data for uploads.` (a `text/plain`
  or form body is what a cross-site page can send without a preflight).
- Errors are `{"errors": [{"message": …}]}`; successful bodies are the
  executor's `to_json()`.

### 7.4 Websocket (`graphql-transport-ws`)

- A request with an `Origin` header is accepted only if the origin is in
  `ws_origins` or its host part equals the `Host` header
  (case-insensitive); otherwise **403** before the upgrade. Requests without
  `Origin` (non-browsers) are accepted.
- The subprotocol must be offered, else close `4406`. `connection_init`
  must arrive within 3 s (`4408`), only once (`4429`); `subscribe` before
  ack → `4401`; duplicate id → `4409`; bad message → `4400`; `ping` →
  `pong`; client `complete` aborts that operation. Each subscription sends
  `next` messages then `complete`, or one `error`. The context is computed
  once at upgrade.

---

## 8. parton-core

**Purpose.** Shared types and events; no database, no server. Feature
`axum` makes `PartonContext` an extractor.

### 8.1 Types

- `SYSTEM_ID: i64 = -1`.
- `UserRef { id: i64, user_name ("userName"), email?, role_id? ("roleId") }`.
- `RoleRef { id, name }`; `RoleRef::hex()` = `role_hex(id)`.
- `role_hex(id)`: the hex of the id's **decimal string** (`12` → `"3132"`),
  the TS `createHexString`; used in `/gqljdt.api/<hex>` and as the GraphQL
  variant key.
- `SiteRef { id, name, doc }`, `SiteRoleRef { site_id ("siteId"), role_id
  ("roleId"), default, doc }`.
- `PartonContext { user, role, site, site_role, override_ }` with
  `anonymous()`, `user(UserRef)` (an explicit role set later is kept by the
  waterfall), `system()` (user and role `system` / `-1`, `override_ = true`),
  `create(&loaf, ContextRequest)` (runs `CONTEXT_CREATE`), and `to_json()`:
  `{"user", "role": {id, name}, "site": {id, name}, "siteRole", "override"}`
  (the GraphQL / ormize context).
- `ContextRequest { hostname, site_id }` (`site_id` wins over hostname);
  `ContextRequest::host(h)`.
- `is_override(&Value)`, `user_id(&Value)`.

### 8.2 Events and slice

- `CONTEXT_CREATE` = `"core:context:create"`:
  `Event<PartonContext, ContextRequest>`.
- `ROLES` = `"core:roles"`: `Event<Vec<RoleRef>>`; `roles(&loaf)` runs it
  from an empty list.
- `CoreSlice` (`core`) only allows both events, for apps without
  `DataSlice` (which allows them too).

### 8.3 Extractor (feature `axum`)

`hostname(parts)`: `Host` header (else the URI host), port stripped
(`[::1]:3000` → `::1`), lowercased. `PartonContext: FromRequestParts`
returns a context already in the extensions, else builds one from a
`UserRef` in the extensions (or anonymous) and the hostname, caches it, and
answers **500** without detail if the waterfall fails (logged).

---

## 9. parton-data

**Purpose.** The TS `data` module: core tables, the gqlize model waterfall,
roles and the context waterfall, plus `RoleUpsertSlice`, `FieldHashSlice`
and the RLS helpers.

### 9.1 Tables (`entities`)

| Table | Columns |
| --- | --- |
| `roles` | `id` (pk), `name` (unique), `enabled` |
| `users` | `id`, `user_name` (unique), `subject` (unique, nullable: OIDC `sub`), `email`, `first_name`, `last_name`, `disabled`, `role_id` → roles (`SET NULL`) |
| `sites` | `id`, `name` (unique), `display_name`, `is_default`, `doc` (JSON; `doc.hostnames` array picks the site), `doc_hash` |
| `site_roles` | `id`, `site_id` → sites (cascade), `role_id` → roles (cascade), `is_default`, `doc`, `doc_hash` |
| `configs` | `id`, `kind` (unique), `config` (JSON) |

There are no role documents: what a role may do comes from SpiceDB.

### 9.2 `DataSlice`

- `DATA_MODELS` = `"data:models"`: `Event<Models>`; `models(&loaf)` runs it
  from `Models::new()`. `DataSlice` adds `Role` (hasMany `users`,
  `siteRoles`), `User` (belongsTo `role`; the query class method
  `getCurrentUser`, §9.5), `Site` (hasMany `siteRoles`), `SiteRole`
  (belongsTo `site`, `role`) and `Config` (`data_models` gives the same
  models without `getCurrentUser`).
- **System models.** `SYSTEM_MODELS` = `Role`, `Site`, `SiteRole`
  (`is_system_model(name)`): the deployment's configuration, with the
  SpiceDB relationships that hang off their rows (`site_role:<id>#member`,
  `site:<id>#admin`, `role:<id>#member`'s model grants). Only the system
  writes them (`parton-authz`'s file, `RoleUpsertSlice`, a migration, a
  system-context GraphQL call); no request role ever gets `mutate` on them,
  whatever SpiceDB says (§10.9), `parton-authz` refuses such a grant
  (§10.13) and so does the admin `grant` mutation (§13). A role's schema
  therefore has no create / update / delete for them and no nested writes
  into them (`User.role`); they stay readable as granted. Users join a
  site's roles through `assignRole`. Why: a role or site row made through
  GraphQL has none of the relationships that make it mean anything (no
  model grants, no `site_role`, no site admins); renaming or deleting one
  orphans memberships and the file's next apply recreates the name with a
  new id; and a `SiteRole` cannot even be created from a role's schema
  (its `siteId` / `roleId` are foreign keys, not in the input; the
  belongsTo `site` / `role` inputs only `set` after ormize's not-null check,
  which answers `notNull Violation: SiteRole.siteId cannot be null`).
- `DB_SCHEMA`: registers the five entities. `DB_READY`: keeps the owner
  connection `getCurrentUser` reads with.
- `ROLES`: appends enabled roles from the database, sorted by id.
- `CONTEXT_CREATE` (the handler takes `Db`, `Loaf` and the request):
  1. the system override passes through unchanged;
  2. site: by `request.site_id`, else the site whose `doc.hostnames`
     contains the host (case-insensitive), else the `is_default` site;
  3. if no role is set: with a `RoleResolver` and a user and a site, the
     resolver's answer among the site's site roles (`(site role id, role
     id)`, sorted), discarded unless it is one of them; with a resolver but
     no user or site, none; without a resolver, `user.role_id`. A role id
     resolves only to an **enabled** role;
  4. site role: the site role pairing the site and the role, else the
     site's `is_default` site role, whose role becomes the context's role if
     none was set. An explicit role is never overwritten (a TS bug fixed).
- Builder: `DataSlice::new()`, `.role_resolver(Arc<dyn RoleResolver>)`,
  `.cache_ttl(d)` (sites, site roles and roles cached together; default
  5 min; zero: always read), `.invalidate()`, `.core_model(name, || describe)`.
- **App columns on core models.** `.core_model::<E, _>("User", ||
  describe::<app::user::Entity>("User").belongs_to("role", ..))` describes a
  core model (`CORE_MODELS`: `Role`/`roles`, `User`/`users`, `Site`/`sites`,
  `SiteRole`/`site_roles`, `Config`/`configs`) with an app's own SeaORM
  entity on the same table. The entity must use the core table and keep
  every core column (checked against the core entity's columns; a mismatch,
  or an unknown model name, fails `start()` from `DB_SCHEMA`). `DB_SCHEMA`
  registers it in place of the core entity (with `SchemaMode::Apply` the
  table gets the new columns; with migrations the app adds them), and
  `DATA_MODELS` describes the model with the closure, so GraphQL,
  temporalize and CSV read and write the new fields. Other slices keep using
  the core entity, which neither reads nor writes the extra columns: every
  added column must be nullable or have a database default
  (`is_booking_target BOOLEAN NOT NULL DEFAULT false`). The model keeps its
  place in the registry order.
- `RoleResolver::role_for(loaf, user, site_id, candidates) ->
  BoxFuture<Result<Option<i64>>>`. `parton-spicedb`'s `SpiceDbRoles`
  implements it (§10.8).
- `doc_hash(&Value)`: SHA-256 hex of canonical JSON (sorted keys, no
  whitespace).

### 9.3 `RoleUpsertSlice` and `FieldHashSlice`

- `RoleUpsertSlice::new().role(name)…` (`core-role-upsert`, depends on
  `DataSlice`): on `DB_READY` inserts each missing role by name
  (`enabled = true`), then invalidates `DataSlice`'s cache.
- `FieldHashSlice` (`core-field-hash`): on `DATA_MODELS` adds a global
  `beforeValidate` hook setting `hash = doc_hash(source)` for each
  configured `(model, source, hash)`; `new()` configures `Site.doc →
  docHash` and `SiteRole.doc → docHash`; `empty()`, `.field(..)`.

### 9.4 RLS helpers (`rls`)

- `APP_ROLE` = `"parton_app"`.
- `rls_config(app_role) -> ormize RlsConfig`: role = `app_role` unless the
  context is the override (then none: the connecting role); settings
  `app.user_id`, `app.site_id` and `app.role_id` as text from `user.id` /
  `site.id` / `role.id` (empty when absent); `soft_delete_flag: None`.
- `request_txn(db, &PartonContext, app_role)` and
  `request_txn_json(db, &Value, app_role)`: begin; the system gets a plain
  transaction; a non-Postgres backend is refused (`DbErr::Custom`); the role
  name must be plain (`[a-z_][a-z0-9_]*`); then `SET LOCAL ROLE "<role>"`
  and `set_config('app.user_id', $1, true), set_config('app.site_id', $2,
  true), set_config('app.role_id', $3, true)` as bound parameters.
- `SystemDb`: a handler parameter for the connection as the system, so that
  bypassing RLS is spelled out where it happens.
- `enforced()`: ormize `RlsOptions { enabled: true, .. }` to mark a model as
  under RLS.
- gqlize and temporalize open the request transaction whenever an
  `RlsConfig` is set on Postgres; a model's `options.rls` only feeds
  ormize's policy DDL, which parton does not use (its policies are
  `parton-spicedb`'s).

---

### 9.5 `getCurrentUser` (`current_user`)

`classMethods { User { getCurrentUser { id userName firstName lastName
email disabled role { id name } } } }` (the TS `auth` module's class
method, which `@parton/ui`'s `AuthManager` reads):

- returns `CurrentUser { id: Int!, userName: String!, firstName: String,
  lastName: String, email: String, disabled: Boolean!, role:
  CurrentUserRole }` (`CurrentUserRole { id: Int!, name: String! }`): the
  **context's own** user (`user.id`), read by id as the owner (so a role
  that may not read `users` still gets its own row), with the context's
  role on this site; `null` for an anonymous caller, an unknown user id and
  the system. It takes no arguments: there is no way to ask for another
  user. Field rules (`model_field:User/<f>#hide`) do not apply to it: it is
  the caller's own data.
- The method is on `User` whether the app describes it or the core does
  (`.core_model("User", ..)` gets it too).
- `with_current_user(SchemaOptions) -> SchemaOptions` makes it part of a
  schema: adds the two object types (once) and wraps the permission (if
  any) in `CurrentUserGate`, which allows the method for **every role** and
  keeps the `User` model in the schema for it; for a role without
  `model:User#query` / `#mutate`, `User` has no list, no field but `id`
  (gqlize drops a model with no visible field, and the class method
  container hangs off the model; nothing names the `User` type, so it is
  not printed), no relationship to or from it, no instance methods, no
  writes. Everything else is the wrapped permission's answer. A schema
  built from `models(&loaf)` without it fails to build (the method names
  `CurrentUser`); `parton-graphql` applies it to every role's schema.

## 10. parton-spicedb

**Purpose.** SpiceDB as the source of authorization; Postgres row-level
security as the enforcement.

### 10.1 Client (`client`)

A tonic client generated by `build.rs` from vendored SpiceDB v1 protos
(`permission_service`, `schema_service`, `watch_service`; client only).
`Authz::connect(endpoint, preshared_key)` adds `authorization: Bearer <key>`
to every call; `Authz::connect_with(endpoint, key, AuthzOptions)` and
`Authz::connect_lazy(..)` (connects on the first call) take the transport
options:

| `AuthzOptions` | Default | Meaning |
| --- | --- | --- |
| `connect_timeout` | 5 s | TCP connect; `connect_with` fails after it |
| `request_timeout` | `Some(10 s)` | one call (a unary call, or a whole streamed answer), retries included; sent as `grpc-timeout`; then `DEADLINE_EXCEEDED`. `watch` only while it opens (the response headers); its stream has none |
| `keepalive_interval` / `keepalive_timeout` | 20 s / 10 s | HTTP/2 pings while calls or streams are open (not while idle: gRPC servers close connections that ping idle more often than every 5 min); also TCP keepalive |
| `retries` | 2 | `UNAVAILABLE` (refused, reset, restarting) and `CANCELLED` (SpiceDB closes connections after `--grpc-max-conn-age`, 30 s, cancelling what runs on them) are retried after 100 ms, 200 ms, … while time is left; all calls are idempotent |

The channel reconnects by itself after a lost connection; `reconnect()`
returns an `Authz` with the same server and options over a connection of
its own (opened on the first call), for a caller that found its connection
hung without closing. Calls: `write_schema`, `read_schema` (empty on `NotFound`),
`write(&[Update]) -> revision`, `delete(&Filter)`, `check`,
`read(&Filter, Consistency) -> (Vec<Rel>, revision)`, `lookup_subjects`
(wildcards included; sorted, deduplicated), `lookup_resources`,
`watch(types, from) -> Stream<Changes {updates, through}>`.

Values: `Object` (`type:id`), `Subject` (`type:id`, `type:id#rel`,
`user(id)`, `set(ty, id, rel)`), `Rel` (`resource#relation@subject`,
`FromStr` / `Display`), `Update::{Touch, Delete}` (a watched `Create` is a
`Touch`), `Consistency::{MinimizeLatency, AtLeast, AtExact, Full}`,
`Filter`. `AuthzError { message, code }`.

### 10.2 The schema model (`model`)

`AuthzSchema` is a list of `Definition { name, relations, permissions,
hierarchy }`. `Definition::new(..).relation(name, &[subjects]).permission(
name, &[terms]).hierarchy(relation)`. Only what RLS can enforce from
materialized sets is expressible:

- subjects: a type (`user`), a wildcard (`user:*`), a subject set
  (`role#member`);
- a permission is a **union** of relations, permissions of the same type
  and arrows (`parent->view`). No intersections, exclusions or caveats.

Identifiers are `[a-z][a-z0-9_]*`. Adding a definition with an existing name
merges it (identical relations or permissions are kept once; a different
declaration under the same name is reported by `validate`). `validate`
checks names, duplicates, relation/permission clashes, the hierarchy
relation, and that every referenced type, set and arrow target exists.
`to_zed()` renders SpiceDB's schema language. `decompose(ty, perm)`
expands a permission into `direct` relations, `arrows` and `hierarchical`
arrows (those through the hierarchy relation). `depends_on(ty, name)`
returns every `(type, relation)` whose changes can move members of
`ty#name`.

### 10.3 `SpiceDbSlice`

- `SPICEDB_SCHEMA` = `"spicedb:schema"`: `Event<AuthzSchema>`.
- `SPICEDB_READY` = `"spicedb:ready"`: `Signal`.
- `SpiceDbSlice::new(endpoint, preshared_key)`, `::from_env()`
  (`SPICEDB_ENDPOINT`, `SPICEDB_PRESHARED_KEY`), `.write_schema(bool)`
  (default on; off when applied with `zed`), `.options(AuthzOptions)`
  (§10.1), `.connect_timeout(d)` (default 30 s, `DEFAULT_CONNECT_TIMEOUT`;
  unset: `PARTON_SPICEDB_CONNECT_TIMEOUT` when set), `.authz()`,
  `.schema()`.
- `INITIALIZE`: run `SPICEDB_SCHEMA`, validate, then connect and write the
  zed schema when enabled and non-empty, retrying a transient failure
  (`AuthzError::is_transient`: no connection, `UNAVAILABLE`, `CANCELLED`,
  `DEADLINE_EXCEEDED`, `ABORTED`, `UNKNOWN` from the transport; never a
  TLS or certificate failure anywhere in the error's source chain, which
  has no code and fails at once, here and on every call) with
  backoff (100 ms doubling to 2 s) until the connect timeout, then start
  fails with "still failing after …" and the last error; emit
  `SPICEDB_READY`. A connect failure's `AuthzError::code` is
  `UNAVAILABLE`. `SHUTDOWN` drops
  the connection.
- `Authz` is a `FromCall` handler parameter.

### 10.4 Base, model and field definitions

- `base_schema` / `PartonAuthzSlice`: `definition user {}`,
  `definition role { relation member: user }`,
  `definition site_role { relation member: user }`.
- `model_schema` (added by `TemporalizeSlice` and `ModelSchemaSlice`):
  `definition model { relation query: role#member; relation mutate:
  role#member }` and `definition model_field { relation hide: role#member;
  relation readonly: role#member }`.
- `parton-items` adds `site` and `item` (§15.2).

### 10.5 Materialized tables (`store`)

| Table | Key | Other columns | Meaning |
| --- | --- | --- | --- |
| `authz_member` | `(set_id, user_id)` | `provisional_at: Option<i64>` | members of each subject set: `role:3#member` → user ids; `user:7` → `7`; `*` → `*` |
| `authz_grant` | `(resource_type, resource_id, permission, set_id)` | `provisional_at` | which sets hold a permission on an object |
| `authz_checkpoint` | `id` (always 1) | `revision`, `owner`, `heartbeat_at` | the stream position and the lease |
| `authz_fence` | `id` | `seen_at` | fences a rebuild or batch has applied (`wait_materialized`); rows older than an hour are swept with their relationships, and so are fence relationships written more than an hour ago that no row tracks (`.fence_scan`) |
| `authz_role_token` | `user_id` | `token`, `written_at` | the ZedToken of the user's last role-membership write (§10.8) |

On Postgres, `READY` also (in one transaction under
`pg_advisory_xact_lock(hashtext('parton.authz.ddl'))`, so instances do not
collide) creates index `authz_member_user ON authz_member (user_id)`, the
sequence `authz_version`, and deferred constraint triggers
`authz_grant_version` / `authz_member_version` (`AFTER INSERT OR UPDATE OR
DELETE … DEFERRABLE INITIALLY DEFERRED FOR EACH ROW`) that call
`nextval('authz_version')` at the commit of any transaction writing those
tables: the materializer's batches and provisional rows, in any process.
`authz_version(db) -> Option<i64>` reads it (`None` without the sequence or
off Postgres); caches of what RLS shows a caller key on it (§15.4).

### 10.6 `MaterializerSlice`

Builder: `MaterializerSlice::new()`, `.materialize(ty, &[perms])` (the
permissions RLS policies check; calls for one type add up), `.targets()`,
`.is_ready()` (the plan is compiled on `READY`), `.user_type(ty)` (default `user`),
`.lease(d)` (default 30 s), `.provisional_ttl(d)` (default 10 min),
`.watch_liveness(d)` (default 60 s, below), `.watch_capacity(n)` (default
1,024 messages read ahead, below), `.fence_scan(d)` (default 5 min: how
often the sweep reads SpiceDB's fence relationships and deletes those
written more than an hour ago, whether or not a batch ever saw them: a
probe written while the stream was dead that the next probe could not
delete, one left by a process that stopped), `.watch_stats()` (a
`WatchStats { restarts, errors, ends, stalls, overflows, probes, last }`:
change stream restarts by cause, the probes written, the last cause),
`.applied()` (a `watch::Receiver<u64>` counting applied batches),
`.rebuild(db, authz) -> revision`, `.wait_materialized(db, authz,
revision, timeout)`, `.provisional(conn, &updates)`. On `SPICEDB_SCHEMA` it
adds `definition parton_fence { relation seen: parton_fence }`
(`FENCE_TYPE`; an app writing its schema itself must include it to wait).

**What a grant is.** For each target `(type, permission)` the decomposition
gives the relations whose subjects grant it directly (subject set:
`user:<id>`, `*` for `user:*`, `<type>:<id>#<rel>` for a set) and the
arrows, which become the related object's set (`site->view` on `item:1`
with `item:1#site@site:2` → set `site:2#view`). Arrows through the
hierarchy relation are **not** materialized: the policy checks the row's
`ancestor_ids`. Members of a set come from `LookupSubjects` (SpiceDB
flattens nested sets); `user:<id>` and `*` need no lookup. A site-wide
change therefore rewrites one set's members, not a row per object.

**Leadership.** One instance applies changes. `lead()` takes or renews the
lease in `authz_checkpoint` row 1 when it is unowned, its own, or its
heartbeat is older than `lease`; others wait `lease / 3` and retry. The
instance id is `<pid>-<nanos hex>`.

**Follower loop** (spawned on `READY`): lead → if no revision, `rebuild`
→ `watch` from the revision over all schema types → for each non-empty
batch, `apply` (the messages already read are merged into one batch: every
update in order, read at the last revision that brought one, which covers
the others; at most 64 messages, and no further message once it holds
20,000 updates; a message is never split, and checkpoint-only messages
merged in move nothing):
recompute the touched target objects' grants and the members
of every set kind whose `depends_on` includes a changed `(type, relation)`,
plus new sets with no confirmed members, read `AtExact(through)`; delete and
reinsert in one transaction (keeping fresh provisional rows), delete members
of sets no grant references, record the batch's fences (one written more
than an hour ago gets no row and its relationship is deleted, as a rebuild
does), move the checkpoint.

**The change stream** (`feed`). A task of its own reads the `Watch` stream
into a bounded channel (1,024 messages; `.watch_capacity(n)`), apart from the loop that applies
it: a batch, a lease renewal or a sweep that waits behind a long
transaction (a copy trigger's 10,000-row delete holds the checkpoint's lock
for over a minute) never stops the stream being read. Before, the loop read
the stream only between batches, so SpiceDB's watcher fell behind
(`--watch-buffer-write-timeout`) and the stream died
(`h2 protocol error: error reading a body from connection`) whenever the
loop waited that long. The reader ends, and says why (`WatchLoss`), when
the stream fails (`error`), ends (`ended`: `--grpc-max-conn-age` and the
like), the channel is full (`overflow`: the loop is too far behind; it
restarts rather than buffer without bound), or it goes quiet: after
`watch_liveness / 2` with no message it writes a **probe** (a fence
relationship, replacing the previous probe in the same write; its change
must come back through the stream, and applying it also keeps the
checkpoint fresh), and with nothing within the other half the stream is
`stalled` (a connection that drops packets without closing, a server that
stopped sending on it; HTTP/2 keepalive covers a dead connection, not a live
one whose stream went silent). Every loss is logged at `warn`
(`materializer: change stream lost; restarting it from the checkpoint`, with
`cause`, `kind` and `retry_in`), counted in `watch_stats()`, and the loop
applies what was already read, then restarts the stream from the last
revision it applied after a backoff (250 ms, doubling to 15 s, back to none
once a message arrives); the restarted stream replays every change since, so
nothing missed stays unapplied. A stalled stream restarts over a new
connection (`Authz::reconnect`), which the loop's reads and probes then use
too. A failed batch (an error, not a stale checkpoint) backs off the same
way.

**Opening the stream on a quiet system.** SpiceDB sends a `Watch`'s
response headers with its first message, never earlier, so a stream opened
from a cursor with nothing changed since (a restart on a quiet system)
does not even open until the next change. SpiceDB's checkpoints
(`WATCH_KIND_INCLUDE_CHECKPOINTS`) do not help: the watch service passes
its heartbeat to the datastore as the checkpoint interval, but the memory
datastore (v1.57.1) emits a checkpoint only with a change, and Postgres's
only with new transactions (it polls, silent, otherwise), so they are not
requested. The loop
therefore never waits for the open: `Authz::watch_stream(types, from)`
opens the stream on the reader's first poll, unbounded (an open error is
its first item, a loss like any other), and the reader times the open as
it times the stream, so the probe is written after `watch_liveness / 2`
(its change opens the stream) and a stream that stays silent past the
probe is `stalled`; the loop's lease renewal and sweep (every `lease / 3`)
run meanwhile. Before, the loop awaited the open (`Authz::watch`, bounded
by `request_timeout`): on a quiet start it timed out, restarted and timed
out again, forever, and neither the probe nor the sweep ran until
something else changed SpiceDB.

**Rebuild** (`rebuild(db, authz)`, by the loop or by an app, in any
process): in one transaction that first locks the checkpoint row (`SELECT …
FOR UPDATE`), take SpiceDB's current revision from a fully consistent
`CheckPermission` probe (a read of no relationships returns no token, so
the first read's token was not always there), read every target type's
relationships and every set's members at exactly that revision, record the
fences that exist then, delete non-provisional and stale-provisional rows,
insert, move the checkpoint there and commit; returns the revision.

**Never backwards.** A batch commits only on top of the revision its reads
followed: after reading SpiceDB it locks the checkpoint row and compares the
revision with the loop's cursor (the revision the stream started from, then
each applied batch's `through`). If a rebuild (or another instance that took
the lease) moved it meanwhile, the batch is dropped (nothing written) and
the loop restarts the stream from the checkpoint. A rebuild holds the lock
while it reads, so a batch read before it can no longer commit after it and
put objects back to an older revision (the cause of a migration's
`MISMATCH: user 5: documents: missing [1, 2]` right after a rebuild: the
stream, lagging behind a large copy sync, recomputed locations at revisions
older than the rebuild's). The sweep checks the checkpoint the same way; two
instances taking an expired lease at once are serialized by the same lock
in `lead()`.

**Waiting for it** (`wait_materialized(db, authz, Some(token) | None,
timeout)`): returns once the materialized tables include every SpiceDB
change up to `token` (any revision SpiceDB returned before the call; `None`:
everything committed before it). ZedTokens cannot be compared, so unless the
checkpoint is `token` itself it writes a fence relationship
`parton_fence:<secs>-<rand>#seen@parton_fence:<same>` (at a later revision
than `token`) and polls `authz_fence` (waking on `applied()` in-process)
until the lease holder's batch containing it, or a rebuild that read it,
has committed; then deletes its fence row and relationship. Times out with
`materializer: not caught up with SpiceDB within …` (no materializer
running, or the fence type missing from the schema). A copy sync's
provisional rows are visible before the stream applies its change; a set it
revoked that SpiceDB still grants through another path is restored only by
the stream, so wait for the queue
(`authz_copy_queue` empty) and then `wait_materialized` before checking
what RLS shows. Every `lease / 3` it renews the lease (losing it restarts the
loop) and **sweeps**: rows still provisional after `provisional_ttl` are
recomputed at `Full` consistency; a removal whose fence never arrived is
fenced again (`fence_marked`). A stream error with code
`FailedPrecondition`, `InvalidArgument` or `OutOfRange` (a garbage-collected
cursor) resets the checkpoint so the next loop rebuilds. `SHUTDOWN` stops the
task (waits up to 10 s); it runs before the database closes because the
slice depends on `SeaOrmSlice`.

**Provisional rows.** `provisional(conn, updates)` writes, in the caller's
transaction, the rows the updates imply, ahead of SpiceDB:

- **deletes first, then touches**, so an addition in the same batch
  survives an over-revocation;
- a touch inserts its grants and, for a user subject, the memberships
  `user:<id>` and `<resource>:<id>#<relation>` for that user, with
  `provisional_at = now` (`ON CONFLICT DO NOTHING`: a provisional insert
  never overrides a confirmed row); on Postgres also every set granted
  through that set, transitively (`parton_authz_add`, below), so what the
  relationship gives is visible at once;
- a delete removes its grants and, for a user subject, revokes the user's
  sets that derive from it. On Postgres this is precise
  (`parton_authz_revoke`, with the rules the materializer writes on `READY`,
  `authz_revoke_rules`): the user loses its direct grants on the object and
  leaves `<resource>:<id>#<relation>`, the object's sets of the
  materialized permissions the relation feeds (directly or by an arrow
  through it), and every set granted through one of those that the user is
  in, transitively (the edges are `authz_grant` rows: a materialized
  permission's members are the union of its grants' sets); set kinds the
  grants cannot follow (a relation with nested subject sets, a permission
  with a hierarchy arrow, a permission not materialized) are revoked whole
  for that user (every set of the kind it is in: the old over-revoke, fail
  closed). Of those sets, the ones the remaining grants still give the user
  (a least fixpoint over the same edges) are kept; no other set is touched,
  so a member of two clients removed from one keeps the other, and a role
  change keeps what the user's other relationships give. Elsewhere (SQLite,
  or before the rules exist) the user leaves every set of every kind the
  relation feeds (an **over-revoke**: fail closed). Either way the
  materializer restores whatever SpiceDB still grants;
- confirmed inserts (`provisional_at = NULL`) update `provisional_at`, so the
  truth confirms a provisional row;
- recomputes keep provisional rows younger than `provisional_ttl` (they may
  be newer than the revision read); the sweep drops older ones unless
  SpiceDB grants them.

`gate_applies()` (hidden, for tests) holds every change batch after its
reads and before its commit until `HeldBatch::release()`, which makes the
batch-versus-rebuild race deterministic.

`EVERYONE` = `"*"`; `subject_set(subject, user_type)` maps a subject to its
set id.

### 10.7 RLS policies (`rls`)

`RlsPolicies::new(app_role).table(TablePolicy).lock(table).sql()` produces
idempotent DDL (run as the tables' owner):

- `CREATE ROLE "<app_role>" NOLOGIN NOBYPASSRLS` if missing; `GRANT
  "<app_role>" TO CURRENT_USER`; `GRANT USAGE ON SCHEMA public`; `GRANT
  USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public`.
- `parton_can(rtype text, rids text[], perm text) RETURNS boolean`,
  `LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog,
  public`: exists a grant on any of `rids` for `perm` whose set has member
  `COALESCE(NULLIF(current_setting('app.user_id', true), ''), '*')` or `'*'`.
  Anonymous callers therefore only match `*` sets. `REVOKE ALL … FROM
  PUBLIC`, `GRANT EXECUTE` to the app role only: the request role never
  reads `authz_*`.
- `parton_role_can(rtype text, rid text, perm text) RETURNS boolean`, same
  attributes and grants as `parton_can`: exists a grant on `(rtype, rid,
  perm)` whose set is `'role:' || app.role_id || '#member'` (no role: no
  match). That is the caller's role on the site, as the rebuilt context
  names it, holding the permission.
- Per `TablePolicy::new(table, resource_type)` (`.id_column(c)` default
  `id`, `.foreign_key(c)`, `.ancestors(col)`, `.rule(Command, perm)`,
  `.rule_when(Command, perm, sql)`, `.check(Command, Check)`,
  `.insert_check(sql)`): `GRANT SELECT, INSERT, UPDATE, DELETE` to the app
  role, `ENABLE` and `FORCE ROW LEVEL SECURITY`, every
  `<table>_parton_<cmd>` policy dropped (so a command no longer listed
  loses its policy), and per command with checks one policy whose
  expression is the **OR of its checks**:
  - `SELECT` / `DELETE`: `USING (any)`; `UPDATE`: the same in `USING` and
    `WITH CHECK`; `INSERT`: `WITH CHECK` the `insert_check` SQL if given,
    else the OR of the insert checks over the ids the new row already has.
- A `Check { resource_type, ids, permission, condition }` is
  `parton_can(type, ids, perm)`, AND-ed with `(condition)` when given:
  - `Check::new(perm)`: the table's type, `Ids::Row`: `ARRAY[id::text]`, or
    with ancestors `COALESCE(ancestors::text[], '{}') || id::text`. On
    `INSERT` the row's own id does not exist yet: with ancestors the
    ancestors are checked, with a foreign key the column, else `false`
    (inserts only through the system);
  - `.on(type).column(c)` (`Ids::Column`): an object of another type named
    by the row's column `c`; `.on(type).literal(id)` (`Ids::Literal`): one
    fixed object (`platform:main`; SpiceDB id characters only);
  - `.when(sql)`: a **trusted** SQL boolean over the row, checked for
    syntax slips (`condition()`: not empty, no `;`, no comments, balanced
    parentheses and quotes) but never built from input. Because each check
    has its own condition, the relation that granted access decides what is
    seen: with `view = staff` and `view_published = member + view`, the
    checks `view` and `view_published when state <> 'Hidden'` give staff
    every row and members the rows that are not hidden.
- **Foreign keys.** `.foreign_key(c)` (`locations.client_id` → `client`)
  checks the object the column names for every command, inserts included
  (the value exists before the row; `id_column(c)` alone checks reads,
  updates and deletes but refuses inserts, as before).
- **Two hops** (document → location → client): the middle type is a
  SpiceDB definition whose permissions walk an arrow (`location { relation
  client: client; permission view = client->view }`), its relationship is
  copied from the rows (`location:<id>#client@client:<client_id>`,
  §10.12), and it is materialized; the outer table checks it through its
  foreign key (`documents.location_id` → `location#view`). Chosen over a
  SQL join so SpiceDB stays the one answer (a `check` on the location agrees
  with RLS), the policy stays one `parton_can`, and a change of the
  location's client or the client's members moves through the
  materializer like any other change (one grant row per location and
  permission, members per client set).
- `TablePolicy::checked()` lists the `(type, permission)`s a table's checks
  need materialized; `RlsPolicies::covers(table)` says whether a table has
  policies already.
- `.model(table, model)`: a table with no row grants of its own (parton's
  core tables, an app's plain models) gated by the model-level grants the
  permission plugin reads: `GRANT SELECT, INSERT, UPDATE, DELETE`, `ENABLE`
  / `FORCE ROW LEVEL SECURITY`, `SELECT USING (parton_role_can('model',
  '<Model>', 'query'))`, `INSERT WITH CHECK` / `UPDATE USING … WITH CHECK`
  / `DELETE USING` `parton_role_can('model', '<Model>', 'mutate')`. The
  model name is a string literal and must be `[A-Za-z_][A-Za-z0-9_]*`.
  Materialize `model` with `MODEL_PERMISSIONS` (`["query", "mutate"]`) for
  these to see grants.
- `.lock(table)`: RLS enabled and forced with no policy: the request role
  sees and writes nothing.
- `.lock(table)`: also drops the table's `<table>_parton_*` policies.
- Every identifier is checked (`[a-z_][a-z0-9_]*`, ≤ 63 chars); a bad one is
  an `RlsError`. `insert_check` and conditions are trusted SQL (from code or
  the authorization file) and never built from input.

The system does not `SET ROLE`; it connects as the owner, which must have
`BYPASSRLS` or be a superuser.

### 10.8 Roles per site (`SpiceDbRoles`)

A user's role on a site is membership of a site role:
`site_role:<site role id>#member@user:<id>`. `SpiceDbRoles` (a
`RoleResolver`) runs `LookupResources(site_role, member, user:<id>)` and
returns the role of the first candidate (lowest site role id) the user is in;
`None` falls back to the site's default. Granting by role across sites uses
`role:<id>#member`.

**A role change applies to the next request, on every replica.**
`MinimizeLatency` alone may answer from a revision up to SpiceDB's
quantization window old (5 s by default), so requests right after
`assignRole` flipped between the old and the new role. Every writer of
role membership calls `record_role_writes(db, &updates, &token)` after the
write: for each user whose `site_role#member` / `role#member` the updates
change (`role_members(&updates)`), it upserts the write's ZedToken into
`authz_role_token` (Postgres, so every replica sees it). `SpiceDbRoles::new()`
reads a user's role `AtLeast(token)` when the user has one, else
`MinimizeLatency`; when the table cannot be read (no `MaterializerSlice`,
which registers it), `Full`. A token is only a lower bound: once SpiceDB's
cached revision has passed it, the read costs what `MinimizeLatency` does
(it picks the newer of the two), so tokens are never cleared. The cost is
one primary-key read in Postgres per request. Fully consistent reads by
default were rejected: every request would skip SpiceDB's caches and read
the datastore's head revision. The writers that record: `parton-workflows`'
`parton.spicedbWrite` (grant and assign-role workflows), `parton-authz`'s
file apply and copies (`RelationCopy` sync). `.fully_consistent()` reads
`Full` always.

**Row-owned membership (an option, `membership`).** An app whose role
changes must take effect at the writer's commit, whatever SpiceDB is
doing, makes membership a table instead: `RoleMembership::new(table)`
(default `user_site_roles (user_id, site_id, site_role_id)`, primary key
`(user_id, site_id)`: one role per user per site; `.ddl()` creates it, the
site role checked to be the site's by a trigger (a unique key on
`site_roles` for a composite foreign key would be dropped by the schema
sync), rows removed with the user, the site or the site role).

- `.copy()` (`site_role:<site_role_id>#member@user:<user_id>`) goes in the
  authorization file's `copies`: the rows own `site_role#member@user`,
  mirrored to SpiceDB by the trigger queue (retried until SpiceDB accepts,
  never given up), and a removal is revoked in the writing transaction
  (§10.12).
- `RowRoles(membership)` is `DataSlice`'s role resolver: the committed
  row's site role, read over the owner connection (no SpiceDB read, no
  token): the gate, the per-role schema and `app.role_id` always have the
  committed role.
- `.assign(conn, user, site, site_role)` writes it in the caller's
  transaction (an upsert, or a delete for none); returns whether it
  changed. Who may write it is the table's row policies (an app's
  admins, say), or the system.
- `RoleMembershipSlice(membership)` in the jam tells parton's writers:
  `assignRole` writes the row as the system (its `parton.planRole`
  activity, in one transaction; nothing for SpiceDB), and `grant` refuses
  `site_role#member` (`not allowed: <rel>: role membership is set with
  assignRole`).

SpiceDB stays the store for everything granted to a role (model, field,
function and item grants to `site_role:<id>#member`).

### 10.9 SpiceDB as ormize's permission plugin (`permission`)

`SpiceDbPermission` (one role) implements ormize's `Permission`:

| Relationship | Effect for `role:<id>#member` |
| --- | --- |
| `model:<Name>#query` | read the model (`query`, `query_csv`, query class methods) |
| `model:<Name>#mutate` | write it (`mutation*`, `mutation_csv`, `query_deleted`, mutation class methods) |
| `model_field:<Model>/<field>#hide` | the field, relationship or instance method is absent from the role's schema |
| `model_field:<Model>/<field>#readonly` | readable but not in create / update inputs |

A **system model** (`parton_data::SYSTEM_MODELS`: `Role`, `Site`,
`SiteRole`) is never writable: every `mutation*`, `mutation_csv`,
`query_deleted`, mutation class / instance method and input answers false
for it whatever `model:<Name>#mutate` says (and such a grant alone does not
make it visible); the system, not gated, still writes it.

`model(m)` = query or mutate. `field` = model visible and not hidden;
`relationship(m, rel, target)` also needs the target model; inputs and
mutation instance methods need mutate, visible and not read-only. `scope`
is unscoped: rows are RLS's job. `SpiceDbPermission::load(authz, role_id)`
does four `LookupResources` at `Full`; `none()`, `from_models(q, m)`,
`.hide(..)`, `.readonly(..)` build one by hand.

`SpiceDbPermissions` holds one per role: `refresh(authz, roles)` replaces
the map; `set(role, p)`; `role(id)` (nothing for an unknown role);
`for_context(&Value)` → `None` (not gated) for the system, else the role's,
or nothing without a role.

**Functions.** `function_schema` adds `definition function { relation call:
role#member }`; a function's object id is its name with `.` as `/`
(`function_object_id`, `function_name`). `load` also looks up
`function#call` (no `function` definition: none granted);
`SpiceDbPermission::may_call(name)`, `.call(names)` (by hand);
`SpiceDbPermissions::may_call(&ctx, name)`: the system always, else the
context's role's grant, nothing without a role. No model grant implies a
function grant. `AUTHZ_FUNCTIONS` = `"spicedb:functions"`
(`Event<Vec<String>>`, allowed by `SpiceDbSlice`): the names a role can be
granted; the slice serving functions (parton-temporalize) adds them.

### 10.10 Following SpiceDB (`watch::ChangeWatcher`)

`ChangeWatcher::spawn(authz, types, period, refresh)` follows SpiceDB's
`Watch` stream for `types` from now (each process its own stream, so every
instance refreshes, not only the materializer's leader) and runs `refresh`
after changes, collecting a burst for 150 ms into one run; after a
reconnect (it may have missed changes); and every `period` (at least 1 s:
for what no relationship announces, such as a new role row). `.refresh()`
runs one now and waits; `.poke()` asks for one soon; refreshes never
overlap; `.stop()` ends the task (waits up to 10 s; also on drop). The
stream is read by a task of its own like the materializer's, so a slow
refresh never stalls it; silence is normal here (no probe), and the
periodic refresh covers a stream that died quietly. The stream is opened
by that reader (`Authz::watch_stream`), not awaited: SpiceDB answers a
`Watch`, headers included, only with its first change, so on a quiet system
an awaited open timed out (the request timeout) and was opened again a
second later, the period never ran, and a change in between was missed (a
model grant one process never followed). A lost stream is opened again
with backoff (1 s, doubling to `RECONNECT_CAP`, 30 s; back to 1 s once the
stream delivers again), and refreshed for only once, when a probe (a schema
read, 5 s at most) is answered after the gap: never once per failed reopen,
as each refresh rebuilds the owner's state (every role's GraphQL schema,
temporalize's permissions), so a SpiceDB outage runs no refreshes beyond
the period and its recovery exactly one, which picks up what changed
meanwhile. A probe that is not answered after the stream reopened (the
stream can connect while the probe cannot) is retried on a timer of its
own (1 s, doubling to `REPROBE_CAP`, 10 s) while the stream is followed,
until it is answered: then the one refresh runs (a change or the period
refreshing meanwhile covers the gap too), so a gap never waits for the
period. `ChangeWatcher::spawn_probed(authz, probe, ..)` reads the probe
through a client of its own. A stream lost while a burst is collected is refreshed for the
same way. A watch from now starts at SpiceDB's
quantized revision, so it may replay the last few seconds' changes (an extra
refresh, nothing missed).
`TemporalizeSlice` and `ContextSlice` use it with `PERMISSION_TYPES` =
`["model", "model_field"]`.

### 10.11 Structure from the row (`structure`)

`StructureSpec { table, id_column, column, resource_type, relation,
subject_type }` (all plain identifiers; `StructureSpec::item_parent()` is
`items.parent_id` → `item:<id>#parent@item:<parent_id>`).
`structure::sync(db, authz, materializer, spec, id)` (Postgres): in one
transaction, `SELECT column::text … WHERE id_column = $1 FOR UPDATE` (so it
waits for a transaction still changing the row, and syncs of one row are
serialized), reads the relation at `Full`, deletes every other subject and
touches the row's value (a missing row or `NULL`: none), writes the
provisional rows for those updates (with a materializer), writes SpiceDB,
then commits. Idempotent; returns the updates written. `SyncError::Invalid`
(bad spec, not Postgres) is never worth retrying; `Failed` is.

### 10.12 Relationships copied from rows (`copy`)

`RelationCopy { table, resource_column, resource_type, relation,
subject_type, subject: SubjectSource::{Column(c), Fixed(id)},
subject_relation, filter }` mirrors a table into one relation:
`<resource_type>:<row.resource_column>#<relation>@<subject_type>:<subject>`
(`RelationCopy::new("user_clients", "client_id", "client", "member",
"user", "user_id")`; `RelationCopy::fixed("clients", "id", "client",
"platform", "platform", "main")`; `.subject_relation(r)` for a set subject;
`.filter(sql)`, trusted SQL). A copy **owns** every relationship
`<resource_type>#<relation>` whose subject is a `<subject_type>` (with that
subject relation): `owns()`, `owns_rel(rel)`.

- `expected(db, resource)`: the relationships the committed rows imply
  (`SELECT DISTINCT`, non-null columns, the filter); `current(authz,
  resource)`: SpiceDB's owned ones (`Full`); `plan(..)`: `diff(have, want)`,
  deletes first, then touches.
- `sync_all(db, authz, materializer)` / `sync_resource(.., id)` (Postgres):
  in one transaction, `pg_advisory_xact_lock(hashtext('parton.copy.<table>.<owns>'))`
  (syncs of one copy never interleave), read the rows, diff, write the
  deletes' provisional rows (with a ready materializer), write SpiceDB in
  chunks of 500, commit; then, in a transaction of its own, take the
  materializer checkpoint row `FOR UPDATE` (the lock a copy's trigger takes
  `FOR SHARE` before it revokes a removal, held to its commit), read the rows
  again and write the provisional rows of the touches they still imply.
  A removal in flight therefore commits first (and its touch is dropped),
  and one after revokes what the touch wrote. Before, the touches'
  provisional rows went in the sync's own transaction, from the rows read
  first: a removal that committed meanwhile had its revoke undone (the
  sync's insert waited on the removal's deletes and inserted once it
  committed, or ran after it) until a later batch held the removal again.
  Idempotent; returns the updates. The authorization file runs `sync_all`
  on every apply.

**Following the rows at run time.**

- `install_triggers(db, source, copies)` (Postgres; idempotent): creates
  `authz_copy_queue (id bigserial, copy text, resource text, queued_at)`
  (no grants: the request role cannot read or write it) and the trigger
  function `parton_copy_enqueue()` (`SECURITY DEFINER`, `search_path`
  pinned), and puts one row trigger per copy on its table
  (`parton_copy_<source>_<hash>`, `AFTER INSERT OR UPDATE OR DELETE FOR EACH
  ROW`, arguments: the copy key `owns()` and the resource column). Each
  write queues its old and its new resource id (once if unchanged) in the
  writing transaction: every writer is covered (GraphQL, temporalize,
  workflows, CSV, plain SQL) and a rolled-back write queues nothing.
- **A removal fails closed at its commit.** For a copy whose subject is a
  plain column (a user: `revoke_column()`), a write that removes a row's
  relationship (a delete, or an update changing its resource or subject;
  with a `filter`, any update) also revokes it in the writing transaction,
  by `parton_authz_revoke` (the precise revoke of §10.6's provisional rows,
  with `authz_revoke_rules`: per schema relation, the set kinds the grants
  cannot follow, the materialized permissions it feeds and grants directly,
  the arrows through it), and the removal is recorded in
  `authz_copy_pending (id, copy, resource, subject, applied_at,
  applied_token)`. An object's (copy DDL v3; set-based since v4): by
  `parton_authz_revoke_object(type, id, relation, subject_type, subject)`:
  the object's grants through the relationship (its subject's sets
  `<subject>#<name>` for each arrow `relation->name`) go, and every user in
  those sets leaves what derives from it, by the same walk and fallback as
  `parton_authz_revoke` (since copy DDL v4 for all of them in one
  statement, recursive over `(user, set)` pairs, rather than a walk per
  user: a large client's thousands of members cost one statement);
  recorded pending the same way (keyed by the
  object subject), held by the materializer through every batch that
  writes a grant or a membership (and every rebuild) until the copy's sync
  marks it applied. Additions of an object's relationship stay eventual
  (nothing provisional: they fail closed). The trigger first takes the materializer
  checkpoint row `FOR SHARE`, so a materializer batch in flight commits
  before it and the next one reads the pending row. The request role reads
  and writes neither table.
- **An addition is visible at its commit.** A plain copy (no `filter`)
  whose subject is a user also writes, after any revoke, the row's
  relationship as provisional rows in the writing transaction
  (`parton_authz_add`: the user in `<type>:<id>#<relation>` and `user:<id>`,
  its direct grants, and every set granted through them), which the
  materializer confirms from SpiceDB or the sweep drops; a role changed
  (one row updated) is therefore revoked and given in one commit.
- **The rows own the relation.** The materializer (given the copies by
  `MaterializerSlice::follow_rows`; `parton-authz` registers its file's)
  checks the pending removals in every change batch, rebuild and sweep,
  inside the batch's transaction after its rows are written: one SpiceDB
  still has (at the batch's revision) that no committed row implies is
  revoked again, so no recompute, rebuild or sweep brings it back while
  SpiceDB is behind (or down), and what the rows still give that user
  (`RelationCopy::expected_for_subject`) is written again as provisional
  rows after it, so a revoke never takes a new role away. A batch reads
  only the pending removals it may clear (a row implies them again: one
  query per copy; or marked, with a fence applied or carried by the batch)
  and those of the users it writes a grant or a membership for (from the
  members and grants it read: the only way a batch can undo a revoke; it
  otherwise only deletes), first before its transaction, then, under the
  checkpoint lock, the touched users' removals committed since (no
  removal commits while the batch holds the lock), and the removals of
  every object copy with one pending, which the batch reads again under the
  lock when it writes anything (every object copy's rows, in the one read
  of the pending rows: an object's removal is revoked through any
  user: a location hidden while a batch read SpiceDB, which still lists it,
  was missed when only the pre-transaction read of the object copies
  counted). Only those of touched
  users are revoked again, all at once (`parton_authz_revoke_set`, the
  set form of `parton_authz_revoke`: several removals of one user walk
  their union, so at least as much is revoked; positions without rules
  fall back to the kinds' coarse revoke), with what the rows still give
  them read in one query per copy (`expected_for_subjects`) and put back
  set-based (`parton_authz_add_set`), and the cleared rows dropped in one
  `DELETE`; `provisional` itself is set-based the same way. The touched
  users' held removals are read before the batch writes its rows, so it
  leaves out the memberships their revoke would take at once (each
  removal's own set and the sets of the permissions its relation feeds on
  the object) instead of writing them for the revoke to delete; of those,
  the ones another grant still gives the user (to everyone, to the user,
  or through a set they are in, not counting the grants the revoke itself
  deletes) are written first, set-based to a fixpoint, so the revoke
  decides on the same rows as before and keeps them (`parton-authz`
  `held` test: a held member who is also staff keeps the client). The
  revoke deletes the removed relationships' direct and arrow grants by
  key, never scanning an object's grants per removal (an object can have
  one grant per user). `BatchStats` (a test hook) splits what a batch
  spent on held removals into their SQL, the SpiceDB reads and the
  revoke. SpiceDB is
  read once per object, or once per relation when the removals span more
  than 16 objects of it. A batch that writes no row for a held removal's
  user does no per-removal work, however many are held
  (`parton-authz` `held` test: 1,001 and 10,000 held). A rebuild (which
  rewrites everything) reads and revokes them all, under its lock. One a
  row implies again is cleared. One SpiceDB no longer has is cleared only
  once the copy's own sync has applied it (`applied_at`, set in the sync's
  transaction for the pending rows it read before the rows: it deleted the
  relationship, or found it absent; no later sync of the copy can write it
  again, as syncs of one copy run one at a time and read the rows after it)
  **and** the batch's revision provably includes that sync. ZedTokens
  cannot be compared, so the proof is a fence: the sync writes a fence
  relationship (`parton_fence:<id>`, recorded as `applied_fence`) in the
  same SpiceDB write as its last deletes (or alone), so at the same
  revision, and a removal clears only in a batch that carries that fence or
  after one has (`authz_fence`); a rebuild clears the marks it read before
  taking its revision (the checkpoint moves there, so no older batch
  follows). `applied_token` (the write's ZedToken) is kept for diagnosis
  only. A change batch from before the sync (another, older removal of the
  same relationship: remove, re-add, remove again) therefore clears
  nothing, and the re-add's batch finds the second removal pending and
  revokes it again until the second sync's batch. A marked removal with no
  fence the materializer can see (marked without a materializer, or by an
  older version, or whose fence was not recorded within the fence TTL) is
  given one by the sweep, written then. A batch that read SpiceDB before
  a stale write of the relationship (a sync that read the row before its
  delete) likewise clears nothing, and the write's own batch finds it
  pending and revokes it again. A cleared removal's sets are recomputed in
  that batch. The materializer follows one copy per relation owned,
  registered once a file's apply succeeded (a file that fails its checks
  never reaches it). Triggers `source` installed for copies it no longer
  lists are dropped, with their queued rows.
- **Versions.** `ensure_queue_ddl` (run by `install_triggers` and the
  materializer's `READY`, under an advisory lock) creates the tables
  idempotently, installs the set forms (`parton_authz_revoke_set`,
  `parton_authz_add_set`: only this version's materializer calls them;
  replaced on every start, a version that changes them names them anew),
  and installs the functions (`parton_copy_enqueue`,
  `parton_authz_revoke`, `parton_authz_add`) only when `authz_copy_ddl`
  records no version or an older one than `COPY_DDL_VERSION` (2): never over
  a newer one, never again over the same one. The functions read only the
  rules of their version (`authz_revoke_rules.version`). The materializer
  writes its rule set (`authz_revoke_rule_sets`, keyed by a digest of the
  rules and the user type) once: a start that finds its digest only moves
  `seen_at` (every instance refreshes it hourly while it runs). Two schemas
  running at once (a rolling deploy) keep both rule sets, and the functions
  revoke by their union (at least what either would), so nothing is
  rewritten back and forth; the lease holder's sweep drops a set no process
  refreshed for 24 hours (`drop_stale_rule_sets`, which takes the time so a
  test can move the clock); the functions grant and revoke exactly the
  union of the live sets of their version, no more (`tests/copy_ddl.rs`).
  The first deploy of version 2 replaces the version-1 table
  `authz_revoke_rule`; a version-1 process (from before the version table:
  it rewrote its rules and functions on every start, with no check) must
  not run after the upgrade. If one starts anyway, it replaces the trigger
  function: version 2's carries a marker (`-- parton-copy-ddl 2`), and
  `repair_queue_functions` (the lease holder's sweep, and every
  `ensure_queue_ddl` at the same version) finds it missing and reinstalls
  version 2's functions, logging an error; until then that process's
  trigger revokes nothing (its rule table is gone), so stop it. A version
  newer than this one is never repaired over.
- `drain(db, authz, materializer, copies, limit)`: in one transaction,
  takes up to `limit` queue rows of these copies (`FOR UPDATE SKIP LOCKED`:
  several instances share the queue), runs `sync_resource` once per
  distinct `(copy, resource)` and deletes the rows only if every sync
  succeeded (otherwise they stay for the next try). `Ok(0)` when the queue
  table does not exist yet.
- `CopyFollower::new(copies).every(d)` (default 250 ms): `start(db, authz,
  materializer)` drains in a loop (again at once while there is work; after
  a failure it backs off, doubling up to 30 s, and logs), `stop()` ends it
  after a last drain of what is queued (waiting up to 10 s; a failure there
  is logged and the rows stay queued), so what a process wrote is in
  SpiceDB when it ends: a command that commits a row and exits within a
  poll (SNPhotography's `create-admin`) otherwise left it queued until
  another process drained it.
  With a ready materializer each sync writes provisional rows, so
  row-level security follows as soon as the row is drained; before
  `READY` the materializer's stream picks the change up.

### 10.13 The authorization file (crate `parton-authz`)

One YAML file declares everything a deployment's authorization needs; the
loader applies it, idempotently, to SpiceDB and Postgres. YAML is read with
[serde_norway](https://crates.io/crates/serde_norway) (the maintained fork
of the archived `serde_yaml`); unknown keys are errors.

```yaml
sites:                                   # created or updated by name
  main: { default: true, hostnames: [www.example], display_name: Main }
roles:                                   # every role the file names
  admin:
    enabled: true                        # default true
    models: { "*": [query, mutate] }     # model (or * = every model) -> query / mutate;
                                         # * never grants mutate on Role, Site, SiteRole
  client:
    models: { Client: [query], Location: [query], Document: [query] }
    fields: { Location.state: [readonly], User.email: [hide] }   # Model.field -> hide / readonly
    items:                               # subtree grants to the role's site role (the default role's: to user:*)
      - { site: main, path: /portal/**, grant: [viewer] }        # site optional with one site
    functions: [notes.archive]           # named functions it may call (* = every one):
                                         # function:notes/archive#call@role:<id>#member, owned;
                                         # a name no slice serves (AUTHZ_FUNCTIONS) is a problem
site_roles:
  - { site: main, role: public, default: true }   # the anonymous / no-role default
  - { site: main, role: client }
definitions:                             # merged with the slices' AuthzSchema
  platform: { relations: { staff: ["role#member"] } }
  client:
    relations: { platform: [platform], member: [user] }
    permissions:
      staff: ["platform->staff"]
      view: [staff]
      view_published: [member, view]
      edit: [staff]
  location:
    relations: { client: [client] }
    permissions: { view: ["client->view"], view_published: ["client->view_published"] }
relationships:                           # role / site / site_role ids are names
  - platform:main#staff@role:admin#member          # site_role:<site>/<role>
copies:                                  # RelationCopy (§10.12)
  - { table: user_clients, resource: client, column: client_id, relation: member, subject: user, subject_column: user_id }
  - { table: clients, resource: client, relation: platform, subject: platform, subject_id: main }
  - { table: locations, resource: location, relation: client, subject: client, subject_column: client_id }
materialize: { client: [view] }          # extra; the policies' own are added
policies:                                # TablePolicy per table (§10.7)
  locations:
    resource: client
    foreign_key: client_id               # or id_column (default id), ancestors
    select: [view, { permission: view_published, when: "state <> 'Hidden'" }]
    insert: [edit]
    update: [edit]
    delete: [edit]
  documents:
    resource: location
    foreign_key: location_id
    select: [view, { permission: view_published, when: "published AND processed" }]
    # a check on another object: { permission: staff, on: platform, id: main }
    #                            { permission: view, on: location, column: location_id }
```

Reference (`format::FileSpec`):

| Key | Shape | Becomes |
| --- | --- | --- |
| `sites.<name>` | `display_name?`, `default` (≤ 1), `hostnames` | `sites` row by name (`doc.hostnames`, other `doc` keys kept, `doc_hash`) |
| `roles.<name>` | `enabled` (true), `models`, `fields`, `items` | `roles` row by name |
| `roles.<r>.models.<Model or *>` | `[query \| mutate]` | `model:<Model>#<grant>@role:<id>#member` |
| `roles.<r>.fields.<Model.field>` | `[hide \| readonly]` | `model_field:<Model>/<field>#<rule>@role:<id>#member` |
| `roles.<r>.items[]` | `site?`, `path` (subtree), `grant` (`item` relations) | `item:<id>#<grant>@site_role:<id>#member` |
| `site_roles[]` | `site`, `role`, `default` (≤ 1 per site) | `site_roles` row |
| `definitions.<type>` | `relations`, `permissions`, `hierarchy?` | `Definition` added on `SPICEDB_SCHEMA` |
| `relationships[]` | `type:id#rel@type:id[#rel]` | the relationship; `role` / `site` / `site_role` ids are names |
| `copies[]` | `table`, `resource`, `column` (`id`), `relation`, `subject`, `subject_column` or `subject_id`, `subject_relation?`, `filter?` | a `RelationCopy` synced on apply and followed at run time (its table's trigger queues each write; `AuthzFileSlice` drains the queue, §10.12) |
| `materialize.<type>` | `[permission]` | added by `AuthzFile::materialize` |
| `policies.<table>` | `resource`, `id_column?` or `foreign_key?`, `ancestors?`, `select` / `insert` / `update` / `delete`: `[permission \| {permission, on?, column? \| id?, when?}]`, `insert_check?` | a `TablePolicy` |

**Checks.** `AuthzFile::from_yaml` / `load` / `from_spec` check what needs no
database: names, grants and rules (no `mutate` on a system model by name:
`roles.admin.models.Role: `Role` is the deployment's configuration …`;
`"*"` gives the system models `query` only, and a `mutate` grant an
earlier file wrote is deleted, being the file's own), subtree paths, item sites, duplicate or
second default site roles, relationship syntax, definition identifiers and
terms, copies (identifiers, one subject source, one owner per relation, no
static relationship inside a copy's relation), policies (identifiers,
conditions, `column` / `id` with `on`, at least one check). `apply` checks
the rest against the app: sites exist (file or database), models and
fields (`DATA_MODELS`, fields, relationships and instance methods), the
merged schema validates, relationships' relations and subject types,
copies' relations and their tables' columns, policies' permissions (they
must decompose) and their tables' columns, and that the running
materializer materializes every `(type, permission)` a policy checks. Every
problem names its place: `roles.client.models.Documnet: unknown model`,
`policies.locations.select: `client` has no `view_publishd``,
`copies[0]: `user_clients` has no column `person_id``.

**Apply** (`AuthzFile::apply(&Env, dry_run) -> Report`, Postgres): holds
`pg_advisory_xact_lock(hashtext('parton.authz.<source>'))` in a transaction of
its own until it ends (instances starting together take turns), creates
`authz_file_owned (source, rel)` and `authz_file_state (source,
policies_sha)` if missing (no grants to the request role); upserts sites,
roles and site roles in one transaction (rows are never deleted); writes the
schema when it differs from SpiceDB's (compared per definition, ignoring
layout); computes the relationships the file implies (model, field, item
grants and `relationships`, with the role / site / site role ids) and makes
SpiceDB match **within what it owns**: it deletes a relationship only if it
is recorded in `authz_file_owned` for this source and no longer implied,
and touches the implied ones SpiceDB lacks (the ledger first records both
sets, so a failure part way never leaves an owned relationship unrecorded;
then deletes and touches in chunks of 500; then stale entries leave the
ledger). Relationships it did not write (the admin `grant`, workflows) are
never deleted; one the file adds that already existed becomes owned.
Copies are synced (`sync_all`). Row policies (`Env::base_policies`, e.g.
items and files, plus the file's, plus `RlsPolicies::model` for every
`DATA_MODELS` table nothing covers when `model_policies`) are applied in one
transaction when the SHA-256 of their DDL differs from the stored one. A
`dry_run` computes the same report and writes nothing (ids not created yet
show as `role:new(admin)`). `Report { changes, dry_run }`: `+` / `-` / `~`
lines, `is_noop()`; a second apply of the same file is a no-op.

**`AuthzFileSlice::new(file)`** (`authz-file`, depends on `DataSlice`,
`SpiceDbSlice`): `SPICEDB_SCHEMA` adds the file's definitions; `INITIALIZE`
applies it (`.on_start(false)` to leave it to the command line), so roles,
grants and policies exist before any `READY` reads them; `CLI_CONFIGURE` /
`CLI_RUN` add `authz apply [--dry-run]` (prints the report; for a dry run
that writes nothing at all, give that jam `SpiceDbSlice::write_schema(false)`:
apply writes the schema itself when it differs). Builder: `.source(name)`
(ledger key, default `authz`), `.model_policies(bool)` (default on),
`.base_policies(|p| ..)`, `.apply(&loaf, dry_run)`, `.last_report()`,
`.follow_copies(bool)` (default on: from `READY` to `SHUTDOWN` a
`CopyFollower` syncs what the copies' triggers queued, the last of it at
`SHUTDOWN`; apply installs the triggers, before the full sync, so no write
after it is missed; a dry run installs nothing), `.follow_every(d)` (the
follower's poll, default 250 ms). Provisional rows for copies are written only once the materializer is
ready; before `READY` its rebuild or stream picks the changes up.
`AuthzFile::materialize(MaterializerSlice)` adds what the file needs
materialized (the policies' checks, `materialize`, `model` `query` /
`mutate`).

Conditions (`when`, `filter`, `insert_check`) are trusted SQL written by the
deployment, never request input; the file is part of the deployment, like
its migrations.

---

## 11. parton-temporalize

**Purpose.** temporalize-rs (Temporal activities and generic workflows over
ormize) as a slice: every `DATA_MODELS` model's activities on a queue of its
own, named functions, after-call hooks, signed caller contexts.

### 11.1 Event and constants

- `TEMPORALIZE_REQUEST` = `"temporalize:request"`:
  `Event<Request, RequestInfo>`. `RequestInfo { op: Op, origin: Origin
  (queue, workflow type, activity type and Temporal headers), context:
  PartonContext }`. A handler can inspect, rewrite or refuse (return an
  error) every request.
- `TEMPORALIZE_FUNCTIONS` = `"temporalize:functions"`: `Event<Vec<Function>>`
  on `DB_READY`, before the engine is built: slices add their named
  functions (`Function::read` / `Function::write(name, handler(..))`,
  `<service>.<verb>`, a service no model has).
- `TEMPORALIZE_AFTER` = `"temporalize:after"`: `Signal<CallRecord>`, once
  per call (refused ones too) after its transaction. `CallRecord { op,
  function: Option<String>, model, context: Option<Value> (the rebuilt
  context; `None` when refused before it was rebuilt), user_id:
  Option<i64> (the rebuilt context's user, else, refused before that, the
  user of a context whose signature verifies; never an unverified claim),
  system, mutating, request, origin, outcome }`, `.refused()` (a caller
  error). A handler's error is logged and changes nothing.
- `QUEUE_PREFIX` = `"parton"` (model queues `parton.<Model>`,
  `model_queue(m)`), `FUNCTION_QUEUE` = `"parton.functions"`. Re-exports
  `temporalize`, `handler`, `CallRecord`, `Completion`, `ErrorType`,
  `Failure`, `Function`, `FunctionCx`, `Op`, `Origin`, `Request`,
  `Temporalize`, `Validation`.

### 11.2 Builder and lifecycle

| Method | Effect |
| --- | --- |
| `TemporalizeSlice::new(key)` | HMAC key (≥ 32 random bytes, shared by every process that starts workflows or runs workers) |
| `.queue(q)` | every model and function on this one queue (default: `parton.<Model>` each, functions on `parton.functions`) |
| `.options(|o| o)` | adjust temporalize options after the slice's own (queue naming, permission resolver, validation hook) |
| `.permissions(SpiceDbPermissions)` | use these instead of reading SpiceDB (no refreshes) |
| `.rls(app_role)` | every call under `parton_data::rls_config(app_role)`; **the default is `parton_data::APP_ROLE`** |
| `.without_rls()` | calls run as the connecting role (tools; apps without policies) |
| `.max_age(d)` | how long signed contexts are valid (default `DEFAULT_MAX_AGE`, 24 h) |
| `.refresh_every(d)` | re-read every role's permissions at least this often (default 5 min) |
| `.signer()`, `.sign(ctx, hostname)`, `.sign_caller(ctx_json)`, `.engine()`, `.refresh_roles(&loaf)`, `.may_call(ctx, name)` | |
| `.call_function(&loaf, caller_ctx, name, input, options)` | sign the caller (user and site), run `functionWorkflow` through `TemporalizeClient` (workflow queue; the function's queue for its activity), wait; one attempt and 60 s unless `options` say otherwise; a `ClientError` (`kind` for a caller error) |

- `DB_READY`: build the registry from `DATA_MODELS`, an ormize SeaORM
  pool, and `Temporalize::new(registry, pool, options)` with queue prefix
  `parton` without the datasource (`parton.<Model>`), function queue
  `parton.functions`, workflow queue `workflow_queue(&loaf)`,
  `resolve_permission` = `SpiceDbPermissions::for_context`,
  `authorize_function` = `SpiceDbPermissions::may_call` (the system always;
  a role with `function:<service>/<verb>#call@role:<id>#member`; refused:
  as an unknown function), `validate` = the hook below, an `after` hook that
  emits `TEMPORALIZE_AFTER`, and the RLS config; then every
  `TEMPORALIZE_FUNCTIONS` function is registered (a bad or duplicate name
  fails `DB_READY`). Every non-system call then
  runs in one transaction as the app role; on a backend other than Postgres
  temporalize opens none.
- `SPICEDB_SCHEMA`: adds `model_schema` and `function_schema`
  (`definition function { relation call: role#member }`).
- `AUTHZ_FUNCTIONS` (parton-spicedb's): the registered functions' names.
- `TEMPORAL_QUEUES`: every model and function queue.
- `READY`: `refresh_roles` (every role from `ROLES`, from SpiceDB), unless
  `.permissions(..)` was given; then a `ChangeWatcher` (§10.10) on
  `model` / `model_field` / `function` runs `refresh_roles` after each change and every
  `refresh_every`. `parton-graphql`'s `grant` also calls it.
- `TEMPORAL_WORKER`: on the workflow queue,
  `temporalize::temporal::register_workflows` (the generic workflows and
  `functionWorkflow`; each schedules its activity on the request's
  `activityQueue`, which the client fills from the queue map); on every
  queue, `register_activities`: the hosted models' **per-model activities**
  `<model-service>.<op>` (`temporalize::model_service_name`, lowercase
  kebab-case: `user.count` on `parton.User`, `site-role.findAll` on
  `parton.SiteRole`) and the hosted functions. An activity refuses a model
  (or function) its queue does not host. A request may
  leave `model` out (the activity names it); one that names another model
  is refused as `UnknownModel`.
- `SHUTDOWN`: stop the watcher, drop the engine (its hook holds the loaf).

### 11.3 Signed contexts

`ContextSigner::sign(ctx, hostname)` / `sign_for_site(ctx, hostname,
site_id)` produce:

```json
{ "parton": 1, "userId": 7, "hostname": "www.example", "siteId": 1, "override": false,
  "iat": 1767225600, "exp": 1767312000, "sig": "…" }
```

`userId` is `null` for anonymous and for the system; `siteId` only with
`sign_for_site`. `iat` is when it was signed and `exp` = `iat + max_age`
(Unix seconds; `ContextSigner::max_age`, default `DEFAULT_MAX_AGE` = 24 h,
long enough for a workflow's retries). `sig` is the hex HMAC-SHA256 of the
canonical JSON (sorted keys, no whitespace) of every other field, so the
expiry cannot be moved. **Only who is calling is signed**: never a role,
site role or permission.

The validation hook, before every request runs:

1. `verify` (the request's own `context`; Temporal activity headers,
   `Origin::headers`, are never read for it, so a header can neither stand
   in for a missing context nor override a signed one): not an object or
   no `sig` → `NotSigned`; bad hex or MAC →
   `BadSignature` (constant-time check); `parton != 1`, wrongly typed
   fields, no `iat` / `exp`, or an `iat` more than 5 minutes ahead →
   `Malformed`; `now >= exp`, or `now - iat >= max_age` of the verifier →
   `Expired`. Any failure is refused as `Forbidden` with the message
   `temporalize: the caller's context is not trusted`; the reason is only
   logged (`warn`).
2. Rebuild: the system → `PartonContext::system()`; a user id → reload the
   `users` row (out of `i32` range, missing or `disabled` → the same
   refusal); no user → anonymous. Then `CONTEXT_CREATE` with the signed
   hostname and site id, so role, site and site role come from the database
   (a role change applies on the next call). Database errors are transient
   failures.
3. The request's `context` becomes the rebuilt `to_json()` and its
   `model` the registered name (`Temporalize::resolve`: temporalize matches
   names case-insensitively, so a guard comparing `req.model` sees `User`,
   never `uSeR`), then `TEMPORALIZE_REQUEST` runs; an error there refuses the request as a
   non-retryable `Forbidden` carrying the error's message (the handler's own,
   without sandwich's "`temporalize:request` handler in slice … failed"
   wrapping).

---

## 12. parton-workflows

**Purpose.** parton's core mutations as Temporal workflows on the
workflow queue, their activities on `CORE_QUEUE` = `"parton.core"`,
system-only; and the workflow mutation plugin.

### 12.1 Inputs

- `Changes { touch: Vec<String>, delete: Vec<String> }` (relationships as
  `type:id#relation@type:id[#relation]`; unparsable → non-retryable
  `Parton.Validation`).
- `GrantInput { context, changes }`, `AssignRoleInput { context, user_id,
  site_id, role_id: Option<i64> }`, `ProvisionInput { context, subject,
  user_name, email, first_name, last_name }`, `SyncInput { context, spec:
  StructureSpec, id }`; each also `activity_queue: Option<String>` (the
  queue its activities run on; absent: the workflow's own; `Workflows`
  sets `CORE_QUEUE`).

### 12.2 Activities (`CoreActivities`)

| Activity name | Does |
| --- | --- |
| `parton.authorize` | verify the context with `TemporalizeSlice`'s signer; only a **system** context passes; a user's → `Parton.Forbidden` `core mutations are system-only`; untrusted → `Parton.Forbidden` `the caller's context is not trusted` (reason logged). Both non-retryable. |
| `parton.provisional` | `MaterializerSlice::provisional` in its own transaction (no-op without a materializer) |
| `parton.spicedbWrite` | `Authz::write(updates)`, returns the revision |
| `parton.planRole` | the site's site roles: touch `site_role:<target>#member@user:<id>`, delete the user from every other site role of the site; a role not mapped to the site → `Parton.Validation` |
| `parton.provisionUser` | find a user by `subject`; update email / first / last name, or (with `link`) link the one user with the verified email (§12.5), or insert (`disabled = false`); empty subject or user name → `Parton.Validation`; an insert that hits a unique constraint re-reads by subject (a concurrent provisioning won: its id) and otherwise fails non-retryably with `Parton.Conflict` `the user name is already taken` |
| `parton.syncStructure` | `parton_spicedb::structure::sync` (§10.11) with the materializer if loaded; returns how many relationships changed; a bad spec → `Parton.Validation` |

Caller errors are non-retryable `ApplicationFailure`s; everything else is a
retryable failure. Each activity has a 30 s start-to-close timeout.

### 12.3 Workflows

| Workflow (`#[run(name)]`) | Steps | Result |
| --- | --- | --- |
| `GrantWorkflow` (`grantWorkflow`) | authorize → provisional → spicedbWrite | SpiceDB revision |
| `AssignRoleWorkflow` (`assignRoleWorkflow`) | authorize → planRole → provisional → spicedbWrite | revision |
| `ProvisionUserWorkflow` (`provisionUserWorkflow`) | authorize → provisionUser | user id |
| `SyncStructureWorkflow` (`syncStructureWorkflow`) | authorize → syncStructure | relationships changed |

The provisional rows are written before SpiceDB, so the change is visible
to RLS once the workflow returns; Temporal retries the SpiceDB step until it
succeeds. There is no outbox table.

### 12.4 Client

`Workflows::new(client)`, `::from_loaf(&loaf)` (the jam's workflow queue),
`.queue(q)` (where workflows start, default `parton.workflows`),
`.activity_queue(q)` (default `CORE_QUEUE`);
`grant(context, changes)`, `assign_role(context, user, site, role)` (ids
`parton-grant-<nanos>` / `parton-assign-role-<nanos>`), `provision_user(input)`
(id `parton-provision-<subject>`, so concurrent logins of one user run it
once). Each starts the workflow and waits for its result.
`start_sync_structure(context, spec, id)` (id `parton-sync-<type>-<id>-<nanos>`)
only starts it: started inside the transaction that changes the row, its
activity waits for that transaction's row lock and copies what committed
(or the unchanged value after a rollback).

### 12.5 `WorkflowsSlice`

`TEMPORAL_WORKER`: `CoreActivities` on `CORE_QUEUE`, the four workflows on
the workflow queue; `TEMPORAL_QUEUES` adds `CORE_QUEUE`. `OAUTH_LOGIN`: signs a system context, runs
`provision_user` (user name = `preferred_username`, else email, else
subject; first/last name from `given_name` / `family_name`), and records the
parton user id in the login's claims under `PARTON_USER_ID_CLAIM` =
`"parton:user_id"`. A failure refuses the login (403); a new subject whose
user name another user has fails at once (`Parton.Conflict`).

**Linking by verified email** (`WorkflowsSlice::new().link_verified_email(
EmailLinking::default())`, off by default; the policy and the provider's
`email_verified` claim, `true` or `"true"`, go into `ProvisionInput.link` /
`.email_verified`). A subject no user has, with a non-empty email, is
matched against `lower(btrim(users.email))` in one transaction (rows
locked):

- no user has it: a new user, as above;
- exactly one user, the provider asserted `email_verified`, the user has
  no subject, is not disabled, holds none of `EmailLinking::exclude_roles`
  (by `roles.name`, default `["admin"]`: as `users.role_id`, or as a row
  of `EmailLinking::membership_table`, default `user_site_roles`, on any
  site; a membership table name that is not a plain identifier counts as
  holding one), cannot `manage` any `site` in SpiceDB
  (`EmailLinking::exclude_site_managers`, default `true`; a fully
  consistent `LookupResources`, when the schema has `site#manage`: a site
  admin by a direct `site:<id>#admin@user:<id>` relationship, which the
  admin `grant` mutation can write, holds no role row; a failed lookup is
  retried) and has no local password (a row in
  `EmailLinking::password_table`, default `user_passwords`; none if the
  table does not exist), unless `EmailLinking::with_password(true)`: the
  user's `subject` is set (`WHERE subject IS NULL`), so the login is that
  user (same id, role rows, memberships);
- otherwise (unverified, more than one user, disabled, an excluded role, a
  password, another subject's already, linked meanwhile): refused,
  non-retryably, as `Parton.Refused` `the login was refused`; the reason
  is logged, never returned.

Never by user name: a user name another user has is still the conflict
above. A privileged account (an excluded role) is linked only explicitly,
by an admin: `parton_workflows::link_subject(db, user_id, subject)` sets
the user's subject if it has none and no other user has that subject
(`LinkError::{NoUser, Linked, SubjectTaken, Invalid}` otherwise; the row
locked, nothing changed on a refusal). It checks nothing about its caller:
the app exposes it to admins only (a CLI command, an admin-only function).

### 12.6 `WorkflowMutationsSlice` (ormize mutation plugin)

`WorkflowMutationsSlice::new(["Site", …])` adds a `MutationPlugin` to every
slice's models on `DATA_MODELS`. For a claimed model, any ormize writer
(gqlize's GraphQL or a slice's own) hands the write to the plugin:

1. the caller is signed: the system as the system; otherwise the user id
   (if any) and the site id from the context, via `sign_for_site`. **The
   role is never signed**; the worker looks it up;
2. `TemporalizeClient::run(Op::Mutate, …)` runs temporalize's
   `mutateWorkflow` on the models' queue, whose activity is the model's
   own `<model-service>.mutate` (CSV uploads: `Op::Csv`, `csvWorkflow` and
   `<model-service>.csv`, the upload's rows in one transaction);
3. the worker verifies, rebuilds, runs `TEMPORALIZE_REQUEST` and writes
   directly (`ScopeCx::direct`, so the plugin does not re-dispatch), as the
   app role under RLS (the default; `without_rls` turns it off). A write RLS
   filters out changes nothing and is left out of the answer (ormize reports
   only the rows the database wrote);
4. the written rows come back as the mutation's result.

A mutation with no entries (gqlize runs a mutation field's JSON lists before
its CSV uploads, so a CSV-only request brings an empty one) writes nothing
and starts no workflow; temporalize refuses empty mutations.

**Bounded, truthfully.** The caller waits at most the call timeout
(`parton_temporal::call_timeout`): the workflow's execution timeout, its
activity bounded by what is left of it, no commit within temporalize's
margin of the activity's deadline, and the wait itself capped at the
timeout plus 5 s. Every write runs under a fenced workflow id
(`parton-write-<Model>-<op>-…`); temporalize's commit fence
(`Options::commit_fence`, set by `parton-temporalize` on Postgres) records
it in the write's own transaction just before it commits
(`parton_write_committed(id, result)`, security definer: `committed`, the
rows, the transaction's user, in `parton_write_fences`, owner only; it takes
only a fenced id, and removes records older than a day eight at a time).
A named function with a write outside its transaction records the fence
itself first (`fence::record_now`: the same record, and a transaction-local
`parton.write_fence` naming it, so the engine's record after the handler
only sets the result), and reads `fence::abandoned` (owner's connection)
before that write.
On any failure but a refusal (`!ClientError::refused()`: a timeout; a
workflow the client lost track of, `ClientError::lost()`, i.e. a start
error, whose workflow may have started, or a transport or server error
while waiting; or the workflow's own failure, which an earlier attempt's
commit may still beat) the caller takes the key as `abandoned`
(`parton_temporalize::fence::take`, waiting up to 15 s for a commit in
flight): a committed write (by the same caller) is answered as done with
its rows; otherwise nothing was saved, then or later (a late commit's own
record is refused, and it rolls back), and the answer is
`parton_temporal::NO_WORKER` for a timeout or a lost workflow, else the
failure's own answer below; if the wait runs out,
`parton_temporal::OUTCOME_UNKNOWN`. The
claimed models' queues are in `TEMPORAL_AWAITED`.

The write's activity is tried `WRITE_ATTEMPTS` (3) times, 200 ms then
400 ms apart (`write_activity_options()`, unless the request sets its own
`activity_options`): the caller waits for the answer, and Temporal's default
policy would retry a write the database keeps refusing for ever.

Errors: out of time is answered as above (never as a refusal); a caller
failure becomes `Not permitted: <message>` (the guard's wording is kept); a write the caller's input made fail keeps ormize's
wording, as a direct write answers it: a constraint the database refused
(`Validation error`, `SQLITE_CONSTRAINT: …`) or a required field left out
(`notNull Violation: <Model>.<field> cannot be null`); any other failure
becomes `the mutation's workflow failed`, and its cause (the innermost
failure's message), the model and the operation go to the server log at
`error` (`workflow mutations: the workflow failed`); refusals and input
errors are logged at `info`. The cause never reaches the caller. Missing temporalize, engine or Temporal client →
`workflow mutations: … is not available`.

---

## 13. parton-graphql

**Purpose.** The TS `yoga` module: `/graphql.api` over `parton-gqlize`, one
schema per role.

### 13.1 Constants, events, slices

- `PATH` = `"/graphql.api"`.
- `GRAPHQL_OPTIONS` = `"graphql:options"`: `Event<SchemaOptions, RoleRef>`,
  once per role while the schemas are built; slices add query or mutation
  extensions (`parton-items` adds `getPage` and `moveItem`). Allowed by
  `ContextSlice`.
- `ModelSchemaSlice` (`parton-graphql-schema`): adds `model_schema` on
  `SPICEDB_SCHEMA`.

### 13.2 `ContextSlice` (request context)

`ContextSlice::new()`, `.refresh_every(d)` (default 5 min). On `READY`, when
`GqlizeSlice` and `SpiceDbSlice` are loaded, it starts a `ChangeWatcher`
(§10.10) on `model` / `model_field` that calls
`GqlizeSlice::rebuild_variants` after each change and every
`refresh_every`; `SHUTDOWN` stops it. `refresh_permissions(&loaf)` rebuilds
the schemas and temporalize's permissions now.

On `HTTP_LAYERS` it adds a middleware that computes each request's caller
and inserts the `PartonContext` into the request extensions:

1. a `UserRef` an outer layer put in the extensions (such a layer must be
   added to `HTTP_LAYERS` after `ContextSlice`, i.e. outside it) →
   `PartonContext::user(u)`;
2. else `MaybeAuthUser` (an invalid token or no `OAuthSlice` is treated as
   no login): the user by `parton:user_id` claim (browser login) or by
   `subject` (bearer token); a missing or **disabled** user stays anonymous;
3. `CONTEXT_CREATE` with the request's hostname. A failure is logged and
   the request continues as **anonymous** (unlike the core extractor's 500).

### 13.3 `graphql(GraphqlOptions) -> GqlizeSlice`

`GraphqlOptions { admin_roles: Vec<String> (default empty), grantable:
Vec<(type, relation)> (default DEFAULT_GRANTABLE), app_role (default
parton_app), graphiql (default true), csv: Option<CsvLimits> (default None:
uploads off) }`. The slice is:

- `GqlizeSlice::deferred` over `parton_data::models` (every slice's
  `DATA_MODELS`), path `/graphql.api`, GraphiQL per option, ormize RLS
  `parton_data::rls_config(app_role)` (so every request runs as the app
  role);
- context: the request's `PartonContext::to_json()` (anonymous if none);
- `select`: `role_hex(role.id)` of the request's role (no role → 403);
- `variants` on `READY`: for every role from `ROLES`, `SpiceDbPermission::
  load` from SpiceDB as the schema's `permission`, wrapped by
  `parton_data::with_current_user` (every role, the anonymous site default
  included, gets `classMethods.User.getCurrentUser`, §9.5), the CSV limits, the admin
  mutations if the role's name is in `admin_roles`, then the
  `GRAPHQL_OPTIONS` waterfall; key `role_hex(role.id)`. Rebuilt (and swapped
  in without holding up requests) after each `grant`, on SpiceDB changes and
  every `refresh_every` (§13.2); a new role gets its schema on the next
  rebuild.

### 13.4 Admin mutations

Added to the schema of each role named in `admin_roles`:

- `grant(touch: [String!], delete: [String!]): String`: every relationship
  is checked first (`check_grant`), then `GrantWorkflow` runs with a
  **system** context signed by `TemporalizeSlice`; returns the SpiceDB
  revision; then `refresh_permissions` runs, so the caller's next request
  sees the change. A relationship that does not parse → `not a relationship:
  …`; a refused one → `not allowed: <rel>` (nothing is written); a workflow
  failure → `the grant failed`.
- `assignRole(userId: Int!, siteId: Int!, roleId: Int): String`: only on a
  site the caller can `manage` (else `not allowed: you do not manage site
  <id>`); runs `AssignRoleWorkflow` as the system; failure → `the role
  assignment failed`.

**What an admin may grant** (`check_grant(loaf, ctx, grantable, rel)`):

1. `(resource type, relation)` in `GraphqlOptions::grantable`, on any
   object. `DEFAULT_GRANTABLE`: `model#query`, `model#mutate`,
   `model_field#hide`, `model_field#readonly`, `item#viewer`,
   `item#editor`, `item#private_viewer`.
2. `site_role:<id>#member` (role membership) only if the caller can `manage`
   (refused outright when membership is row-owned, §10.8: set it with
   `assignRole`)
   the site role's site, and `site:<id>#admin` only if the caller can
   `manage` that site: `check(site:<id>, manage, user:<caller>)` at `Full`
   (the `site` definition is `parton-items`'; without it nothing passes).
3. Everything else is refused: structure (`item#parent`, `item#site`),
   global `role#member`, unknown types.

`model:<Role|Site|SiteRole>#mutate` is refused before any of these, with
`not allowed: <rel>: <Model> is written only by the system` (§9.2, system
models).

Reaching the mutations is decided by the schema the caller's role gets; the
workflows themselves only accept a system context. Workflow errors are not
passed to the caller.

---

## 14. parton-gqljdt

**Purpose.** The TS `gqljdt` module: each role's schema as minified JSON
Type Definition (graphql-jtd 4.0), for `@parton/ui`.

- `PATH` = `"/gqljdt.api"`. `GqljdtSlice::new()` (CBOR, default) or
  `.json()` (compact JSON). Depends on `GqlizeSlice`.
- `jtd_min(sdl)`: `generate_jtd_min_from_sdl` with a custom scalar resolver
  (`scalar_type`) mapping `GQLTDate` to `timestamp` and gqlize's other
  scalars (`GQLTJson`, `GQLTUpload`, `GQLTBigInt`, `IP`) to `unknown`
  explicitly: the document graphql-jtd's fallback gave, without its
  error log per field. graphql-jtd 0.3 validates the SDL
  first (`Error::Invalid` with every diagnostic); every per-role schema
  gqlize builds, a role that sees nothing included, passes (checked in the
  gqljdt tests and the `parton-graphql` stack test).
- `READY`: for each `(key, sdl)` from `GqlizeSlice::sdls()` build and keep
  the document in memory (`application/cbor` via ciborium, or
  `application/json`); then a task rebuilds them each time
  `GqlizeSlice::rebuilt()` moves (aborted on `SHUTDOWN`).
- `GET /gqljdt.api` → redirect to `/gqljdt.api/<roleHex>` for the caller's
  role (from the `PartonContext` extension), or to `/` without one.
- `GET /gqljdt.api/{hex}` → only the caller's own document: no role → `/`;
  another hex → redirect to the caller's; unknown → 404.

---

## 15. parton-items

**Purpose.** The TS `items` module as rows under RLS, with folder grants in
SpiceDB.

### 15.1 Tables

| Table | Columns |
| --- | --- |
| `items` | `id`, `site_id`, `parent_id`, `ancestor_ids int[]` (root first), `path` (`/news/a`; unique per site by design), `name`, `item_type`, `template_id`, `index`, `values` (JSON) |
| `item_private_values` | `item_id` (pk), `ancestor_ids`, `values` |

### 15.2 SpiceDB definitions and policies

`schema(s)`:

```
definition site { relation admin: user | site_role#member | role#member
                  permission manage = admin }
definition item { relation site: site
                  relation parent: item
                  relation viewer: user | user:* | role#member | site_role#member
                  relation editor: user | role#member | site_role#member
                  relation private_viewer: user | role#member | site_role#member
                  permission edit = editor + parent->edit + site->manage
                  permission view = viewer + edit + parent->view
                  permission view_private = private_viewer + edit + parent->view_private }
  hierarchy: parent
```

`policies(p)`: `items` (type `item`, ancestors `ancestor_ids`; SELECT `view`,
INSERT/UPDATE/DELETE `edit`) and `item_private_values` (id `item_id`,
ancestors; SELECT `view_private`, writes `edit`). `MATERIALIZE` =
`["view", "edit", "view_private"]`. Structure (`parent`, `site`) belongs to
the row and is copied to SpiceDB; grants belong to SpiceDB.

### 15.3 Import

`import_site(db, authz, &ImportSite)` runs as the system:
`ImportSite { site_id, root: ImportItem, roles: {role name: [ImportSet]} }`,
`ImportItem { name, type (default "folder"), templatePath, values,
privateValues, children }`, `ImportSet { r, w, p, paths }`.

1. Every glob is checked first with `subtree(glob)`: `/x/**` and `/x` → `/x`,
   `/**` → `/`; any other wildcard (`*`, `?`, `[`, `{`) or a relative path is
   refused before anything is written.
2. In one transaction: insert rows depth-first (root path `/`), private
   values, then `template_id` from `templatePath` (must be in the import).
3. Role names map to the site's site roles; each set grants `viewer` (`r`),
   `editor` (`w`), `private_viewer` (`p`) on the folder to
   `site_role:<id>#member`. An unmapped role or a non-imported folder fails.
4. Commit, then write `item:<id>#site@site:<site>`, `#parent@item:<p>` and
   the grants to SpiceDB in chunks of 500. Returns path → id.

`import_site` is `import_site_with(db, authz, &site, ImportMode::Create)`:
into an empty site (an existing path fails on the unique index; nothing is
written). `ImportMode::Sync { remove_missing }` brings a deployed site up to
date with a changed file, idempotently (run it every start), and returns an
`ImportReport { ids, added, updated, removed }`:

- imports of one site are serialized (`pg_advisory_xact_lock`), and the
  site's rows are locked;
- a path that exists keeps its id; its row is updated when its name, type,
  position (`index`), values, private values or template differ (the file
  wins); a new path is inserted with its structure relationships;
- with `remove_missing`, rows whose path is not in the file are deleted
  (with their private values; a row other tables still reference fails
  the whole sync), then their relationships in SpiceDB
  (`delete(Filter::resource(item:<id>))`); without it they stay;
- the file's grants are written again (`TOUCH`); grants from anything else
  are kept. A path that moved in the file is a removal plus an addition.
- `ItemsSlice` caches pages up to `cache_ttl`; call `invalidate()` after a
  sync for changed values to show at once.

### 15.4 `getPage(uri: String!, levels: Int): GQLTJson`

Added to every role's schema (`GRAPHQL_OPTIONS`). `ItemsSlice::page(loaf,
ctx, uri, levels)`:

- no site in the context → `null`; `levels` clamped to 0–10 (default 1);
- cache key: site, uri, levels, the SHA-256 of the caller's set ids from
  `authz_member` (`user_id IN (<user>, '*')`), so callers with the same
  sets share pages, and `authz_version` (§10.5), so any committed change to
  the materialized grants or members (materializer or provisional, any
  process) starts a new generation; entries live `cache_ttl` (default 30 s;
  zero disables), expired ones are dropped on insert;
- under `request_txn_json`: the item at `(site, uri)`, else the nearest
  ancestor path whose `values.dynamic` is `true` (the page gets `rest`, the
  remaining path), else `null`; then the root and descendants to `depth +
  levels`, joined with private values (visible only with `view_private`);
- templates named by visible rows are read **as the system**, and their
  values are the defaults under the item's own values and private values;
- each node `{id, path, name, type, values, children}` runs `ITEM_PROCESS`
  = `"item:process"` (`Event<Value, Value>`, args: the context JSON); nodes
  are assembled into a tree;
- errors are logged and answered `getPage failed`.

### 15.5 `moveItem(id: Int!, parentId: Int!): Boolean`

`move_item(loaf, ctx, app_role, id, new_parent)`, under the caller's
RLS transaction: both rows must be visible, the item must not be the root,
both on the same site (`NotFound` otherwise); the new parent must not be the
item or under it (`Cycle`). One `UPDATE` rewrites `parent_id`,
`ancestor_ids` and `path` for the subtree; if the rows updated differ from
the system's count of the subtree (some not editable) or a policy refuses,
the move is rolled back as `Forbidden`. Then, after `RESET ROLE`, the
`ancestor_ids` copies in `item_private_values` and `files` (if those tables
exist) follow. Then SpiceDB's `parent` follows the row: with `TemporalSlice`
and `TemporalizeSlice` loaded, `syncStructureWorkflow` for
`StructureSpec::item_parent()` is **started before the commit** (if it
cannot be started the move is rolled back, `Failed`); its activity waits
for the row lock, copies the committed parent and is retried by Temporal
until SpiceDB takes it (the materializer then follows SpiceDB's stream as
for any change). Without Temporal, `structure::sync` runs after the commit
(3 tries); if all fail the rows have moved and the error says so.
`NotFound`, `Cycle` and `Forbidden` messages are returned to the caller;
`Failed` is logged and answered `the move failed`. A successful move
invalidates the page cache. Row visibility never waits for SpiceDB: the
policies use `ancestor_ids`.

### 15.6 Builder

`ItemsSlice::new()`, `.cache_ttl(d)`, `.invalidate()`. Handlers:
`SPICEDB_SCHEMA` (definitions), `DB_SCHEMA` (both tables), `GRAPHQL_OPTIONS`
(the two extensions). The RLS policies are applied by the app (§23.4).

---

## 16. parton-files

**Purpose.** The TS items' file fields at `/file.api`, on S3-compatible
storage (RustFS; path-style URLs).

- Table `files { id, item_id, ancestor_ids (the item's ancestors then the
  item), key, name, content_type, size }`.
- `policies(p)`: `files` as resource type `item`, id `item_id`, ancestors
  `ancestor_ids`; SELECT `view`, INSERT `edit`, DELETE `edit`. A file is
  its item's (apply them only when the `files` table exists, i.e. with
  `FilesSlice`).
- `S3Config { endpoint, bucket, access_key, secret_key, region,
  public_endpoint, timeouts }`, `from_env()` (`S3_ENDPOINT`, `S3_BUCKET`,
  `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY`, `S3_REGION` default
  `us-east-1`, `S3_PUBLIC_ENDPOINT` optional, `StoreTimeouts::from_env`);
  `Debug` hides the keys. `Store` uses presigned requests (60 s) over
  reqwest (rusty-s3), bounded by `StoreTimeouts { connect, read, request }`
  (10 s / 30 s per read / 120 s): connecting, each read (the headers, then
  every body chunk: an idle timeout, so `get` / `get_stream` downloads are
  never cut off while they move), and each request answered whole (put,
  delete, list, the bucket checks). Unit test
  `a_store_that_never_answers_fails_within_the_bounds` (a stub server
  that never answers, or stalls half-way through a body).
- `Store` (from `FilesSlice::store()` or `Store::new(&config)`), for apps
  and workers:
  - `put(key, content_type, body)`, `get(key)` (a `reqwest::Response`),
    `delete(key)` (a missing object is done), `ensure_bucket()`;
  - `get_stream(key) -> Option<ObjectStream { content_type,
    content_length, stream }>`: the body as a `Stream` of `Bytes` chunks,
    never buffered whole (`None`: no such object; `.collect()` for small
    ones);
  - errors read S3's XML error body (`S3Error { status, code, message }`,
    `S3Error::parse`): only a `404` whose code is `NoSuchKey`, or that has
    none, is "no such object" (`None` from `get_stream`, done for
    `delete`); a missing bucket (`404 NoSuchBucket`), refused credentials
    (`403`: `AccessDenied`, `InvalidAccessKeyId`, `SignatureDoesNotMatch`)
    and any other failure are errors naming the status and code
    (`object store: get answered 404 Not Found (NoSuchBucket: …)`): a
    configuration error to fix or retry, never "missing";
  - `probe_bucket()`: `check_bucket` with a typed error, `BucketError
    { kind, message }`: `BucketErrorKind::Unreachable` (the request
    failed), `Missing` (`NoSuchBucket`), `Denied` (`401` / `403`) or
    `Other`; `kind.is_configuration()` for `Missing` / `Denied` (a worker
    waiting for its store stops at once on those, retries the others);
  - `check_bucket()`: one listing of at most one key; for workers at
    startup. Fails with `object store: the bucket `<b>` does not exist at
    <url> (…NoSuchBucket…); create it, or fix S3_BUCKET / S3_ENDPOINT`,
    `object store: the bucket `<b>` at <url> refused these credentials
    (403 Forbidden (<code>: …)); check S3_ACCESS_KEY_ID /
    S3_SECRET_ACCESS_KEY and the bucket's policy`, `object store: checking
    the bucket `<b>` at <url> answered <status> (<code>: …)`, or `object
    store: cannot reach <url> to check the bucket `<b>`: <error>`;
  - `presign_get(key, expires_in, &GetOptions { content_disposition,
    content_type })` and `presign_put(key, expires_in, &PutOptions {
    content_type, content_disposition }) -> Presigned { url, headers,
    expires_at }`: URLs on `public_endpoint` (else `endpoint`; the
    signature covers the host). GET overrides travel as
    `response-content-*` query parameters (signed); PUT values are signed
    headers the uploader must send exactly (`Presigned::headers`), else S3
    answers 403. `expires_in` must be 1 s to 7 days (`MAX_EXPIRY`); values
    with control characters are refused. Anyone holding a URL can use it
    until it expires: hand them out only after the caller's own check;
  - `presign_get_stable(key, &GetOptions)`: the **same URL** for the same
    key and options throughout a time bucket, so a polling page keeps its
    browser cache (thumbnails). It is signed at the bucket's start
    (`floor(now / bucket) * bucket`, `sign_with_time`) and lasts the stable
    expiry from there: valid for at least `expires - bucket` after it is
    handed out. `Store::stable_signing(StableSigning { bucket, expires })`
    (default 15 min / 1 h; `StableSigning::new` checks 1 s ≤ bucket <
    expires ≤ 7 days); `presign_get_stable_at(key, options, now)` for a
    given time. No cache: signing is a local HMAC;
  - `list(prefix) -> Vec<ObjectInfo { key, size, last_modified, etag }>`
    (ListObjectsV2, every page, key order);
  - `delete_prefix(prefix) -> usize`: lists, then `DeleteObjects` in
    batches of 1000 (`Content-MD5`); an empty prefix (the whole bucket) is
    refused; a per-key error fails the call.
- `FilesSlice::new(config)`, `.max_bytes(n)` (default 64 MiB), `.store()`.
  `INITIALIZE` ensures the bucket (HEAD, else create; 20 tries); `DB_SCHEMA`
  registers `files`.

Routes:

- `GET /file.api/{id}`: reads the row under `request_txn` for the request's
  `PartonContext` (anonymous if none), then streams the private object with
  `Content-Type`, `Content-Length`, `Content-Disposition: inline;
  filename="<safe name>"` (ASCII alphanumerics, `.-_ `, ≤ 120 chars) and
  `X-Content-Type-Options: nosniff`. Not visible or missing → **404** `no
  such file` (indistinguishable); DB error → 500; store error → 502.
- `POST /file.api` (`multipart/form-data`: `itemId`, `file`): requires a
  non-empty `GraphQL-Require-Preflight` or `X-Requested-With` header (else
  400); file larger than `max_bytes` → 413; missing fields → 400. Under the
  caller's RLS transaction it inserts `files` from the item row (so the item
  must be visible, and the INSERT passes only with `edit`); otherwise
  **403** `You may not add files to this item.` It then puts the object
  (key `files/<nanos>-<pid>`) and commits; if the commit fails the object
  is deleted again (best effort, logged). Answers **201** `{"id", "uri":
  "/file.api/<id>"}`. Errors are `{"error": "…"}` without internal detail.
- `DELETE /file.api/{id}`: under the caller's RLS transaction, a file the
  caller cannot see → **404** `no such file`; `DELETE … RETURNING key`
  filtered or refused by the `edit` policy → **403** `You may not remove
  files from this item.`; else commit, then delete the object (a failure is
  logged: the row is gone, so the object is unreachable) and answer
  **204**. No preflight header is needed: a `DELETE` is never a CORS simple
  request. `Store::delete(key)` treats a missing object as done.

---

## 17. parton-event-log

**Purpose.** The TS `event-logs` module: an append-only `<table>_log` per
listed table.

`EventLogSlice::new().table(name)…`; on `DB_READY` (Postgres only; a no-op
elsewhere) runs `ddl(table)` for each:

- `CREATE TABLE IF NOT EXISTS "<t>_log" (id bigserial PRIMARY KEY, at
  timestamptz DEFAULT now(), operation text, row_data jsonb, user_id text)`;
  `REVOKE ALL … FROM PUBLIC` (the request role cannot read it);
- `"<t>_log_write"()`: `SECURITY DEFINER`, `search_path = pg_catalog,
  public`, inserts `TG_OP`, `to_jsonb(NEW or OLD)` and
  `NULLIF(current_setting('app.user_id', true), '')` (NULL for the system);
  trigger `AFTER INSERT OR UPDATE OR DELETE … FOR EACH ROW`;
- `"<t>_log_append_only"()` raises on `UPDATE` / `DELETE` of the log,
  even for the owner.

Table names must be plain identifiers of at most 59 characters (`_log`
suffix fits 63). The logged table must exist by then: list slices that
create tables in `DB_READY` before this one. TS bugs fixed: every
non-system save rejected, boot-mode-dependent shape, interpolated names.

---

## 18. parton-migrate

**Purpose.** The TS `migrator`, over ormize's adapter interface.

- `trait Migration { fn name(&self) -> &str; fn up(&self, db: &dyn
  Connection) -> BoxFut<Result<(), OrmError>>; }`.
- `Sql::new(name, statements)`, `.on(Backend)` (run only on that backend;
  recorded as applied everywhere); `Tables::new(name, &registry, &[models])`
  (ormize's `create_table` for each model's entity and join entities,
  deduplicated).
- `run(pool, migrations)`: `CREATE TABLE IF NOT EXISTS parton_migrations
  (name VARCHAR(255) PRIMARY KEY, applied_at BIGINT NOT NULL)`; a name listed
  twice is an error; each pending migration runs in its own transaction in
  list order and is recorded there; the first failure rolls back and stops
  (`migrate: \`name\` failed: …`).
- `MigrateSlice::new().migration(m)….pool(|loaf| Pool)` (default: ormize's
  SeaORM adapter over `SeaOrmSlice`). On `LOAD` it unshifts `migrate:up`
  (`HANDLER`) on `DB_READY` once, so migrations run right after the
  connection, **before any other `DB_READY` handler**, and a failure fails
  `start()`. `DB_SCHEMA` still runs first: use `SchemaMode::None` with
  migrations, or create what the schema step itself needs first with
  `before_schema`.
- `.before_schema(m)`: migrations that run on `DB_CONNECTED` instead
  (unshifted `migrate:before-schema`, `BEFORE_SCHEMA_HANDLER`): after the
  connection, **before** `DB_SCHEMA` and the schema step (`CREATE EXTENSION
  IF NOT EXISTS postgis` before `SchemaMode::Sync` creates a geometry
  column). Same table and rules; a name may appear once across both lists
  (checked at `LOAD`). Constants: `NAME` = `migrate`, `TABLE` =
  `parton_migrations`.

---

## 19. parton-cors

**Purpose.** The TS `cors` module: a tower-http `CorsLayer` over the whole
app through `HTTP_LAYERS`.

- `CORS_CONFIGURE` = `"cors:configure"`: `Event<CorsOptions>`, run inside
  the slice's `HTTP_LAYERS` handler (on `READY`), before the layer is built.
- `CorsOptions { origins, methods (default GET, HEAD, PUT, PATCH, POST,
  DELETE), headers (empty: mirror the preflight's request headers),
  expose_headers, credentials, max_age }`; `WILDCARD` = `"*"`.
- `layer()`: origins compared exactly (`scheme://host[:port]`, no path;
  otherwise an error); default **no origin** (no CORS headers);
  **credentials with any wildcard (origin, method, header, exposed header)
  is an error**, which fails `start()`; invalid header values or methods are
  errors.
- Builder: `CorsSlice::new()`, `with_options`, `.origin`, `.methods`,
  `.headers`, `.expose_headers`, `.credentials`, `.max_age`, `.options()`.
  The first slice in `HTTP_LAYERS` is innermost: add `CorsSlice` after
  slices whose layers refuse requests, so preflights are answered first.

---

## 20. parton-healthz

**Purpose.** The TS `healthz` module, grown into the probe port: the
Kubernetes probes on their own listener, answering from the slice's own
`INITIALIZE` until the end of `SHUTDOWN`.

- `DEFAULT_ADDR` = `127.0.0.1:9876`; `PATH` = `/healthz`, `STARTUP_PATH` =
  `/startupz`, `LIVENESS_PATH` = `/livez`, `READINESS_PATH` = `/readyz`
  (`PATHS`); `PROBE_TIMEOUT` = 750 ms (`.probe_timeout(d)`).
- `GET /startupz` → `200` when the loaf is `Phase::Running`, else `503`.
- `GET /livez` → sandwich's liveness report within the timeout: `200`
  unless stopping or a liveness check fails, else `503`. No parton slice
  declares a dependency as a liveness check.
- `GET /readyz` → `200` when sandwich's readiness report passes (running,
  every slice loaded and none degraded, every readiness check: `database`,
  `spicedb`, `bucket`, `temporal`, the app's) and the `HEALTHZ_CHECK` chain
  says `true`; else `503`.
- Bodies: `<what>: ok|not ok`, `phase: <phase>`, then one `<check>: ok|not
  ok` line per check (`healthz-checks` for the chain); a failure's reason is
  logged at `warn`, never answered.
- `GET /healthz` → `/readyz`'s verdict as `200 OK` / `500 Not OK`.
- `HEALTHZ_CHECK` = `"healthz:check"`: `Event<bool>`, run with `condition`
  from `true`; the chain stops at the first `false`; an error counts as
  unhealthy (logged, never answered).
- `INITIALIZE` binds (busy port fails `start()`), serves at once, and pushes
  `healthz:drain` to the end of `SHUTDOWN` (the server stops after every
  slice's handler). The loaf is `Stopping` from the start of shutdown, so
  every probe fails from then on. Add the slice first: only the slices
  initialised after it start while it answers. TS bugs fixed: inverted cron
  check, shutdown handler never registered.
- `HealthzSlice::new()`, `::bind(addr)`, `.probe_timeout(d)`,
  `.local_addr()`, `.is_serving()`, `.stop()`; `check(&loaf)`,
  `router(loaf)` (the routes, for in-process tests).

---

## 21. parton-metrics

**Purpose.** The TS `metrics` module: a Prometheus registry at
`GET /metrics` (text format), through `HTTP_ROUTES`.

- `METRICS_REGISTRY` = `"metrics:registry"`: `Signal<Registry>`, emitted in
  `INITIALIZE` with a fresh registry (so restarts can re-register).
- Every metric carries `app=<jam name>` plus `.label(k, v)` labels (`app`
  can be overridden); label names must match `[a-zA-Z_][a-zA-Z0-9_]*` and
  not start with `__` (otherwise `start()` fails). On Linux the process
  collector is registered unless `.process_metrics(false)`.
- `.path(p)` (default `/metrics`), `.registry()`, `.render()`; `Metrics`
  handler parameter / `Inject<Metrics>`.
- The endpoint is unauthenticated (like the TS one): restrict it by network
  policy or a layer.

---

## 22. parton-cli

**Purpose.** The TS `cli` module: an app command line built with clap from
slice subcommands.

- `CLI_CONFIGURE` = `"cli:configure"`: `Event<Command>`.
- `CLI_RUN` = `"cli:run"`: `Event<CliOutcome, ArgMatches>`, run with
  `condition` until a handler returns `CliOutcome::Exit(code)`.
- `CliSlice::new()` (root command named after the jam) or
  `with_command(cmd)`; `.command(&loaf)`; `dispatch(&loaf, matches)`.
- `run(jam, args)`: load (any load failure is an error), build the command,
  parse (help and usage errors return before `initialize`), `initialize`
  (not `READY`; a serving subcommand calls `loaf.ready()` itself), dispatch,
  and `shutdown` even if the subcommand failed.
- `main(jam) -> ExitCode`: help to stdout (0), usage errors with clap's code
  (2), unhandled or no subcommand → message and 2, other errors → 1.
  `clap_error(&e)` recovers the `clap::Error`.

---

## 23. Examples

### 23.1 `todo-api`

A `todo` entity on `SeaOrmSlice` and a REST API on `AxumSlice`: `GET/POST
/todos`, `GET/PATCH/DELETE /todos/{id}`. `ADDR` (default `127.0.0.1:3000`),
`DATABASE_URL` (default `sqlite::memory:`).

### 23.2 `greetings`

`POST /greetings` (`{"name"}`) starts `GreetWorkflow` through
`Inject<TemporalClient>` and waits; its activity writes to the database;
`GET /greetings` lists them. Uses all three infrastructure slices
(`TemporalSlice::from_env()`).

### 23.3 `library-graphql`

A gqlize API (authors, books) with GraphiQL; the `x-user-id` header becomes
the context's `user`, and a role-based scope lets users read every book but
write their own. `src/bin/gqlize.rs` runs gqlize's CLI (`build`, `print`,
`check`, `rls:sql`) over the models.

### 23.4 `parton-server`

The TS `apps/server` on these slices. Slices: `SeaOrmSlice`, `DataSlice`
(with `SpiceDbRoles`), `FieldHashSlice`, `SpiceDbSlice::from_env`, `PartonAuthzSlice`,
`ModelSchemaSlice`, `authz.materialize(MaterializerSlice::new()
.materialize("item", MATERIALIZE))`, `ItemsSlice`, `EventLogSlice`
(`items`), `AuthzFileSlice` (base policies: items, and files when loaded),
`TemporalSlice` (`poll_from_env`: every queue
the slices serve unless `PARTON_TEMPORAL_QUEUES` picks a subset), `TemporalizeSlice` (key
`PARTON_SIGNING_KEY`; RLS as `parton_app`, the default), `WorkflowsSlice`,
`WorkflowMutationsSlice` for `Site`, `SiteRole`, `User`, `Role`, `Config`,
`AxumSlice` (memory sessions), `AuthLocalSlice` (admin role `admin`;
forgot / reset password with `RESET_URL` when email is on), `ContextSlice`,
`graphql` (admin role `admin`), `GqljdtSlice`, `HealthzSlice`,
`MetricsSlice`; optionally `EmailSlice` (`SMTP_HOST`; templates from
`EMAIL_TEMPLATES`; its activities on `parton.email`), `CorsSlice` (`CORS_ORIGINS`, credentials on),
`FilesSlice` (`S3_ENDPOINT` set) and `OAuthSlice` (`OIDC_ISSUER`; prefix
`/auth.api`, `OIDC_CLIENT_SECRET`, `OIDC_REDIRECT` enables the browser
login).

The authorization is `examples/parton-server/authz.yaml` (built in;
`AUTHZ_FILE` names another file), applied by `AuthzFileSlice` on
**`INITIALIZE`** (after SpiceDB connected and `DB_READY`, before any
`READY` reads grants): roles `admin` (`"*": [query, mutate]`) and
`public` (`Site: [query]`); the row policies are the items policies, the
files policies when `S3_ENDPOINT` is set (`FilesSlice` is loaded), and
`.model(table, name)` for every other `DATA_MODELS` model, so every table
the request role touches has policies.

---

## 24. Authorization model, end to end

### 24.1 Principles

- **SpiceDB is the source.** Who may do what (model access, field
  visibility, item grants, site admin, role membership per site) is SpiceDB
  relationships. There are no role documents.
- **Postgres RLS is the enforcement** for rows. Policies cannot call
  SpiceDB, so the materializer copies the needed permissions into
  `authz_grant` / `authz_member`, and `parton_can` reads them.
- **Structure is owned by the row, grants by SpiceDB**: `parent` / `site`
  relationships are written from the row (import; `moveItem` through
  `syncStructureWorkflow`, which copies the committed row); grants are
  written to SpiceDB and copied back by the materializer.
- RLS-enforced permissions use unions, arrows, wildcards and nested sets
  only; the schema model refuses anything else.
- Postgres only for anything under authz (`request_txn` refuses other
  backends; items and files enable sea-orm's `postgres` feature).
- **One file per deployment** (`parton-authz`, §10.13) declares roles, site
  roles, model / field / item grants, extra definitions, static
  relationships, relationships copied from rows and row policies; the loader
  writes them to SpiceDB and Postgres idempotently and only ever removes
  what it wrote.

### 24.2 The caller: `PartonContext` and `CONTEXT_CREATE`

1. The principal: an outer layer's `UserRef`, else the OIDC login (the
   provisioned user by `parton:user_id` or `subject`; disabled → anonymous),
   else anonymous (`ContextSlice`, §13.2). In Temporal, the signed context's
   user, reloaded (§11.3).
2. `CONTEXT_CREATE` (`DataSlice`): site by id or hostname (default site
   otherwise); role from SpiceDB (`SpiceDbRoles`: the user's
   `site_role:<id>#member` among the site's site roles), else the site's
   default site role; only enabled roles; explicit roles kept; the system
   passes through.
3. The context travels as `to_json()` into gqlize / ormize / temporalize:
   `user` (the principal for RLS settings and scopes), `role` (picks the
   schema and the permission), `site` (RLS `app.site_id`), `override`.

### 24.3 What a role reaches: the permission plugin

- Model level: `model:<Name>#query` / `#mutate` for `role:<id>#member`.
- Field level: `model_field:<Model>/<field>#hide` / `#readonly`.
- GraphQL loads each role's `SpiceDbPermission` into that role's schema
  (`/graphql.api` variant `role_hex(id)`); `/gqljdt.api/<roleHex>` is that
  schema's JTD. temporalize loads the same per role into
  `SpiceDbPermissions`. Both load on `READY` and again after a `grant`,
  after any change to SpiceDB's `model` / `model_field` relationships (each
  process follows SpiceDB's stream) and every 5 minutes; the new schemas
  are swapped in while requests keep the ones they picked. The system is
  not gated; an unknown role or no role gets nothing.
- RLS enforces the same model-level rule on tables without row grants of
  their own (`RlsPolicies::model`): the caller's role (`app.role_id`) reads
  rows with `model:<Name>#query` and writes them with `#mutate`, from the
  materialized grants.

### 24.4 Which rows: materializer, policies and request roles

- **Every request** runs as `parton_app` (`NOLOGIN NOBYPASSRLS`) via `SET
  LOCAL ROLE` with `app.user_id` / `app.site_id` / `app.role_id` set per
  transaction (`rls_config` for gqlize/temporalize, which open the
  transaction from the config alone; `request_txn[_json]` for direct
  code). The system runs
  as the connecting owner, outside RLS; code that does this by name takes
  `SystemDb`. Every table the request role touches needs policies (a
  `TablePolicy`, or `.model(..)`); a table with none is a permission error
  (fail closed).
- Tables with a `TablePolicy` are `FORCE ROW LEVEL SECURITY`; policies call
  `parton_can(type, ids, perm)`; hierarchy tables pass `ancestor_ids || id`
  (a folder grant covers its subtree, a new child is visible at once, an
  insert is checked against its ancestors). Locked tables give the request
  role nothing.
- The materializer keeps `authz_*` in step with SpiceDB's `Watch` stream
  under a lease; only the materializer (and provisional writes in an
  application transaction) write `authz_*`.

### 24.5 Read-your-writes: provisional rows

A grant or role change runs as a workflow (a structure change through
`parton.syncStructure` writes its provisional rows in the row-locking
transaction): `parton.provisional` writes the
implied rows (`provisional_at = now`) so RLS sees the change when the
workflow returns, then `parton.spicedbWrite` writes SpiceDB (retried by
Temporal). The rules:

- additions are visible at once;
- a provisional row SpiceDB never confirms is dropped by the sweep after
  `provisional_ttl`;
- **removals fail closed and apply before additions**: a removed member
  leaves the sets that derive from the removed relationship (precisely on
  Postgres, every set of the kinds it feeds elsewhere; see "Provisional
  rows"), and the materializer restores what SpiceDB still grants;
- confirmed rows are never downgraded to provisional.

### 24.6 Signed contexts in Temporal

Workflow input is writable by anyone who can start workflows on the
namespace, so contexts are HMAC-signed and name only the user, host, site id
and the system flag, with a signed issue time and expiry (24 h by default),
so a captured context stops working. The worker verifies the signature and
the expiry, reloads the user
(missing or disabled: refused), and rebuilds role, site and site role
through `CONTEXT_CREATE`. A refusal never says why. Then
`TEMPORALIZE_REQUEST` lets slices refuse or rewrite each request.

### 24.7 Workflow injection and system-only core mutations

- Writes (and CSV uploads) to models claimed by `WorkflowMutationsSlice`
  run as temporalize's `mutateWorkflow` / `csvWorkflow` with the caller
  signed; temporalize writes directly (`ScopeCx::direct`) so it never
  re-dispatches; under RLS when `TemporalizeSlice::rls` is set. A
  multi-model `csvImport` touching a claimed model is refused (§28).
- Core mutations (`grantWorkflow`, `assignRoleWorkflow`,
  `provisionUserWorkflow`) accept only a context signed for the system; a
  user's signed context fails non-retryably with `Parton.Forbidden`. They
  are reached from the admin roles' `grant` / `assignRole` GraphQL
  mutations (limited as §13.4 says) and from `OAUTH_LOGIN`;
  `syncStructureWorkflow` from `moveItem`.

---

## 25. Security invariants

Each is enforced in code and, where noted, covered by tests that must be
kept.

**HTTP and sessions**

1. The session cookie defaults to `SameSite=Lax`, `HttpOnly`, `Secure`
   (§4.3); `Strict` would break the provider's redirect back.
2. 5xx responses carry only the status text; details are logged (§4.4).
3. `GqlizeSlice` accepts a `POST` only as JSON, or as multipart with a
   non-empty preflight header; anything else is 415 / 400. Its websocket
   refuses a browser `Origin` that is neither the server's own host nor in
   `ws_origins` (`tests/http_upload.rs`, `tests/ws.rs`).
4. `POST /file.api` needs a preflight header (`GraphQL-Require-Preflight` or
   `X-Requested-With`); a file the caller may not see is a 404 like a
   missing one (on `GET` and `DELETE`); adding and removing need `edit` on
   the item; objects stay in a private bucket and are streamed with
   `nosniff` and a sanitised file name.
5. CORS defaults to no origin and refuses credentials with any wildcard; a
   request from an origin it does not allow gets no `access-control-*`
   header at all (`tests/cors.rs`).
6. `/metrics` is unauthenticated by design; the probes (`/startupz`,
   `/livez`, `/readyz`, `/healthz`) are on their own loopback listener by
   default and never say why a check failed.
6a. Logout (`parton-axum-oauth`, `parton-auth-local`) is `POST` only, as
   JSON or with a preflight header: a `GET` (405) or a form (415) from
   another site cannot log a user out (`tests/oauth.rs`,
   `tests/auth_local.rs` check both refusals and that the session stays).

**Authentication** (`parton-axum-oauth`, `tests/oauth.rs`)

7. `HS*` and `none` tokens are never accepted (tested with an HS256 token
   keyed by the public JWK and an `alg: none` token).
8. A failed bearer token answers only `invalid token`; login failures answer
   `login failed` / `login refused`, never the provider's `error` value;
   reasons are logged (`tests/oauth.rs` checks the callback body).
9. After login only on-site paths are redirect targets (`return_to`
   checks; `//evil`, absolute URLs, `\`, control characters and
   whitespace, lookalikes and their percent-encoded forms are refused).
10. The login flow is single-use, bound to state, nonce and PKCE S256, and
    expires after 10 minutes; the session id is cycled at login; logout
    flushes the session from the store; logins last `session_ttl` and are
    not refreshed.
11. The discovery issuer must equal the configured issuer; the ID token's
    `aud` must be the client id and `azp`, if present, the client.

**Authorization**

12. SpiceDB is the source, RLS the enforcement; every GraphQL and
    temporalize request runs as the request role (an `RlsConfig` alone
    activates it upstream), which has no
    `BYPASSRLS` and cannot read `authz_*` (`parton_can` / `parton_role_can`
    are `SECURITY DEFINER`, executable only by the app role). Rows through
    `/graphql.api` and through temporalize writes follow RLS
    (`parton-graphql` stack test).
13. Every identifier interpolated into DDL (`RlsPolicies`, event-log tables,
    the app role in `request_txn`) is checked against a plain-identifier
    pattern; values go through bind parameters.
14. Provisional rows: additions visible at once, unconfirmed ones dropped,
    removals fail closed and apply before additions
    (`parton-spicedb` stack test).
15. Core mutations are system-only; a user's signed context is refused
    without retries (`parton-workflows` stack test). The admin `grant` only
    reaches `GraphqlOptions::grantable` relations, and role membership /
    site admin (and `assignRole`) only on sites the caller can `manage`;
    refused cases write nothing (`parton-graphql` stack test).
16. `parton-temporalize` never trusts a context it did not sign: unsigned,
    tampered, foreign-key-signed, expired (or expiry-extended),
    missing-user and disabled-user contexts are all refused with one
    message (`tests/temporalize.rs`); through a per-model activity on a
    Temporal server too, with the model left out and headers claiming the
    system (refused without a signed context, never elevating one).
17. Signed contexts never carry a role; the workflow mutation plugin signs
    only user and site id.
18. A disabled user is anonymous over HTTP (`ContextSlice`) and refused in
    Temporal.
19. Event logs are append-only (even for the owner) and unreadable by the
    request role.

**Runtime**

20. Handlers take `self: Arc<Self>`; no `std::sync::Mutex` guard is held
    across `.await` (denied by clippy); bad slices fail into
    `LoadReport::failures` or an `Error`, never a panic.
21. Temporal workers run on `spawn_blocking` threads via
    `Handle::block_on`, never `tokio::spawn`.
22. axum and Temporal drain before any other slice's `SHUTDOWN`.

**Authorization file** (`parton-authz` stack test)

23. The loader deletes only relationships recorded as its own in
    `authz_file_owned` (per source), plus the relations its copies own;
    relationships written by anything else survive apply, revoke and
    re-grant. Re-applying an unchanged file changes nothing.
23a. A copy's rows own its relation: a removal of a user's relationship
    is revoked in the writing transaction and stays revoked through every
    recompute, rebuild and sweep until SpiceDB no longer has it (or a row
    implies it again); with row-owned role membership (§10.8) a demotion
    applies to the gate, the schema and RLS at its commit, whatever SpiceDB
    is doing.
23b. Holding removals costs what a batch touches, not how many are held
    (`tests/held.rs`, 1,001 and 10,000 held, the copies synced by hand):
    a batch that writes no row for their users runs the same few
    statements and no SpiceDB read for them at either count; one that
    writes them all back (a staff change recomputing their sets) revokes
    them again in a constant number of statements, inside 20 s at 10,000
    (the app's wait is 60 s); none comes back, and they clear once the
    sync's fence is applied. A removal marked applied with no usable fence
    (none, expired, an old format) is given one by the sweep and cleared,
    never held forever, and stays revoked meanwhile.
24. Row conditions (`when`, `filter`, `insert_check`) are trusted SQL from
    code or the deployment's file, never request input; they are checked
    for slips (no `;`, comments or unbalanced parentheses / quotes), and
    every identifier and fixed object id is checked before it reaches DDL.
25. A presigned URL (`parton-files`) is a bearer capability until it
    expires (at most 7 days); its overrides and signed headers cannot be
    changed without breaking the signature.

**Local login and email** (`parton-auth-local` `tests/auth_local.rs`,
`parton-email`)

26. A local login uses the OIDC login's session (`begin_session`: new
    session id, `SessionUser` under `parton.oauth.user`); logout flushes it
    from the store; a user disabled or deleted after the login loses the
    session on the next request.
27. Every failed local login answers `401 {"error": "Invalid username or
    password"}` (unknown user, wrong password, disabled user, no local
    password, oversized password); the reason is logged. Unknown users
    verify a dummy argon2id hash, and a failed legacy check is padded the
    same way.
28. Failed logins are limited per account name (unknown names too) and per
    client address; forgot-password per address, and reset mails per
    account (silently). Counted in the database (`auth_rate_limits`): every
    replica shares the counts and a restart keeps them; a limiter error
    fails closed (`503`).
29. Its `POST`s accept only `application/json` (`415` otherwise).
30. Forgot-password answers `200 {"ok": true}` before doing anything that
    depends on the account. A user without a local password gets a link
    (setting their first) only as `reset_sets_first_password` allows; one
    with an SSO subject under `UnlessSso` never does (the SSO mail, if a
    template is set; the reset re-checks the policy). Reset tokens are 256 random bits, stored as
    SHA-256, expire (1 h), are used up by one conditional update, and a
    reset drops the user's other pending tokens.
31. Passwords are stored as argon2id; legacy bcrypt is only verified, then
    replaced. `setPassword` is admin-only, runs as a system-only workflow
    (a user's or forged context is refused) and carries the hash, never the
    password. The password tables are granted to no request role.
32. Email values are HTML-escaped into the rendered HTML (no raw form, no
    template logic); secret values are not exposed as model fields and are
    cleared once the email is sent or failed.

**Current user and copies** (`parton-data` `tests/data.rs`, `parton-authz`
and `ui_live` stack tests)

33. `getCurrentUser` answers only the context's own user (no arguments;
    `null` for anonymous and the system), and gives a role that may not
    read `User` nothing else of it: no list, no field but `id`, no
    relationship, no write.
34. A copy's trigger queues in the writing transaction, through a
    `SECURITY DEFINER` function; the request role has no grant on
    `authz_copy_queue`. Queued rows are deleted only after SpiceDB took the
    sync; a failed sync leaves them for the next try.

---

## 26. Configuration and environment variables

The crates read environment variables only in the `from_env` constructors
listed (and the connect timeouts at `INITIALIZE` when the builder set none);
everything else is builder configuration.

| Variable | Read by | Meaning |
| --- | --- | --- |
| `SPICEDB_ENDPOINT`, `SPICEDB_PRESHARED_KEY` | `SpiceDbSlice::from_env` | gRPC endpoint (`http://host:50051`) and key; both required |
| `TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE`, `TEMPORAL_API_KEY`, `TEMPORAL_TLS_*`, `TEMPORAL_PROFILE` | `TemporalSlice::from_env` (Temporal's config loader; also `temporal.toml`) | default `localhost:7233`, `default` |
| `S3_ENDPOINT`, `S3_BUCKET`, `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY`, `S3_REGION`, `S3_PUBLIC_ENDPOINT` | `S3Config::from_env` | region defaults to `us-east-1`; the public endpoint (optional) is the host presigned URLs name |
| `S3_CONNECT_TIMEOUT`, `S3_READ_TIMEOUT`, `S3_REQUEST_TIMEOUT` | `StoreTimeouts::from_env` | 10 s to connect; 30 s per read (headers, then each body chunk: an idle timeout, so streamed downloads are never cut off while they move); 120 s for a whole non-streamed request |
| `AUTHZ_FILE` | `parton-server` | the authorization file (default: the built-in `authz.yaml`) |
| `ADDR`, `DATABASE_URL` | examples | listen address; database (`todo-api`, `greetings`, `library-graphql` default to `sqlite::memory:`; `parton-server` requires it) |
| `PARTON_SIGNING_KEY` | `parton-server` | the `TemporalizeSlice` HMAC key (≥ 32 random bytes) |
| `SMTP_HOST`, `EMAIL_FROM`, `SMTP_PORT`, `SMTP_SECURITY` (`none` / `starttls` / `tls`), `SMTP_USERNAME`, `SMTP_PASSWORD` | `SmtpConfig::from_env` (`parton-email`) | `parton-server` loads `EmailSlice` when `SMTP_HOST` is set |
| `EMAIL_TEMPLATES`, `RESET_URL` | `parton-server` | template seed directory; the reset page (enables forgot / reset password, with email) |
| `MAILHOG_SMTP`, `MAILHOG_API` | `parton-email` tests | your own MailHog (`host:port`, `http://host:port`) |
| `OIDC_ISSUER`, `OIDC_CLIENT_ID`, `OIDC_CLIENT_SECRET`, `OIDC_REDIRECT` | `parton-server` | OIDC; the redirect enables browser login (`/auth.api/...`) |
| `CORS_ORIGINS` | `parton-server` | comma-separated origins (credentials on) |
| `PARTON_TEMPORAL_CONNECT_TIMEOUT`, `PARTON_SPICEDB_CONNECT_TIMEOUT`, `PARTON_DB_CONNECT_TIMEOUT` | `TemporalSlice`, `SpiceDbSlice`, `SeaOrmSlice` at `INITIALIZE`, unless set on the builder | how long start retries a transient connection failure (default 30 s each; `30`, `30s`, `500ms`, `2m`) |
| `PARTON_TEMPORAL_QUEUES`, `PARTON_TEMPORAL_WORKER_THREADS`, `PARTON_TEMPORAL_CALL_TIMEOUT` | `parton-server` (`TemporalSlice::poll_from_env`) | which queues this process polls (default all; e.g. `parton.workflows`, `parton.*,!parton.email`; `none`: API-only); worker threads (default 1); how long a request waits for a worker (default 30 s) |
| `REDIS_URL` | session tests | Redis session tests (feature `redis`) |
| `PARTON_LOCAL_STACK`, `PARTON_OWN_TEMPORAL`, `PARTON_STACK_IN_DOCKER`, `FOUNDATION`, `CARGO_WRAPPER`, `POSTGRES_IMAGE`, `SPICEDB_IMAGE`, `RUSTFS_IMAGE`, `TEMPORAL_IMAGE` | `test-support/spicedb-stack.sh` | repo-local stack vs established foundation, per-run Temporal dev server, Docker cargo runner (`test-support/cargo-docker.sh`), images |

Notable defaults: app role `parton_app`; workflow queue `parton.workflows`;
model queues `parton.<Model>`, functions `parton.functions`; core queue
`parton.core`; one shared worker thread; session cookie `parton.sid` (24 h inactivity);
login TTL 8 h; JWKS refresh 60 s; leeway 30 s; shutdown timeouts 30 s;
materializer lease 30 s, provisional TTL 10 min; data cache 5 min; items
page cache 30 s (and a new generation per `authz_version`); permission
refresh 5 min (plus on every SpiceDB change); signed contexts 24 h; files
64 MiB; gqlize body 16 MiB, batch 20, files 100;
healthz `127.0.0.1:9876`.

Cargo features: `parton-sea-orm` `sqlite` (default) / `postgres` / `mysql`
/ `schema-sync`; `parton-axum` `redis`; `parton-axum-oauth` `redis`
(→ `parton-axum/redis`); `parton-core` `axum`; `parton-data`, `parton-gqlize`
`postgres` (`parton-gqlize` also `mysql`); `parton-spicedb` `postgres`.
`parton-axum-oauth` `aws-lc-rs` (default; jsonwebtoken's `aws_lc_rs`),
`ring` (its own jsonwebtoken `CryptoProvider` on `ring`,
`RING_PROVIDER`: no `aws-lc-*`, no `rsa`) or `rust-crypto` (jsonwebtoken's
`rust_crypto`); with several on, `aws-lc-rs` then `ring` is installed
(`install_crypto_provider`).

---

## 27. Tests and stack tests

### 27.1 Checks before handing back (AGENTS.md)

`cargo fmt --all --check`; `cargo clippy --workspace --all-targets -- -D
warnings`, again with `--features parton-axum/redis,parton-axum-oauth/redis`;
`cargo test --workspace`; and the stack runs below. `test-support/spicedb-stack.sh`
runs `cargo test` natively on the host when `cargo` is available (auto-detecting
`protoc`), or through `test-support/cargo-docker.sh` / `$CARGO_WRAPPER`.

### 27.2 Tests that need no services

| Crate | Tests |
| --- | --- |
| `parton-sea-orm` | `DB_CONNECTED` before the schema, with the connection; schema collected, applied and seeded; FK order irrelevant; `SchemaMode::None`; not ready before start / after shutdown; missing slice fails dependents without panic; connect failure fails start; restart reconnects |
| `parton-axum` | routes with injection and layers; **drain before dependents shut down**; restart; port in use; `from_listener`; status mapping; `build_router`; memory sessions, `sessions_with`, extractor without sessions; `tests/compression.rs`: gzip / br when asked, untouched without `Accept-Encoding`, images and `application/zip` never compressed, off by default, `compression_skip`; `sessions_from(None)` is memory, a Redis URL without the feature fails start; `sessions_from_with` sets the cookie options (memory and Redis) |
| `parton-axum-oauth` | against an in-process fake provider (ES256, key rotation): bearer checks incl. **HS256 and `alg: none` forgeries**, wrong issuer, expiry; rotated key fetched on use; audience options; bearer-only has no login routes; login sets a session and logout ends it (Basic auth form-encoded, roles from access token, hook's tags); **logout refuses `GET` (405) and a form `POST` (415)**; provider logout (303, and `{"redirect"}` to a JSON request); **bad callbacks and unsafe redirects** (open redirect, foreign session, forged state, single use, provider error not echoed, tampered id); hook can refuse; sessions live in the store; login needs sessions; discovery problems fail start; 503 without the slice; config validation; PKCE vector (RFC 7636 App. B) |
| `parton-gqlize` | `tests/http_upload.rs`: multipart CSV uploads, the preflight guard, JSON-only (`text/plain` → 415), byte limits; `tests/ws.rs`: subscriptions over `graphql-transport-ws` and a refused foreign `Origin` |
| `parton-core` | `role_hex`; context JSON; waterfall; extractor from host and user |
| `parton-data` | roles from the database; anonymous default site/role; own and explicit roles; disabled role falls back; role upsert once; site by id; field hash on gqlize writes; `rls_config` (with `app.role_id`) unit test; `tests/core_model.rs`: an app entity adds `users.is_booking_target` (core entity still writes the table, the gqlize model reads and writes the field), a missing core column or unknown model fails start; **`getCurrentUser` for a role that may not read `User`**: the caller's own row and role, `null` for anonymous, no `User` list or other field |
| `parton-authz` | `tests/file.rs`: the parton-server file parses; problems name their place; unknown keys and bad YAML; copies and relationships may not overlap; definitions, policies and materialization |
| `parton-auth-local` | argon2id / bcrypt (c2's `$2b$05$`) verification and rehash flags; rate limiter windows (in SQLite, seen by a second limiter); over HTTP (SQLite, memory sessions, with `ContextSlice` listed after it): **login cycles the session id, logout flushes** (`GET` 405 and a form 415 leave the session; a JSON request gets `{"redirect": "/"}`), email as name; **rate limits hold across two replicas on one database and across a restart**; **every failure answers the same** (wrong password, unknown, disabled, no password, oversized, non-JSON `415`); **legacy hash rehashed on first login**; **rate limits per account (unknown names too) and per address**; **forgot answers the same for any name, reset token single use and expiring**, stored hashed; disabled after login loses the session; **a reset or `set_password` ends every session of the user (two browsers), not another user's; a login's own rehash keeps its session; the generation only grows**; the reset mail's `name` falls back to the user name; needs sessions |
| `parton-email` | placeholders escaped / flattened / not rescanned; MJML renders and a value cannot inject markup or leave an attribute; seeding from a directory (idempotent, attachments, bad file fails start); **re-seeding adds missing templates, follows unedited ones (attachments too), and keeps an admin's edit** on every later seed; unknown template and bad recipient refused; queued without Temporal; models hide `secretData` and attachment `data` |
| `parton-temporalize` | in-process engine (no Temporal server): signed context rebuilt from the database; **unsigned, tampered, other-key, expired (or expiry-extended) and disabled contexts refused**; `TEMPORALIZE_REQUEST` validates every request and sees the model's registered name however the request spelled it. With `TEMPORAL_ADDRESS` / `TEMPORAL_NAMESPACE` (a queue of its own): per-model activities (`user.count`, `site.count`) called by name with the model left out and headers claiming the system: a signed context verified and rebuilt (the member's own role, never the headers'), no context / unsigned / tampered / disabled / expired refused, another model than the activity's refused, and only verified requests reach the waterfall |
| `parton-gqljdt` | `GQLTDate` → timestamp; gqlize's other scalars → unknown, documents unchanged, no error logged; each role gets only its own document (redirects, CBOR); documents follow a schema rebuild |
| `parton-migrate` | migrations before every other `DB_READY` handler; a failing one fails start first; `before_schema` migrations before the schema step; a name once across both lists; needs sea-orm |
| `parton-cors`, `parton-healthz`, `parton-metrics`, `parton-cli` | preflight allowed / not; no origin by default; credentials + wildcard fails start; OK → Not OK → stopped; OK without checks; busy port; counter at `/metrics`, custom path, bad label; subcommand dispatch, unhandled, help/parse errors before initialize, shutdown after failure, load failure is an error |
| `parton-spicedb` (unit) | zed rendering, decomposition, dependencies, merging, bad schemas; RLS DDL for hierarchies, model tables, OR-ed checks with conditions, foreign keys, other types and fixed objects, identifier and condition checks; permission plugin fields and roles; relationship parsing; structure specs; copies (checks, ownership, diff order) |
| `parton-items` (unit) | subtree globs; dynamic prefixes; schema valid |
| `parton-spicedb` `tests/connection.rs` | a server that accepts and never answers: unary and streamed calls end `DEADLINE_EXCEEDED` after the request timeout; connecting to nothing fails fast |
| `parton-files` (unit) `s3_error_bodies_tell_a_missing_object_from_a_missing_bucket`, `only_a_missing_key_reads_as_missing` | S3 error bodies parsed (code, message, entities); only `NoSuchKey` or a code-less 404 is missing; `NoSuchBucket`, `403` codes and others are errors naming the code; against a stub server: `get_stream` / `delete` / `check_bucket` on `NoSuchKey`, `NoSuchBucket`, `403 AccessDenied`, `200` |
| `parton-files` (unit) | stable presigning: the same URL within a bucket, a new one in the next, other keys / options differ, `expires_at` from the bucket's start; bucket and expiry checked |
| examples | `todo-api` CRUD; `library-graphql` over HTTP; `greetings` (needs Temporal) |
| `packages/ui` (vitest, `pnpm test`) | the JTD cleaner on graphql-jtd 4.0 shapes (lists, unions, interfaces, enums, fragments, unused variables); the client's wire (JSON POST, multipart with `GraphQL-Require-Preflight`, login / logout, forgot / reset password, CBOR and JSON schemas, errors); the managers (schema then page, layouts and placeholders, 404, schema reload on login / logout, redirect to `to`); contract tests on fixtures parton-rs served (§31.6) |

### 27.3 Tests that skip without services

- `parton-temporal` and `greetings`: `TEMPORAL_ADDRESS` /
  `TEMPORAL_NAMESPACE` (workflow with a slice-using activity; **shutdown
  finishes activities before dependents**; restart; client only;
  unreachable server; schedules created then updated, **deleted once
  disabled** (and a start with nothing to delete), created again when
  re-enabled). On a shared server
  use a namespace of your own and delete it afterwards.
- Redis sessions (`parton-axum`, `parton-axum-oauth`): feature `redis` and
  `REDIS_URL` (survive restart, reconnect, unreachable fails start,
  `sessions_from_env` shares a session between two instances). Use a
  throwaway Redis and remove it afterwards.
- `parton-auth-local` `set_password_is_a_system_only_workflow`:
  `TEMPORAL_ADDRESS` (the system sets a password; a user's, forged or
  unsigned context changes nothing).
- `parton-email` `queued_emails_go_out_through_the_workflow`:
  `TEMPORAL_ADDRESS` and a MailHog (`MAILHOG_SMTP`, `MAILHOG_API`): sent with
  inline part and attachment, secret cleared, not sent twice; a scheduled
  email waits; a template that does not render fails at once.
- `parton-event-log`: `DATABASE_URL` (Postgres): writes logged with the user,
  request role cannot read the log, append-only for the owner.

### 27.4 Stack tests (`test-support/spicedb-stack.sh`)

The script is self-contained inside `test-support/` while reusing established
setups when present:

- If `FOUNDATION` is set (or `~/dev/billing/test-support/foundation` exists
  alongside `CARGO_WRAPPER` or `/var/tmp/parton-cargo.sh`) and
  `PARTON_LOCAL_STACK` is not `1`, it delegates to that foundation (`up.sh` /
  `run-env.sh` / `teardown.sh`).
- Otherwise (the repo-local default), it reuses any service already supplied
  via environment variables (`DATABASE_URL`, `SPICEDB_ENDPOINT` +
  `SPICEDB_PRESHARED_KEY`, `S3_ENDPOINT` + `S3_ACCESS_KEY_ID` +
  `S3_SECRET_ACCESS_KEY`, `TEMPORAL_ADDRESS`) or an established local Temporal
  server on `127.0.0.1:7233` (allocating an isolated per-run namespace deleted
  on exit, unless `PARTON_OWN_TEMPORAL=1`), and starts throwaway per-run Docker
  containers for anything missing: PostgreSQL (`postgres:18` on tmpfs, since
  roles are cluster-wide), in-memory SpiceDB (`authzed/spicedb:v1.57.1`, random
  preshared key), RustFS (`rustfs/rustfs`, random keys, tmpfs), and a Temporal
  dev server (`temporalio/admin-tools:1.32.2`) if no Temporal is available.
  On exit it removes every container, temporary namespace and network it
  created.

With no arguments it runs `-p parton-spicedb --test stack --test connection
--test copy_ddl --test watch`. Runs of `parton-spicedb` and `parton-authz` also
start a second SpiceDB of their own (`$RUN_ID-spicedb-restart`, pinned to a
fixed local port on host runs so `docker restart` preserves the endpoint) with
`SPICEDB_RESTART_ENDPOINT` / `SPICEDB_RESTART_CONTAINER`, so `tests/connection.rs`
and `tests/objects.rs` can pause and restart it through the Docker Engine API
(curl). Cargo runs natively on the host when `cargo` is present (or inside
Docker via `test-support/cargo-docker.sh` / `$CARGO_WRAPPER` when
`PARTON_STACK_IN_DOCKER=1`).

AGENTS.md requires a run for each of: default (`parton-spicedb`),
`-p parton-workflows`, `-p parton-graphql`, `-p parton-items`,
`-p parton-event-log`, `-p parton-files`, `-p parton-authz`; and `-p
parton-server --test ui_live` when `packages/ui` or its wire changes.

| Stack test | Covers |
| --- | --- |
| `parton-spicedb` `rls_follows_spicedb` | rebuild then stream; every user's visible items **agree with SpiceDB's own `check`**; incremental role join and grant removal; inserts checked against ancestors; **provisional grant visible at once and dropped when never confirmed; provisional removal fails closed and stays removed**; **a change batch held after its reads while a rebuild commits is dropped, not committed over the rebuild, and the stream restarts from the rebuild's revision**; **`wait_materialized` returns only once an addition and a removal written straight to SpiceDB are in RLS**, and removes its fence; role per site from `site_role` membership with default fallback; **a role change applies to every following request** (three changes, each followed by 6 s of requests through a fresh `SpiceDbRoles::new()` reading the recorded token, with SpiceDB's default 5 s quantization; `MinimizeLatency` alone is sampled and reported, and does answer the old role); the system is unfiltered |
| `parton-spicedb` `the_change_stream_survives_drops_and_stalls` | the materializer reaches SpiceDB through an in-process TCP proxy (keepalive off, `watch_liveness` 4 s; writes go straight to SpiceDB): **the connection dropped mid-stream and refused for 2 s**: nothing applied meanwhile, then the restarted stream applies the removal and the additions made during the outage (restarts counted as `errors`); **the open connections stop forwarding but stay open**: a probe, then a `stall`, then a new connection, and the removal and addition made during the stall applied within the liveness bound; a quiet, live stream is probed and never restarted |
| `parton-spicedb` `a_change_watcher_reprobes_until_answered` | a `ChangeWatcher` (`spawn_probed`) whose stream (one proxy) drops and reconnects while its probe (another proxy, refusing) fails: no refresh for 5 s while the probe fails; once the probe is answered, exactly one refresh within the re-probe backoff (the period is an hour) |
| `parton-spicedb` `merged_batches_overflows_and_old_fences` | straight to SpiceDB, `watch_capacity` 32, `fence_scan` 1 s: **20 changes (a write each) arriving while a batch is held at the gate are applied as one merged batch** (no third batch), the checkpoint the last write's token; **48 changes while a batch is held overflow the read-ahead**: an `overflow` restart from the checkpoint, every change applied, the checkpoint the last write's; **a fence relationship no batch saw** (written while no materializer ran, the checkpoint moved past it), two hours old, **is deleted by the sweep with no rebuild**, and a fresh one stays. Unit tests `merged_batches_keep_order_and_the_right_checkpoint`, `merged_batches_respect_their_caps`, `fence_ids_tell_when_they_were_written` |
| `parton-spicedb` `a_quiet_start_probes_and_sweeps` | a materializer resumed from its checkpoint with nothing changed in SpiceDB since (lease 2 s, `watch_liveness` 4 s): **within the lease plus the liveness bound the sweep has removed a fence row past its TTL and the probe has been written**, the probe's change opens the stream and moves the checkpoint, no restart |
| `parton-spicedb` `calls_recover_after_a_restart_and_time_out_while_hung` | the restartable SpiceDB paused: a call ends `DEADLINE_EXCEEDED` within the timeout, then works once unpaused; restarted: once it serves again the same `Authz` works on its first call (reads and writes) |
| `parton-workflows` `core_mutations_run_as_workflows` | grant and assign role visible to RLS when the workflow returns; **a user's context is refused (`Parton.Forbidden`)**; removing the role removes access; provisioning idempotent by subject and updates the profile; **a taken user name fails at once and creates nothing**; `OAUTH_LOGIN` records `parton:user_id` |
| `parton-graphql` `each_role_gets_its_schema_at_graphql_api` | with the model policies and the materializer: **rows through `/graphql.api` follow RLS** (a note model with row grants: each caller sees only its rows); **temporalize writes follow RLS** (an invisible or view-only note is unchanged and absent from the answer, an editable one changes); every role's SDL passes graphql-jtd's validation; claimed-model write runs as `mutateWorkflow` for the caller's role; hidden field absent, read-only field not in inputs; CSV upload runs as `csvWorkflow` (activity `config.csv`); every temporalize request comes through its model's own activity (`<model-service>.<op>`); anonymous gets the default role's schema (no users, no mutations); admin sees users and can `grant`; **a grant applies without a restart, and so does a change written to SpiceDB directly**; **the system models are never writable** (`model:Site#mutate` granted, yet the admin's schema has no `Role` / `Site` / `SiteRole` mutation or create input); **refused grants** (global role, role membership or site admin without `manage`, a non-grantable relation, `mutate` on a system model) and `assignRole` without `manage` write nothing; both pass once the caller manages the site; anonymous cannot grant; batching |
| `parton-graphql` `failed_writes_are_answered_from_their_fence` (after `each_role_gets_its_schema_at_graphql_api`) | a worker process connected straight to Temporal and an API process whose client goes through a TCP proxy (2 s RPC retries), call timeout 10 s, test hooks on `configs` (a slow insert before the fence record, a slow `COMMIT` after it; sequences count each fence record and each take): **a commit in flight is waited for and answered done** (`a_commit_in_flight_is_waited_for_and_answered_done`); **committed, then the caller's connection stalls and its wait runs out: done with the rows** (`committed_then_the_caller_times_out_is_answered_done`); **a late commit is refused by the engine once the caller took the key: `NO_WORKER`, nothing stored** (`a_late_commit_is_refused_once_the_caller_took_the_key`); **the connection dropped while waiting (a transport error, `lost()`), before the commit: `NO_WORKER` before the timeout, the write's record refused, nothing stored** (`a_connection_lost_before_the_commit_is_no_worker_and_refused`), **after it: done with the rows** (`a_connection_lost_after_the_commit_is_done`); **a start that never reached the server: `NO_WORKER`, never run** (`a_lost_start_is_answered_truthfully`) |
| `parton-items` `pages_follow_folder_grants` | non-subtree glob refused before writing; folder grants via the materializer; template values and private values per role; cache does not leak between membership sets; anonymous sees nothing; dynamic items with `rest`; moves (reader refused, cycle refused, editor moves with private values); **SpiceDB's parent converges through `syncStructureWorkflow`**; a stray parent is corrected by `structure::sync`, which is idempotent; **a revoked grant reaches a cached page without `invalidate()`**; **re-import with `ImportMode::Sync`**: new paths added with their structure, a changed item updated in place (same id, template dropped), missing items kept without `remove_missing`, the file's grants written and another grant kept; the same file again changes nothing; with `remove_missing` the missing rows and their SpiceDB relationships are gone; the reader sees the synced page |
| `parton-files` `files_follow_their_items` | upload needs the preflight header; a reader cannot add files; visible files stream, invisible ones are 404, anonymous sees nothing; **delete: a reader gets 403, an invisible file 404, the editor 204 and the object is gone** |
| `parton-files` `presigns_lists_streams_and_deletes_by_prefix` | list by prefix (pages, sizes); a 3 MiB object streams in several chunks; a missing object is `None`; presigned GET with content-disposition / content-type overrides, a tampered URL and an expired one are 403; a stable presigned URL is the same twice, works though signed at its bucket's start (also 14 minutes back) and is 403 once its expiry passed; presigned PUT refuses another content type and stores the signed one; expiry bounds and header injection refused; delete by prefix removes only under it and refuses the empty prefix |
| `parton-files` `bucket_errors_are_never_a_missing_object` | against RustFS: `check_bucket` passes on the run's bucket and a missing key is `None`; a missing bucket fails `check_bucket` ("does not exist", `NoSuchBucket`), `get_stream`, `get` and `delete` with `NoSuchBucket`; a wrong secret fails `check_bucket` ("refused these credentials", `403 Forbidden (<code>`) and `get_stream` / `delete`, never as missing; `probe_bucket`'s kind is `Missing` / `Denied` (unit: `Other` for a `503`, `Unreachable` with nothing listening) |
| `parton-auth-local` `a_first_password_by_mail_unless_the_user_signs_in_with_sso`, `no_first_password_by_default`, `forgot_password_is_rate_limited_per_address_and_per_account` | under `UnlessSso`: a user without a password or subject is mailed a first-password link (`firstPassword: true`), resets and logs in; an SSO user gets the SSO template (no token, no link row, no password); same answers for both and for nobody; a link mailed before the user was linked to SSO is refused; `GET /auth.api/password` answers `{local, sso, reset}` signed in, `401` signed out; by default neither gets a mail; 10 forgot requests per address then `429` (`forgot:i:<ip>` row), 3 mails per account then silently none (`forgot:a:<id>` row), cleared by a reset |
| `parton-authz` `the_file_applies_idempotently_and_rls_follows_it` | a dry run reports and writes nothing; apply creates sites / roles / site roles, grants, item grants (**the default role's to `user:*`, so anonymous callers see its pages**), static relationships, copies, policies; **re-apply is a no-op**; **unowned relationships are untouched** (by apply, revoke and re-grant); every user's RLS view of `locations` (foreign key, `view` OR `view_published when state <> 'Hidden'`) and `documents` (two hops through `location->client`, `published AND processed`) **agrees with SpiceDB plus the condition**; foreign keys gate inserts and updates; **copies follow their rows at run time**: memberships created, deleted and moved through GraphQL, and written with plain SQL, reach SpiceDB and RLS with no sync call (the slice's follower drains what the triggers queued), a rolled-back write queues nothing, the queue drains, a full sync afterwards has nothing to do; **a removed grant is revoked** (and RLS follows); app-level problems name their place; an unmaterialized permission is refused; `authz apply --dry-run` through `parton-cli` |
| `parton-authz` `hide_lock_and_move_revoke_members_at_commit` | SNPhotography's shape (filtered copies, no follower: synced by hand): **hiding a location, locking a document and moving a location to another client revoke at commit** what every member reached through the removed relationship (`parton_authz_revoke_object`), held through a batch recomputing the object and through a rebuild; **the move is held through a rebuild and an unrelated change batch** while SpiceDB still lists the old client, and the new client's member gets it only once synced; with SpiceDB paused (a SpiceDB of the run's own) the same, and nothing comes back until it is up and synced |
| `parton-authz` `a_removal_is_never_undone_by_a_join_in_flight` | SNPhotography's shape, the batches held at the gate: **a member removed while the join's batch (read before the removal) is held, then applied**, and **a member removed while the join's copy sync is in flight** (the removal open in its transaction while the sync reads the row, committed while the sync waits on it), and **a location hidden while the sync that lists it again is in flight**: from the removal's commit the user sees neither the client nor its locations, documents or downloads, through every batch, a rebuild and the sync; the pending removals clear once SpiceDB agrees |
| `parton-event-log` | as §27.3, on the run's Postgres |
| `parton-server` `ui_live` | `@parton/ui`'s live tests (`packages/ui/__tests__/live`) against these slices: each role's graphql-jtd 4.0 document through the `/gqljdt.api` redirect; pages through `getPage` (layout and sublayouts from values, children, dynamic `rest`, invisible and missing pages `null`); operations the role cannot run are not sent; roles for the admin; `getCurrentUser` in every role's schema (`null` for anonymous, the admin as itself); **local login through `parton-auth-local`** (`POST /auth.api/login`, a wrong password refused the same way, the answer carries the user with email and role, the session cookie): the schema reloads to the user's role (`admin`), `getCurrentUser` is that user, logout ends it (the old cookie no longer works); multipart upload with the preflight header; `text/plain` → 415 and multipart without preflight → 400. Needs `node` in the cargo container (`PARTON_DOCKER_EXTRA`) and `packages/ui/node_modules`; skipped otherwise |

When patching sibling checkouts (`[patch]` to `../ormize-rs` etc.), run
cargo through a wrapper that mounts them (`CARGO_WRAPPER=...`) and remove the
patches before committing.

---

## 28. Known gaps and deliberate differences

From `docs/porting-plan.md`:

- A multi-model CSV import (`csvImport`) into a model whose writes run as
  workflows is **refused** rather than handed off: its cross-file
  references cannot travel.
- parton-rs pins the `postgis` branches of ormize-rs (`760ad2c`),
  gqlize-rs (`1183772`) and temporalize-rs (`6d617f5`), and graphql-jtd-rs
  `7c238e7`; the `postgis` branches are local until they are pushed and
  merged (cargo resolves them from its git cache).
- ormize has no Postgres schema-name option (everything is in `public`; the
  RLS DDL grants on schema `public`).
- Deliberately not ported: `src/index.ts`, `cache/redis.ts`,
  `utils/cache.ts`, `items/logic/role.ts`, `layout-gen.ts`,
  `generate-types`, the `EventLog` model, `HookDefinitions`,
  `@graphql-tools/stitch`, `express-data-transaction`, the `?jwt=` query
  token; auth is OIDC and local passwords (`parton-auth-local`, §29), with
  no bearer-issuing or JWT-signing auth;
  new databases only (no compatibility with existing parton data); JTD 4.0
  output (`@parton/ui` moves to graphql-jtd 4); all item glob sets must be
  subtrees.
- TS bugs fixed rather than copied: event-logs rejecting non-system saves
  and boot-mode-dependent shape; inverted cron healthz; undefined healthz
  shutdown key; auth-jwt JWKS handling (`kid`, refetch, URL); auth-local
  leaking raw errors; migrator ordering; `data`'s context create overwriting
  an explicit role; `mutationClassMethods` checking `d` instead of `w`.

`packages/ui` against the server: see §31.5 (everything the UI calls is
served; a full URL in `getPage`'s `uri`, which only the old TS UI sent, is
not accepted).

Current limits (deliberate):

- **Core tables are gated per model, not per row.** `roles`, `users`,
  `sites`, `site_roles` and `configs` (and any `DATA_MODELS` model an app
  maps with `RlsPolicies::model`) are readable / writable by the rows of a
  whole model, by the caller's role's `model:<Name>#query` / `#mutate`; a
  role that can read `SiteRole` reads every site's. Models that need
  per-row rules need a `TablePolicy` of their own.
- **Signed contexts are bearer tokens for their lifetime** (24 h by
  default): a captured context works until it expires, as the reloaded user
  (a disabled user is still refused). There is no nonce or revocation list.
- **Permission refreshes are eventually consistent across processes**: the
  process that ran a `grant` rebuilds before answering; others follow
  SpiceDB's stream (or the 5-minute refresh if their stream is down).
- **`moveItem` without Temporal** copies the parent to SpiceDB in-process
  after the commit (3 tries); if they fail, the rows have moved and
  SpiceDB's parent has not until `structure::sync` runs again.
- **Copies follow their rows after the commit**: a write to a copy's table
  reaches SpiceDB and RLS when the follower drains it (about 250 ms, longer
  while SpiceDB fails); until then the old relationship holds. A request
  that must see its own change at once calls `RelationCopy::sync_resource`
  itself. Only `AuthzFileSlice` runs a follower; an app with copies of its
  own runs a `CopyFollower`.

---

## 29. parton-auth-local

**Purpose.** The TS `auth-local` module: user name or email and password
into the same session as the OIDC login. Wire-compatible with `@parton/ui`'s
`POST /auth.api/login`.

### 29.1 Tables

| Table | Columns |
| --- | --- |
| `user_passwords` | `user_id` (pk; the user), `hash` (text: `$argon2id$…` PHC, or a legacy bcrypt `$2a$` / `$2b$` / `$2y$` until the next login), `updated_at` |
| `password_resets` | `id`, `user_id`, `token_hash` (unique, hex SHA-256 of the mailed token), `created_at`, `expires_at`, `used_at`, `sent_to` (the address the link was mailed to) |
| `auth_rate_limits` | `rate_key` (pk: `login:a:<name>`, `login:i:<ip>`, `forgot:i:<ip>`, `forgot:a:<user>`, `reset:i:<ip>`), `count`, `window_start` and `window_ms` (unix ms), `max_count` |

None is a gqlize model; no policy or grant gives the request role
access, so only the system (the owner) reads them.

### 29.2 Builder

| Method | Default |
| --- | --- |
| `AuthLocalSlice::new()` | — |
| `.route_prefix(p)` | `/auth.api` |
| `.session_ttl(d)` | 8 h (not refreshed) |
| `.reset_url(url)` | off; enables forgot / reset (needs `EmailSlice`) |
| `.reset_template(name)` / `.reset_ttl(d)` | `forgot-password` / 1 h (data: `name`, `firstName`, `lastName`, `userName`, `email`, `expiresMinutes`, `firstPassword`; secret: `resetUrl`, `token`, kept in `emails.secret_data` until sent) |
| `.reset_sets_first_password(FirstPassword)` | `Never`: only users with a local password get a link; `UnlessSso`: also users without one whose `users.subject` is empty (the link sets their first password; the mail to their address is the proof they own it); `Always`: any enabled user with an email |
| `.sso_reset_template(name)` | none; under `UnlessSso`, the mail a user with an SSO subject and no local password gets instead of a link ("sign in with SSO"; no token) |
| `.admin_roles([..])` | none (`setPassword` in their GraphQL schema) |
| `.min_password_len(n)` | 8 characters (at most `MAX_PASSWORD_BYTES` = 1024 bytes) |
| `.account_limit(l)` / `.ip_limit(l)` | 5 / 30 failed logins per 15 min |
| `.forgot_limits(per_ip, per_account)` | 10 requests / 3 mails per hour |
| `.trusted_proxies(blocks)` | `Vec<Cidr>` (`Cidr::parse_list("10.0.0.0/8, ::1")`); default none, and then auth-local counts its limits against the axum slice's client address (`ClientIp`: set the proxies once with `AxumSlice::trusted_proxies`, or `PARTON_TRUSTED_PROXIES`, else `TRUSTED_PROXIES`; see the axum slice's table). Set this only to give auth-local blocks of its own; when not empty they win over `trust_forwarded_for` and the axum slice's `ClientIp` (the order: this, then `trust_forwarded_for`, then `ClientIp`, then the peer address). With blocks set here, a peer (`ConnectInfo`) in a block is a proxy: the client is the rightmost `X-Forwarded-For` entry that is not in a block (all of them in blocks: the leftmost; none: the proxy); any other peer is the client, its header ignored. Every client behind the proxy gets its own per-address limit, and neither a client's own `X-Forwarded-For` (left of what the proxy appended) nor a direct client's header changes its address. The blocks must contain only the proxies: a client whose own address is in a block is skipped like a proxy, so the entry left of it (its own) becomes its address and it can choose its limit (so `10.0.0.0/8` is right only if nothing else in it reaches the server) |
| `.trust_forwarded_for(b)` | off: the axum slice's `ClientIp` (the peer address, `ConnectInfo`, unless `AxumSlice::trusted_proxies` names the peer a proxy); on: the last `X-Forwarded-For` entry, from any peer (only when every connection comes through a proxy that sets it; prefer `trusted_proxies`, which wins when set) |
| `.queue(q)` | `parton.core` (`setPasswordWorkflow`) |
| `.hash_params(HashParams)` | argon2id 19 MiB, t = 2, p = 1 |

`INITIALIZE` fails without axum sessions or with a bad reset URL.

### 29.3 Routes (`{prefix}` = `route_prefix`)

| Route | Request | Answer |
| --- | --- | --- |
| `POST {prefix}/login` | `application/json` `{"username" (or "userName" / "email"), "password"}` | `200 {"id", "userName", "firstName", "lastName", "email", "disabled", "role": {"id", "name"} \| null}` (the role `CONTEXT_CREATE` gives the user on the request's host) and the session; `401 {"error": "Invalid username or password"}`; `429 {"error": "Too many attempts; try again later"}` with `Retry-After`; `415` for another content type |
| `POST {prefix}/logout` | `application/json`, or a non-empty `X-Requested-With` / `GraphQL-Require-Preflight` header | `GET` → `405`, another form → `415` (no other site can log a user out); `session.flush()`, then `303` to `/`, or `200 {"redirect": "/"}` to `Accept: application/json` (`parton_axum_oauth::end_session`); not served when `OAuthSlice` has login on the same prefix (its logout does the same, with the provider's end-session URL) |
| `POST {prefix}/forgot-password` | `{"username"}` (user name or email) | always `200 {"ok": true}` (`429` per address); the mail is queued after the answer |
| `POST {prefix}/reset-password` | `{"token", "password"}` | `200 {"ok": true}`; `400 {"error": "<password rule>"}`; `400 {"error": "The reset link is invalid or has expired"}` (also a first password the policy no longer allows) |
| `GET {prefix}/password` | the session (local or OIDC login) | `200 {"local", "sso", "reset"}` for the signed-in user's own account (has a local password; has an SSO subject; a forgot-password request would mail them a link); `401` signed out |

**Rate limits** live in `auth_rate_limits`, so every replica counts
together and a restart forgets nothing: each count is one atomic upsert
(`INSERT … ON CONFLICT (rate_key) DO UPDATE`, a new window when the old one
has passed; Postgres or SQLite), a check reads the key's row, and expired
rows are deleted every 256 counts per process. A failure to read the limits
answers `503` (fail closed).

A name matches `lower(trim(user_name))`, else `lower(trim(email))` (up to
5 users, each password tried), the name typed trimmed and lowercased: a
user name or email stored with surrounding spaces still logs in, and an
expression index on `lower(trim(user_name))` / `lower(trim(email))`
serves the lookup. Login steps: rate
limit check (account `login:a:<name>`, address `login:i:<ip>`); candidates
and their passwords; verification off the runtime (`spawn_blocking`), or a
dummy argon2id verification when there is none; a disabled user, an
oversized password or no match → `401` and both counters count; success
clears the account counter, rehashes a legacy or old-parameter hash
(conditional update on the old hash), and calls `begin_session_with` on
`parton_axum_oauth::request_session` (the axum session, or the
`OAuthSlice`'s `SessionBackend` when it has one) with an
`AuthUser { subject: users.subject or "local:<id>", username, email, name,
roles: [], auth_time: now, acr: None, source: Session, claims: {sub, preferred_username, email,
given_name, family_name, amr: ["pwd"], exp, "parton:user_id": id,
"parton:auth": "local", "parton:session_generation": g} }`, where `g` is
the `user_passwords.session_generation` of the row whose hash it
verified.

**A password change ends every session of the user.** `user_passwords`
has `session_generation` (bigint, default 0); every write of a password
(`store_hash`: a reset, `setPassword`'s activity, `set_password`,
`import_hash`) moves it to the greater of itself + 1 and the clock (unix
microseconds), so it only grows, even across a row removed and written again;
a login's own rehash does not move it. Every request's layer (§29.4)
compares the session's generation (none: 0, a login from before
generations) with the row's: a different one, or no row, ends the
session (flushed), as a disabled user's does. The session that changed
the password ends too (a reset is usually made signed out; an admin who
sets their own password signs in again). An OIDC session is not affected
(it never used the password), and the OIDC slice's own session checks
(idle timeout, token refresh, back-channel logout) leave a local session
to this: it has no provider tokens, so it is never refreshed or revoked at
the provider, while the idle timeout applies to it as to any session.

Forgot: the first matching user that is enabled, has a local password and
an email gets, at most `per_account` times an hour, a `password_resets` row
and an email (`NewEmail` to the user's address: data `name` (whom to
greet: the first name, else the user name), `firstName`,
`lastName`, `userName`, `email`, `expiresMinutes`; secret `resetUrl`
(`{reset_url}?token=…`) and `token`). Reset: password rules, then in one
transaction: find the row by token hash; `UPDATE … SET used_at = now WHERE
id = … AND used_at IS NULL AND expires_at > now` must change one row; the
user must exist and be enabled, and their email must still be `sent_to`
(trimmed, case-insensitive; a row without one is refused); store the hash;
delete the user's other unused tokens. Disabling a user deletes their
unused tokens (on `DB_READY`, a trigger `auth_local_disabled_resets` on
`users`: a security definer on Postgres, so a request role disabling a
user needs no grant on `password_resets`).

### 29.4 Layer

On `HTTP_LAYERS`, ordered outside `ContextSlice` (`depends(on(HTTP_LAYERS)
.optional_before(["parton-context"]))`): a request without `Authorization`
whose session (`request_session`: the axum session or the OIDC slice's
`SessionBackend`) holds an unexpired `SessionUser` with `parton:auth = "local"`
gets the user, reloaded by `parton:user_id`, as a `UserRef` extension
(ContextSlice step 1). A disabled or missing user's session is flushed,
and so is one whose `parton:session_generation` is not the user's
password row's (the password changed or was removed).

### 29.5 `setPassword` and the API

- `setPassword(userId: Int!, password: String!): Boolean` (admin roles, via
  `GRAPHQL_OPTIONS`): password rules, argon2id hash, then
  `setPasswordWorkflow` (`SetPasswordWorkflow` on `.queue`) with a system
  context signed by `TemporalizeSlice`. Activities
  `parton.authLocal.authorize` (system-only, as `parton.authorize`) and
  `parton.authLocal.setPassword` (argon2id only; stores it and deletes the
  user's unused reset tokens). Errors answer `the password change failed`.
- `AuthLocalSlice::admin_set_password(loaf, user, password)` runs the same;
  `set_password(db, hasher, user, password)` and `import_hash(db, user,
  hash)` (argon2id or bcrypt only) write directly, for system code and
  migrations.

### 29.6 Legacy hashes

The old SNP app (`@vostro/c2-module-core` 2.0.1, `models/user-auth.js`)
stored `bcrypt.hash(token, await bcrypt.genSalt(5))` (node `bcrypt` 5) in
`"user-auths".token` for rows with `type = 'local'`, i.e.
`$2b$05$<53 chars>`. Migrations copy that string unchanged into
`user_passwords.hash` (`import_hash`); the first successful login replaces
it with argon2id. c2's `beforeUpdate` hook hashed the token on every update
of a `local` row, so a row updated for another reason holds a hash of a
hash, which no password matches; those users reset their password.

---

## 30. parton-email

**Purpose.** Email templates, attachments and a queue, sent by Temporal.

### 30.1 Tables and models

| Table (model) | Columns |
| --- | --- |
| `email_templates` (`EmailTemplate`) | `id`, `name` (unique), `kind` (`generic`), `subject`, `body` (MJML), `fields` (JSON, `[]` when a create leaves it out), `seeded_hash` (what seeding last wrote; not a GraphQL field) |
| `email_template_attachments` (`EmailTemplateAttachment`) | `id`, `template_id` → templates (cascade), `name` (file name or content id), `kind` (`attachment` / `inline`), `content_type`, `contents` (text, not sent), `data` (bytes; not a GraphQL field) |
| `emails` (`Email`) | `id`, `to`, `user_id` → users (set null; the `user` relation), `template_id` → templates (set null, nullable: deleting a template keeps its emails, as the old foreign key did; an unsent one without a template is marked failed), `data` (JSON), `secret_data` (JSON; not a GraphQL field; cleared when sent or failed), `schedule`, `sent`, `failed`, `attempts`, `error`, `sent_at`, `created_at` |

The models are added to `DATA_MODELS` (unless `.without_models()`), so
`parton-server` gives them model policies and admin grants like every
model.

### 30.2 Rendering (`render`)

MJML → HTML with mrml (default options), then each `{{ path }}` (letters,
digits, `_`, `.`-separated; numbers index arrays) is replaced: HTML-escaped
(`& < > " '`) in the body, control characters as spaces in the subject.
Missing, `null`, objects and arrays render as nothing; numbers and booleans
as JSON text. Anything else between braces is left as is; values are not
rescanned. There is no raw output and no logic: templates are admin data.

### 30.3 Builder and API

| Item | Behaviour |
| --- | --- |
| `EmailSlice::new()` | tables, models, enqueue API |
| `.smtp(SmtpConfig)` | sending from this process; a worker on the queue without it fails `READY` |
| `.queue(q)` | `EMAIL_QUEUE` = `"parton.email"` |
| `.seed_dir(dir)` | `seed_templates` on `DB_READY` |
| `.max_attempts(n)` | 8 (10 s doubling to 10 min) |
| `.sweep(Some(cron) \| None)` | `*/5 * * * *` (`SWEEP_SCHEDULE` = `parton-email-sweep`, only with SMTP) |
| `SmtpConfig::new(host, from)`, `.port`, `.security(None \| StartTls \| Tls)`, `.credentials`, `from_env()` | STARTTLS by default |
| `NewEmail::new(to, template).user(id).data(v).secret(v).schedule(t)` | — |
| `EmailSlice::enqueue(loaf, email)` | insert, then start; returns the id; without Temporal it stays queued |
| `insert(conn, &email)` / `start(loaf, id)` | inside a caller's transaction, then start after the commit |

`insert` refuses an unknown template (`EmailError::UnknownTemplate`) and a
recipient that is not a mailbox (`BadRecipient`).

`seed_templates(db, dir)`: each `<name>.json` (`subject`, `template` (path
relative to `dir`), `type`, `fields`, `attachments: [{name, type, file |
contents, contentType}]`; `CIDEmbed` / `inline` → inline, else attachment;
content type guessed from the extension), matched by name; every file is
read and its MJML rendered first, and any error names the file and fails
`DB_READY` (nothing written). Then per template, comparing SHA-256s of the
seeded content (subject, body, type, fields with sorted keys, attachments
with their bytes' hashes): **missing** → inserted; **same as the file** →
unchanged (`seeded_hash` set if absent); **unedited since its last seed**
(the database's hash equals `seeded_hash`) → updated to the file,
attachments included (one gone from the file is removed); otherwise
(**edited by an admin**, or seeded before `seeded_hash` existed and
different) → kept, with a warning. Returns `SeedReport { inserted,
updated, unchanged, kept }`; admin edits are never overwritten.

### 30.4 Workflows

- `sendEmail` (`SendEmailWorkflow`, input `{email_id, schedule_ms,
  max_attempts}`, id `<queue>-email-<id>` (`parton.email-email-7`); a
  running one is left alone):
  timer until `schedule`; `parton.email.send` (render, build: HTML, inline
  parts in `multipart/related`, attachments in `multipart/mixed`; SMTP;
  mark `sent`, `sent_at`, `attempts`, clear `secret_data`; a sent or failed
  email is `skipped`) with the retry policy; a render or address error, or
  an SMTP 5xx, is non-retryable. On failure `parton.email.markFailed` sets
  `failed`, keeps the recorded error and clears `secret_data`.
- `sweepEmails` (`SweepEmailsWorkflow`): `parton.email.sweep` starts
  `sendEmail` for up to 500 unsent, unfailed emails older than a minute.

Delivery is at least once: an SMTP success followed by a failed update is
sent again on retry.

---

## 31. packages/ui (`@parton/ui`)

**Purpose.** The React client for a parton-rs server, moved from the TS
parton repository (`packages/ui` at `20ba6bc`) so both sides of the wire are
in one repository. TypeScript, built with Vite (ES and CJS bundles, `tsc`
declarations), tested with vitest; node >= 24, pnpm 9. Peer dependencies:
`react` / `react-dom` 19, `react-router` 7, `graphql` 16; dependencies:
`@tanstack/react-query` 5, `@jsonjoy.com/json-pack` (CBOR).
Not published: an app depends on it by git at the parton-rs commit its
Cargo `rev` names (`git+https://github.com/Azerothian/parton-rs.git#<rev>&path:/packages/ui`);
the `prepare` script (`npm run build`) builds `dist/` on that install.

### 31.1 Pieces

| Export | Behaviour |
| --- | --- |
| `PartonUIConfigManager` | resolves the config (`endpoint`, `layouts`, `sublayouts`, `controls`, `graphql.jtdSchema`, `plugins`, `locale`, `locales`, `onError`, `onProblems`) over the defaults; an inline config with the same values is the same config (each field compared one level deep); builds the registry (§31.7); fetches the role's schema (`controls.Loader` until then, `controls.Error` if it fails; both inside the provider, so they get the app's words); provides `{...config, client, registry, schemaVersion, reloadSchema}` and one `QueryClient`. Importing the package creates no client |
| `Page` | `getPage(uri: <router pathname>, levels: 1)`; renders the layout registered for `page.layout.path`, else for the page's item `type` (§31.7), with the layout's props, in its own error boundary and `Suspense`; no page, or no layout for it (or one whose `needs` do not hold) → `controls.F404`; a failed query → `controls.Error`; sets `document.title` to the display name |
| `Placeholder name=` | the page's sublayouts whose `placeholder` is `name`, by `index`; each gets `sublayout.props`, then `page.values`, then the placeholder's `props`, then its other props, and `page`, in its own error boundary; a sublayout path with no component is skipped and reported to `onProblems`; one whose `needs` do not hold is skipped |
| `Slot name=` | every `slot` extension for `name` whose `needs` hold, by `order` then extension id, each in its own error boundary, with the props given and `page` |
| `PartonRoutes` | the `route` extensions whose `needs` hold (react-router ranks them), and `Page` for every other path |
| `AuthManager to?` | `useAuth()` → `{user, loading, error, login, logout, loginWithRedirect, logoutWithRedirect}`; `controls.Loader` until the first answer; `login` / `logout` call `/auth.api`, then `reloadSchema()`; `logoutWithRedirect()` POSTs the logout and navigates to its `redirect` (else `/`); with `to`, a caller the server answered as anonymous is navigated there (a failed query is `error`, not anonymous: no redirect) |
| `BaseManager` | `PartonUIConfigManager` + `PartonRouter` (`basename`; `router={false}` for one of your own) + optional `AuthManager` + `PartonRoutes` |
| `PartonRouter basename? initialPath?` | a data router (browser; memory from `initialPath`), so `useBlocker` and the other data APIs work: one splat route rendering `children`, made once per `basename` / `initialPath`, the children passed through context |
| `useQuery(doc, vars)`, `useMutation(doc)`, `useUpload(doc)` | React Query over the client; query key `["parton", schemaVersion, print(doc), vars]` |
| `gql` | parses once per text (a bounded cache); an interpolated `DocumentNode` adds its fragment definitions, once each by name, after the document |
| `createPartonClient(endpoint, fetch?)` | the data layer (§31.3) |
| `@parton/ui/testing` | `WithParton` (the providers, a memory `PartonRouter` at `path`, optional `AuthManager`, retries off) over `mockServer({schema?, pages?, user?, graphql?})`, a `fetch` answering the schema, `getPage`, `getCurrentUser` and anything else through `graphql` |
| `loadPlugins`, `installShared`, `@parton/ui/vite` | loading plugins at run time (§31.8) |
| `@parton/ui/tools/build` | `buildComponentsFile(cwd, input, output, base)`: a module mapping `<base>/<path without extension>` to a `React.lazy` import (relative to `output`) of each component under `input` (tests, stories and declarations left out); Node only |

An app plugs in by naming components: `layouts` maps an item's
`values.layout` path to a component, `sublayouts` maps each
`values.sublayouts[].path`; both may be `React.lazy`. They are the `app`
plugin's extensions (§31.7); other pieces come from `plugins`.

### 31.2 Schema and cleaning (graphql-jtd 4.0)

The schema is the minified root parton-gqljdt serves: `{md: {query,
mutation?, subscription?}, def, p}`; a document without `md` and `p` objects
(graphql-jtd 3) is refused. `cleanDocument(doc, schema)` walks each
operation from `p[md[operation]]`, resolving `ref` through `def` (or `p`) and
unwrapping every `el` level: fields not in the type, arguments not in
`args`, input-object fields not in the input's `p`, and enum literals not in
`em` are dropped; inline fragments and fragment spreads follow their type
condition (unknown types dropped, unions through `mp` / their members);
a selection on a scalar (`t`, e.g. `getPage`'s `u`) loses its selection
set; a selection set left with nothing but `__*` fields is dropped, and so on
upwards; variables nothing uses are dropped from the operation. An operation
left empty is marked `empty` and **not sent** (its data is `{}`).
`cleanVariables` fits values to the kept variables' declared types the same
way (unknown input fields and enum values go; scalars and `null` stay).

### 31.3 Wire

`endpoint = {host: "/", path: "graphql.api", jdtPath: "gqljdt.api",
authPath: "auth.api", options?}`; `options` (`credentials`, `headers`, ...) is
merged into every request.

| Call | Request | Answer |
| --- | --- | --- |
| `fetchSchema()` | `GET {host}{jdtPath}`, `accept: application/cbor, application/json`; redirects followed (→ `/gqljdt.api/<roleHex>`) | `application/cbor` or `application/json` decoded; any other type (an anonymous caller without a role is redirected to `/`) or a non-2xx → `PartonRequestError` |
| `request(doc, schema, vars, op?)` | `POST {host}{path}`, `content-type: application/json`, body `{query, variables, operationName?}` | `data`; any `errors` → `PartonRequestError(message, status, errors, data)` |
| `upload(doc, schema, vars, files, op?)` | `POST {host}{path}`, `multipart/form-data`: `operations` (variables with `null` at each file path), `map` (`{"0": ["variables.<path>"]}`), files `0..n`; header `GraphQL-Require-Preflight: 1` | as `request` |
| `login(username, password)` | `POST {host}{authPath}/login`, JSON `{"username", "password"}` | 2xx: the JSON body (`LoginUser`); otherwise `PartonLoginError` (`"Invalid username or password"` for 401, `"Login failed"` else; the server's body is not shown) |
| `logout()` | `POST {host}{authPath}/logout`, `content-type` and `accept: application/json`, body `{}`, `redirect: "manual"` | any 2xx or 3xx is success, ≥ 400 → error; resolves to `{"redirect"}` of a JSON answer (where the browser goes next: `/` or the provider's end-session URL), else `undefined` |
| `loginUrl(returnTo?)` / `logoutUrl()` | `{host}{authPath}/login?return_to=<encoded>` / `{host}{authPath}/logout` | the login for a browser navigation (OIDC); the logout endpoint (a navigation to it does not log out) |
| `forgotPassword(username)` | `POST {host}{authPath}/forgot-password`, JSON `{"username"}` | 2xx: done (the server answers the same for any account); otherwise `PartonRequestError` with the server's `error` (rate limited, no reset configured) |
| `resetPassword(token, password)` | `POST {host}{authPath}/reset-password`, JSON `{"token", "password"}` | 2xx: done; otherwise `PartonRequestError` with the server's `error` (a password rule, or the invalid / expired link message) |

### 31.4 Pages

`getPageQuery` declares `$uri: String!, $levels: Int` and selects the TS
`Page` fields (so the document also fits the TS server); against parton-rs
the cleaner reduces it to `getPage(uri: $uri, levels: $levels)` (JSON).
`normalizePage(raw, webPath?)` reads parton-items' node `{id, path, name,
type, values, children, rest?}`: `layout` from `values.layout` (a path, or
`{path, props}`), `sublayouts` from `values.sublayouts` (`[{path,
placeholder, index?, props?}]`, sorted by `index`, default the position),
`displayName` from `values.displayName` (else the name), `props` from
`values.props`, `webPath` = the requested path (else the item's `path`);
top-level `layout` / `sublayouts` / `displayName` / `webPath` / `props` (the
TS server's resolved page) win when present. Children are normalized the
same way.

### 31.5 What the UI needs from the server

| Need | Server | Status |
| --- | --- | --- |
| the caller's role's JTD at `/gqljdt.api` (redirect to `/gqljdt.api/<roleHex>`), CBOR | parton-gqljdt (§14) | served |
| `getPage(uri: String!, levels: Int)` with `uri` = the path; site from the host | parton-items (§15.4) | served |
| `getPage` with a full URL in `uri` (what the TS UI sent: `https://host/path`) | parton-items | not accepted (looked up as a path: `null`); this UI sends the path, so only an old client is affected |
| JSON POSTs and preflighted multipart at `/graphql.api` | parton-gqlize (§7.3), parton-graphql | served |
| `classMethods { User { getCurrentUser { id userName firstName lastName email disabled role { id name } } } }` in every role's schema: the caller, `null` for anonymous | parton-data (§9.5), every role's schema through parton-graphql (§13.3) | served (`CurrentUser`; ids are integers, as login's) |
| `POST /auth.api/login` (JSON `{username, password}` → 200 with `{id, userName, firstName, lastName, email, disabled, role: {id, name}}` and the session cookie; 401 `Invalid username or password` otherwise) and `POST /auth.api/logout` (JSON; flushes the session; `GET` refused) | `parton-auth-local` (§29); with OIDC login on the same prefix, `parton-axum-oauth` serves `GET /auth.api/login?return_to=` and the logout | served |
| `POST /auth.api/forgot-password` / `reset-password` (JSON) | `parton-auth-local`, with `.reset_url` and email | served |
| admins set a password: `setPassword(userId: Int!, password: String!): Boolean` (`setPasswordMutation`) | `parton-auth-local` (admin roles' schemas; a system workflow) | served; the TS `resetPasswordMutation` (a password written into `UserAuth.token`) is gone |

### 31.6 Tests

- `pnpm test` (jsdom): `__tests__/jtd.test.ts`, `client.test.ts`,
  `managers.test.tsx`, `tools/build.test.ts`, and `fixtures.test.tsx` on
  `__tests__/fixtures`: the `public` (anonymous) and `admin` roles' CBOR
  documents and `getPage` answers, written by the live test.
- `pnpm test:live` (`__tests__/live`, node): against `PARTON_URL`; run by
  `examples/parton-server`'s `ui_live` stack test (§27.4), which writes the
  fixtures again when `PARTON_UI_FIXTURES` names a directory.
- `plugins.test.ts` (semver, `checkRequires`, `buildRegistry`, gates,
  words, `gql` fragments; the version constant equals `package.json`'s)
  and `plugins-react.test.tsx` (through `WithParton`: layouts by type,
  plugin sublayouts and slots, a throwing extension kept to its place,
  gated entries, routes, nav, field controls, the error control and words,
  `AuthManager`'s loader and query failure), `loader.test.tsx` (every
  source kind, manifests, origins, timeouts, wrong ids and versions, the
  manager waiting or not, the shared set) and `vite-plugin.test.ts` (a
  plugin built with `@parton/ui/vite` bundles no React and runs its hooks
  on the app's), and `router.test.tsx` (`PartonRouter` is a data router in
  both modes, so `useBlocker` works; a re-render keeps the router).

### 31.7 Plugins

A plugin is `definePartonPlugin({id, version, requires?, locales?,
extensions})`. The app's `layouts`, `sublayouts` and `locales` are a
built-in plugin `app`. The config's `plugins` takes a plugin, a function
importing one (`() => import("./news")`: a chunk of the app, fetched when
it starts) or `{url, id?, version?}` (an ES module imported at run time);
`pluginManifests` names manifests to fetch (§31.8).

| Kind | Key | Renders through |
| --- | --- | --- |
| `layout` | `path` (`values.layout`) and / or `itemType` (the item's `type`, used when the page names no layout registered) | `Page` |
| `sublayout` | `path` (`values.sublayouts[].path`) | `Placeholder` |
| `slot` | `slot` + `name` | `Slot` |
| `route` | `path` (a react-router pattern) | `PartonRoutes` |
| `nav` | `id` (`parent` names another; `title` is a key in the plugin's words) | `useNav()`: the tree, in the plugin's words |
| `field-control` | `control`: a JTD type (`st`, `b`, `i32`, ...) or `<plugin>/<name>` (the plugin's own id) | `useFieldControl(control)` |
| `provider` | `name` (a plain component, not lazy, taking `children`) | `PartonProviders`: wraps the pages inside the router (`BaseManager`, `WithParton`), the lowest `order` outermost; one that throws is left out and reported to `onError` |

- **Requires.** `requires.ui` is a semver range for `PARTON_UI_VERSION`
  (`package.json`'s version); `requires.plugins` maps plugin ids to ranges.
  A plugin is refused (and reported) for a bad id (`app` is taken) or
  version, an id given twice (the first is kept), an unmet range, a missing
  or refused dependency (to a fixpoint) or a dependency cycle. The rest are
  ordered dependencies first, ties by id: the registry does not depend on
  the order plugins are given in.
- **Clashes.** Two extensions of one kind with one key: the first (in that
  order) is kept and the other reported, unless it declares
  `overrides: "<plugin>"` naming the plugin it replaces **and** that plugin
  is in its `requires.plugins`. The `app` plugin's extensions and words
  come last and replace any plugin's without declaring it.
- **Bad extensions** (an unknown kind, no key, no component, a named
  control outside the plugin's prefix) are dropped and reported. Problems go
  to `onProblems` (default `console.warn`); building never throws.
- **Needs.** `needs(ctx)` hides an extension unless it returns `true` (a
  throw is `false`); `ctx = {user, schema, has(path)}`, `has` checking the
  role's schema for `<operation>.<field>...` (refs followed). It only hides
  what the role could not use: the server stays the authority (a hidden
  route falls through to `getPage`, which answers for the role).
- **Isolation.** Every extension renders in its own error boundary
  (`controls.Error` in its place, `onError(error, {plugin, extension})`,
  default `console.error`; cleared when the page changes) and `Suspense`
  (`controls.Loader`).
- **Words.** `useT(ns)` translates in namespace `ns` (a plugin id; the
  package's own is `parton`: `loading`, `notFound`, `error`, `empty`) in
  `locale` (default the browser's): the language, its base, `en`, the
  package's English, then the key; `{name}` is filled from the values. With
  a numeric `count`, each language is asked for `<key>_<category>` (its
  `Intl.PluralRules` category), then `<key>_other`, then `<key>`. The app's
  `locales` are `{lang: {namespace: {key: word}}}` over everything.
- **Controls.** `controls.F404`, `.Loader`, `.Empty` (a list or page with
  nothing in it) and `.Error` (`{error, retry?}`; the schema's failure
  passes `retry`) render through `FileNotFound`, `Loader`, `Empty` and
  `ErrorControl`, each passing its props on.

### 31.8 Loading plugins at run time

- **Module.** A plugin module's default export (or the module itself) is a
  plugin or a factory `(host) => plugin | Promise<plugin>`; `host` is
  `{version, shared}`.
- **Manifest.** `GET <manifest>` (`accept: application/json`, with the
  endpoint's `credentials`) answers `{"plugins": [{"id", "version"?,
  "entry"}]}` or the array alone; `entry` is relative to the manifest's
  URL. The module must declare that `id` (and `version`, when given).
  Manifests and modules are files of the deployment: e.g. `plugins.json`
  and `plugins/<id>/<version>/plugin.js` in the folder `parton-static`
  serves (§32; `.immutable("/plugins")` for versioned paths, the manifest
  `no-cache`). The server has no plugin endpoint of its own.
- **Origins.** URLs resolve against the document (config URLs) or the
  manifest; only `http(s)` on the page's origin or `pluginOrigins`
  (`"*"`: any) are imported. A module runs with the app's rights.
  `import()` has no integrity check: serve modules from origins you trust.
- **Failures.** Each source (a manifest, each module) loads on its own
  within `pluginTimeout` (10 s); a failure, a timeout, a disallowed origin
  or a wrong id / version is a problem (`onProblems`) and the rest load.
- **When.** All sources plugins already, and no manifests: synchronous, as
  before. Otherwise `controls.Loader` shows until the schema and the
  plugins are in (`awaitPlugins: false`: render at once, `pluginsLoading`
  true until they are, then the registry is rebuilt). `reloadPlugins()`
  loads them again (e.g. after login, for a manifest that depends on the
  role); the loaded ones stay meanwhile. `importPlugin(url)` replaces
  `import()` (tests, other loaders).
- **Shared modules.** Before importing, the manager puts the app's
  `react`, `react-dom`, `react-dom/client`, `react/jsx-runtime`,
  `react/jsx-dev-runtime`, `react-router`, `react-router/dom` (and
  `react-router-dom`, the two merged, for plugins still importing it),
  `@tanstack/react-query`, `graphql` and `@parton/ui`
  (and the config's `shared`) on `globalThis.__PARTON_SHARED__`
  (`installShared`). `@parton/ui/vite`'s `partonPlugin({entry?, fileName?,
  shared?})` builds a plugin as one ES module (`dist/plugin.js`, lazy chunks
  beside it, `base: "./"`, no inlined assets) in which each shared import is
  a stand-in reading the app's copy, with the named exports the build's own
  copy has: one React, one router, one `@parton/ui` context. A plugin's CSS
  is not injected; style through the app.

---

## 32. parton-static

**Purpose.** Serve a built web app (a folder, e.g. `@parton/ui` app's Vite
`dist/`) from the axum slice, behind every route other slices add, with a
single-page-app fallback for page paths (pages are items, so any path may
be one).

- `StaticSlice::new(dir)` (name `static`, `depends(AxumSlice)`): on
  `HTTP_ROUTES` it sets the router's **fallback**, so it only sees requests
  no route matched. Building the router fails with an `Error` (and so does
  `start()`) when `dir/<index>` is not a file.
- Files: tower-http `ServeDir` (content type, conditional requests, ranges,
  no escape from the folder; directory paths are not listed or indexed).
  `Cache-Control`: `IMMUTABLE` (`public, max-age=31536000, immutable`) under
  the immutable prefixes (`/assets` by default; `.immutable(prefix)` adds
  one), `NO_CACHE` (`no-cache`) otherwise.
- Pages: a `GET` / `HEAD` with no file at the path, whose last segment has
  no `.`, is answered with the index file (`no-cache`); so is `/` and any
  path ending in `/` that is a page. `.spa(false)` turns this off.
- API paths: a first segment ending in the API suffix (`.api` by default,
  parton's `/graphql.api`, `/auth.api`, `/file.api`, `/gqljdt.api`;
  `.api_suffix(None)` turns it off) or a path under an excluded prefix
  (`/healthz`, `/metrics`, `.exclude(prefix)`) is a plain `404`, never the
  index. A missing file with an extension, and any other method, are `404`.
- Tests (`tests/static.rs`, a real server and a folder of its own): routes
  win; hashed and plain files with their cache headers; `/`, nested and
  trailing-slash page paths get the index; missing files, `.api` paths,
  excluded prefixes and other methods are `404`s; a `GET` on a `POST` route
  keeps the route's `405`; `HEAD` has no body; `spa(false)`; a folder
  without its index fails the start.

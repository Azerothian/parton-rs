# Slices, Events, Lifecycle & Configuration

## Slice Crate Catalog

| Crate | Purpose |
| --- | --- |
| `parton-clock` | Not a slice: controllable `Clock` read by every security expiry (temporalize `iat`/`exp`, auth-local reset links & rate-limit windows, axum-oauth session TTL/idle/login-flow/step-up, files presigned URLs). `Clock::system()` by default; inject via `Jam::context(clock)` or `.clock(..)`; tests use `FakeClock::new(...)` (`travel`, `travel_to`, `freeze`, `resume`). |
| `parton-config` | Not a slice: app-level config (`AppConfig`: `PARTON_ENV` = `local`/`staging`/`production` (default)/`testing`, `PARTON_DEBUG`, `PARTON_URL`, `PARTON_SIGNING_KEY`), canonical `PARTON_*` naming policy (unprefixed names as aliases), and startup production checks (`parton_config::check` in `LOAD`, `parton_config::enforce` before `start()`). |
| `parton-shared` | Not a slice: pure low-level helpers shared by parton crates (no slice deps): duration parsing (`parse_duration`, `parse_duration_str`, `env_duration`), identifier validation (`is_plain_ident`, `is_plain_ident_max`, `is_spicedb_ident`, `is_model_name`), non-security Unix timestamps & unique IDs (`now_secs`, `now_millis`, `now_nanos`, `unique_id`), hex/SHA-256 (`hex_encode`, `sha256_hex`, `sha256_hex_prefix`), and optional Temporal `ActivityError` helpers (`temporal` feature: `permanent`, `transient`). |
| `parton-core` | Shared types (`PartonContext`, `UserRef`, `RoleRef`, `SiteRef`, `SiteRoleRef`, `role_hex`) and events (`CONTEXT_CREATE`, `ROLES`). Feature `axum` makes `PartonContext` an Axum extractor. |
| `parton-sea-orm` | SeaORM connection pool (`Db`, `SeaOrmSlice::from_env`), `DbConfig` (`PARTON_DATABASE_URL`), `DdlConfig` (process-only `PARTON_DDL_*`), `DB_CONNECTED`, `DB_SCHEMA`, `DB_READY`, `SchemaMode` (`Apply`, `Sync` via `schema-sync`, `None`), and lock-safe versioned `ddl::StartupDdl` / `ddl::run_at_start`. |
| `parton-migrate` | Backend-portable migrations over ormize's adapter (`Sql`, `Tables`, custom `Migration`), tracked in `parton_migrations`. Supports `before_schema` (`DB_CONNECTED`) and normal (`DB_READY`) ordering. |
| `parton-axum` | Axum HTTP server (`AxumSlice::from_env`, `AxumConfig`), custom accept loop (`max_connections` 8192, `idle_timeout` 75s, `503` at shutdown drain deadline, `ClientIp` via `PARTON_TRUSTED_PROXIES`), more servers per app (`axum_instance!`, `.instance::<I>()`; `.probe_server()` = `.serve_from_initialize()` + `.drain_last()` for a Kubernetes probe port whose routes rely on no other slice; `.drain_response(..)` for the drain-deadline 503; `.config_checks(false)` / `.parton_names_only()` for apps that configure the server themselves), `HTTP_ROUTES`, `HTTP_LAYERS`, `HTTP_SERVING`, `Inject<T>`, `HttpError`, `build_router`, optional gzip/br compression, and `tower-sessions` (memory or `redis` feature, `sessions_from_env`). |
| `parton-axum-oauth` | OIDC bearer JWT validation (JWKS, rejects `HS*`/`none`) and browser login (auth code + PKCE) backed by `parton-axum` sessions (`OAuthSlice::from_env`, `OidcConfig`). Supports `ProviderResolver` (multi-tenant), `BearerVerifier`, `SessionBackend`, `ErrorFormatter`, token refresh, idle timeout, step-up MFA, `PublicUser` `/me`, `OAUTH_LOGIN`, `OAUTH_AUTHENTICATE`, `begin_session_in`, `session_clock`, `end_session`. |
| `parton-gqlize` | Serves `gqlize-rs` / `ormize-rs` over Axum: `POST`/`GET`, multipart uploads, GraphiQL, `graphql-transport-ws`, multi-variant schemas (one per role). |
| `parton-data` | Core tables (`roles`, `users`, `sites`, `site_roles`, `configs`), `DATA_MODELS`, `DATA_MODEL_EXTENSIONS` (composable columns/relations/hooks/methods on any model), `parton_data::registry`, `DataSlice::core_model`, `RoleResolver`, `with_current_user`, RLS helpers (`rls_config`, `request_txn`, `request_txn_json`, `SystemDb`, `APP_ROLE`), `RoleUpsertSlice`, `FieldHashSlice`. |
| `parton-spicedb` | SpiceDB gRPC client (`Authz`, `AuthzOptions`, `SpiceDbSlice::from_env`, `SpiceDbConfig`), typed `AuthzSchema` (`SPICEDB_SCHEMA`), `MaterializerSlice` (`authz_grant`/`authz_member`, provisional rows), `RlsPolicies`, `RelationCopy` + `CopyFollower`, `ChangeWatcher`, `SpiceDbRoles`, `SpiceDbPermission(s)`, `structure::sync`, and row-owned `membership` (`RoleMembership`, `RowRoles`, `RoleMembershipSlice`). |
| `parton-authz` | Single YAML deployment authorization file (`AuthzFile`, `AuthzFileSlice`, `from_env_or`, `AuthzConfig`) applied idempotently on `INITIALIZE` or via `authz apply [--dry-run]`. |
| `parton-temporal` | Temporal client (`TemporalClient`, `TemporalSlice::from_env`, `TemporalConfig`), multi-queue worker management (`TEMPORAL_QUEUES`, `TEMPORAL_WORKER`, `TEMPORAL_AWAITED`), `WorkflowRegistry` + offline `replay` feature (`tests/replay.rs`), bounded calls (`bounded_start`), and Temporal schedules (`TEMPORAL_SCHEDULES`). |
| `parton-temporalize` | Per-model temporalize activities (`parton.<Model>`), generic workflows (`parton.workflows`), named functions (`TEMPORALIZE_FUNCTIONS` on `parton.functions`), request hooks (`TEMPORALIZE_REQUEST`), after-call audit hooks (`TEMPORALIZE_AFTER`), `TemporalizeSlice::from_env` (`PARTON_SIGNING_KEY`), and `Clock`-backed HMAC context signing (`ContextSigner`). |
| `parton-workflows` | System-only core workflows (`GrantWorkflow`, `AssignRoleWorkflow`, `ProvisionUserWorkflow`, `SyncStructureWorkflow` on `parton.core`, registered via `register_workflows`) and `WorkflowMutationsSlice` (ormize mutation plugin). |
| `parton-graphql` | `/graphql.api` per-role schemas built from `DATA_MODELS` + `DATA_MODEL_EXTENSIONS` + SpiceDB permissions, `ContextSlice`, `ModelSchemaSlice`, `GRAPHQL_OPTIONS`, `getCurrentUser`, and admin `grant` / `assignRole` mutations. |
| `parton-gqljdt` | Serves each role's minified GraphQL JTD 4.0 schema (CBOR or JSON) at `/gqljdt.api` -> `/gqljdt.api/<roleHex>`. |
| `parton-items` | Hierarchical item tree (`items`, `item_private_values`) under RLS, subtree glob import (`import_site`, `import_site_with`), `getPage(uri, levels)` (dynamic paths + authz-versioned cache), `moveItem`, and `ITEM_PROCESS`. |
| `parton-files` | `/file.api` item-scoped file uploads/downloads/deletes under RLS over S3/RustFS (`FilesSlice::from_env`, `FilesConfig`), `Store` (presigned GET/PUT on `Clock`, `presign_get_stable`, list/delete by prefix, streamed GET), plus `FilesSlice::memory()` / `Store::memory()` fake for tests. |
| `parton-email` | MJML email templates (`EmailTemplate`, `EmailTemplateAttachment`, `Email`), HTML-escaped rendering, template seeding (`seed_dir`), `EmailSlice::from_env` (`EmailConfig`), `EmailSlice::enqueue`, `sendEmail` workflow (`parton.email`), unsent sweep schedule, plus `EmailSlice::fake()` (`RecordingMailer`, `deliver`, `send_queued`) for tests. |
| `parton-auth-local` | Local username/email + argon2id password login into the OIDC session (`AuthLocalSlice::from_env`, `AuthLocalConfig`), `Clock`-timed DB-backed rate limits (`auth_rate_limits`) and reset tokens via `parton-email`, `GET /auth.api/password`, and admin `setPassword` workflow. |
| `parton-event-log` | Append-only `<table>_log` tables written by `SECURITY DEFINER` triggers recording `app.user_id`. |
| `parton-static` | Serves a built SPA folder behind all routes (immutable `/assets`, SPA fallback to `index.html`, never for `*.api`, `/startupz`, `/livez`, `/readyz`, `/healthz`, `/metrics`: `DEFAULT_EXCLUDE`). |
| `parton-cors` | Exact-origin `CorsLayer` on `HTTP_LAYERS` (`CorsSlice::from_env`, `CorsConfig`) + `CORS_CONFIGURE` waterfall (refuses credentials + wildcard). |
| `parton-healthz` | The probe port (`HealthzSlice::bind`, default `127.0.0.1:9876`; add it first): `/startupz` (phase running), `/livez` (sandwich liveness checks), `/readyz` (sandwich readiness checks + the `HEALTHZ_CHECK` chain), `/healthz` (`/readyz` as `200 OK` / `500 Not OK`), served from its `INITIALIZE` until the end of `SHUTDOWN`; bodies say `ok` / `not ok` per check, reasons only logged; `probe_timeout` (750 ms); `parton_healthz::router(loaf)` for in-process tests. |
| `parton-metrics` | Prometheus `GET /metrics` endpoint + `METRICS_REGISTRY` signal + `Inject<Metrics>`. |
| `parton-cli` | Clap-based CLI composed via `CLI_CONFIGURE` and `CLI_RUN` (`parton_cli::main` / `parton_cli::run`), with built-in pre-`INITIALIZE` introspection commands: `slices`, `events`, `config show`, `config check`, and `config example`. |

## Probes and readiness checks

- Kubernetes probes come from `parton-healthz` (`HealthzSlice`, the first slice in the jam): `startupProbe` -> `/startupz`, `livenessProbe` -> `/livez`, `readinessProbe` -> `/readyz` (`/healthz` stays for older probes).
- The slices that own a dependency declare a sandwich **readiness** check, never a liveness one (an outage takes the pod out of rotation, never restarts it): `database` (`SeaOrmSlice`: ping), `spicedb` (`SpiceDbSlice`: `ReadSchema`), `bucket` (`FilesSlice`: one-key listing), `temporal` (`TemporalSlice::readiness`: connected, workers polling, health check). Each is bounded (2 s; the probe's 750 ms caps it) and opt-out with `.readiness_check(false)`.
- An app's own check: `#[register] fn checks(self: &Arc<Self>, r: &mut Registrar<Self>) { r.readiness("name", |me| async move { .. }) }` (or `loaf.add_check(Probe::Readiness, ..)` for something made at runtime). Return `Err(reason)`; the reason is logged, never answered, so keep secrets out of it anyway. A liveness check only for a state a restart fixes (a wedged worker).
- A slice that failed to load or started degraded fails `/readyz` by itself (sandwich adds those checks).

## Event Index

| Constant | Key | Type | Owner | Purpose |
| --- | --- | --- | --- | --- |
| `DB_CONNECTED` | `sea-orm:connected` | `Signal` | `parton-sea-orm` | DB connected, before schema step (`MigrateSlice::before_schema`) |
| `DB_SCHEMA` | `sea-orm:schema` | `Event<SchemaBuilder>` | `parton-sea-orm` | Register SeaORM entities (`b.register(Entity)`) |
| `DB_READY` | `sea-orm:ready` | `Signal` | `parton-sea-orm` | Schema ready (`migrate:up` runs first; seed data / build engines) |
| `HTTP_ROUTES` | `axum:routes` | `Event<Router<Loaf>>` | `parton-axum` | Mount Axum routes |
| `HTTP_LAYERS` | `axum:layers` | `Event<Router>` | `parton-axum` | Wrap full app in middleware (first registered = innermost; session layer is outermost) |
| `HTTP_SERVING` | `axum:serving` | `Signal<SocketAddr>` | `parton-axum` | HTTP server accepting connections |
| `OAUTH_LOGIN` | `axum-oauth:login` | `Event<AuthUser>` | `parton-axum-oauth` | Post-OIDC login hook (provision user or return error for `403`) |
| `OAUTH_AUTHENTICATE` | `axum-oauth:authenticate` | `Event<AuthUser>` | `parton-axum-oauth` | On every authenticated request (bearer or session): live authz/enrichment or refuse (`403`) |
| `TEMPORAL_CONNECTED` | `temporal:connected` | `Signal` | `parton-temporal` | Temporal client connected |
| `TEMPORAL_QUEUES` | `temporal:queues` | `Event<Vec<String>>` | `parton-temporal` | Declare activity queues for `QueueSet` polling |
| `TEMPORAL_AWAITED` | `temporal:awaited` | `Event<Vec<String>>` | `parton-temporal` | Declare queues requests wait on (warns if unpolled) |
| `TEMPORAL_WORKER` | `temporal:worker` | `Event<WorkerOptions>` | `parton-temporal` | Register workflows/activities per `opts.task_queue` |
| `TEMPORAL_WORKERS_STARTED` | `temporal:workers-started` | `Signal<Vec<String>>` | `parton-temporal` | Workers are polling |
| `TEMPORAL_SCHEDULES` | `temporal:schedules` | `Event<Vec<ScheduleSpec>>` | `parton-temporal` | Create/update/delete Temporal cron schedules |
| `CONTEXT_CREATE` | `core:context:create` | `Event<PartonContext, ContextRequest>` | `parton-core` | Populate site, role, and site role for a request |
| `ROLES` | `core:roles` | `Event<Vec<RoleRef>>` | `parton-core` | Return known roles for per-role schema/JTD building |
| `DATA_MODELS` | `data:models` | `Event<Models>` | `parton-data` | Register gqlize models and global ormize hooks |
| `DATA_MODEL_EXTENSIONS` | `data:model-extensions` | `Event<ModelExtensions>` | `parton-data` | Extend any model (core or domain) with extra columns, relationships, hooks, methods, or field flags |
| `SPICEDB_SCHEMA` | `spicedb:schema` | `Event<AuthzSchema>` | `parton-spicedb` | Contribute typed SpiceDB schema definitions |
| `SPICEDB_READY` | `spicedb:ready` | `Signal` | `parton-spicedb` | SpiceDB connected and schema written |
| `AUTHZ_FUNCTIONS` | `spicedb:functions` | `Event<Vec<String>>` | `parton-spicedb` | Advertise callable temporalize function names for `authz.yaml` validation |
| `TEMPORALIZE_FUNCTIONS` | `temporalize:functions` | `Event<Vec<Function>>` | `parton-temporalize` | Register named transactional functions (`<service>.<verb>`) |
| `TEMPORALIZE_REQUEST` | `temporalize:request` | `Event<Request, RequestInfo>` | `parton-temporalize` | Validate, rewrite, or refuse verified temporalize calls |
| `TEMPORALIZE_AFTER` | `temporalize:after` | `Signal<CallRecord>` | `parton-temporalize` | Post-call audit/metrics hook (runs for refused calls too) |
| `GRAPHQL_OPTIONS` | `graphql:options` | `Event<SchemaOptions, RoleRef>` | `parton-graphql` | Add per-role GraphQL query/mutation extensions |
| `ITEM_PROCESS` | `item:process` | `Event<Value, Value>` | `parton-items` | Transform each item returned by `getPage` |
| `CORS_CONFIGURE` | `cors:configure` | `Event<CorsOptions>` | `parton-cors` | Add CORS origins/options before layer build |
| `HEALTHZ_CHECK` | `healthz:check` | `Event<bool>` | `parton-healthz` | Condition chain for `/readyz` and `/healthz` (`ok && healthy`); prefer a sandwich readiness check (`r.readiness(..)`) for new checks |
| `METRICS_REGISTRY` | `metrics:registry` | `Signal<Registry>` | `parton-metrics` | Register Prometheus collectors |
| `CLI_CONFIGURE` | `cli:configure` | `Event<Command>` | `parton-cli` | Add clap subcommands |
| `CLI_RUN` | `cli:run` | `Event<CliOutcome, ArgMatches>` | `parton-cli` | Condition chain dispatching CLI subcommands |

## Lifecycle Ordering

1. **`LOAD`**:
   - Declared config sections (`#[slice(sections(..))]`) are parsed and validated from the jam (`Jam::with_env` > process env > `.env`); `from_env()` slices read their sections here (bad/missing values land in `LoadReport::failures`).
   - Slices register production safety checks via `parton_config::check` and adopt the app `Clock` (`Jam::context(clock)`) if no explicit `.clock(..)` was given.
   - `MigrateSlice` unshifts `migrate:before-schema` onto `DB_CONNECTED` and `migrate:up` onto `DB_READY`.
   - `CliSlice`'s built-in introspection commands (`slices`, `events`, `config show|check|example`) answer here **before** `INITIALIZE` so nothing connects.
2. **`INITIALIZE`** (in slice dependency order):
   - `parton-config` runs all contributed startup checks at the **front** of `INITIALIZE` (refused settings fail start in production, listing every problem; warnings elsewhere).
   - `SeaOrmSlice` connects -> emits `DB_CONNECTED` -> runs `DB_SCHEMA` -> applies schema (per `SchemaMode`) -> emits `DB_READY` (migrations run first, then `DataSlice` seeding + extension DDL, `TemporalizeSlice` engine build, `EventLogSlice` triggers).
   - `AxumSlice` binds its TCP listener (fail-fast on port conflict), picks/connects sessions (`sessions_from_env`), unshifts `axum:drain` on `SHUTDOWN`.
   - `TemporalSlice` connects its client, unshifts `temporal:drain` on `SHUTDOWN`, emits `TEMPORAL_CONNECTED`.
   - `SpiceDbSlice` connects, runs `SPICEDB_SCHEMA`, validates and writes schema, emits `SPICEDB_READY`.
   - `AuthzFileSlice` (depends on `DataSlice` and `SpiceDbSlice`) applies `authz.yaml` (sites, roles, site roles, SpiceDB grants, copy triggers, RLS policies) before any `READY` handler reads grants.
   - `OAuthSlice` fetches OIDC discovery/JWKS (unless `lazy_discovery`); `FilesSlice` ensures S3 bucket; `HealthzSlice` binds, starts serving the probes at once and pushes `healthz:drain` to the end of `SHUTDOWN`; `MetricsSlice` emits `METRICS_REGISTRY`.
3. **`READY`** (in dependency order):
   - `AxumSlice` runs `HTTP_ROUTES` -> attaches `Loaf` state -> runs `HTTP_LAYERS` -> wraps with session layer -> starts serving -> emits `HTTP_SERVING`.
   - `TemporalSlice` runs `TEMPORAL_QUEUES` / `TEMPORAL_AWAITED` / `TEMPORAL_WORKER`, starts workers (or holds them on `temporal:hold` if a security DDL is deferred under `PARTON_DDL_ALLOW_STALE`), emits `TEMPORAL_WORKERS_STARTED`, reconciles `TEMPORAL_SCHEDULES`.
   - `MaterializerSlice` sets up `authz_version` and starts following SpiceDB's watch stream; `AuthzFileSlice` starts `CopyFollower`; `TemporalizeSlice` and `ContextSlice` start watching SpiceDB changes; `GqlizeSlice` builds per-role executors; `GqljdtSlice` builds JTD docs.
4. **`SHUTDOWN`**:
   - The loaf is `Stopping` from the start, so `/readyz`, `/healthz`, `/startupz` and `/livez` fail at once (the probe port keeps answering until `healthz:drain`, the last handler).
   - Unshifted handlers run **first** (last-unshifted first): `temporal:drain` (stop polling & finish in-flight tasks up to 30s), `axum:drain` (stop accepting & finish in-flight requests up to `shutdown_timeout`, answering remaining requests `503` + `DRAIN_GRACE` before closing).
   - Remaining slice `SHUTDOWN` handlers run in reverse dependency order, closing `SeaOrmSlice`'s DB pool last.

## Cargo Features

- `sandwich`: `testing` (dev-dependency only: `sandwich::testing::{run, start_fails, load_fails}`), `dotenv` (`Jam::dotenv_optional`)
- `parton-shared`: `temporal` (enables Temporal `ActivityError` `permanent` / `transient` helpers)
- `parton-sea-orm`: `sqlite` (default), `postgres`, `mysql`, `schema-sync`
- `parton-core`: `axum` (enables `PartonContext` Axum extractor)
- `parton-axum`: `redis`
- `parton-axum-oauth`: `aws-lc-rs` (default), `ring` (JWTs on `ring` through the crate's own `RING_PROVIDER`; no `aws-lc-*` or `rsa`; pass `--no-default-features --features ring`), `rust-crypto` (pure Rust JWT backend, pulls `rsa`; pass `--no-default-features --features rust-crypto`), `redis` (enables `parton-axum/redis`)
- `parton-temporal`: `replay` (offline workflow history replay via `parton_temporal::replay`, dev-dependency in `tests/replay.rs`)
- `parton-data`, `parton-spicedb`: `postgres`
- `parton-gqlize`: `postgres`, `mysql`

## Common Environment Variables (`PARTON_*` Policy)

Every canonical parton setting starts with `PARTON_*`; legacy unprefixed names stay accepted as aliases. Precedence is **layer first** (`Jam::with_env` > process env > `.env`), canonical over alias only within the same layer. Whitespace-only values count as unset and fall through.

| Canonical Variable(s) | Legacy Alias(es) | Reader / Section | Notes |
| --- | --- | --- | --- |
| `PARTON_ENV`, `PARTON_DEBUG`, `PARTON_URL`, `PARTON_SIGNING_KEY` | — | `parton-config` (`AppConfig`) | `PARTON_ENV` = `local`/`staging`/`production` (default)/`testing`; production refuses `PARTON_DEBUG` and signing keys < 32 bytes |
| `PARTON_DATABASE_URL`, `PARTON_DB_CONNECT_TIMEOUT` | `DATABASE_URL` | `SeaOrmSlice::from_env` (`DbConfig`) | Postgres URL (`Secret`; connecting role = table owner); connect timeout default 30s |
| `PARTON_DDL_DEADLINE`, `PARTON_DDL_ALLOW_STALE`, `PARTON_DDL_ALLOW_DOWNGRADE` | — | `parton_sea_orm::ddl` (`DdlConfig`) | **Process-only** (never read from `.env` or `with_env`): deadline (30s), degraded start, rollback downgrade |
| `PARTON_SPICEDB_ENDPOINT`, `PARTON_SPICEDB_PRESHARED_KEY`, `PARTON_SPICEDB_CONNECT_TIMEOUT` | `SPICEDB_ENDPOINT`, `SPICEDB_PRESHARED_KEY` | `SpiceDbSlice::from_env` (`SpiceDbConfig`) | Required gRPC endpoint + `Secret` preshared key |
| `PARTON_TEMPORAL_ADDRESS`, `PARTON_TEMPORAL_NAMESPACE`, `PARTON_TEMPORAL_QUEUES`, `PARTON_TEMPORAL_WORKER_THREADS`, `PARTON_TEMPORAL_CALL_TIMEOUT`, `PARTON_TEMPORAL_CONNECT_TIMEOUT` | `TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE` | `TemporalSlice::from_env` (`TemporalConfig`) | Also reads Temporal SDK `TEMPORAL_API_KEY`, `TEMPORAL_TLS_*`; unset queues polls all (`none` = API-only); call/connect timeout default 30s |
| `PARTON_ADDR`, `PARTON_REDIS_URL`, `PARTON_TRUSTED_PROXIES`, `PARTON_HTTP_MAX_CONNECTIONS`, `PARTON_HTTP_IDLE_TIMEOUT` | `ADDR`, `REDIS_URL`, `TRUSTED_PROXIES` | `AxumSlice::from_env` (`AxumConfig`) | Default addr `0.0.0.0:3000`, max conn 8192, idle 75s; production refuses `/0` proxy cover and non-Secure cookies |
| `PARTON_OIDC_ISSUER`, `PARTON_OIDC_CLIENT_ID`, `PARTON_OIDC_CLIENT_SECRET`, `PARTON_OIDC_REDIRECT` | `OIDC_*` | `OAuthSlice::from_env` (`OidcConfig`) | Production refuses plain `http` issuer/redirect off-machine |
| `PARTON_CORS_ORIGINS`, `PARTON_CORS_CREDENTIALS` | `CORS_ORIGINS` | `CorsSlice::from_env` (`CorsConfig`) | Production refuses `*` with credentials |
| `PARTON_S3_ENDPOINT`, `PARTON_S3_PUBLIC_ENDPOINT`, `PARTON_S3_BUCKET`, `PARTON_S3_REGION`, `PARTON_S3_ACCESS_KEY_ID`, `PARTON_S3_SECRET_ACCESS_KEY`, `PARTON_S3_*_TIMEOUT` | `S3_*` | `FilesSlice::from_env` (`FilesConfig`) | Production refuses plain `http` off-machine |
| `PARTON_SMTP_HOST`, `PARTON_SMTP_PORT`, `PARTON_SMTP_SECURITY`, `PARTON_SMTP_USERNAME`, `PARTON_SMTP_PASSWORD`, `PARTON_EMAIL_FROM`, `PARTON_EMAIL_TEMPLATES` | `SMTP_*`, `EMAIL_*` | `EmailSlice::from_env` (`EmailConfig`) | `PARTON_SMTP_SECURITY`: `none`/`starttls`/`tls`; production refuses `none` off-machine |
| `PARTON_RESET_URL` | `RESET_URL` | `AuthLocalSlice::from_env` (`AuthLocalConfig`) | Production refuses non-`https` off-machine |
| `PARTON_AUTHZ_FILE` | `AUTHZ_FILE` | `AuthzFileSlice::from_env_or` (`AuthzConfig`) | Path to deployment `authz.yaml` |
| `PARTON_RECORD_HISTORIES` | — | `parton_temporal::replay` | Directory to record workflow histories during live tests (requires explicit `TEMPORAL_NAMESPACE`) |

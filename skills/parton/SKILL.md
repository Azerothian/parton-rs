---
name: parton
description: Develop Rust backends and React frontends with parton-rs (sandwich-rs slices for SeaORM, Axum, gqlize/ormize GraphQL, SpiceDB + Postgres RLS, Temporal/temporalize workflows, OIDC/local auth, email, files, items, and @parton/ui). Use when creating or extending a parton app, writing sandwich slices, adding SeaORM/gqlize models, authoring authz.yaml authorization and RLS policies, building Temporal workflows/functions/schedules, or developing a @parton/ui React client.
license: MIT
metadata:
  repository: https://github.com/Azerothian/parton-rs
  rust-version: "1.85"
---

# Developing with parton-rs

parton-rs is a composable application framework built as [sandwich-rs](https://github.com/Azerothian/sandwich-rs) slices over SeaORM, Axum, gqlize/ormize (GraphQL), SpiceDB + Postgres Row-Level Security (RLS), Temporal/temporalize, and the `@parton/ui` React client.

## Core Architecture & Rules

Follow these invariants whenever writing parton code:

1. **Sandwich slice discipline**:
   - Event handlers take `self: Arc<Self>`.
   - Never hold a `std::sync::Mutex` guard across `.await` (`clippy::await_holding_lock` is denied).
   - Never panic in slice loading or startup: return `sandwich::Error` so failures land in `LoadReport::failures` or `loaf.start()`.
2. **Typed configuration & fail-closed production checks (`parton-config`)**:
   - Every canonical parton variable is `PARTON_*` (older unprefixed names like `DATABASE_URL`, `SPICEDB_*`, `SMTP_*` stay accepted as aliases). Precedence is **layer first** (`Jam::with_env` > process env > `.env`), canonical before alias within one layer; whitespace-only values count as unset.
   - New env-driven settings are sandwich config sections (`#[derive(Section)]`, declared with `#[slice(sections(..))]`) using `Secret<T>` for credentials so bad values fail at `LOAD` (`LoadError::Section`). `from_env()` constructors read the jam at `LOAD`; `new(..)` never reads the environment; builder calls override env.
   - `PARTON_ENV` (`local`, `staging`, `production`, `testing`) defaults to **`production`** when unset. Slices register production safety checks via `parton_config::check` in `LOAD` (refused in production, warning elsewhere; e.g., insecure cookies, short signing keys, plain-HTTP S3/OIDC/reset URLs, plaintext SMTP off-machine). Call `parton_config::enforce(&loaf).await` before `start()`, and set `Jam::with_env("PARTON_ENV", "testing")` in tests.
   - Only load `.env` when the process itself sets `PARTON_ENV` to a non-production value. Use `parton-cli` (`config show`, `config check`, `config example`, `slices`, `events`) to inspect configuration without connecting to external services.
3. **Authorization is SpiceDB + Postgres RLS (no role documents)**:
   - SpiceDB is the source of truth; Postgres RLS is the enforcement.
   - The DB pool connects as the table owner (system bypass). Every request (GraphQL, temporalize, or manual `request_txn`) runs as `parton_app` with `app.user_id`, `app.site_id`, and `app.role_id`.
   - Every table touched by requests needs RLS policies (via `authz.yaml` or `RlsPolicies`). Use `parton_data::request_txn` for direct request SQL and `parton_data::SystemDb` only when intentionally bypassing RLS.
   - `Role`, `Site`, and `SiteRole` (`SYSTEM_MODELS`) are system-only; never grant `mutate` on them to request roles.
4. **Controllable time for security expiries (`parton-clock`)**:
   - Security expiries (temporalize `iat`/`exp`, reset tokens, rate-limit windows, session TTL/idle timeout, login-flow limit, presigned URLs) read the slice's `Clock` (`.clock(..)` -> `Jam::context(clock)` -> `Clock::system()`), never `SystemTime::now()`.
   - Custom login slices log in through `parton_axum_oauth::begin_session_in` so session timestamps and idle checks share one clock. Tests use an explicit `FakeClock::new(...)` (`travel`, `travel_to`, `freeze`, `resume`) instead of sleeping.
5. **Temporal contexts are signed & workflows are replay-tested**:
   - Pass caller contexts across Temporal using `TemporalizeSlice::sign` (HMAC + `Clock` expiry, never trusting role claims or Temporal headers). Workers verify, reload the user, and rebuild role/site via `CONTEXT_CREATE`.
   - Temporal workers are `!Send` and run on `spawn_blocking` threads — always use a multi-threaded Tokio runtime (`#[tokio::main]`).
   - Register workflows through a generic `register_workflows<R: WorkflowRegistry>` shared between the `TEMPORAL_WORKER` handler and offline `tests/replay.rs` (`parton_temporal::replay` + committed `tests/histories/*.json`). Evolve running workflows with `ctx.patched` or new workflow types, never by breaking replay.
6. **Startup DDL never blocks live traffic (`StartupDdl`)**:
   - Never run bare `DROP TRIGGER`, `ALTER TABLE`, `CREATE INDEX`, or policies on request tables at startup. Use `parton_sea_orm::ddl::StartupDdl::ensure_at_start` (or `ddl::run_at_start`): catalog-checked by per-part SQL digest, Postgres 14+ (`CREATE OR REPLACE TRIGGER`), monotonic `version` + `compatible_from`, lock timeout + jittered backoff, and exact expected owner/grants. Security DDL fails closed (or holds Temporal workers and fails `/readyz` / `/healthz` under `PARTON_DDL_ALLOW_STALE`); `PARTON_DDL_*` is process-only.
7. **HTTP hardening, CSRF & browser security**:
   - `AxumSlice` enforces `max_connections` (8192), `idle_timeout` (75s), `503` at shutdown drain deadline, and sets `ClientIp` from `X-Forwarded-For` only for peers in `PARTON_TRUSTED_PROXIES`.
   - JSON `POST`s require `application/json`. Multipart uploads (`POST /graphql.api`, `POST /file.api`) require `GraphQL-Require-Preflight` (or `X-Requested-With` for `/file.api`). Logout is `POST`-only. Session cookies stay `SameSite=Lax` (set `secure(false)` only for local plain HTTP dev with `PARTON_ENV=local`).
8. **Per-crate rules inside `parton-rs`**:
   - When modifying `parton-rs` itself, read the target crate's `crates/<crate>/AGENTS.md` (or `packages/ui/AGENTS.md`) alongside root `AGENTS.md`, and run `./scripts/check-agents.sh` after editing any `AGENTS.md`.

## Bootstrapping a Parton App

Pin `parton-*` crates, `sandwich`, `gqlize`, and `temporalize` to matching git commits in `Cargo.toml` (keep `temporalize` on the same `ormize` rev as `gqlize`). For a React frontend, pin `@parton/ui` to the same `parton-rs` commit:

```json
"@parton/ui": "git+https://github.com/Azerothian/parton-rs.git#<rev>&path:/packages/ui"
```

Pin hygiene for a downstream app:

- Every `parton-*` crate and `@parton/ui` on **one** parton-rs `rev` (a commit on `main`); `sandwich`, `gqlize` and `temporalize` on the revs that parton-rs's own workspace `Cargo.toml` pins.
- Bump on purpose: apply every section of parton-rs's `UPGRADING.md` between the old and new rev, **oldest first**, then re-run every check.
- No `[patch]` or `path` dependencies in commits. To build a parton-rs rev not yet pushed, fetch it into cargo's git db (`git -C <cargo home>/git/db/parton-rs-<hash> fetch ~/dev/parton-rs <branch>`) instead of patching.
- Fix framework problems upstream in parton-rs and re-pin; don't work around them in the app.
- Keep the deploy docs naming every pinned `(repo, branch, sha)` and check it with a script (read the git sources from `Cargo.lock` and the UI's lockfile, fail when the docs miss one, when the sha is not on its named branch, or, online, when the remote does not serve it), so a re-pin cannot leave the go-live push list stale.

Compose slices in a `Jam` and run the lifecycle (`load` -> `start` -> signal -> `shutdown`):

```rust
use std::sync::Arc;
use parton_auth_local::AuthLocalSlice;
use parton_authz::{AuthzFile, AuthzFileSlice};
use parton_axum::AxumSlice;
use parton_cli::CliSlice;
use parton_data::{DataSlice, FieldHashSlice};
use parton_gqljdt::GqljdtSlice;
use parton_graphql::{graphql, ContextSlice, GraphqlOptions, ModelSchemaSlice};
use parton_healthz::HealthzSlice;
use parton_items::{ItemsSlice, MATERIALIZE};
use parton_metrics::MetricsSlice;
use parton_sea_orm::SeaOrmSlice;
use parton_spicedb::{MaterializerSlice, PartonAuthzSlice, SpiceDbRoles, SpiceDbSlice};
use parton_temporal::TemporalSlice;
use parton_temporalize::TemporalizeSlice;
use parton_workflows::{WorkflowMutationsSlice, WorkflowsSlice};
use sandwich::{Error, Jam};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let authz = AuthzFile::from_yaml(include_str!("../authz.yaml"))
        .map_err(Error::handler)?;

    let (loaf, report) = Jam::new("my-app")
        .slice(CliSlice::new()) // adds `slices`, `events`, `config show|check|example`
        // the probe port first: /startupz, /livez, /readyz, /healthz answer
        // from its INITIALIZE (while the rest starts) through SHUTDOWN
        .slice(HealthzSlice::bind("0.0.0.0:9876"))
        .slice(SeaOrmSlice::from_env())
        .slice(DataSlice::new().role_resolver(Arc::new(SpiceDbRoles::new())))
        .slice(FieldHashSlice::new())
        .slice(SpiceDbSlice::from_env())
        .slice(PartonAuthzSlice)
        .slice(ModelSchemaSlice)
        .slice(authz.materialize(MaterializerSlice::new().materialize("item", &MATERIALIZE)))
        .slice(ItemsSlice::new())
        .slice(AuthzFileSlice::new(authz).base_policies(parton_items::policies))
        .slice(TemporalSlice::from_env()?)
        .slice(TemporalizeSlice::from_env())
        .slice(WorkflowsSlice::new())
        .slice(WorkflowMutationsSlice::new(["Site", "SiteRole", "User", "Role", "Config"]))
        .slice(AxumSlice::from_env().sessions_from_env())
        .slice(AuthLocalSlice::from_env().admin_roles(["admin"]))
        .slice(ContextSlice::new())
        .slice(graphql(GraphqlOptions {
            admin_roles: vec!["admin".into()],
            ..Default::default()
        }))
        .slice(GqljdtSlice::new())
        .slice(MetricsSlice::new())
        // Add your domain slices here:
        .slice(MyFeatureSlice)
        .load()
        .await?;

    for f in &report.failures {
        eprintln!("slice `{}` failed to load: {}", f.slice, f.error);
    }
    if let Err(e) = parton_config::enforce(&loaf).await {
        loaf.shutdown().await?;
        return Err(e);
    }
    if let Err(e) = loaf.start().await {
        loaf.shutdown().await?;
        return Err(e);
    }
    tokio::signal::ctrl_c().await.ok();
    loaf.shutdown().await
}
```

> **Development tip**: `PARTON_ENV` defaults to `production` (which enforces secure cookies, HTTPS URLs, TLS SMTP, and >= 32-byte signing keys). Set `export PARTON_ENV=local` in development, and use `parton_cli::main` (as in `examples/parton-server`) to get `serve`, `slices`, `events`, and `config show|check|example` automatically.
>
> **Minimal apps**: You do not need the whole stack. A REST app needs only `SeaOrmSlice` + `AxumSlice`; a Temporal app adds `TemporalSlice`; a standalone GraphQL app uses `SeaOrmSlice` + `AxumSlice` + `GqlizeSlice`.

## Writing a Domain Slice

Slices extend the app by subscribing to events (`#[on(...)]`) and declaring dependencies (`depends(...)`).

```rust
use std::sync::Arc;
use axum::{routing::get, Json, Router};
use gqlize::ormize::describe;
use gqlize::Models;
use parton_axum::{AxumSlice, HttpError, Inject, HTTP_ROUTES};
use parton_core::PartonContext;
use parton_data::{request_txn, DataSlice, APP_ROLE, DATA_MODELS};
use parton_sea_orm::{Db, SeaOrmSlice, DB_SCHEMA};
use sandwich::{slice, Error, Loaf, ResultExt};
use sea_orm::{EntityTrait, SchemaBuilder};

pub struct NotesSlice;

#[slice(name = "notes", depends(SeaOrmSlice, DataSlice, AxumSlice))]
impl NotesSlice {
    // 1. Register SeaORM entities for schema creation
    #[on(DB_SCHEMA)]
    async fn schema(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
        Ok(b.register(note::Entity))
    }

    // 2. Expose entities as gqlize GraphQL / temporalize models
    #[on(DATA_MODELS)]
    async fn models(self: Arc<Self>, m: Models) -> Result<Models, Error> {
        Ok(m.model(
            describe::<note::Entity>("Note")
                .belongs_to("author", note::Relation::User),
        ))
    }

    // 3. Add custom HTTP routes (optional)
    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route("/notes.api/summary", get(summary)))
    }
}

async fn summary(
    ctx: PartonContext, // requires `parton-core/axum` + ContextSlice
    Inject(db): Inject<Db>,
) -> Result<Json<Vec<note::Model>>, HttpError> {
    let txn = request_txn(&db, &ctx, APP_ROLE).await.handler_err()?;
    let rows = note::Entity::find().all(&txn).await.handler_err()?;
    txn.commit().await.handler_err()?;
    Ok(Json(rows))
}
```

### Project & Folder Layout

Organize each parton concern into its own folder (creating only the folders your app uses):

- `src/entities/` — One SeaORM 2.0 `#[sea_orm::model]` entity per file (`mod.rs` + `<singular_name>.rs`) with `register_schema` / `register_models` helpers.
- `src/migrations/` — One numbered `parton-migrate` migration per file (`mod.rs` + `m0000_<name>.rs`, `m0001_<name>.rs`).
- `src/slices/` — Feature slices (`#[slice(...)]`), which may nest their own `entities/`, `routes/`, `workflows/`, `activities/`, and `functions/` in larger apps (keep `src/migrations/` centralized for linear ordering).
- `src/routes/`, `src/graphql/`, `src/workflows/`, `src/activities/`, `src/functions/`, `src/schedules/`, `src/cli/` — Custom Axum routes, GraphQL extensions, Temporal workflows, Temporal activities, temporalize functions, cron schedules, and CLI subcommands.
- `data/emails/` & `data/items/` — MJML email templates (`EmailSlice::seed_dir`) and site item import trees.
- `web/src/{layouts,sublayouts,controls,plugins,graphql,locales}/` — `@parton/ui` React frontend components, plugins, and queries.

See [references/project-layout.md](references/project-layout.md) and [references/database-and-entities.md](references/database-and-entities.md) for full layouts and templates.

### Extending Any Model (`DATA_MODEL_EXTENSIONS` & `DataSlice::core_model`)

- **Composable across slices (works on ANY core or domain model)**: Subscribe to `parton_data::DATA_MODEL_EXTENSIONS` and call `ext.extend("User", |m| m.column(ColumnExt::new(...)).has_many(...).hook(...))` (or `"Site"`, `"Book"`, etc.). Multiple independent slices can extend the same model; `parton-graphql`, `parton-temporalize`, and `parton-authz` automatically read `parton_data::registry(&loaf)`, and `DataSlice` applies missing columns idempotently on `DB_READY` (catalog-checked first for zero locks; disable via `.auto_apply_extensions(false)` when using `MigrateSlice` + `ModelExtensions::alter_statements`).
- **Single-app typed SeaORM override for core models (`User`, `Site`, `Role`, `SiteRole`, `Config`)**: Define a SeaORM entity in `src/entities/<core>.rs` on the same table keeping every core column plus nullable/defaulted columns, and register it on `DataSlice::core_model`:

```rust
DataSlice::new()
    .role_resolver(Arc::new(SpiceDbRoles::new()))
    .core_model::<app_user::Entity, _>("User", || {
        describe::<app_user::Entity>("User")
            .belongs_to("role", app_user::Relation::Role)
    })
```

`DataSlice` validates the table name and core columns at startup and automatically preserves `classMethods.User.getCurrentUser`.

### Migrations & Schema Modes

- Keep migrations in their own `src/migrations/` folder with **one migration per numbered file** (`src/migrations/mod.rs`, `src/migrations/m0000_<name>.rs`, `m0001_<name>.rs`, ...) assembled into `MigrateSlice`.
- Fresh dev/test databases: `SchemaMode::Apply` (default on `SeaOrmSlice`).
- Existing/production databases: `SeaOrmSlice::new(db).schema_mode(SchemaMode::None)` with `MigrateSlice::new().before_schema(...).migration(...)`.
- `before_schema` runs on `DB_CONNECTED` (e.g. `CREATE EXTENSION IF NOT EXISTS postgis`).
- Regular migrations run at the front of `DB_READY`, recorded in `parton_migrations`.

## Authorization Workflow (`authz.yaml`)

Define roles, sites, model/field/function/item grants, custom SpiceDB definitions, row-to-relation copies, and Postgres RLS policies in one YAML file:

```yaml
sites:
  main: { default: true, hostnames: [app.example.com] }
roles:
  admin:
    models: { "*": [query, mutate] }
    functions: ["*"]
  member:
    models: { Note: [query, mutate], Site: [query] }
    fields: { User.email: [hide] }
    functions: [notes.archive]
  public:
    models: { Site: [query] }
site_roles:
  - { site: main, role: public, default: true }
  - { site: main, role: member }
  - { site: main, role: admin }
```

- Pass the parsed `AuthzFile` to `authz.materialize(MaterializerSlice::new()...)` **and** `AuthzFileSlice::new(authz)`.
- Any model granted to a non-system role gets model-level RLS policies automatically unless you define row-level policies in `policies:`.
- Use `parton-cli` (`authz apply --dry-run`) to validate and preview diffs before applying.

## Temporal Workflows, Functions & Cron

- **Queues**: Every workflow runs on `parton.workflows` (`parton_temporal::workflow_queue`). Activities run on dedicated queues (`parton.<Model>`, `parton.functions`, `parton.core`, `parton.email`, or custom queues declared in `TEMPORAL_QUEUES`).
- **Per-process queue selection**: Configure `TemporalSlice::poll_from_env()` and set `PARTON_TEMPORAL_QUEUES` (default all; `none` for an API-only process; e.g. `parton.workflows,parton.User` for dedicated workers).
- **Transactional named functions**: Contribute `Function::write` / `Function::read` on `TEMPORALIZE_FUNCTIONS`, grant roles access via `roles.<role>.functions` in `authz.yaml`, and invoke with `TemporalizeSlice::call_function`. Apps can make them their only writes (GraphQL fields just call them; commit fence for truthful timeouts; external writes last; `TEMPORALIZE_AFTER` audit): see the reference.
- **After-commit side effects** (start a workflow, delete objects): a job table filled by a trigger in the writing transaction and drained by a follower, never inline (see `database-and-entities.md`).
- **Workflows started by name across crates**: write down the type, queues, id format and input JSON in both crates; every process polling `parton.workflows` registers every workflow type.
- **Workflow-backed model writes**: List model names in `WorkflowMutationsSlice::new([...])` so GraphQL and direct ormize writes execute through temporalize's `mutateWorkflow` / `csvWorkflow` with a signed caller context.
- **Cron schedules**: Return `ScheduleSpec` items from `TEMPORAL_SCHEDULES`. To disable or retire a schedule, keep returning `ScheduleSpec::new(...).enabled(false)` or `ScheduleSpec::removed(id)` so the next start deletes it from Temporal.

## Building the React UI (`@parton/ui`)

Use `<BaseManager>` with layouts/sublayouts or `definePartonPlugin`:

```tsx
import { BaseManager, Placeholder, usePage, useQuery } from "@parton/ui";

function MainLayout() {
  const { page } = usePage();
  return (
    <main>
      <h1>{page?.displayName}</h1>
      <Placeholder name="main" />
    </main>
  );
}

<BaseManager
  auth
  config={{
    endpoint: { host: "/" },
    layouts: { "/layouts/main": MainLayout },
    sublayouts: { "/sublayouts/text": React.lazy(() => import("./Text")) },
  }}
/>;
```

- `@parton/ui` fetches the caller's role schema from `/gqljdt.api` (JTD 4.0) and strips fields/mutations the role lacks before sending requests to `/graphql.api`.
- Serve the built SPA (`dist/`) from the Rust server with `StaticSlice::new("web/dist")` (falls back to `index.html` for page paths, never for `*.api`, the probes (`/startupz`, `/livez`, `/readyz`, `/healthz`) or `/metrics`).
- Test UI components without a backend using `<WithParton pages={...} user={...} graphql={...} />` from `@parton/ui/testing`.

## Testing & Verification

- **Sandwich test harness & isolated env**: Use `sandwich::testing::{run, start_fails, load_fails}` (dev-dependency `features = ["testing"]`) and `Jam::with_env` / `isolated_env` (never `std::env::set_var`). Set `Jam::with_env("PARTON_ENV", "testing")` when starting slices with production checks.
- **In-process HTTP, fakes & time travel**:
  - HTTP: `parton_axum::build_router(&loaf)` with `tower::ServiceExt::oneshot` (no bound socket needed).
  - Clock: `Jam::context(FakeClock::new(...).clock())` + `travel` / `travel_to` / `freeze` / `resume` instead of sleeping.
  - Email & files: `EmailSlice::fake()` (`RecordingMailer` + `deliver` / `send_queued`) and `FilesSlice::memory()` (`Store::memory()` + `resolve_presigned`).
  - Workflows: offline replay against committed `tests/histories/*.json` via `parton_temporal::replay` (`tests/replay.rs`).
- **Rust quality checks**:
  ```sh
  cargo fmt --all --check
  cargo clippy --workspace --all-targets -- -D warnings
  cargo test --workspace
  ./scripts/check-agents.sh   # when working inside parton-rs and editing AGENTS.md
  ```
- **UI checks** (inside your UI directory or `packages/ui`, Node >= 24, pnpm 9):
  ```sh
  pnpm build && pnpm type-check && pnpm lint && pnpm format:check && pnpm test
  ```
- **Full-stack integration tests** (Postgres + SpiceDB + Temporal + RustFS in `parton-rs`; reuses established services/foundation when present or starts throwaway local Docker containers automatically):
  `test-support/spicedb-stack.sh [-p <crate>]`
- **Downstream app test isolation**:
  - Every test runs in parallel with every other, in any order, repeated: its own data (unique names), no reliance on another test having run, no fixed names, ports, buckets, namespaces, realms, mail addresses or workflow ids.
  - Stack tests reuse long-lived shared services (a "foundation": PostGIS/Postgres, S3, Temporal, Keycloak, mail catcher) and allocate a **run** per test binary or worker: its own database and logins, bucket, Temporal namespace, realm, mail domain, SpiceDB (parton's definitions have fixed names, so one per run) and Redis; tear every run down, even kept ones. Tests never start or restart the shared services. Every run and test jam sets `PARTON_ENV=testing`.
  - Browser e2e (e.g. Playwright, fully parallel, a run and server per worker): each test seeds its own data and removes it, puts back anything global it changes, and checks what was stored through a **checker** endpoint that lives only in the test binary (rows as the owner, rows as the user under RLS via `CONTEXT_CREATE` + `request_txn`, bucket objects through the app's `Store`, SpiceDB relationships, `MaterializerSlice::wait_materialized` for waits). Wait on definitive signals, never fixed sleeps.
  - Pin applied migrations by digest and keep `.env.example` generated (`config example`) and tested; test-only hooks sit behind a feature that cannot ship (see the references).

## Detailed References

Load these reference files on demand for exact APIs, schemas, and patterns:

- **[references/project-layout.md](references/project-layout.md)**: Recommended folder organization for Rust backend modules (`entities/`, `migrations/`, `slices/`, `routes/`, `graphql/`, `workflows/`, `activities/`, `functions/`, `schedules/`, `cli/`), `.env.example`, workflow replay histories, `data/` assets, multi-domain scaling, and `@parton/ui` frontends.
- **[references/slices-and-events.md](references/slices-and-events.md)**: Full catalog of all 27 parton crates (including `parton-clock`, `parton-config`, and `parton-shared`), every event/signal key and signature, exact startup/shutdown lifecycle ordering, Cargo features, and canonical `PARTON_*` environment variables & aliases.
- **[references/database-and-entities.md](references/database-and-entities.md)**: `entities/` (one entity per file) and `migrations/` (one numbered migration per file) directory layouts, SeaORM 2.0 `#[sea_orm::model]` conventions, `DB_SCHEMA` & `DATA_MODELS` (`describe`), `DATA_MODEL_EXTENSIONS` & `DataSlice::core_model`, `SchemaMode`, `MigrateSlice` (and the migration digest test), PostGIS, `EventLogSlice`, RLS vs system queries, and after-commit job queues filled by triggers.
- **[references/authz-and-rls.md](references/authz-and-rls.md)**: Complete `authz.yaml` schema, SpiceDB definitions & materializer, RLS policies & conditions, relation copies, row-owned role membership (`RoleMembership`, `RowRoles`: rows as the role, lock the user first, never poll), admin `grant`/`assignRole` rules, and versioned `StartupDdl` / `ddl::run_at_start`.
- **[references/temporal-and-workflows.md](references/temporal-and-workflows.md)**: Queue topology, signed contexts on `Clock`, `TEMPORALIZE_FUNCTIONS` / `TEMPORALIZE_REQUEST` / `TEMPORALIZE_AFTER`, named functions as an app's only writes (commit fence, external writes last, audit), validating values where they are written, `WorkflowMutationsSlice`, custom Temporal workflows & activities, cross-crate workflow contracts, offline workflow replay testing (`WorkflowRegistry` & `tests/histories/*.json`), and `TEMPORAL_SCHEDULES`.
- **[references/auth-files-email-ui.md](references/auth-files-email-ui.md)**: HTTP hardening (`ClientIp`, connection/idle limits, 503 drain), OIDC + local auth, sessions & CSRF, `/file.api` + S3 `Store` & memory fake, `parton-email` MJML rendering/seeding & `RecordingMailer` fake, `parton-items`, `parton-static`, `parton-cli` (`slices`/`events`/`config`), `parton-clock` testing, test-only hooks behind a feature that cannot ship, stable vs per-call presigned links, and `@parton/ui` wire protocol & plugins.

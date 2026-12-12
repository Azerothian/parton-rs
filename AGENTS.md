# AGENTS.md

Slice crates for sandwich-rs: `crates/parton-core`, `crates/parton-clock` (not a slice), `crates/parton-data`,
`crates/parton-temporalize`, `crates/parton-spicedb`, `crates/parton-workflows`,
`crates/parton-graphql`, `crates/parton-gqljdt`, `crates/parton-items`,
`crates/parton-event-log`, `crates/parton-cors`, `crates/parton-healthz`,
`crates/parton-metrics`, `crates/parton-migrate`, `crates/parton-cli`,
`crates/parton-files`, `crates/parton-authz`,
`crates/parton-auth-local`, `crates/parton-email`, `crates/parton-static`,
`crates/parton-sea-orm`, `crates/parton-axum`,
`crates/parton-axum-oauth`, `crates/parton-temporal`, `crates/parton-gqlize`, the `examples/todo-api`, `examples/greetings`, `examples/library-graphql` and `examples/parton-server` apps, and `packages/ui` (`@parton/ui`, the React client). See README.md for the design.

Before changing anything under `crates/<crate>/` or `packages/ui/`, read that
directory's `AGENTS.md`: it holds the rules (and the tests to keep) for that
crate, which this file no longer repeats. Per-directory files:
`crates/parton-auth-local/AGENTS.md`, `crates/parton-authz/AGENTS.md`,
`crates/parton-axum/AGENTS.md`, `crates/parton-axum-oauth/AGENTS.md`,
`crates/parton-cli/AGENTS.md`, `crates/parton-cors/AGENTS.md`,
`crates/parton-data/AGENTS.md`,
`crates/parton-email/AGENTS.md`, `crates/parton-files/AGENTS.md`,
`crates/parton-gqlize/AGENTS.md`, `crates/parton-gqljdt/AGENTS.md`,
`crates/parton-graphql/AGENTS.md`, `crates/parton-items/AGENTS.md`,
`crates/parton-spicedb/AGENTS.md`, `crates/parton-temporal/AGENTS.md`,
`crates/parton-temporalize/AGENTS.md`, `packages/ui/AGENTS.md`. A crate
without one has only the rules below. `scripts/check-agents.sh` checks that no
rule was lost in the split; run it after editing any `AGENTS.md`.

Downstream apps pinning parton-rs by `rev`: see `UPGRADING.md`.

`crates/parton-config` (not a slice) is the app-level config any crate may
use: the environment, the `PARTON_*` naming policy and the startup checks.

`crates/parton-shared` (not a slice) holds pure low-level utilities with no
slice dependencies (identifier checks, SHA-256/hex, duration parsing, unique
IDs, and Temporal `ActivityError` helpers) that any crate may use.

The parton development skill lives under `skills/parton/`.

- When adding features or making changes to this repo (slices, entities,
  migrations, authorization, workflows, HTTP/GraphQL routes, or `@parton/ui`),
  read and follow `skills/parton/SKILL.md` and the relevant guides under
  `skills/parton/references/` (`project-layout.md`, `slices-and-events.md`,
  `database-and-entities.md`, `authz-and-rls.md`, `temporal-and-workflows.md`,
  `auth-files-email-ui.md`). Update the skill and its references in the same
  commit whenever public APIs, events, wire contracts, configuration, or
  conventions change.
- sandwich is a git dependency pinned by `rev` in the workspace `Cargo.toml`
  (`7042a22`: typed config sections and the `testing` harness). Bump it on
  purpose and re-run every test. Tests take sandwich's `testing` feature as a
  dev-dependency only, and use `sandwich::testing::run` / `start_fails` /
  `load_fails` where it saves load/start/shutdown boilerplate.
- The pin has since moved to `c179d64` (`.env` files through the `dotenv`
  feature, variable aliases, field metadata and the `Loaf::sections`
  registry the `parton-cli config` commands read).
- Then to `bbce342`: generic types in `#[slice(depends(..))]` (write
  `AxumSlice<Health>`, not `AxumSlice::<Health>`), readiness and liveness
  checks, opt-in degraded starts, `shutdown_with_timeout` /
  `abort_shutdown` and `Loaf::phase`.
- A slice's `from_env()` reads its section from the jam at `LOAD` (the
  process, a `.env` file, `Jam::with_env`), and a missing required value
  fails that slice's load naming the `PARTON_*` variable; `new(..)` never
  reads the environment. Hand-written sections list their `fields()` and
  `field_values()` (secrets as `***`) so `parton-cli config` sees them.
  Keep the alias cases in `tests/config.rs` of `parton-sea-orm`,
  `parton-spicedb` and `parton-temporal` (old name still read, canonical
  name winning in the same layer, the report naming every variable), their
  `from_env` cases, and parton-temporalize's
  `from_env_reads_the_apps_signing_key_at_load`.
- New env-driven settings are sandwich config sections (`#[derive(Section)]`,
  declared with `#[slice(sections(..))]`): the environment is read through
  the jam, credentials are `Secret<T>`, and a bad value fails the slice at
  load (`LoadError::Section`), never a panic or a silent default. Existing
  `from_env` / builder entry points stay as thin wrappers over the section
  (same names, same defaults); a builder value beats the environment. Tests
  set variables with `Jam::with_env(s)` / `isolated_env`, never
  `std::env::set_var`. A variable that is only whitespace is unset. The
  startup DDL policy (`PARTON_DDL_*`) is the exception: `SeaOrmSlice`
  declares `DdlConfig` so a bad value fails load, but the DDL reads it from
  the process environment only (`ddl::env_config`), never a jam's, so one
  jam's settings can't loosen another's DDL in the same process. Tests set
  it with `ddl::scoped` / `set_deadline` / `set_allow_stale`, never through
  `with_env`. Keep the `tests/config.rs` cases of `parton-temporal`,
  `parton-spicedb` and `parton-sea-orm` (defaults, overrides, builder wins,
  bad values at load, whitespace as unset, secrets never printed, and one
  jam's `PARTON_DDL_ALLOW_STALE` leaving another jam's locked security DDL
  refused).
- App config and naming (`parton-config`: no slice, no parton
  dependencies; any crate may use it, like `parton-clock`). `AppConfig`
  holds the app-level settings: `PARTON_ENV` (`local`, `staging`,
  `production`, `testing`; unset is production), `PARTON_DEBUG`,
  `PARTON_URL`, `PARTON_SIGNING_KEY`. Every parton setting's canonical
  variable is `PARTON_*`; a name read today without the prefix
  (`DATABASE_URL`, `SPICEDB_ENDPOINT`, `SMTP_*`, ...) stays accepted as an
  alias (the mapping is in the crate docs), and a new setting gets only a
  `PARTON_*` name. A slice whose settings can be unsafe in production
  contributes a startup check (`parton_config::check` from its `LOAD`,
  reading its variables through the jam, never `std::env`, and never
  putting a secret in a message): a `Refuse` fails the start in production
  with every problem from every slice listed, before any slice's
  `INITIALIZE`, and is a warning elsewhere. Apps call
  `parton_config::enforce` after `load()` and before `start()` (the only
  run of the built-in checks when no slice contributes one). A test that
  starts a slice with checks sets `PARTON_ENV=testing` through the jam.
  Keep `parton-config`'s `tests/config.rs` cases (production by default,
  bad values at load, whitespace as unset, the refusal before any
  `INITIALIZE`, a lone contributing slice with no crumb allowed, only
  warnings elsewhere, several slices' problems together, the built-in
  checks through `enforce` with no contributor, a panicking check, secrets
  never printed).
- Follow sandwich's rules: handlers take `self: Arc<Self>`; never hold a
  `std::sync::Mutex` guard across `.await` (`clippy::await_holding_lock` is
  denied); a bad slice must fail into `LoadReport::failures` or a returned
  `Error`, never panic.
- Temporal server tests need `TEMPORAL_ADDRESS` / `TEMPORAL_NAMESPACE` and
  skip without them. Use a namespace of your own on a shared server, and
  delete it afterwards.
- The slice crates don't depend on each other, except `parton-axum-oauth`,
  which extends the axum slice (`depends(AxumSlice)`, `HTTP_ROUTES`,
  `HttpError`), and `parton-gqlize`, which uses `parton-sea-orm` and serves
  through `parton-axum` (`GqlizeSlice`). The ported parton modules (see
  `docs/porting-plan.md`) may depend on `parton-core` (types and events, no
  slice dependencies of its own), `parton-clock` (no slice, no parton
  dependencies; any crate may use it) and `parton-data` (`DataSlice`, which uses
  `parton-sea-orm` and gqlize's model layer); `parton-temporalize`,
  `parton-workflows`, `parton-graphql`, `parton-gqljdt` and `parton-items`
  build on the slices they extend (temporal, spicedb, axum, axum-oauth,
  gqlize) and on each other in that order; `parton-authz` builds on
  `parton-spicedb` and `parton-cli`; `parton-email` on temporal, and
  `parton-auth-local` on all of those and `parton-email`. Other cross-slice
  access over HTTP
  goes through `Inject<T: FromCall<()>>`.
- Porting the TS parton: one slice crate per module, tiny modules as slices
  inside `parton-data`; wire-compatible with `@parton/ui`; JTD 4.0; new
  databases only. Fix the TS bugs listed in `docs/porting-plan.md` rather
  than copying them.
- Queues: every parton workflow runs on the one workflow queue
  (`parton_temporal::workflow_queue`, `parton.workflows`) and schedules its
  activities on their own queues (`parton.<Model>`, `parton.functions`,
  `parton.core`, `parton.email`; in the input's `activity_queue` /
  `activityQueue`). A slice registers workflows on the workflow queue's
  worker, activities on its activity queue's, and adds its activity queues
  to `TEMPORAL_QUEUES`; apps poll with `TemporalSlice::poll_from_env`
  (`PARTON_TEMPORAL_QUEUES`, all by default; `none` for an API-only
  process). Workers share one thread and the one client connection (keep
  `parton-temporal`'s subset, cost and queue-warning tests). A workflow a
  request waits for is bounded by the call timeout
  (`PARTON_TEMPORAL_CALL_TIMEOUT`, `bounded_start`) and never runs after
  it; declare the queues your requests wait on in `TEMPORAL_AWAITED`. temporalize
  (github.com/Azerothian/temporalize-rs) is pinned by `rev`; keep it on the
  same ormize rev as gqlize. Fix temporalize behaviour upstream, then bump.
- Authorization: SpiceDB is the source, Postgres RLS the enforcement
  (`parton-spicedb`). Every request (GraphQL, temporalize, direct
  `request_txn`) runs as `parton_app` with `app.user_id` / `app.site_id` /
  `app.role_id`; the system connects as the owner. gqlize and temporalize
  open the RLS transaction whenever an `RlsConfig` is set on Postgres (no
  per-model flag), and parton always sets one; every table the request role touches
  needs policies (row grants, or `RlsPolicies::model` for the role's model
  grants). A role change applies to the next request: every writer of
  role membership records the write's ZedToken
  (`parton_spicedb::record_role_writes`, table `authz_role_token`) and
  `SpiceDbRoles` reads that user's role at least that fresh; keep the
  `parton-spicedb` stack step that changes roles under SpiceDB's default
  quantization and checks every following request. Keep the stack test
  that checks every user's RLS view against SpiceDB's own answer, the `parton-graphql` stack test's row checks through
  `/graphql.api` and temporalize, and the provisional cases (visible at
  once; dropped when SpiceDB never confirms; removals fail closed and apply
  before additions). Core mutations (`parton-workflows`) are system-only;
  the admin `grant` / `assignRole` mutations only reach the relations
  `GraphqlOptions::grantable` lists, and role membership / site admins on
  sites the caller can `manage` (keep the refused cases in the stack test). There are no role documents: what a
  role reaches comes from SpiceDB through its ormize permission plugin
  (`SpiceDbPermission`), and workflow injection is an ormize mutation plugin
  (`WorkflowMutationsSlice`); temporalize writes directly (`ScopeCx::direct`)
  so it never re-dispatches. Migrations go through ormize's adapter
  interface, files through S3 (RustFS). Role membership may instead be
  row-owned (`parton_spicedb::membership`: a table, its copy, `RowRoles`,
  `RoleMembershipSlice`): the committed row is the role, a removal is
  revoked by the copy trigger in the writing transaction and held revoked
  by the materializer until SpiceDB agrees (`authz_copy_pending`); keep
  the `parton-authz` stack test's held-sync demotion case.
- Slices only. The gqlize port lives in its own repositories, pinned by
  `rev` in the workspace `Cargo.toml`: github.com/Azerothian/gqlize-rs (the
  GraphQL projection: schema, executor, CLI, conformance goldens) and
  github.com/Azerothian/ormize-rs (the GraphQL-free model layer: registry,
  filters, reads, writes, permissions, scopes, RLS, hooks, CSV, the read
  cache). `parton-gqlize` is only the slice: entity registration, HTTP,
  uploads, GraphiQL, the websocket. Fix gqlize behaviour upstream, then bump
  the `rev`; nothing in `parton-sea-orm` depends on them.
- Security expiries read the slice's `Clock` (`parton-clock`), never the
  system time: temporalize's signed `iat` / `exp`, auth-local's reset-token
  expiry, rate-limit windows and session end, axum-oauth's session end,
  idle timeout and login-flow limit, and the files store's presigned URLs.
  A slice takes its `.clock(..)`, else the app's (`Jam::context(clock)`,
  adopted on `LOAD` / `INITIALIZE` through `SliceClock`), else the system
  clock; a missing clock never fails a load. Set the clock on the jam:
  auth-local without its own follows the OAuth slice's
  (`parton_axum_oauth::session_clock`), and login slices log in through
  `begin_session_in` so a session's times and its checks share one clock.
  A `FakeClock` is made only by
  an explicit `FakeClock::new` / `frozen_now` (never from the environment
  or a default). Requests to outside services stay on system time (S3
  request signing, provider tokens' `exp` checked by jsonwebtoken). Keep
  the travel tests: temporalize's `signer::clock_tests` and
  `a_context_expires_on_the_app_clock`, auth-local's
  `a_reset_token_expires_on_the_slices_clock`,
  `a_login_rate_limit_window_reopens_after_travel`,
  `a_local_session_ends_at_its_ttl_on_the_slices_clock` and
  `limit::tests::a_window_reopens_when_the_clock_travels_past_it`,
  axum-oauth's `idle_timeout_reads_the_slices_clock`,
  `a_session_ends_at_its_ttl_on_the_app_clock`,
  `other_login_slices_sessions_are_timed_on_the_app_clock` and
  `a_login_flow_expires_on_the_slices_clock`, and parton-files'
  `presigned_urls_expire_on_the_stores_clock`.
- Workflows must replay their running histories. A slice registers its
  workflows only through its generic `register_workflows`, the same
  function its replay test uses; a direct `opts.register_workflow::<X>()`
  in a handler bypasses the drift check. Every crate that registers
  workflows replays the committed
  `tests/histories/*.json` in `tests/replay.rs`
  (`parton_temporal::replay`, offline, in `cargo test`). Keep these tests
  and parton-temporal's own (a reordered activity fails). Add a history
  when you add a workflow. Regenerate histories (`PARTON_RECORD_HISTORIES`,
  docs/specifications.md §6.5; it refuses without an explicit
  `TEMPORAL_NAMESPACE` and records only the test's own task queues) only
  for a deliberate, incompatible change,
  never to make a failing replay pass. Use `ctx.patched` or a new
  workflow type instead.
- Startup DDL on tables requests use goes through
  `parton_sea_orm::ddl::StartupDdl::ensure_at_start` (or `ddl::run_at_start`
  for DDL that is not a set of objects: the row policies, a dropped copy
  trigger): skipped when every object is current (its part's marker plus a
  fingerprint of its definition and its *expected* state: trigger enabled,
  expected owner, exactly the expected grants for every grantee and every
  column), else run part by part (only the parts whose objects changed:
  a part is current by its own SQL's digest, whatever version wrote it)
  under a 500 ms lock timeout with jittered backoff (each pause at least
  the lock timeout), and the run puts the
  expected owner and grants back (revoking any grant made out of band) and
  fails if it cannot. Triggers use `CREATE OR REPLACE TRIGGER` (Postgres
  14+; constraint triggers excepted). Each `StartupDdl` has a monotonic
  version (bump it with its SQL) and a `compatible_from`: a build never
  installs over a newer version (a security DDL refuses the start when it
  is not compatible, and a held process that finds one at a background
  retry stays held; `PARTON_DDL_ALLOW_DOWNGRADE` for a rollback) and puts
  its own back over an older one. Configuration-driven DDL (the row
  policies, copy triggers) has no version: the last writer wins. Security DDL (the default class: the
  auth-local disable trigger, copy tables, triggers and functions, the
  materializer's triggers and put-back, the temporalize fence, the row
  policies) never runs stale: start fails after `PARTON_DDL_DEADLINE`
  unless `PARTON_DDL_ALLOW_STALE` (then `/healthz` is unhealthy and the
  Temporal workers are held, `temporal:hold`, until a background retry
  applies it; held workers that then fail to start exit the process);
  maintenance DDL (the event log, a dropped copy trigger) is
  deferred and retried in the background. Keep the deferred / drift /
  grant / owner / version cases in `startup_ddl`, `copy_ddl` (and its
  reader-wait test), `fence_ddl`, the event-log stack test,
  parton-authz's `held` policy-lock test, parton-temporal's held
  workers tests and `fence_ddl`'s end-to-end held-workers test.
- Probes: `parton-healthz` is the probe port (`/startupz`, `/livez`,
  `/readyz`, `/healthz`), serving from its own `INITIALIZE` until the end
  of `SHUTDOWN`. A slice that owns an outside dependency declares a
  bounded sandwich readiness check for it (`database`, `spicedb`,
  `bucket`, `temporal`; `.readiness_check(false)` turns it off), never a
  liveness check: an outage must not restart the process. Probe answers
  never carry a check's reason (it is logged). Keep `parton-healthz`'s
  `tests/healthz.rs` and each slice's readiness-check test.
- Checks before handing back: `cargo fmt --all --check`,
  `cargo clippy --workspace --all-targets -- -D warnings` (and again with
  `--features parton-axum/redis,parton-axum-oauth/redis`),
  `cargo test --workspace`, and the stack tests:
  `test-support/spicedb-stack.sh` for each of `parton-spicedb` (default:
  `--test stack --test connection`; it gives that run the Docker socket to
  pause and restart a SpiceDB of its own),
  `-p parton-workflows`, `-p parton-graphql`, `-p parton-items`,
  `-p parton-event-log`, `-p parton-authz`, `-p parton-files`,
  `-p parton-auth-local --test startup_ddl`,
  `-p parton-temporalize --test fence_ddl` (a run of its own on the
  foundation with its own Postgres, SpiceDB and RustFS, torn down on exit),
  and `-p parton-server --test ui_live` when `packages/ui` or its wire
  changed; plus `packages/ui`'s checks above.
- DDL a slice runs on every start on tables requests use (triggers,
  indexes, `ALTER TABLE`, policies) goes through
  `parton_sea_orm::ddl::StartupDdl` or `ddl::run_at_start` (above); never a
  bare `DROP TRIGGER` on every start, nor a hand-rolled lock-timeout retry.
  If you patch in sibling checkouts (`[patch]` to `../ormize-rs` etc.), run
  cargo with a wrapper that mounts them (`CARGO_WRAPPER=...` for the stack
  script), and remove the patches before committing.

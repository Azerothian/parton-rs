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

- sandwich is a git dependency pinned by `rev` in the workspace `Cargo.toml`
  (`7042a22`: typed config sections and the `testing` harness). Bump it on
  purpose and re-run every test. Tests take sandwich's `testing` feature as a
  dev-dependency only, and use `sandwich::testing::run` / `start_fails` /
  `load_fails` where it saves load/start/shutdown boilerplate.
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
- Follow sandwich's rules: handlers take `self: Arc<Self>`; never hold a
  `std::sync::Mutex` guard across `.await` (`clippy::await_holding_lock` is
  denied); a bad slice must fail into `LoadReport::failures` or a returned
  `Error`, never panic.
- The SpiceDB client (`AuthzOptions`) has connect and per-call timeouts
  (not on Watch), keepalive while calls are open (never idle pings: gRPC
  servers drop such connections) and retries of `UNAVAILABLE` /
  `CANCELLED` within the call's deadline; keep `tests/connection.rs` (hung
  server, and the stack run's pause / restart of a SpiceDB of its own).
- `parton-axum` and `parton-temporal` must stop taking work before any other
  slice's `SHUTDOWN` runs (the unshifted `axum:drain` / `temporal:drain`
  handlers). Keep the tests that prove it.
- `parton-axum` serves through its own accept loop (`src/server.rs`): a
  connection limit (`max_connections`, `PARTON_HTTP_MAX_CONNECTIONS`, 8192;
  at the limit new connections wait), an idle timeout for connections with
  no request in flight (`idle_timeout`, `PARTON_HTTP_IDLE_TIMEOUT`, 75 s)
  that never cuts a running request, an event stream or an upgraded
  websocket, and `503` for requests still running at `shutdown_timeout`
  (then `DRAIN_GRACE`, then the rest is closed). An upgraded connection
  keeps its slot until it closes and is closed when the drain ends (the
  slot and the cut travel in the socket, `Socket`, which wakes reads and
  writes separately and counts a server gone without a cut as cut); an
  h2c websocket waits out the timeout instead (documented). Limits out of
  range fail `start()`, naming the builder method or the variable. The client address is the
  axum slice's `ClientIp`, taken from `X-Forwarded-For` only when the peer
  is in `trusted_proxies` (`PARTON_TRUSTED_PROXIES`, else
  `TRUSTED_PROXIES`); slices read it rather than parsing the header
  (auth-local's own `trusted_proxies` / `trust_forwarded_for` still win
  when set); an `X-Forwarded-For` line that is not text is read as bytes,
  never dropped (that would make a trusted proxy the client). Keep
  `tests/hardening.rs` (spoofed header from an untrusted peer ignored, a
  non-text line, limit, a websocket holding its slot and closed at the
  drain, a raw upgrade split across two tasks woken in both directions, idle timeout leaving running requests, SSE and websockets alone
  with the connection still reusable, 503 at the drain deadline with
  `axum:drain` first, limits out of range failing start) and `server.rs`'s
  test that a dropped cut sender closes sockets.
- Temporal workers are `!Send`: they run on `spawn_blocking` threads driven
  by `Handle::block_on`. Don't `tokio::spawn` them.
- Temporal server tests need `TEMPORAL_ADDRESS` / `TEMPORAL_NAMESPACE` and
  skip without them. Use a namespace of your own on a shared server, and
  delete it afterwards. A schedule turned off is returned disabled
  (`ScheduleSpec::enabled(false)` / `ScheduleSpec::removed`) and deleted on
  start; keep the test that deletes it.
- Redis session tests need the `redis` feature and `REDIS_URL`, and skip
  without them. Use a throwaway Redis of your own, and remove it afterwards.
- Browser login keeps its state in the axum slice's tower-sessions
  `Session` (`parton.oauth.*` keys). Keep the session cookie `SameSite=Lax`
  by default (`Strict` breaks the provider's redirect back), the id change at
  login, and logout's `flush`. Logout (axum-oauth's and auth-local's, both
  through `parton_axum_oauth::end_session` / `end_session_with`) is `POST`
  only, as JSON or with a preflight header: `SameSite=Lax` sends the cookie
  with any site's top-level `GET` (`allow_get_logout` adds a `GET` that
  still needs the header). Keep the tests that a `GET` (405) and a form
  (415) leave the session. Every login slice logs in through
  `begin_session` / `begin_session_with` on `request_session` (the axum
  session, or `OAuthSlice::session_backend`'s) and reads it through
  `session_user` (expiry and the idle timeout; `begin_session_in` stamps
  the login's activity on `session_clock`), so a custom `SessionBackend`
  keeps local and OIDC sessions identical; keep
  `other_login_slices_share_the_session_whatever_its_backend`. `/me` answers
  a `PublicUser` (no `claims`); provider tokens and the ID token stay
  server-side.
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
- `parton-temporalize` never trusts a context it did not sign: it verifies
  the HMAC and the signed expiry (`iat` / `exp`, 24 h by default), reloads
  the user (missing or disabled: refused) and rebuilds role and site through
  `CONTEXT_CREATE`; a refusal never says why. Keep the forged / tampered /
  expired / disabled cases in its tests. Activities are temporalize's
  per-model ones (`<model-service>.<op>`, each model on `parton.<Model>`);
  a request may leave out the model, never the signed context: Temporal
  headers (`Origin::headers`) are never read for it (keep the live
  per-model activity test). A named function (`TEMPORALIZE_FUNCTIONS`) is
  called only by the system or a role granted
  `function:<service>/<verb>#call` (the authorization file's
  `roles.<role>.functions`), and a refusal looks like an unknown function;
  `TEMPORALIZE_AFTER` names a caller only from what parton verified (keep
  the live function test).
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
- A deployment's authorization is one YAML file applied by `parton-authz`
  (`AuthzFileSlice` on `INITIALIZE`, or `authz apply [--dry-run]`). It
  only deletes relationships recorded as its own (`authz_file_owned`) and
  those in a copy's relation, and re-applying an unchanged file is a no-op.
  Row conditions (`when`, `filter`, `insert_check`) are trusted SQL, never
  request input. Keep its stack test: dry run, apply, re-apply no-op,
  revoke, unowned relationships untouched, every user's RLS view equal to
  SpiceDB plus the condition (foreign key and two-hop cases), and copies
  following their rows at run time (writes through GraphQL and plain SQL
  reach SpiceDB and RLS with no sync call). A copy's table gets a row
  trigger that queues each write in the writing transaction; the slice
  drains the queue and deletes queued rows only after SpiceDB took them.
- `classMethods.User.getCurrentUser` is in every role's schema
  (`parton_data::with_current_user`, applied by `parton-graphql`): it
  answers only the caller's own user (no arguments; `null` for anonymous),
  and a role that may not read `User` gets nothing else of it. Keep the
  `parton-data` test and the `ui_live` login case.
- Slices only. The gqlize port lives in its own repositories, pinned by
  `rev` in the workspace `Cargo.toml`: github.com/Azerothian/gqlize-rs (the
  GraphQL projection: schema, executor, CLI, conformance goldens) and
  github.com/Azerothian/ormize-rs (the GraphQL-free model layer: registry,
  filters, reads, writes, permissions, scopes, RLS, hooks, CSV, the read
  cache). `parton-gqlize` is only the slice: entity registration, HTTP,
  uploads, GraphiQL, the websocket. Fix gqlize behaviour upstream, then bump
  the `rev`; nothing in `parton-sea-orm` depends on them.
- `GqlizeSlice` takes a `POST` only as `application/json`, or as
  `multipart/form-data` (uploads) with a non-empty preflight header
  (`GraphQL-Require-Preflight`, `Apollo-Require-Preflight` or
  `X-Apollo-Operation-Name`): any other form is a cross-site request a page
  can forge. `POST /file.api` likewise needs a non-empty
  `GraphQL-Require-Preflight` or `X-Requested-With`. Its websocket refuses a
  browser `Origin` that is not the server's own or in `ws_origins`. Keep
  `tests/http_upload.rs` and `tests/ws.rs`.
- `parton-axum-oauth` never accepts `HS*` or `none` tokens (refused before
  a `BearerVerifier` sees them), never leaks why a token or a login failed
  to the client (not even the provider's `error` value on the callback; it
  is logged; an `error_formatter` gets only the generic `OAuthError`), and
  only redirects to on-site paths after login. Its tests run against the in-process fake provider in
  `tests/oauth.rs`; keep the forgery and bad-callback cases.
- `parton-auth-local` (local login; builds on axum-oauth's session, graphql,
  temporalize and `parton-email`) logs into the same session as the OIDC
  login (`parton_axum_oauth::begin_session`: a new session id, a
  `SessionUser` under `parton.oauth.user` with `parton:user_id`); logout
  flushes. Every failed login answers the same `401` (unknown user, wrong
  password, disabled user, no local password); the reason is only logged.
  Unknown users verify a dummy hash; failures are rate limited per account
  and per address, unknown names included, in the database
  (`auth_rate_limits`: shared by replicas, kept across restarts; a limiter
  error fails closed). Its `POST`s take
  `application/json` only. Forgot-password always answers `200` and works
  after the answer; reset tokens are random, stored as SHA-256, single use
  and expiring. Passwords are argon2id; legacy bcrypt hashes are only
  verified, then rehashed. `setPassword` is a system-only workflow carrying
  the hash, never the password. Its layer must stay outside `ContextSlice`'s
  (`on(HTTP_LAYERS).optional_before(["parton-context"])`) and drops a
  disabled user's session. Keep `tests/auth_local.rs`'s cases.
- `parton-email` renders MJML first and HTML-escapes every value into the
  HTML (no raw form, no logic in templates); `NewEmail::secret` values are
  never exposed as fields and are cleared once the email is sent or failed.
  Seeding never overwrites an admin's edit (`seeded_hash`): only missing
  templates and ones unedited since their last seed are written.
  MailHog tests (`MAILHOG_SMTP`, `MAILHOG_API`) use a MailHog of your own,
  bound to 127.0.0.1 and removed afterwards; never the foundation's.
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
- Fakes for outside services (`EmailSlice::fake` / `RecordingMailer`,
  `Store::memory` / `FilesSlice::memory`) are for plain `cargo test` and
  never replace the live MailHog / RustFS tests; keep both. A fake is chosen
  only by an explicit builder call, never from an environment variable or a
  default, and goes through the same path as the real service (the recording
  mailer still renders, escapes and clears `secret` values; the memory
  store's presigned URLs are signed and refused when tampered, expired or
  used with another method). Keep `parton-email`'s `tests/fakes.rs` and
  `parton-files`' `tests/memory.rs`.
- `packages/ui` is the client side of the wire parton promises
  (`/graphql.api`, `/auth.api/*`, `/gqljdt.api/<roleHex>`, the `getPage`
  shape, graphql-jtd 4.0): both sides are in this repo, so a change to one
  changes the other in the same commit. Fix a mismatch on the side that
  breaks the promise (docs/specifications.md §31 lists the wire). The UI
  sends JSON POSTs as `application/json` and multipart with
  `GraphQL-Require-Preflight`; never loosen the server's guards for it.
  Build and test it inside `packages/ui` (node >= 24, pnpm 9: `pnpm install`,
  `pnpm build`, `pnpm type-check`, `pnpm lint`, `pnpm format:check`,
  `pnpm test`); don't commit `node_modules` or `dist`. After a change to
  parton-gqljdt, gqlize's schema or parton-items' page, run the live test
  (`test-support/spicedb-stack.sh -p parton-server --test ui_live` with
  `PARTON_DOCKER_EXTRA="-v $(command -v node):/usr/local/bin/node:ro"`, and
  `-e PARTON_UI_FIXTURES=$PWD/packages/ui/__tests__/fixtures` in it to
  refresh the fixtures the UI's contract tests use).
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
  column), else run part by part (only the parts whose objects changed)
  under a 500 ms lock timeout with jittered backoff, and the run puts the
  expected owner and grants back (revoking any grant made out of band) and
  fails if it cannot. Triggers use `CREATE OR REPLACE TRIGGER` (constraint
  triggers excepted). Each `StartupDdl` has a monotonic version (bump it
  with its SQL) and a `compatible_from`: a build never installs over a
  newer version (a security DDL refuses the start when it is not
  compatible; `PARTON_DDL_ALLOW_DOWNGRADE` for a rollback) and puts its
  own back over an older one. Security DDL (the default class: the
  auth-local disable trigger, copy tables, triggers and functions, the
  materializer's triggers and put-back, the temporalize fence, the row
  policies) never runs stale: start fails after `PARTON_DDL_DEADLINE`
  unless `PARTON_DDL_ALLOW_STALE` (then `/healthz` is unhealthy and the
  Temporal workers are held, `temporal:hold`, until a background retry
  applies it); maintenance DDL (the event log, a dropped copy trigger) is
  deferred and retried in the background. Keep the deferred / drift /
  grant / owner / version cases in `startup_ddl`, `copy_ddl` (and its
  reader-wait test), `fence_ddl`, the event-log stack test,
  parton-authz's `held` policy-lock test and parton-temporal's held
  workers test.
- `parton-cli`'s `slices` / `events` introspection answers after parsing and
  before `initialize` (nothing connects), and a slice may not add those two
  names. Keep the `tests/cli.rs` cases (INITIALIZE never runs; a load
  failure is exit 1 for `slices` and an error for any other command).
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

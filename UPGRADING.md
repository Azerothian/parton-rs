# Upgrading

parton-rs has no releases: apps (www-api, Manageware, …) pin it by `rev` in
their `Cargo.toml`. This file lists, newest first, every change that can
matter to such an app when it moves its `rev` forward: what changed, who is
affected, and what to do. When you bump across several sections, apply them
oldest first.

Each section names the pull request and its merge commit on `main`. A `rev`
at or after that commit has the change.

Sections:

- [The function fence recorded early: `fence::record_now`, `fence::abandoned` (fence-early)](#the-function-fence-recorded-early-fencerecord_now-fenceabandoned-fence-early)
- [Probes in parton-healthz, readiness checks in the dependency slices, the function fence (probes-readiness)](#probes-in-parton-healthz-readiness-checks-in-the-dependency-slices-the-function-fence-probes-readiness)
- [axum-oauth: read-only session deadline, LoginUnavailable, step-up leeway (oauth-review-fixes)](#axum-oauth-read-only-session-deadline-loginunavailable-step-up-leeway-oauth-review-fixes)
- [axum-oauth: back-channel logout at the end-session endpoint (oauth-end-session-logout)](#axum-oauth-back-channel-logout-at-the-end-session-endpoint-oauth-end-session-logout)
- [axum-oauth: request context on its events, session allowance, logout signal, step-up hardening (oauth-request-context)](#axum-oauth-request-context-on-its-events-session-allowance-logout-signal-step-up-hardening-oauth-request-context)
- [sandwich `bbce342`: generic `depends`, health checks, degraded starts, shutdown deadlines (bump-sandwich-bbce342)](#sandwich-bbce342-generic-depends-health-checks-degraded-starts-shutdown-deadlines-bump-sandwich-bbce342)
- [parton-temporal: runtime options retry, poll tracking, health check with lazy_connect (temporal-readiness-polls)](#parton-temporal-runtime-options-retry-poll-tracking-health-check-with-lazy_connect-temporal-readiness-polls)
- [`config example` names the program (cli-example-name)](#config-example-names-the-program-cli-example-name)
- [Startup DDL: parts by their own SQL, held workers, backoff (snp-support)](#startup-ddl-parts-by-their-own-sql-held-workers-backoff-snp-support)
- [Config round: `.env`, `PARTON_*` names, `parton-cli config` (#14)](#config-round-env-parton_-names-parton-cli-config-14)
- [Email, files, auth-local and authz config sections](#email-files-auth-local-and-authz-config-sections-15)
- [axum, axum-oauth and cors config sections (#13)](#axum-axum-oauth-and-cors-config-sections-13)
- [parton-config: PARTON_ENV and startup checks](#parton-config-parton_env-and-startup-checks-12)
- [sandwich 7042a22 and config sections (#9)](#sandwich-7042a22-and-config-sections-9)
- [parton-clock (#10)](#parton-clock-10)
- [parton-axum: client address, connection limit, idle timeout, 503 at the drain (#5, #8)](#parton-axum-client-address-connection-limit-idle-timeout-503-at-the-drain-5-8)
- [Workflow replay tests (#7)](#workflow-replay-tests-7)
- [Email and files fakes (#6)](#email-and-files-fakes-6)
- [parton-cli `slices` / `events` (#4)](#parton-cli-slices--events-4)

The starting point is `a194352` (snp-support merged into main).

---

## The function fence recorded early: `fence::record_now`, `fence::abandoned` (fence-early)

Branch `fence-early` (not merged yet: a `rev` on that branch has it).

**What changed.**

- `parton_temporalize::fence::record_now(cx, &result)`: a named function
  records its fence itself, in its transaction, before an effect outside
  it (a write to another service) that must follow the fence. From then a
  caller that gives up waits for the call's commit instead of taking the
  key. The engine's record after the handler only sets the final result.
- `parton_temporalize::fence::abandoned(&conn, id)`: whether the caller has
  already taken the key. Read it on the owner's connection, in the
  transaction that records "about to write" for the call, under a lock the
  caller's check of that record also takes.
- `parton_write_committed` accepts the second record of a write its
  transaction already recorded. The fence's startup DDL changes, so the
  first start on this rev applies it (under the startup DDL lock, as
  usual).

**Who is affected.** Apps that keep a fence of their own because a function
makes an external write after its fence (SNP's `roles.grant`, which writes
SpiceDB). Nothing changes for any other caller.

**What to do.**

1. Start those calls under `WRITE_FENCE_PREFIX` ids and answer failures with
   `fence::take`, like any other function.
2. In the function, call `fence::record_now(cx, &result).await?` just
   before the external write, and in the transaction that records "about
   to write" check `fence::abandoned` instead of your own fence table.
3. Drop the app's fence table and record function in a new migration.

**What to search for:** `call_committed`, `call_fences`, `fenced(`.

---

## Probes in parton-healthz, readiness checks in the dependency slices, the function fence (probes-readiness)

Pull request #38, merged as `56910bd` on `main`.

**What changed.**

- `parton-healthz` is the probe port. Besides `/healthz` it serves
  `/startupz` (`200` once the loaf is `Running`), `/livez` (sandwich's
  liveness checks; `503` while stopping) and `/readyz` (sandwich's
  readiness checks, which include slices that did not load or are
  degraded, and the `healthz:check` chain), each check bounded by
  `HealthzSlice::probe_timeout` (750 ms). Bodies name each check `ok` /
  `not ok`; reasons are logged, never answered. `/healthz` is `/readyz`'s
  verdict as before (`200 OK` / `500 Not OK`), so it now also fails on
  any failed readiness check.
- `HealthzSlice` serves from its own **`INITIALIZE`** (was `READY`) and
  stops at the **end** of `SHUTDOWN` (`healthz:drain`, pushed; was
  `healthz:stopping`, unshifted, then its own handler). The probes fail
  from the first moment of shutdown (the loaf is `Stopping`) and answer
  until every slice has stopped. Add it **first** in the jam: only the
  slices initialised after it start while it answers.
- New `parton_healthz::router(loaf)` (the routes, for in-process tests),
  `PATHS`, `STARTUP_PATH`, `LIVENESS_PATH`, `READINESS_PATH`,
  `PROBE_TIMEOUT`.
- Readiness checks (sandwich, never liveness), each on by default and off
  with `.readiness_check(false)`: `SeaOrmSlice` `database` (a ping, 2 s),
  `SpiceDbSlice` `spicedb` (`Authz::ping`: one `ReadSchema`, 2 s, no
  retries), `FilesSlice` `bucket` (`Store::probe_bucket`, 2 s),
  `TemporalSlice` `temporal` (its `readiness()`). Each fails while its slice
  has no connection (before `INITIALIZE`, after `SHUTDOWN`).
- `parton-static`'s default exclusions add `/startupz`, `/livez` and
  `/readyz` (`DEFAULT_EXCLUDE`): never answered with `index.html`.
- `parton_temporalize::fence` documents (and a stack test proves) that it
  covers named functions: a `Function::write` called with
  `call_function_as(.., Some(id))`, `id` starting `WRITE_FENCE_PREFIX`,
  records itself before it commits, and `fence::take` answers
  `Committed` / `Abandoned` / `Unknown` for it. No code change.

**Who is affected.**

- Apps with a probe slice of their own (routes on an `AxumSlice::probe_server()`
  instance answering `/startupz` / `/livez` / `/readyz`, a hand-registered
  Temporal readiness check): parton now does both. Keeping yours, the
  `temporal` check is now registered twice (once as `temporal` by the
  slice).
- Apps that call `loaf.readiness()` / `probe_within(Probe::Readiness, ..)`:
  the report now has `database`, `spicedb`, `bucket` and `temporal` entries
  (when those slices are loaded), and fails when they do.
- Apps whose `/healthz` probe passed while the database, SpiceDB, the bucket
  or Temporal was down: it now fails (that is the point; pointing a
  liveness probe at `/healthz` would now restart on an outage, so point
  `livenessProbe` at `/livez`).
- Code relying on `/healthz` being served only from `READY`, or stopping
  before the other slices' `SHUTDOWN` handlers (it no longer does).
- Apps keeping a function fence table of their own: parton's does the same.

**What to do.**

1. Put `HealthzSlice::bind(addr)` first in the jam, and point Kubernetes at
   `startupProbe: /startupz`, `livenessProbe: /livez`,
   `readinessProbe: /readyz` (keep `/healthz` only where something else
   reads it).
2. Delete a probe slice of your own and its Temporal readiness check; test
   the routes in-process with `parton_healthz::router(loaf.clone())`
   (`tower::ServiceExt::oneshot`) and on the port with
   `loaf.get::<HealthzSlice>()?.local_addr()`. A test asserting a body
   names the checks: `database`, `spicedb`, `bucket`, `temporal`,
   `healthz-checks`.
3. If a dependency is optional for your app (it serves without it), turn
   its check off with `.readiness_check(false)`.
4. Optionally move function calls to `WRITE_FENCE_PREFIX` ids and
   `fence::take` instead of a fence of your own.

**What to search for:** `HealthzSlice`, `probe_server(`, `Probe::Readiness`,
`add_check`, `"/readyz"`, `StaticSlice::exclude`, `call_function_as(`.

---

## axum-oauth: read-only session deadline, LoginUnavailable, step-up leeway (oauth-review-fixes)

Pull request: see `main` (branch `oauth-review-fixes`).

**What changed.** Additive: `OAuthSlice::session_deadline(handle)` (a liveness
check that records no activity), `LoginUnavailable` (an `OAUTH_LOGIN` error that
answers `503` without ending the provider's session) and
`OAuthSlice::step_up_leeway(d)` (default: the `leeway`, as before).
**Who is affected.** Nobody unless they use them. **What to do.** Nothing.

---

## axum-oauth: back-channel logout at the end-session endpoint (oauth-end-session-logout)

Pull request: see `main` (branch `oauth-end-session-logout`).

**What changed.** `OAuthSlice::backchannel_end_session(true)` (off by
default) makes back-channel logout post the refresh token to the provider's
end-session endpoint, ending its whole session, instead of revoking only that
token. **Who is affected.** Nobody unless they turn it on. **What to do.**
Nothing.

---

## axum-oauth: request context on its events, session allowance, logout signal, step-up hardening (oauth-request-context)

Pull request: see `main` (branch `oauth-request-context`).

**What changed.**

- `OAUTH_LOGIN` and `OAUTH_AUTHENTICATE` are `Event<AuthUser, AuthContext>`
  (were `Event<AuthUser>`): handlers get the request, the client the caller
  was authenticated with and the session. `AuthContext::insert(value)`
  hands a value to the request's handlers (request extensions).
- New `OAUTH_LOGOUT: Signal<AuthContext>`, before a logout deletes the
  session.
- `ProviderResolver::session_clients(parts, own)` (default `[own]`): the
  clients a session may be bound to at a request. Isolation is unchanged
  unless a resolver returns more.
- A step-up gives the session a new id (as a login does).
- A login refused by `OAUTH_LOGIN` revokes the provider's refresh token.
- `.step_up_failure_returns(true)` (off by default).
- `{prefix}/login` and `{prefix}/step-up` also read `returnTo`.

**Who is affected.** Code that runs `loaf.execute(OAUTH_LOGIN, user, ())`
or `OAUTH_AUTHENTICATE` itself (tests, provisioning): pass an
`AuthContext` (`AuthContext::detached()` without a request). `#[on(..)]`
handlers that don't take the args need no change.

**What to do.** Replace `()` with `AuthContext::detached()` where you run
the events yourself.

---

## sandwich `bbce342`: generic `depends`, health checks, degraded starts, shutdown deadlines (bump-sandwich-bbce342)

Pull request: see `main` (branch `bump-sandwich-bbce342`).

**What changed.** The workspace pins sandwich at `bbce342` (was `c179d64`).
Everything new in sandwich is additive and opt-in:

- `#[slice(depends(AxumSlice<Health>))]` now parses, so the turbofish
  (`AxumSlice::<Health>`) is no longer needed. The turbofish still works.
- Slices can declare readiness / liveness checks (`r.readiness(..)`), and
  `loaf.readiness()` / `liveness()` / `probe_within(..)` evaluate them.
- `#[slice(degradable)]` or `Error::degraded(reason)` lets `start()` go on
  without a slice; `loaf.degraded()` and `loaf.load_failures()` say why.
- `loaf.shutdown_with_timeout(grace)`, `shutdown_until(stop)`,
  `abort_shutdown()` and `loaf.phase()`.
- `sandwich::Error` has a new variant, `Degraded(String)`. The enum is
  `#[non_exhaustive]`, so matches already need a `_` arm.

**Who is affected.** Apps that pin sandwich themselves should move to the
same `rev`, or Cargo will build two copies. Nothing else changes for
existing code.

**What to do.** Bump your own sandwich `rev` to `bbce342` if you pin it, and
optionally drop the turbofish in `depends(..)`.

---

## parton-temporal: runtime options retry, poll tracking, health check with lazy_connect (temporal-readiness-polls)

Branch `temporal-readiness-polls`, merged into `main` (merge commit: see `main`).

**What changed.**
- `TemporalSlice::lazy_connect` now turns on the frontend health check by
  default (`HealthCheck::default()`: `DescribeNamespace` every 5 s, not
  ready without an answer for 15 s). Opt out with `.no_health_check()`; an
  explicit `.health_check(..)` still wins.
- `TemporalSlice::runtime_options(RuntimeOptions)` no longer falls back to
  `RuntimeOptions::default()` when an earlier attempt to make the runtime
  failed: the next attempt fails, saying so. New
  `runtime_options_with(|| ..)` builds the options for each attempt.
- A worker start that fails marks the queues not yet started
  `WorkerState::Stopped { error }` in `status()` (they stayed `Starting`).
- New: `track_polls(window)`, `poll_meter(..)`, `poll_tracker()`
  (`PollTracker`, `PollMeter`), `health_check_value()`.

**Who is affected.** Apps using `lazy_connect` without `health_check`:
`/readyz` now also fails when Temporal stops answering, or the namespace
doesn't exist.

**What to do.** Nothing, unless you want the old behaviour
(`.no_health_check()`). Prefer `runtime_options_with` over
`runtime_options`.

**What to search for:** `lazy_connect(`, `runtime_options(`.

---

## `config example` names the program (cli-example-name)

Branch `cli-example-name`, merged into `main` (merge commit: see `main`).

**What changed.** The header `config example` writes (`# <app>
configuration: generated by `<app> config example``) names the root
command given to `CliSlice::with_command` (the binary a user runs) instead
of the jam's name; with `CliSlice::new()` it is still the jam's. New:
`CliSlice::program(&loaf)`.

**Who is affected.** Apps whose CLI command and jam have different names
and that commit a `.env.example` kept equal to `config example` by a test:
that test fails until the file is regenerated.

**What to do.** Regenerate `.env.example` (`<binary> config example >
.env.example`).

**What to search for:** `CliSlice::with_command(`, `.env.example`.

---

## Startup DDL: parts by their own SQL, held workers, backoff (snp-support)

snp-support `0f56a6c`, merged into `main` (merge commit: see `main`).

**What changed.**
- A part of a `StartupDdl` is current by its own SQL's digest, whatever
  version wrote it: a version bump reruns only the parts whose SQL changed
  (a function changed alone applies while its table is locked). A version
  or `compatible_from` changed without any SQL change installs nothing.
- A process started with a security DDL deferred (`PARTON_DDL_ALLOW_STALE`)
  whose background retry finds a newer version it cannot run with stays
  deferred: unhealthy, Temporal workers held, logging that it must be
  replaced (it used to turn healthy). The error text no longer says
  `start refused` for this case: it says `not compatible` and `replace
  this process`.
- Held Temporal workers that then fail to start shut the process down and
  exit with code 1 (they used to log only). New gauge
  `parton_temporal_workers_running` on the metrics endpoint.
- Retry pauses are never shorter than the lock timeout (jitter upwards:
  each pause is up to half as long again).
- Row policies and copy triggers (configuration-driven) have no version:
  the last start to apply them wins; don't mix `authz.yaml` in a rollout.
- Postgres 14 or later (`CREATE OR REPLACE TRIGGER`).

**Who is affected.** Apps that run held starts (`PARTON_DDL_ALLOW_STALE`),
match on the incompatible-version error text, or bump a DDL's version
without changing its SQL.

**What to do.** Match `not compatible` rather than `start refused` for the
incompatible-version error. Change a version (or `compatible_from`) only
with the SQL it describes. Expect a held process whose workers cannot
start to exit 1, and let the orchestrator replace it.

**What to search for:** `start refused`, `.compatible_from(`,
`PARTON_DDL_ALLOW_STALE`.

---

## Config round: `.env`, `PARTON_*` names, `parton-cli config` (#14)

Pull request #14 (merge commit: see `main`). Together with the
axum / OAuth / CORS sections (#13) and the email / files / auth-local /
authz sections (#15) of the same round.

**What changed.**

- **sandwich `c179d64`**: `.env` files (`Jam::dotenv` / `dotenv_optional`
  behind sandwich's `dotenv` feature; the process environment and
  `Jam::with_env` win over them), variable aliases, field metadata
  (`FromEnv::fields` / `field_values`) and a registry of every section with
  each value's source (`Loaf::sections`).
- **Canonical `PARTON_*` names.** Every parton setting now has a `PARTON_*`
  name. The old names keep working as aliases. Precedence is by layer
  first (`Jam::with_env` > the process > `.env` files), whatever the name:
  an old name in the process beats a new one in `.env`. Only within one
  layer does the canonical name win over its alias. A value that is only
  whitespace is unset and falls through to the next name or layer.
  Full table below.
- **`from_env()` reads the jam at `LOAD`.** `SeaOrmSlice::from_env`,
  `SpiceDbSlice::from_env` and the new `TemporalizeSlice::from_env`
  (signing key from `AppConfig`'s `PARTON_SIGNING_KEY`) no longer read the
  process environment when called: they read the slice's section from the
  jam's environment (process, `.env`, `with_env`) at `LOAD`, and a missing
  required value fails that slice's load naming the `PARTON_*` variable
  (before: an error from the constructor). `new(..)` never reads the
  environment, and a builder value still wins. `TemporalSlice::from_env`
  still loads the Temporal SDK's own config (`TEMPORAL_API_KEY`,
  `TEMPORAL_TLS_*`, `temporal.toml`, from the process), then at `LOAD`
  applies the jam's `PARTON_TEMPORAL_ADDRESS` / `PARTON_TEMPORAL_NAMESPACE`
  over it (never downgrading TLS: a bare `host:port` is `https` when the
  SDK's config has TLS or an API key; only an explicit `http://` is
  plaintext) and the queue settings as `poll_from_config` does (every queue
  when `PARTON_TEMPORAL_QUEUES` is unset) unless the builder set them
  (`poll`, `call_timeout`, `worker_threads`).
- **`parton-cli config`**: `config show [SECTION] [--json]` (every
  section, variable, value with secrets as `***`, and source: default, a
  slice's default, a `.env` file, the environment, code; the deprecated
  name when that is what set it), `config check` (every config error and
  every startup check result for the current `PARTON_ENV`, plus warnings
  for deprecated names in use and for `PARTON_*` variables nothing reads,
  with the closest known name; exit 1 on an error or a refusal) and
  `config example` (a `.env.example` from the field metadata). Answered
  before `initialize`, like `slices` / `events`; `config` is a reserved
  subcommand name. `CliSlice::section::<T>()` / `sections(..)` list the
  sections of slices an app may leave off, so they are documented and
  known; their values are rendered through the section's own
  `field_values` (or, when it can't be built, with any URL's
  credentials masked). `KnownSection::of::<T>().process_only()` marks a
  section read from the process only (parton-sea-orm's `DdlConfig`): a
  `.env` / `with_env` value is flagged as unused. `CliSlice::example_note`
  and `CliSlice::check_warning` add the app's own words.
- **`parton-server`** is a `parton-cli` app: no subcommand (or `serve`)
  serves as before; `config` / `slices` / `events` answer without
  connecting. It reads `.env` from the working directory (the process
  wins) **only when the process itself sets `PARTON_ENV` to `local`,
  `staging` or `testing`** (for development: `export PARTON_ENV=local`);
  otherwise a `.env` is ignored and `config check` warns, so a `.env`
  copied into a production image can't turn production off. It reads no
  variable itself: every slice is built with its
  `from_env()` (#13, #15), and whether email, files, password reset, OIDC
  and CORS are on is decided from those slices' sections (either name of a
  variable, layer first, blank as unset; CORS keeps credentials on). It
  commits `examples/parton-server/.env.example`, which a test keeps equal
  to `parton-server config example`.

**Who is affected.**

- Apps calling `SeaOrmSlice::from_env()` / `SpiceDbSlice::from_env()` with
  the variable unset: the error moves from the constructor to the slice's
  load (`LoadReport::failures`). An app whose jam is `isolated_env()` and
  that relied on `from_env` reading the process must now set the values on
  the jam.
- Apps on `TemporalSlice::from_env()`: the jam's `PARTON_TEMPORAL_QUEUES`
  etc. now apply without `poll_from_env`, and unset polls **every** queue
  the slices contribute (before: only the listed ones). Pass
  `.poll(QueueSet::Listed)` to keep the old set.
- `SpiceDbSlice::from_config`'s error is now a `SectionError` naming
  `PARTON_SPICEDB_ENDPOINT` / `PARTON_SPICEDB_PRESHARED_KEY`.
- A slice adding a `config` subcommand now fails `CliSlice::command`.
- `parton-server`: `TEMPORAL_ADDRESS` / `TEMPORAL_NAMESPACE` are no longer
  required (unset: the SDK's config, else `localhost:7233` / `default`).
- Nothing else: every old variable name still works. The Temporal SDK may
  still read `TEMPORAL_*` itself (`TemporalSlice::from_env`); those are
  Temporal's names, not aliases.

**What to do.**

- Prefer the `PARTON_*` names in deployments and `.env` files;
  `parton-server config check` (or your app's) lists every deprecated name
  in use and every unknown `PARTON_*` variable.
- Add `sandwich`'s `dotenv` feature and `Jam::dotenv_optional(".env")` (or
  `Env::dotenv_optional`) if your app wants `.env` files.
- Build optional slices with their `from_env()` and list their sections on
  your `CliSlice` (`.section::<T>()`), then generate your `.env.example`
  with `config example` and test it stays current (see
  `examples/parton-server/tests/env_example.rs`).

**What to search for:** `from_env()` in your `main`, `isolated_env()` jams
using `from_env`, `std::env::var(` reading parton settings, `"config"`
subcommands, `TemporalSlice::from_env` without `.poll(..)`.

| Old name (still read) | Canonical name | Read by |
|---|---|---|
| `DATABASE_URL` | `PARTON_DATABASE_URL` | parton-sea-orm, examples |
| `TEMPORAL_ADDRESS` | `PARTON_TEMPORAL_ADDRESS` | parton-temporal, examples |
| `TEMPORAL_NAMESPACE` | `PARTON_TEMPORAL_NAMESPACE` | parton-temporal, examples |
| `SPICEDB_ENDPOINT` | `PARTON_SPICEDB_ENDPOINT` | parton-spicedb |
| `SPICEDB_PRESHARED_KEY` | `PARTON_SPICEDB_PRESHARED_KEY` | parton-spicedb |
| `SMTP_HOST` | `PARTON_SMTP_HOST` | parton-email (`EmailConfig`) |
| `SMTP_PORT` | `PARTON_SMTP_PORT` | parton-email (`EmailConfig`) |
| `SMTP_SECURITY` | `PARTON_SMTP_SECURITY` | parton-email (`EmailConfig`; `none` off-machine refused in production) |
| `SMTP_USERNAME` | `PARTON_SMTP_USERNAME` | parton-email (`EmailConfig`) |
| `SMTP_PASSWORD` | `PARTON_SMTP_PASSWORD` | parton-email (`EmailConfig`, `Secret`) |
| `EMAIL_FROM` | `PARTON_EMAIL_FROM` | parton-email (`EmailConfig`) |
| `EMAIL_TEMPLATES` | `PARTON_EMAIL_TEMPLATES` | parton-email (`EmailConfig`) |
| `OIDC_ISSUER` | `PARTON_OIDC_ISSUER` | parton-axum-oauth (`OAuthSlice::from_env`) |
| `OIDC_CLIENT_ID` | `PARTON_OIDC_CLIENT_ID` | parton-axum-oauth (`OAuthSlice::from_env`) |
| `OIDC_CLIENT_SECRET` | `PARTON_OIDC_CLIENT_SECRET` | parton-axum-oauth (`OAuthSlice::from_env`) |
| `OIDC_REDIRECT` | `PARTON_OIDC_REDIRECT` | parton-axum-oauth (`OAuthSlice::from_env`) |
| `S3_ENDPOINT` | `PARTON_S3_ENDPOINT` | parton-files (`FilesConfig`; plain http off-machine refused in production) |
| `S3_PUBLIC_ENDPOINT` | `PARTON_S3_PUBLIC_ENDPOINT` | parton-files (`FilesConfig`; as the endpoint) |
| `S3_BUCKET` | `PARTON_S3_BUCKET` | parton-files (`FilesConfig`) |
| `S3_REGION` | `PARTON_S3_REGION` | parton-files (`FilesConfig`) |
| `S3_ACCESS_KEY_ID` | `PARTON_S3_ACCESS_KEY_ID` | parton-files (`FilesConfig`) |
| `S3_SECRET_ACCESS_KEY` | `PARTON_S3_SECRET_ACCESS_KEY` | parton-files (`FilesConfig`, `Secret`) |
| `S3_CONNECT_TIMEOUT` | `PARTON_S3_CONNECT_TIMEOUT` | parton-files (`FilesConfig`) |
| `S3_READ_TIMEOUT` | `PARTON_S3_READ_TIMEOUT` | parton-files (`FilesConfig`) |
| `S3_REQUEST_TIMEOUT` | `PARTON_S3_REQUEST_TIMEOUT` | parton-files (`FilesConfig`) |
| `REDIS_URL` | `PARTON_REDIS_URL` | parton-axum (`sessions_from_env`) |
| `TRUSTED_PROXIES` | `PARTON_TRUSTED_PROXIES` | parton-axum |
| `CORS_ORIGINS` | `PARTON_CORS_ORIGINS` | parton-cors (`CorsSlice::from_env`) |
| `AUTHZ_FILE` | `PARTON_AUTHZ_FILE` | parton-authz (`AuthzConfig`) |
| `RESET_URL` | `PARTON_RESET_URL` | parton-auth-local (`AuthLocalConfig`; not https off-machine refused in production) |
| `ADDR` | `PARTON_ADDR` | parton-axum (`AxumSlice::from_env`) |


Already canonical: `PARTON_SIGNING_KEY`, `PARTON_DB_CONNECT_TIMEOUT`,
`PARTON_DDL_*`, `PARTON_HTTP_*`, `PARTON_SPICEDB_CONNECT_TIMEOUT`,
`PARTON_TEMPORAL_*`, `PARTON_RECORD_HISTORIES`.

---

## Email, files, auth-local and authz config sections (#15)

Pull request #15 (merge commit: see `main`).

**What changed.** (The sandwich pin to `c179d64` came with #13.)
`parton-email`, `parton-files`,
`parton-auth-local` and `parton-authz` read their settings through config
sections, under `PARTON_*` names; the old names stay accepted as aliases.
Precedence is by layer first (`Jam::with_env`, then the process
environment, then `.env` files); only within one layer does the canonical
name beat its alias, so an old name in the process environment still beats
a new name in a `.env` file. A name set to only whitespace counts as unset
and falls through to the next. Only the new `from_env` constructors read
(and validate) them:

| Old (alias) | Canonical | Section |
|---|---|---|
| `SMTP_HOST`, `SMTP_PORT`, `SMTP_SECURITY`, `SMTP_USERNAME`, `SMTP_PASSWORD` | `PARTON_SMTP_*` | `EmailConfig` |
| `EMAIL_FROM`, `EMAIL_TEMPLATES` | `PARTON_EMAIL_FROM`, `PARTON_EMAIL_TEMPLATES` | `EmailConfig` |
| `S3_ENDPOINT`, `S3_PUBLIC_ENDPOINT`, `S3_BUCKET`, `S3_REGION`, `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY`, `S3_*_TIMEOUT` | `PARTON_S3_*` | `FilesConfig` |
| `RESET_URL` | `PARTON_RESET_URL` | `AuthLocalConfig` |
| `AUTHZ_FILE` | `PARTON_AUTHZ_FILE` | `AuthzConfig` |

New constructors read their section on `LOAD` (builder calls on top win):
`EmailSlice::from_env()`, `FilesSlice::from_env()`,
`AuthLocalSlice::from_env()`, `AuthzFileSlice::from_env_or(builtin_yaml)`
(and `AuthzFile::from_env_or(&env, builtin_yaml)` for an app that needs the
file while it builds the jam, e.g. for `materialize`).
`new(..)` never reads the environment. `SmtpConfig::from_env()`,
`S3Config::from_env()` and `StoreTimeouts::from_env()` keep their
signatures and read the same names from the process environment.

New startup checks (refused in production, a warning elsewhere): SMTP
without TLS (`PARTON_SMTP_SECURITY=none`), an S3 endpoint or public
endpoint over plain `http://`, and a reset page that is not `https://`,
each only when the host is not `localhost`, `127.0.0.0/8` or `::1`. They
apply to settings given in code too.

**Who is affected.**

- With a `from_env` constructor, a bad value (a non-numeric `SMTP_PORT`,
  an unknown `SMTP_SECURITY`, an S3 timeout that doesn't parse, a
  `RESET_URL` that is not an absolute `http(s)://` URL) fails the slice at
  load. `new(..)` (and `FilesSlice::with_store` / `memory`) neither reads
  nor validates these variables.
- Empty or whitespace-only values are unset. `S3Config::from_env` used to
  take an empty `S3_ENDPOINT` as set.
- A production deployment that sends SMTP in plain text, talks to S3 over
  plain http, or links reset mails over http to another host refuses to
  start once checks run (a slice contributing a check runs them).
- `SmtpConfig::from_env` / `S3Config::from_env` errors name the canonical
  variable (`PARTON_SMTP_HOST is not set`).

**What to do.**

- An app on the `from_env` constructors (or `SmtpConfig::from_env` /
  `S3Config::from_env`) may rename the variables to their `PARTON_*`
  names; the old ones keep working. `parton-server` still switches email,
  files, the reset page and the authz file on from the old names
  (`SMTP_HOST`, `S3_ENDPOINT`, `EMAIL_TEMPLATES`, `RESET_URL`,
  `AUTHZ_FILE`): keep those set on its deployments until #14 lands.
- Use TLS (`starttls` / `tls`) and `https://` across networks, or set
  `PARTON_ENV` to `staging` / `local` where plain text is intended.
- Tests that load these slices with such settings: set
  `PARTON_ENV=testing` through the jam.
- To drop an app's own environment reads, switch to the `from_env`
  constructors.

**What to search for:** `SMTP_SECURITY=none`, `S3_ENDPOINT=http://`,
`RESET_URL=http://`, `SmtpConfig::from_env`, `S3Config::from_env`,
`std::env::var("AUTHZ_FILE")`, `std::env::var("RESET_URL")`,
`std::env::var("EMAIL_TEMPLATES")`.

---

## axum, axum-oauth and cors config sections (#13)

Pull request #13 (merge commit: see `main`). The sandwich pin moves to
`c179d64` (`.env` files, variable aliases, field metadata).

**What changed.** `parton-axum`, `parton-axum-oauth` and `parton-cors` read
their settings through sandwich config sections their slices declare
(`AxumConfig`, `OidcConfig`, `CorsConfig`), through the jam (`with_env`,
`.env` files, the process), never `std::env`. Canonical names are
`PARTON_*`; the old names stay accepted as aliases. Precedence is by
layer first (`Jam::with_env`, then the process, then `.env` files), and
canonical before alias only within a layer: an old name still set in the
process beats a new name in a `.env` file. A name set to only whitespace is
unset and falls through to the next one:

| Old name | Canonical | Read by |
|---|---|---|
| `ADDR` | `PARTON_ADDR` | `AxumSlice::from_env` (new; default `0.0.0.0:3000`) |
| `TRUSTED_PROXIES` | `PARTON_TRUSTED_PROXIES` | `AxumSlice` |
| `REDIS_URL` | `PARTON_REDIS_URL` | `AxumSlice::sessions_from_env` |
| `OIDC_ISSUER` | `PARTON_OIDC_ISSUER` | `OAuthSlice::from_env` (new) |
| `OIDC_CLIENT_ID` | `PARTON_OIDC_CLIENT_ID` | `OAuthSlice::from_env` |
| `OIDC_CLIENT_SECRET` | `PARTON_OIDC_CLIENT_SECRET` | `OAuthSlice::from_env` |
| `OIDC_REDIRECT` | `PARTON_OIDC_REDIRECT` | `OAuthSlice::from_env` |
| `CORS_ORIGINS` | `PARTON_CORS_ORIGINS` | `CorsSlice::from_env` (new) |
| (new) | `PARTON_CORS_CREDENTIALS` | `CorsSlice::from_env` |

- A bad `PARTON_TRUSTED_PROXIES`, `PARTON_HTTP_MAX_CONNECTIONS` or
  `PARTON_HTTP_IDLE_TIMEOUT` (including one out of range) now fails the
  axum slice's **load** (`LoadError::Section`) instead of `start()`; a
  builder value out of range still fails `start()`. The variable is
  checked even when the builder sets that setting (a bad value fails the
  load regardless).
  `PARTON_HTTP_IDLE_TIMEOUT` also takes a unit (`90s`, `2m`).
- `sessions_from_env` picks Redis or memory at the first `INITIALIZE`
  (from the jam), not when it is called. A Redis URL without the `redis`
  feature fails the load.
- `CorsSlice::from_env()` (new) takes its origins from
  `PARTON_CORS_ORIGINS` (or `CORS_ORIGINS`) when the builder adds none, and
  its credentials from `PARTON_CORS_CREDENTIALS` when `.credentials(..)` is
  not called; `.origin(..)` replaces the variable's list.
  `CorsSlice::new()` and `with_options` read nothing, as before.
- `OAuthSlice::from_env()` builds a single-provider slice from the
  variables at `LOAD` (missing issuer or client id: the load fails naming
  the variable; `PARTON_OIDC_REDIRECT` enables the login).
  `OAuthSlice::new(..)` reads nothing from the environment, as before.
- New production checks (`parton_config`; a warning outside production):
  refused: a session cookie that is not `Secure` (`SessionCookie::secure(false)`),
  trusted proxy blocks that together cover every IPv4 or IPv6 address
  (`0.0.0.0/0`, `::/0`, `0.0.0.0/1` + `128.0.0.0/1`), CORS credentials with a
  wildcard, a plain `http` OIDC issuer or redirect URL to a host other
  than this machine; warnings: a trusted proxy block broader than a `/8`
  (IPv4) or `/16` (IPv6), sessions in memory from `sessions_from_env`,
  a browser login with no client secret.

**Any app using `AxumSlice` now enforces parton-config's production
checks.** The axum slice contributes a check, which installs parton-config's
enforcer at the front of `INITIALIZE` even when the app never calls
`parton_config::enforce`. So `PARTON_ENV` unset means production: the
built-in checks apply (`PARTON_DEBUG` on is refused, a `PARTON_SIGNING_KEY`
shorter than 32 bytes is refused), and a bad `PARTON_ENV` (`prod`, `dev`)
fails the load. **Set `PARTON_ENV=local` for development** (and `staging` /
`testing` where they apply).

**Who is affected.** Apps that set the old names keep working. Apps that
read `OIDC_*` / `CORS_ORIGINS` themselves can drop that code. A
production deployment with an insecure cookie, an open proxy list, CORS
`*` with credentials or a plain-http provider now refuses to start; a
non-production one must set `PARTON_ENV`.

**What to do.**

- Set `PARTON_ENV` (`local`, `staging`, `testing`) everywhere that is not
  production, since every `AxumSlice` app now runs parton-config's checks.
- Rename the variables to their `PARTON_*` names when convenient.
- Tests that use `SessionCookie::default().secure(false)` (or one of the
  other refused settings): `Jam::with_env("PARTON_ENV", "testing")`.
- Replace hand-written `OIDC_*` reading with `OAuthSlice::from_env()`, and
  `CORS_ORIGINS` splitting with `CorsSlice::from_env()`.

**What to search for:** `secure(false)`, `TRUSTED_PROXIES`, `0.0.0.0/0`,
`CORS_ORIGINS`, `.origin("*")`, `OIDC_`, `http://` provider URLs,
`PARTON_HTTP_` values with a bad number.

---

## parton-config: PARTON_ENV and startup checks (#12)

Pull request #12 (merge commit: see `main`).

**What changed.** A new crate, `parton-config` (not a slice), holds the
app-level settings (`AppConfig`: `PARTON_ENV`, `PARTON_DEBUG`, `PARTON_URL`,
`PARTON_SIGNING_KEY`) and startup checks any slice or app can contribute
(`parton_config::check` from `LOAD`). They run once at the front of
`INITIALIZE`; in production a refused setting fails the start, listing every
problem. Built in: `PARTON_DEBUG` on in production, a `PARTON_SIGNING_KEY`
shorter than 32 bytes. The crate docs also set the naming policy: every
parton setting's canonical name is `PARTON_*`, and today's unprefixed names
stay accepted as aliases (no variable is renamed by this change).

**Who is affected.** Nothing changes until a slice contributes a check or
the app calls `enforce`. Then: `PARTON_ENV` unset means **production**, so a
deployment with `PARTON_DEBUG` on, or a short `PARTON_SIGNING_KEY`, refuses
to start; a bad `PARTON_ENV` (anything but `local`, `staging`,
`production`, `testing`) or `PARTON_URL` (not an absolute `http(s)://`
URL) fails the load. `parton-server` now runs the checks.

`parton-temporalize` now refuses an empty or whitespace-only signing key
at load (in every environment; `ContextSigner::verify` refuses every
context with one), and contributes a check refusing, in production, a key
shorter than 32 bytes or with whitespace at either end (a key file's
trailing newline). `parton-server` takes the key from `AppConfig` and fails
when it is unset.

**What to do.**

- Set `PARTON_ENV` on every non-production deployment (`staging`, `local`).
- Call `parton_config::enforce(&loaf).await` after `load()` and before
  `start()`, shutting down and exiting on its error.
- Tests that start slices with checks: `Jam::with_env("PARTON_ENV",
  "testing")`; with nothing set, a test jam is production.
- Settings of your own that can be unsafe in production: contribute a check
  (`parton_config::check(&loaf, NAME, |c| ..)`) rather than panicking.

**What to search for:** `PARTON_SIGNING_KEY` values shorter than 32 bytes
or read from a file with a trailing newline, `TemporalizeSlice::new(` keys,
`PARTON_DEBUG` in deployment manifests, `loaf.start()` in your `main`.

---

## sandwich 7042a22 and config sections (#9)

Merge `79a3be2`.

**What changed.** The sandwich pin moves to `7042a22` (typed config sections
and the `sandwich::testing` harness). `parton-temporal`, `parton-spicedb` and
`parton-sea-orm` read their env-driven settings through sandwich config
sections that their slices declare, so a bad value fails that slice at load
(`LoadError::Section`) instead of panicking or being silently replaced by a
default. Credentials are `Secret<String>`.

| Section | Crate | Variables |
|---|---|---|
| `TemporalConfig` (`temporal`) | parton-temporal | `TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE`, `PARTON_TEMPORAL_QUEUES`, `PARTON_TEMPORAL_CALL_TIMEOUT`, `PARTON_TEMPORAL_CONNECT_TIMEOUT`, `PARTON_TEMPORAL_WORKER_THREADS` |
| `SpiceDbConfig` (`spicedb`) | parton-spicedb | `SPICEDB_ENDPOINT`, `SPICEDB_PRESHARED_KEY` (`Secret`), `PARTON_SPICEDB_CONNECT_TIMEOUT` |
| `DbConfig` (`sea-orm`) | parton-sea-orm | `DATABASE_URL` (`Secret`), `PARTON_DB_CONNECT_TIMEOUT` |
| `DdlConfig` (`ddl`) | parton-sea-orm | `PARTON_DDL_DEADLINE`, `PARTON_DDL_ALLOW_STALE`, `PARTON_DDL_ALLOW_DOWNGRADE` |

Every existing entry point keeps its name, defaults and "X is not set"
errors (`TemporalSlice::poll_from_env` / `connect_timeout_value`,
`QueueSet::from_env`, `SpiceDbSlice::from_env` / `connect_timeout_value`,
`SeaOrmSlice::connect_timeout_value`, `ddl::set_deadline` /
`set_allow_stale` / `scoped`). Builder values still beat the environment.

New: `SeaOrmSlice::from_env`, `SpiceDbSlice::from_config`,
`TemporalSlice::poll_from_config(&TemporalConfig)`, `ddl::env_config` and
`parton_sea_orm::config::read_setting`.

**Behaviour changes** (from the PR). Only values that were invalid before
behave differently. Every valid value keeps its meaning.

| Variable | Before | Now |
|---|---|---|
| `PARTON_DDL_DEADLINE` | an invalid value was ignored and 30 s used silently | load error for `SeaOrmSlice` (an error from `ensure_at_start` / `run_at_start` when no slice loaded the section) |
| `PARTON_DDL_ALLOW_STALE`, `PARTON_DDL_ALLOW_DOWNGRADE` | any value other than `1`/`true`/`yes`/`on` meant `false` (so did `maybe`) | `0`/`false`/`no`/`off` mean `false`; anything else is an error. Unset or empty still means `false`. The policy is fail-closed, so a typo is now an error rather than a silent "no" |
| `PARTON_*_CONNECT_TIMEOUT`, `PARTON_TEMPORAL_CALL_TIMEOUT` | an invalid value was an error at `INITIALIZE` / `poll_from_env`; `1h` was refused | an invalid value is an error at load (the slice's `LoadReport` failure); `1h` / `7d` are accepted; zero is still refused |
| `PARTON_TEMPORAL_WORKER_THREADS` | an empty or whitespace value was an error | it is unset |
| Any `TemporalConfig` variable in an app that configures `TemporalSlice` in code and never calls `poll_from_env` | `PARTON_TEMPORAL_QUEUES` / `_CALL_TIMEOUT` / `_WORKER_THREADS` were never read, so a bad value was ignored | `TemporalSlice` declares the section, so every field is checked at load and a bad value fails the slice (fail-closed) |
| A jam's `with_env` for the queue settings (`PARTON_TEMPORAL_QUEUES`, `_CALL_TIMEOUT`, `_WORKER_THREADS`) | (no jam environment before) | checked at load, applied only through `poll_from_env` (the process) or `poll_from_config(&loaf.section::<TemporalConfig>()?)`; on its own it changes nothing. The connect timeout is applied from the jam at `INITIALIZE` |
| A jam's `with_env("PARTON_DDL_*")` | (no jam environment before) | checked at load, never applied: the startup DDL reads the process environment only, as before this PR |
| Error text | `PARTON_X: not a duration …` | config section `<name>`: `PARTON_X` has an invalid value "…": expected a duration above zero … (secrets are never printed) |

**Who is affected.** Every app: it must build against sandwich `7042a22`.
Apps whose deployments set any variable above to a value that was invalid
before (a typo in `PARTON_DDL_ALLOW_STALE`, `maybe`, a malformed duration)
now fail to load where they used to start.

**What to do.**

1. Pin sandwich to the same `rev` as parton-rs (`7042a22`) in your
   workspace (`7042a22c6aafa09654b74b7869fc83d7af61e394`), or the two
   sandwich versions won't unify. If your app reads
   its own settings, consider sandwich config sections for them too.
2. Check every deployment's values for the variables in the table: start
   the app once per environment (or run `parton-server slices`, which loads
   without connecting, see #4) and look for `LoadError::Section` failures.
3. Code that matched on the old error text (`PARTON_X: not a duration`)
   must match the new text, or better, the `LoadReport` failure.
4. Tests that set these variables with `std::env::set_var` should use
   `Jam::with_env(s)` / `isolated_env` instead; the DDL policy is set with
   `ddl::scoped` / `set_deadline` / `set_allow_stale`, never through
   `with_env` (a jam's `PARTON_DDL_*` is checked but not applied).

**What to search for:** `sandwich` `rev =` in `Cargo.toml`;
`PARTON_DDL_`, `PARTON_TEMPORAL_`, `_CONNECT_TIMEOUT` in deployment
manifests; `not a duration` in code and tests; `set_var(` in tests.

---

## parton-clock (#10)

Merge `42593ae`.

**What changed.** A new crate, `parton-clock` (not a slice), is the one time
source for every time-based security rule: temporalize's signed context
`iat` / `exp`, auth-local's reset tokens, rate-limit windows and local
session end, axum-oauth's session end, idle timeout, login-flow limit and
step-up check, and the files store's presigned URL expiry. Slices take
`.clock(..)` (`TemporalizeSlice`, its signer, `AuthLocalSlice`,
`OAuthSlice`, `Store`), else the app's clock (`Jam::context(clock)`), else
the system clock. New in axum-oauth: `SessionUser::active_at`,
`session_clock(loaf)` and `begin_session_in(loaf, …)`.

**Who is affected.** Production apps change nothing: with no clock set they
get the system clock, and a missing clock never fails a load. Affected are:

- apps with a login slice of their own that calls `begin_session` /
  `begin_session_with` (those stamp on system time);
- tests that forged timestamps or slept to make something expire.

**What to do.**

- A login slice of your own: log in through
  `parton_axum_oauth::begin_session_in(loaf, handle, user)` so the session's
  activity time and its idle check share the OAuth slice's clock.
- Tests: set one clock on the jam (`Jam::context(FakeClock::new(..).clock())`)
  and move it with `travel` / `travel_to` / `freeze` / `resume` instead of
  sleeping. Give auth-local its own `.clock(..)` only if the OAuth slice has
  the same one; without its own, auth-local follows `session_clock`.
- A `FakeClock` is only ever made explicitly; don't build one from an
  environment variable.

**What to search for:** `begin_session(`, `begin_session_with(`,
`tokio::time::sleep` / `std::thread::sleep` in expiry tests,
`SystemTime::now()` in your own security checks.

---

## parton-axum: client address, connection limit, idle timeout, 503 at the drain (#5, #8)

Merges `33852ce` (#5) and `7cb8f60` (#8). Pin at or after `7cb8f60` to get
both.

**What changed.**

| | Before | Now |
|---|---|---|
| Client address | each slice read `X-Forwarded-For` itself (auth-local had `trusted_proxies` / `trust_forwarded_for`) | the axum slice puts a `ClientIp` on every request (also an extractor): the peer, or, when the peer is in `AxumSlice::trusted_proxies` (`PARTON_TRUSTED_PROXIES`, else `TRUSTED_PROXIES`), the rightmost `X-Forwarded-For` entry that is not a trusted proxy. A header from any other peer is ignored |
| Connections | no limit | at most `max_connections` at once (default 8192, `PARTON_HTTP_MAX_CONNECTIONS`, `0` = no limit); at the limit new connections wait to be accepted. A websocket keeps its slot until it closes |
| Idle connections | kept open | closed after `idle_timeout` with no request in flight (default 75 s, `PARTON_HTTP_IDLE_TIMEOUT` in seconds, `0` = off, at most 7 days). A running request, an event stream or a websocket is never idle |
| Shutdown | requests still running at `shutdown_timeout` (30 s) were aborted: the connection dropped with no response | they get `503` with `Connection: close` if their response hasn't started, then `DRAIN_GRACE` (1 s), then the rest is closed; upgraded connections are closed when the drain ends. An h2c websocket instead holds its connection until `shutdown_timeout` + `DRAIN_GRACE` |
| Bad limits | (none) | a value that doesn't parse or is out of range fails `start()`, naming the builder method (`AxumSlice::max_connections` / `idle_timeout`) or the variable |

auth-local picks the address its rate limits count in this order:
`AuthLocalSlice::trusted_proxies` when not empty, then
`trust_forwarded_for`, then the axum slice's `ClientIp`, then the peer.
`parton_auth_local::{Cidr, CidrError}` and `parton_auth_local::proxy::Cidr`
are now re-exports of parton-axum's types. Neither auth-local builder is
deprecated.

**Who is affected.**

- Apps behind a load balancer or reverse proxy: without `trusted_proxies`
  every client has the proxy's address in `ClientIp` (and in auth-local's
  rate limits, unless auth-local is configured itself).
- Apps whose environment already has `TRUSTED_PROXIES` (for their own use):
  the axum slice now reads it when `PARTON_TRUSTED_PROXIES` is unset.
- Apps with more than 8192 concurrent connections per process (long-lived
  event streams or websockets count), or clients that rely on keeping an
  idle connection open more than 75 s.
- Apps that parse `X-Forwarded-For` themselves.
- Clients that treated a cut connection at shutdown differently from a
  `503`.

**What to do.**

1. Behind a proxy, set the proxy's CIDR blocks once, on the axum slice
   (`.trusted_proxies(Cidr::parse_list(..)?)` or `PARTON_TRUSTED_PROXIES`).
   The blocks must contain only the proxies. You can then drop auth-local's
   own `trusted_proxies` / `trust_forwarded_for`; if you keep them, they
   still win for auth-local.
2. Check what `TRUSTED_PROXIES` holds in each deployment, if it is set.
3. Read the client address from `ClientIp` (extractor, or
   `ClientIp::from_extensions`) instead of parsing `X-Forwarded-For`.
4. Size `max_connections` / `idle_timeout` (builder or variable) if the
   defaults don't fit; `0` turns either off. Keep the load balancer's idle
   timeout below the app's (75 s by default) so it never reuses a
   connection the app just closed.

**What to search for:** `X-Forwarded-For`, `x-forwarded-for`,
`trusted_proxies`, `trust_forwarded_for`, `TRUSTED_PROXIES`, `Cidr`.

---

## Workflow replay tests (#7)

Merge `b14845e`.

**What changed.** Every workflow parton registers has committed histories
(`tests/histories/*.json`) replayed offline in `tests/replay.rs`, so a
change that would break running workflows fails a plain `cargo test`.
parton-temporal has a `replay` feature (`parton_temporal::replay::Replay`,
`record_from_env`) and a `WorkflowRegistry` trait (not behind the feature).
Each slice that registers workflows now does it through one public
`register_workflows<R: WorkflowRegistry>` (parton-email, parton-workflows,
parton-auth-local), used by both its worker and its replay test.
Histories are recorded only when `PARTON_RECORD_HISTORIES=<dir>` is set,
and only with an explicit `TEMPORAL_NAMESPACE`. No workflow logic changed.
docs/specifications.md §6.5 says which workflow changes are safe while runs
are in flight.

**Who is affected.** No app needs to change. Apps with workflows of their
own can use the same helper.

**What to do (optional).**

- Register your workflows through a `register_workflows<R: WorkflowRegistry>`
  of your own, call it from your `TEMPORAL_WORKER` handler, and replay
  recorded histories against it in a test (`parton-temporal` with
  `features = ["replay"]` as a dev-dependency).
- Record histories with `PARTON_RECORD_HISTORIES` against a namespace of
  your own; re-record only for a deliberate, incompatible change, never to
  make a failing replay pass (use `ctx.patched` or a new workflow type).

**What to search for:** `register_workflow::<` in your own slices.

---

## Email and files fakes (#6)

Merge `3b6c723`.

**What changed.**

- parton-email: a `Transport` seam (`Smtp` | `Recording`).
  `EmailSlice::fake()` / `.transport(..)` choose a `RecordingMailer`, which
  `.recording()` hands back (assertions `sent`, `sent_to`, `assert_sent`,
  `assert_sent_count`, `assert_nothing_sent`; `fail_next`, `reject_next`).
  The work of the `parton.email.send` / `parton.email.markFailed` activities
  is now in public `deliver(loaf, id)` and `fail(loaf, id, reason)`, and
  `send_queued(loaf)` sends every queued email without Temporal. Activity
  names, inputs, outputs and workflows are unchanged.
- parton-files: an in-memory `Store` (`Store::memory()`,
  `FilesSlice::memory()` / `with_store`) whose presigned URLs are signed and
  can be resolved in tests (`Store::resolve_presigned`). The S3 path is
  unchanged.

A fake is chosen only by an explicit builder call, never by an environment
variable or a default.

**Who is affected.** No app needs to change; production keeps
`SmtpConfig::from_env` / `.smtp(..)` and S3.

**What to do (optional).** In plain `cargo test`, use `EmailSlice::fake()`
and `FilesSlice::memory()` instead of a MailHog / RustFS, and keep any live
tests you have.

---

## parton-cli `slices` / `events` (#4)

Merge `821eed5`.

**What changed.** `CliSlice` adds two subcommands answered after parsing
and before `initialize` (nothing connects): `slices [--json]` (loaded slices
in dependency order, then every load failure; exit 1 if any failed) and
`events [EVENT] [--json]` (each event's handlers in call order). The two
names are reserved: if a slice adds a `slices` or `events` subcommand
through `CLI_CONFIGURE`, `CliSlice::command` fails with "the subcommand
`…` is reserved for parton-cli's introspection". Every other command
behaves as before.

**Who is affected.** Apps with a CLI subcommand named `slices` or `events`.

**What to do.** Rename that subcommand. Otherwise nothing; `parton-server
slices` is a quick way to check a deployment's configuration loads (see #9).

**What to search for:** `Command::new("slices")`, `Command::new("events")`.

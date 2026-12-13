# Auth, HTTP Hardening, Files, Email, Items, Static, CLI & `@parton/ui`

## HTTP Hardening, Sessions & Client Address (`parton-axum`)

- **Config section (`AxumSlice::from_env()`)**: Reads `PARTON_ADDR` (alias `ADDR`, default `0.0.0.0:3000`), `PARTON_REDIS_URL` (alias `REDIS_URL`), `PARTON_TRUSTED_PROXIES` (alias `TRUSTED_PROXIES`), `PARTON_HTTP_MAX_CONNECTIONS` (default 8192, `0` = unlimited), and `PARTON_HTTP_IDLE_TIMEOUT` (default `75s`, `0` = off, max 7d) from the jam at `LOAD`. Invalid values fail load (`LoadError::Section`).
- **Accept loop & graceful drain**: Enforces `max_connections` (websockets hold their slot until closed), closes idle connections after `idle_timeout` (never cutting active requests, SSE streams, or websockets), and answers requests still running at `shutdown_timeout` with `503` + `Connection: close` before closing after `DRAIN_GRACE` (1s).
- **Client IP (`ClientIp`)**: `AxumSlice` attaches a `ClientIp` extractor to every request: the peer address, or (only when the peer is in `trusted_proxies`) the rightmost non-proxy entry in `X-Forwarded-For`. Read `ClientIp` rather than parsing `X-Forwarded-For` manually.
- **Sessions**:
  - Single process: `AxumSlice::from_env().sessions(MemoryStore::default())`
  - Multi-replica: `AxumSlice::from_env().redis_sessions(redis_url)` (requires `parton-axum/redis`)
  - Environment-driven: `AxumSlice::from_env().sessions_from_env()` (picks Redis or memory at `INITIALIZE` from `PARTON_REDIS_URL` / `REDIS_URL`). For local plain-HTTP dev: `.sessions_from_env_with(SessionCookie::default().secure(false))` with `PARTON_ENV=local`.
  - Defaults: cookie `parton.sid`, `HttpOnly`, `Secure`, `SameSite=Lax`, 24h inactivity expiry. Keep `SameSite=Lax` so OIDC callbacks work.
- **Production checks**: `AxumSlice` contributes production checks that refuse a non-`Secure` session cookie and trusted proxy blocks that together cover all of IPv4 or IPv6 (e.g. `0.0.0.0/0`, `::/0`, or two `/1`s), and warn on blocks broader than `/8` (v4) / `/16` (v6) or memory sessions from `sessions_from_env`. Because `AxumSlice` contributes a check, every app using it enforces `parton-config`'s built-in production checks (`PARTON_ENV` unset = production!).

## Authentication

### OIDC (`parton-axum-oauth`)
```rust
// Config-driven (reads PARTON_OIDC_* / OIDC_* from jam at LOAD):
let oauth = OAuthSlice::from_env().route_prefix("/auth.api");

// Or explicit (never reads the environment):
let oauth = OAuthSlice::new("https://auth.example/realms/main", "my-app")
    .route_prefix("/auth.api")
    .client_secret(secret)
    .login("https://app.example/auth.api/callback")?;
```
- Routes: `GET {prefix}/login?return_to=/path`, callback path, `POST {prefix}/logout`, `GET {prefix}/me` (returns `PublicUser` with no raw claims; `.disable_me()` drops it), and with `.step_up_acrs(..)` `GET {prefix}/step-up?acr=..&return_to=..`.
- Extensibility: multi-tenant `OAuthSlice::with_resolver(..)` (`ProviderResolver`), pluggable opaque-token `BearerVerifier` (never sees `HS*`/`none` JWTs), custom `SessionBackend`, `ErrorFormatter`, `.refresh_tokens(true)` (server-side refresh + back-channel logout revocation), `.idle_timeout(..)`, `.fetch_userinfo(true)`, `.role_extractor(..)`, `.lazy_discovery(true)`, and `OAUTH_AUTHENTICATE` (per-request live authz/enrichment).
- Security invariants: rejects `HS*` and `none` JWTs, only redirects to on-site paths, replaces session ID at login (`begin_session_in` so login & idle timestamps share `session_clock`), flushes session on `POST` logout (`end_session`), never exposes failure reasons to clients. Production refuses plain-`http` issuer/redirect URLs off-machine.
- `WorkflowsSlice` hooks `OAUTH_LOGIN` to provision/update users via `ProvisionUserWorkflow` and attaches `parton:user_id` to session claims.
- Defaults to jsonwebtoken's `aws-lc-rs` backend. `--no-default-features --features ring` uses the crate's own `RING_PROVIDER` (a jsonwebtoken `CryptoProvider` on `ring`: no `aws-lc-*`, no `rsa`); `--features rust-crypto` is pure Rust (pulls `rsa`). With several on, `aws-lc-rs` then `ring` wins; under `ring` call `install_crypto_provider()` before any other jsonwebtoken use that precedes the slice's start.

### Local Passwords (`parton-auth-local`)
```rust
let local = AuthLocalSlice::from_env()                     // reads PARTON_RESET_URL (alias RESET_URL) at LOAD
    .admin_roles(["admin"]);                               // exposes setPassword GraphQL mutation
```
- Logs into the **exact same session** as OIDC (`parton.oauth.user` via `begin_session_in`, sharing `session_clock`). Users can have local auth, OIDC, or both.
- Routes: `POST /auth.api/login`, `POST /auth.api/logout`, `POST /auth.api/forgot-password` (always `200`), `POST /auth.api/reset-password`, `GET /auth.api/password`.
- Security: Argon2id hashing (legacy bcrypt verifies once and rehashes), constant-time dummy verify for unknown users, uniform `401` on failure, `Clock`-timed DB-backed rate limits (`auth_rate_limits`) and single-use expiring reset tokens, `application/json` required on all `POST`s, and a trigger revoking unused reset tokens whenever a user is disabled. Production refuses a non-`https` reset URL off-machine.
- Client IP for rate limiting uses `AuthLocalSlice::trusted_proxies` (if set) -> `trust_forwarded_for` -> `AxumSlice`'s `ClientIp` -> peer.

## File Storage (`parton-files`)

Configure with `FilesSlice::from_env()` (reads `PARTON_S3_*` / `S3_*` at `LOAD`; `FilesSlice::new(config)` never reads env) and attach RLS policies via `parton_files::policies` in `AuthzFileSlice::base_policies`. Production refuses plain-`http` S3 endpoints off-machine.

- `GET /file.api/<id>`: Checks item `view` via RLS, streams object from private S3/RustFS bucket (`404` if unauthorized or missing).
- `POST /file.api`: `multipart/form-data` (`itemId`, `file`) with non-empty `GraphQL-Require-Preflight` or `X-Requested-With` header; checks item `edit` via RLS. Returns `{ id, uri }`.
- `DELETE /file.api/<id>`: Deletes row under RLS (`edit` permission) then deletes object.
- **Programmatic S3 access (`Store`)**:
  - `Store::presign_get_stable(key, &opts)` returns a stable presigned URL (timed on `Store`'s `Clock`) for 15 minutes (valid >= 45 min more) so polling UIs keep browser cache hits. Sign every link a screen lists or polls (thumbnails, previews, GraphQL `url` fields) this way; use per-call `Store::presign_get(key, expires_in, &opts)` only where the caller chooses an expiry (e.g. a one-off download link), since a fresh signature per response defeats the browser cache and refetches every image on each poll.
  - Standalone workers using `Store` should call `Store::check_bucket` or `Store::probe_bucket` at startup.
- **Testing fake**: Use `FilesSlice::memory()` / `Store::memory()` in unit/integration tests (signed presigned URLs verified by `Store::resolve_presigned`; never chosen by env or default).

## Email (`parton-email`)

```rust
let email = EmailSlice::from_env(); // reads PARTON_SMTP_* / PARTON_EMAIL_* (aliases SMTP_* / EMAIL_*) at LOAD
// Or explicit: EmailSlice::new().smtp(SmtpConfig::from_env()?).seed_dir("data/emails")
```

- **MJML templates**: Rendered with `mrml`; `{{ placeholder }}` values are always HTML-escaped (no raw/unescaped form, no template logic).
- **Seeding**: `<name>.json` (`subject`, `fields`, `template` MJML path, `type`, `attachments`). Never overwrites templates edited by an admin (`seeded_hash`).
- **Sending**: Call `EmailSlice::enqueue(&loaf, NewEmail { ... })`. Put sensitive values (like password reset links) in `NewEmail::secret` — they are never exposed as GraphQL fields and are cleared once sent or failed. Production refuses `PARTON_SMTP_SECURITY=none` off-machine.
- Delivery runs as `SendEmailWorkflow` (`parton.workflows` + `parton.email`), with a 5-minute `sweepEmails` schedule picking up unsent rows.
- **Testing fake**: Use `EmailSlice::fake()` (`RecordingMailer` via `.recording()`: `sent`, `sent_to`, `assert_sent`, `assert_sent_count`, `assert_nothing_sent`, `fail_next`, `reject_next`) plus `parton_email::deliver` / `send_queued` to exercise delivery without Temporal or SMTP.

## Items & CMS Pages (`parton-items`)

- Stores hierarchical items (`items`, `item_private_values`) with `ancestor_ids` for subtree RLS inheritance (`view`, `edit`, `view_private`).
- Exposes `getPage(uri: String!, levels: Int): GQLTJson` in every role's GraphQL schema (cached per site, uri, levels, caller memberships, and `authz_version`).
- Dynamic routes: set `"dynamic": true` in an item's `values` to match any sub-path, receiving the unmatched suffix in `rest`.
- `moveItem(id, parentId)`: Moves a subtree under RLS and syncs SpiceDB `parent` via `SyncStructureWorkflow`.
- Idempotent site sync at startup:
  ```rust
  parton_items::import_site_with(&db, &authz, &site_tree, ImportMode::Sync { remove_missing: false }).await?;
  ```

## Serving a Built Frontend (`parton-static`)

```rust
Jam::new("app")
    .slice(AxumSlice::bind(addr))
    .slice(StaticSlice::new("web/dist"))
```

- Serves `/assets/*` with `Cache-Control: public, max-age=31536000, immutable`, everything else `no-cache`.
- Falls back to `index.html` for extensionless `GET`/`HEAD` paths, **never** for `*.api`, the probes (`/startupz`, `/livez`, `/readyz`, `/healthz`), or `/metrics` (`DEFAULT_EXCLUDE`).

## CLI & Introspection (`parton-cli`)

Add `CliSlice::new()` to your `Jam` and use `parton_cli::main(jam)` in `fn main`. Slices register subcommands on `CLI_CONFIGURE` and handle them on `CLI_RUN` (`CliOutcome::Exit(code)`). Note that `CLI_RUN` runs after `INITIALIZE` without emitting `READY`; a `serve` subcommand calls `loaf.ready().await?` itself.

Built-in introspection commands (answered after parsing and **before `INITIALIZE`**, so nothing connects; these three subcommand names are reserved):
- `slices [--json]`: Loaded slices in dependency order plus any load failures (exit 1 on failure).
- `events [EVENT] [--json]`: Every event's handlers in execution order.
- `config show [SECTION] [--json]`: Every section's variables, values (secrets masked as `***`, URL credentials redacted), and source (default, `.env`, env, code, deprecated alias).
- `config check`: Lists every section error, load failure, production check refusal/warning for `PARTON_ENV`, deprecated aliases in use, and unknown `PARTON_*` variables (with closest-name suggestions); exits 1 on error or refusal.
- `config example`: Generates `.env.example` from section field metadata (commit `.env.example` and test it stays in sync). Its header names the program to rerun: the root command's name from `CliSlice::with_command` (the binary), else the jam's (`CliSlice::program`).

Use `CliSlice::section::<T>()` / `sections(..)` to list sections of optional slices your app may leave off, `KnownSection::of::<T>().process_only()` for process-only sections like `DdlConfig`, and `example_note` / `check_warning` for app notes. Only load `.env` (`Jam::dotenv_optional(".env")`) when the process sets `PARTON_ENV` to a non-production value (`local`, `staging`, `testing`).

## Deterministic Testing (`parton-clock` & `sandwich::testing`)

- **Time travel**: Inject `let fake = FakeClock::new(ts);` via `Jam::context(fake.clock())` and advance with `fake.travel(dur)` / `travel_to` / `freeze` / `resume` to test session TTL, idle timeout, login-flow expiry, reset-token expiry, rate-limit windows, signed Temporalize contexts, and presigned S3 URLs without sleeping.
- **Test harness**: Use `sandwich::testing::{run, start_fails, load_fails}` (dev-dependency) with `Jam::isolated_env().with_env("PARTON_ENV", "testing")` — never call `std::env::set_var` in tests.
- **Test-only hooks (crash/slow injection)**: Put them behind a cargo feature (e.g. `test-hooks`) that only the test dev-dependency enables (`my-app = { path = ".", features = ["test-hooks"] }`), and make it impossible to ship:
  - `#[cfg(all(feature = "test-hooks", not(debug_assertions)))] compile_error!(..);` so a release build with it does not compile;
  - the app's config refuses to start a build that has it (`cfg!(feature = "test-hooks")`) unless an explicit opt-in variable is set, which only the tests that spawn the binary set;
  - the hooks' variables (e.g. `APP_TEST_ABORT_AT=before-commit|after-commit`) are the only ones read from `std::env`, are never in `.env.example`, and have a unit test of the refusal.

## React Client (`@parton/ui`)

### Wire Contract

| Action | HTTP Request |
| --- | --- |
| Fetch role JTD 4.0 schema | `GET {host}gqljdt.api` (redirects to `/gqljdt.api/<roleHex>`) |
| GraphQL query / mutation | `POST {host}graphql.api` (`content-type: application/json`) |
| GraphQL multipart upload | `POST {host}graphql.api` (`multipart/form-data` + `GraphQL-Require-Preflight: 1`) |
| Local login | `POST {host}auth.api/login` (`{"username", "password"}` JSON) |
| Logout | `POST {host}auth.api/logout` (`{}` JSON; `GET` is `405`) |
| Forgot / reset password | `POST {host}auth.api/forgot-password`, `POST {host}auth.api/reset-password` (JSON) |
| OIDC login | Browser navigate to `{host}auth.api/login?return_to=<path>` |

Cross-origin frontends must pass `endpoint: { host: "https://api.example/", options: { credentials: "include" } }` and configure `CorsSlice::new().origin("https://app.example").credentials(true)` on the server.

### Core Hooks & Components

- `<BaseManager auth config={...} />`: Composes `PartonUIConfigManager`, `PartonRouter`, `AuthManager`, and `PartonRoutes`.
- `usePage()` / `<Placeholder name="main" />`: Reads normalized `getPage` data and renders sublayouts in `index` order.
- `useAuth()`: `user`, `login`, `logout`, `loginWithRedirect`, `logoutWithRedirect`.
- `useQuery` / `useMutation` / `useUpload`: React Query wrappers that clean GraphQL documents against the active role's JTD 4.0 schema before sending.
- `definePartonPlugin({ id, version, requires, locales, extensions })`: Contributes `layout`, `sublayout`, `slot`, `route`, `nav` (with `needs: (c) => c.has("...")`), `fieldControl`, and `provider` extensions. Build external runtime plugins with `partonPlugin()` from `@parton/ui/vite`.
- **Testing**: Wrap components in `<WithParton pages={...} user={...} auth config={...} graphql={...} />` from `@parton/ui/testing` for network-free Vitest tests.

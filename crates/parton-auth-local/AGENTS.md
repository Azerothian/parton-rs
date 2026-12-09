# AGENTS.md: parton-auth-local

Rules for `crates/parton-auth-local/`. They add to the workspace rules in the root `AGENTS.md`
(sandwich, slice dependencies, authorization, queues, startup DDL, clocks,
workflow replay, checks before handing back): read that file too.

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
- The reset page comes through the `AuthLocalConfig` section
  (`PARTON_RESET_URL`, alias `RESET_URL`): `AuthLocalSlice::new()` never
  reads or validates it, `AuthLocalSlice::from_env()` does, and
  `reset_url(..)` wins. A bad URL fails `from_env`'s load; errors and
  reports show the URL with any `user:pass@` redacted (`redact_url`). The startup check refuses, in
  production, a reset page that is not `https://` and leads off this
  machine. Keep `tests/config.rs`.

# AGENTS.md: parton-axum-oauth

Rules for `crates/parton-axum-oauth/`. They add to the workspace rules in the root `AGENTS.md`
(sandwich, slice dependencies, authorization, queues, startup DDL, clocks,
workflow replay, checks before handing back): read that file too.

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
- `parton-axum-oauth` never accepts `HS*` or `none` tokens (refused before
  a `BearerVerifier` sees them), never leaks why a token or a login failed
  to the client (not even the provider's `error` value on the callback; it
  is logged; an `error_formatter` gets only the generic `OAuthError`), and
  only redirects to on-site paths after login. Its tests run against the in-process fake provider in
  `tests/oauth.rs`; keep the forgery and bad-callback cases.
- Only `OAuthSlice::from_env` reads the `OidcConfig` section (at `LOAD`);
  `new(..)` and `with_resolver(..)` never read or validate the environment,
  so another tool's malformed `OIDC_*` value cannot fail their load. A
  `PARTON_*` name set to only whitespace is unset and the alias is read.
  Keep `new_never_reads_the_environment` and
  `whitespace_in_the_parton_name_falls_through_to_the_alias`.
- `OAuthSlice::from_env` takes the provider from the `OidcConfig` section
  (`PARTON_OIDC_ISSUER`, `PARTON_OIDC_CLIENT_ID`, `PARTON_OIDC_CLIENT_SECRET`
  as a `Secret`, `PARTON_OIDC_REDIRECT`; the `OIDC_*` names are aliases),
  settled at `LOAD`: a missing issuer or client id fails the load naming
  the variable, and `new(..)`, `client_secret(..)` and `login(..)` beat
  the variables. Its production checks refuse a plain `http` issuer or
  redirect URL off this machine and only warn about a browser login with
  no client secret (a public PKCE client is legitimate). Keep
  `tests/config.rs` (defaults, the names and aliases, the builder winning,
  missing and bad values failing the load, whitespace as unset, the secret
  never printed, each check refused in production and only a warning in
  `local`).

# AGENTS.md

Slice crates for sandwich-rs: `crates/parton-sea-orm`, `crates/parton-axum`,
`crates/parton-axum-oauth`, `crates/parton-temporal`, `crates/parton-gqlize`, and the `examples/todo-api`, `examples/greetings` and `examples/library-graphql` apps. See README.md for the design.

- sandwich is a git dependency pinned by `rev` in the workspace `Cargo.toml`.
  Bump it on purpose and re-run every test.
- Follow sandwich's rules: handlers take `self: Arc<Self>`; never hold a
  `std::sync::Mutex` guard across `.await` (`clippy::await_holding_lock` is
  denied); a bad slice must fail into `LoadReport::failures` or a returned
  `Error`, never panic.
- `parton-axum` and `parton-temporal` must stop taking work before any other
  slice's `SHUTDOWN` runs (the unshifted `axum:drain` / `temporal:drain`
  handlers). Keep the tests that prove it.
- Temporal workers are `!Send`: they run on `spawn_blocking` threads driven
  by `Handle::block_on`. Don't `tokio::spawn` them.
- Temporal server tests need `TEMPORAL_ADDRESS` / `TEMPORAL_NAMESPACE` and
  skip without them. Use a namespace of your own on a shared server, and
  delete it afterwards.
- Redis session tests need the `redis` feature and `REDIS_URL`, and skip
  without them. Use a throwaway Redis of your own, and remove it afterwards.
- Browser login keeps its state in the axum slice's tower-sessions
  `Session` (`parton.oauth.*` keys). Keep the session cookie `SameSite=Lax`
  by default (`Strict` breaks the provider's redirect back), the id change at
  login, and logout's `flush`.
- The slice crates don't depend on each other, except `parton-axum-oauth`,
  which extends the axum slice (`depends(AxumSlice)`, `HTTP_ROUTES`,
  `HttpError`), and `parton-gqlize`, which uses `parton-sea-orm` and serves
  through `parton-axum` (`GqlizeSlice`). Other cross-slice access over HTTP
  goes through `Inject<T: FromCall<()>>`.
- Slices only. The gqlize port lives in its own repositories, pinned by
  `rev` in the workspace `Cargo.toml`: github.com/Azerothian/gqlize-rs (the
  GraphQL projection: schema, executor, CLI, conformance goldens) and
  github.com/Azerothian/ormize-rs (the GraphQL-free model layer: registry,
  filters, reads, writes, permissions, scopes, RLS, hooks, CSV, the read
  cache). `parton-gqlize` is only the slice: entity registration, HTTP,
  uploads, GraphiQL, the websocket. Fix gqlize behaviour upstream, then bump
  the `rev`; nothing in `parton-sea-orm` depends on them.
- `GqlizeSlice` takes a `POST` only as `application/json`, or as
  `multipart/form-data` (uploads) with a non-empty `GraphQL-Require-Preflight`
  header: either other form is a cross-site request a page can forge. Its
  websocket refuses a browser `Origin` that is not the server's own or in
  `ws_origins`. Keep `tests/http_upload.rs` and `tests/ws.rs`.
- `parton-axum-oauth` never accepts `HS*` or `none` tokens, never leaks why
  a token failed to the client, and only redirects to on-site paths after
  login. Its tests run against the in-process fake provider in
  `tests/oauth.rs`; keep the forgery and bad-callback cases.
- Checks before handing back: `cargo fmt --all --check`,
  `cargo clippy --workspace --all-targets -- -D warnings` (and again with
  `--features parton-axum/redis,parton-axum-oauth/redis`),
  `cargo test --workspace`.

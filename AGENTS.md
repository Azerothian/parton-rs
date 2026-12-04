# AGENTS.md

Slice crates for sandwich-rs: `crates/parton-sea-orm`, `crates/parton-axum`,
`crates/parton-temporal`, and the `examples/todo-api` and `examples/greetings` apps. See README.md for the design.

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
- The slice crates don't depend on each other. Cross-slice access over
  HTTP goes through `Inject<T: FromCall<()>>`.
- Checks before handing back: `cargo fmt --all --check`,
  `cargo clippy --workspace --all-targets -- -D warnings`,
  `cargo test --workspace`.

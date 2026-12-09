# AGENTS.md: parton-temporal

Rules for `crates/parton-temporal/`. They add to the workspace rules in the root `AGENTS.md`
(sandwich, slice dependencies, authorization, queues, startup DDL, clocks,
workflow replay, checks before handing back): read that file too.

- `parton-axum` and `parton-temporal` must stop taking work before any other
  slice's `SHUTDOWN` runs (the unshifted `axum:drain` / `temporal:drain`
  handlers). Keep the tests that prove it.
- Temporal workers are `!Send`: they run on `spawn_blocking` threads driven
  by `Handle::block_on`. Don't `tokio::spawn` them.
- A schedule turned off is returned disabled (`ScheduleSpec::enabled(false)`
  / `ScheduleSpec::removed`) and deleted on start; keep the test that
  deletes it.

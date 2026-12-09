# AGENTS.md: parton-cli

Rules for `crates/parton-cli/`. They add to the workspace rules in the root `AGENTS.md`
(sandwich, slice dependencies, authorization, queues, startup DDL, clocks,
workflow replay, checks before handing back): read that file too.

- `parton-cli`'s `slices` / `events` introspection answers after parsing and
  before `initialize` (nothing connects), and a slice may not add those two
  names. Keep the `tests/cli.rs` cases (INITIALIZE never runs; a load
  failure is exit 1 for `slices` and an error for any other command).

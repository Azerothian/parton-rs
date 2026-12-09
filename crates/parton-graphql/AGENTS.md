# AGENTS.md: parton-graphql

Rules for `crates/parton-graphql/`. They add to the workspace rules in the root `AGENTS.md`
(sandwich, slice dependencies, authorization, queues, startup DDL, clocks,
workflow replay, checks before handing back): read that file too.

- `classMethods.User.getCurrentUser` is in every role's schema
  (`parton_data::with_current_user`, applied by `parton-graphql`): it
  answers only the caller's own user (no arguments; `null` for anonymous),
  and a role that may not read `User` gets nothing else of it. Keep the
  `parton-data` test and the `ui_live` login case.

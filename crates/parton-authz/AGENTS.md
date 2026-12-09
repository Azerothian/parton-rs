# AGENTS.md: parton-authz

Rules for `crates/parton-authz/`. They add to the workspace rules in the root `AGENTS.md`
(sandwich, slice dependencies, authorization, queues, startup DDL, clocks,
workflow replay, checks before handing back): read that file too.

- `AuthzFileSlice::new(file)` never reads the environment (an app that needs
  the file while building the jam reads it with `AuthzFile::from_env_or(&env,
  builtin)`);
  `AuthzFileSlice::from_env_or(builtin)` applies the file
  `PARTON_AUTHZ_FILE` (alias `AUTHZ_FILE`, the `AuthzConfig` section) names,
  else the built-in one, and a missing or bad file fails the load. Keep
  `tests/config.rs`.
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

# AGENTS.md: parton-temporalize

Rules for `crates/parton-temporalize/`. They add to the workspace rules in the root `AGENTS.md`
(sandwich, slice dependencies, authorization, queues, startup DDL, clocks,
workflow replay, checks before handing back): read that file too.

- `parton-temporalize` never trusts a context it did not sign: it verifies
  the HMAC and the signed expiry (`iat` / `exp`, 24 h by default), reloads
  the user (missing or disabled: refused) and rebuilds role and site through
  `CONTEXT_CREATE`; a refusal never says why. Keep the forged / tampered /
  expired / disabled cases in its tests. Activities are temporalize's
  per-model ones (`<model-service>.<op>`, each model on `parton.<Model>`);
  a request may leave out the model, never the signed context: Temporal
  headers (`Origin::headers`) are never read for it (keep the live
  per-model activity test). A named function (`TEMPORALIZE_FUNCTIONS`) is
  called only by the system or a role granted
  `function:<service>/<verb>#call` (the authorization file's
  `roles.<role>.functions`), and a refusal looks like an unknown function;
  `TEMPORALIZE_AFTER` names a caller only from what parton verified (keep
  the live function test).
- The context signing key is never empty: an empty or whitespace-only key
  fails `TemporalizeSlice`'s load in every environment and makes
  `ContextSigner::verify` refuse every context, and the slice contributes a
  `parton_config::check` refusing (in production) a key shorter than 32
  bytes or with whitespace at either end. Keep `tests/signing_key.rs`.

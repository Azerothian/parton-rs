# AGENTS.md: parton-cors

Rules for `crates/parton-cors/`. They add to the workspace rules in the root `AGENTS.md`
(sandwich, slice dependencies, authorization, queues, startup DDL, clocks,
workflow replay, checks before handing back): read that file too.

- Only `CorsSlice::from_env` reads `CorsConfig` (at `LOAD`); `new()` and
  `with_options` never read or validate the environment, so a
  `CORS_ORIGINS` set for something else allows nothing. Keep
  `new_never_reads_the_environment`.
- Credentials are never allowed with a wildcard (origin, method or header
  `*`): building the layer fails `start()` in every environment, and the
  slice's production check (`parton_config::check` from `LOAD`) refuses it
  in production however the origins and credentials were set (builder,
  `PARTON_CORS_ORIGINS` / `CORS_ORIGINS`, `PARTON_CORS_CREDENTIALS`). The
  settings are the `CorsConfig` section, read through the jam; the
  builder's origins replace the variable's list. Keep `tests/config.rs`
  (defaults, the names and the alias, the builder winning, bad values
  failing the load, whitespace as unset, the refusal in production and only
  a warning in `local`, the start failing either way) and `tests/cors.rs`.

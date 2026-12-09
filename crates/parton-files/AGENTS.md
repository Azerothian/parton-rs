# AGENTS.md: parton-files

Rules for `crates/parton-files/`. They add to the workspace rules in the root `AGENTS.md`
(sandwich, slice dependencies, authorization, queues, startup DDL, clocks,
workflow replay, checks before handing back): read that file too.

- Settings come through the `FilesConfig` section (`PARTON_S3_*`; the old
  `S3_*` names are aliases). `FilesSlice::new(config)` never reads the
  environment (nor do `with_store` / `memory()`; the slice does not declare
  the section, so they never validate it either); `FilesSlice::from_env()`
  does and fails the load naming the first required variable unset. Its startup check refuses, in production,
  a plain `http://` endpoint or public endpoint to a host off this machine.
  Keep `tests/config.rs` (defaults, canonical names, aliases, canonical
  beats alias, `new()` ignores the environment, required settings and bad
  values at load, whitespace as unset, the secret key never printed, the
  check refusing in production and only warning in `local`).
- Fakes for outside services (`EmailSlice::fake` / `RecordingMailer`,
  `Store::memory` / `FilesSlice::memory`) are for plain `cargo test` and
  never replace the live MailHog / RustFS tests; keep both. A fake is chosen
  only by an explicit builder call, never from an environment variable or a
  default, and goes through the same path as the real service (the recording
  mailer still renders, escapes and clears `secret` values; the memory
  store's presigned URLs are signed and refused when tampered, expired or
  used with another method). Keep `parton-email`'s `tests/fakes.rs` and
  `parton-files`' `tests/memory.rs`.

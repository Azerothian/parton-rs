# AGENTS.md: parton-email

Rules for `crates/parton-email/`. They add to the workspace rules in the root `AGENTS.md`
(sandwich, slice dependencies, authorization, queues, startup DDL, clocks,
workflow replay, checks before handing back): read that file too.

- Settings come through the `EmailConfig` section (`PARTON_SMTP_*`,
  `PARTON_EMAIL_FROM`, `PARTON_EMAIL_TEMPLATES`; the old names without
  `PARTON_` are aliases). `EmailSlice::new()` never reads the environment
  (an app with `SMTP_HOST` set for something else must not start sending);
  `EmailSlice::from_env()` does (the slice does not declare the section, so
  `new()` never validates it either), and builder calls on top win. Its startup
  check refuses, in production, SMTP without TLS to a host off this
  machine. Keep `tests/config.rs` (defaults, canonical names, aliases,
  canonical beats alias, builder wins, `new()` ignores the environment, bad
  values at load, whitespace as unset, the password never printed, the
  check refusing in production and only warning in `local`).
- `parton-email` renders MJML first and HTML-escapes every value into the
  HTML (no raw form, no logic in templates); `NewEmail::secret` values are
  never exposed as fields and are cleared once the email is sent or failed.
  Seeding never overwrites an admin's edit (`seeded_hash`): only missing
  templates and ones unedited since their last seed are written.
  MailHog tests (`MAILHOG_SMTP`, `MAILHOG_API`) use a MailHog of your own,
  bound to 127.0.0.1 and removed afterwards; never the foundation's.
- Fakes for outside services (`EmailSlice::fake` / `RecordingMailer`,
  `Store::memory` / `FilesSlice::memory`) are for plain `cargo test` and
  never replace the live MailHog / RustFS tests; keep both. A fake is chosen
  only by an explicit builder call, never from an environment variable or a
  default, and goes through the same path as the real service (the recording
  mailer still renders, escapes and clears `secret` values; the memory
  store's presigned URLs are signed and refused when tampered, expired or
  used with another method). Keep `parton-email`'s `tests/fakes.rs` and
  `parton-files`' `tests/memory.rs`.

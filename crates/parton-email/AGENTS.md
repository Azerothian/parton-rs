# AGENTS.md: parton-email

Rules for `crates/parton-email/`. They add to the workspace rules in the root `AGENTS.md`
(sandwich, slice dependencies, authorization, queues, startup DDL, clocks,
workflow replay, checks before handing back): read that file too.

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

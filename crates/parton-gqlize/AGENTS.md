# AGENTS.md: parton-gqlize

Rules for `crates/parton-gqlize/`. They add to the workspace rules in the root `AGENTS.md`
(sandwich, slice dependencies, authorization, queues, startup DDL, clocks,
workflow replay, checks before handing back): read that file too.

- `GqlizeSlice` takes a `POST` only as `application/json`, or as
  `multipart/form-data` (uploads) with a non-empty preflight header
  (`GraphQL-Require-Preflight`, `Apollo-Require-Preflight` or
  `X-Apollo-Operation-Name`): any other form is a cross-site request a page
  can forge. `POST /file.api` likewise needs a non-empty
  `GraphQL-Require-Preflight` or `X-Requested-With`. Its websocket refuses a
  browser `Origin` that is not the server's own or in `ws_origins`. Keep
  `tests/http_upload.rs` and `tests/ws.rs`.

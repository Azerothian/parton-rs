# AGENTS.md: parton-axum

Rules for `crates/parton-axum/`. They add to the workspace rules in the root `AGENTS.md`
(sandwich, slice dependencies, authorization, queues, startup DDL, clocks,
workflow replay, checks before handing back): read that file too.

- `parton-axum` and `parton-temporal` must stop taking work before any other
  slice's `SHUTDOWN` runs (the unshifted `axum:drain` / `temporal:drain`
  handlers). Keep the tests that prove it.
- The exception is opt-in per instance: `serve_from_initialize` serves
  from the slice's own `INITIALIZE`, `drain_last` pushes its drain to the
  end of `SHUTDOWN` (`probe_server` sets both), for probe ports whose
  routes rely on no other slice. Defaults stay unchanged. Keep
  `tests/probe_server.rs` (answering while another slice's `INITIALIZE`
  is held; answering while another slice's `SHUTDOWN` is held and still
  serving when a slice later in reverse order shuts down, then stopped).
- `parton-axum` serves through its own accept loop (`src/server.rs`): a
  connection limit (`max_connections`, `PARTON_HTTP_MAX_CONNECTIONS`, 8192;
  at the limit new connections wait), an idle timeout for connections with
  no request in flight (`idle_timeout`, `PARTON_HTTP_IDLE_TIMEOUT`, 75 s)
  that never cuts a running request, an event stream or an upgraded
  websocket, and `503` for requests still running at `shutdown_timeout`
  (then `DRAIN_GRACE`, then the rest is closed). An upgraded connection
  keeps its slot until it closes and is closed when the drain ends (the
  slot and the cut travel in the socket, `Socket`, which wakes reads and
  writes separately and counts a server gone without a cut as cut); an
  h2c websocket waits out the timeout instead (documented). A builder
  limit out of range fails `start()`, naming the builder method; a variable
  out of range (or not a number) fails the load (`AxumConfig`,
  `LoadError::Section`), naming the variable. The client address is the
  axum slice's `ClientIp`, taken from `X-Forwarded-For` only when the peer
  is in `trusted_proxies` (`PARTON_TRUSTED_PROXIES`, else
  `TRUSTED_PROXIES`); slices read it rather than parsing the header
  (auth-local's own `trusted_proxies` / `trust_forwarded_for` still win
  when set); an `X-Forwarded-For` line that is not text is read as bytes,
  never dropped (that would make a trusted proxy the client). Keep
  `tests/hardening.rs` (spoofed header from an untrusted peer ignored, a
  non-text line, limit, a websocket holding its slot and closed at the
  drain, a raw upgrade split across two tasks woken in both directions, idle timeout leaving running requests, SSE and websockets alone
  with the connection still reusable, 503 at the drain deadline with
  `axum:drain` first, limits out of range failing start) and `server.rs`'s
  test that a dropped cut sender closes sockets.
- The drain-deadline `503` is sent by the server, outside the router: it
  goes through the app's `drain_response` when set, else the
  `error_formatter` (an `ErrorInfo`, code `unavailable`), else plain
  text, always with `Connection: close`. Keep hardening.rs's
  `the_drain_deadline_answer_uses_the_apps_error_shape`.
- The slice's settings are a sandwich config section (`AxumConfig`:
  `PARTON_TRUSTED_PROXIES` alias `TRUSTED_PROXIES`, `PARTON_HTTP_*`,
  `PARTON_REDIS_URL` alias `REDIS_URL`, a `Secret`), read through the jam,
  never `std::env`; `sessions_from_env` picks its store at `INITIALIZE`
  from it. Its production checks (`parton_config::check` from `LOAD`)
  refuse a session cookie that is not `Secure` (when the slice knows it:
  `SessionCookie`, `sessions`, `redis_sessions`) and a `/0` trusted proxy
  block, and only warn about sessions in memory. Keep `tests/config.rs`
  (defaults, the `PARTON_*` names, aliases and the canonical name winning,
  the builder winning, bad values failing the load, whitespace as unset,
  the Redis URL never printed, each check refused in production and only a
  warning in `local`).
- Two opt-outs for an app that configures the server itself:
  `config_checks(false)` contributes no `parton_config::check` (values that
  don't parse still fail the load), and `parton_names_only()` declares
  `AxumPartonConfig` instead of `AxumConfig`, so `ADDR`, `TRUSTED_PROXIES`
  and `REDIS_URL` are neither read nor checked. Defaults are unchanged.
  Keep `tests/config.rs`'s `config_checks_off_contributes_none_and_starts_in_production`
  and `parton_names_only_ignores_the_generic_names`.
- The trusted-proxy check refuses blocks that *together* cover every IPv4
  or IPv6 address (not only a `/0`: two `/1`s too) and warns on any block
  broader than a `/8` (IPv4) or `/16` (IPv6). Every app using `AxumSlice`
  enforces the app-level production checks (the slice contributes one), so
  `PARTON_ENV` unset is production. Keep `client.rs`'s `cover_tests` and
  `blocks_that_together_cover_every_address_are_refused_and_broad_ones_warned`.
- `AxumSlice::from_env` takes its listen address from `AxumConfig`
  (`PARTON_ADDR` alias `ADDR`, default `0.0.0.0:3000`; not `host:port`
  fails the load); `bind(..)` reads nothing.
- Redis session tests need the `redis` feature and `REDIS_URL`, and skip
  without them. Use a throwaway Redis of your own, and remove it afterwards.

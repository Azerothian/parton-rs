# AGENTS.md: parton-spicedb

Rules for `crates/parton-spicedb/`. They add to the workspace rules in the root `AGENTS.md`
(sandwich, slice dependencies, authorization, queues, startup DDL, clocks,
workflow replay, checks before handing back): read that file too.

- The SpiceDB client (`AuthzOptions`) has connect and per-call timeouts
  (not on Watch), keepalive while calls are open (never idle pings: gRPC
  servers drop such connections) and retries of `UNAVAILABLE` /
  `CANCELLED` within the call's deadline; keep `tests/connection.rs` (hung
  server, and the stack run's pause / restart of a SpiceDB of its own).

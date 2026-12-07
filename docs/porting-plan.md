# Porting parton (TypeScript) to parton-rs slice crates

Source: [Azerothian/parton](https://github.com/Azerothian/parton),
`packages/core/src/modules`. Every TS module is already a sandwich slice; each
becomes a slice crate here (or a slice struct inside one, for the tiny ones).
`packages/ui` is a client: it is not ported to Rust but moved here as
`packages/ui` (TypeScript, `@parton/ui`), and the server keeps its wire
format (docs/specifications.md §31).

## Decisions

- **Wire compatible with `@parton/ui`:** `/graphql.api` (the caller's role
  picks the schema), `/auth.api/login`, `/auth.api/logout`,
  `/gqljdt.api` → `/gqljdt.api/<roleHex>` (`roleHex` = hex of the role id's
  decimal string).
- **JTD 4.0** output (graphql-jtd-rs as is); `@parton/ui` moves to
  graphql-jtd 4 (done: `packages/ui` reads 4.0 documents only).
- **New databases only.** Table names, token storage and the event log are
  designed fresh; no compatibility with existing parton Postgres data.
- **Tiny modules are slices inside `parton-data`:** `RoleUpsertSlice`,
  `FieldHashSlice`.
- `docs/modules/*.md` in the TS repo describes things that don't exist; port
  from the code.

## Authorization: SpiceDB is the source, Postgres RLS enforces

Supersedes the role documents of phase 1 (removed in round 4).

- **SpiceDB owns grants**: who may do what (`viewer`, `editor`, role
  `member`, site `admin`). Role assignments are SpiceDB relationships.
- **Postgres RLS is the enforcement.** Policies can't call SpiceDB, so a
  materializer slice follows SpiceDB's `Watch` stream into
  `authz_member(set_id, user_id)` (each subject set's users, flattened) and
  `authz_grant(resource_type, resource_id, permission, set_id)` (which sets
  grant a permission on an object), with a revision checkpoint and one
  instance at a time (a lease row in `authz_checkpoint`). Arrows become set
  references, so a site-wide change does not fan out to every row.
- **RLS-enforced permissions use unions, arrows, wildcards and nested
  sets only** (no `&`, `-` or caveats).
- **Policies are generated** from a mapping (definition → table, permission →
  `SELECT`/`INSERT`/`UPDATE`/`DELETE`) through ormize's `ModelOptions.rls`.
- Requests run as a non-owner role under `FORCE ROW LEVEL SECURITY` with
  `app.user_id` / `app.site_id` / `app.role_id` set per transaction (ormize
  `RlsConfig` from `PartonContext`), every request, whenever an app role is
  configured; the system override runs as the connecting owner (`BYPASSRLS`),
  spelled out in code as `SystemDb`. Tables without row grants of their own
  (the core models) are gated by the caller's role's model grants
  (`model:<Name>#query` / `#mutate`, materialized like any grant). Only the
  materializer and provisional writes touch `authz_*`.
- **Structure is owned by the row, grants by SpiceDB.** Structural
  relations (`parent`, `site`) change with the row and are copied to SpiceDB
  by a workflow started inside the row's transaction (`syncStructureWorkflow`:
  it locks the row and copies what committed, retried by Temporal); grants are
  written to SpiceDB and copied back. There is no outbox table.
- Hierarchies (`parent->view`): only direct grants are materialized; the
  policy checks grants on `ancestor_ids || id`, so subtree changes touch a
  few rows and new children are visible at once.
- **Read-your-writes: provisional rows.** A grant workflow writes the
  `authz_*` rows a change implies, marked `provisional` with the time, before
  writing SpiceDB (retried by Temporal); the materializer confirms them from
  the change stream, and drops those SpiceDB never confirms after a TTL.
  Revocations fail closed: the user leaves every set reachable from the
  revoked one (on Postgres precisely, following the materialized grants;
  see docs/specifications.md, "Provisional rows"), and the materializer
  restores what SpiceDB still grants.

### Decisions (round 3)

- **One role per user per site** (that role picks the schema and
  `/gqljdt.api/<roleHex>`); **sites are mapped to roles**: users are
  global, a site's roles say who gets in. Role membership per site lives in
  SpiceDB.
- **Per-role GraphQL schemas stay**; what each role sees is derived from
  SpiceDB at startup and rebuilt when SpiceDB's `model` / `model_field`
  relationships change.
- **Grants are managed through system-only GraphQL mutations.**
- **Postgres only** for anything under authz.
- **Auth is `parton-axum-oauth` only** (prefix `/auth.api`); no local,
  bearer or JWT-signing crates. (Superseded: `@parton/ui` now calls
  `POST /auth.api/login`, `GET /auth.api/logout` and
  `/auth.api/forgot-password` / `reset-password` for local login, which
  `parton-auth-local` serves, reads the user from `getCurrentUser`, and
  sends the browser to the OIDC login.)
- **Cron is Temporal schedules** through `parton-temporal`; no `parton-cron`.
- **Port temporalize** (gqlize's `packages/temporalize`: Temporal
  activities, workflows and per-model queues generated from ormize).
- **temporalize-rs** (github.com/Azerothian/temporalize-rs, pinned by rev):
  `Temporalize` runs every op in-process over ormize (guards, scopes, RLS,
  projection); the `temporal` feature adds per-model activities
  `<model-service>.<op>` (`user.count`, `site-role.findAll`; registered at
  run time for the models a worker's queue hosts; the request may leave the
  model out), the TS-named generic workflows, `register` and
  `TemporalizeClient`, plus `ModelProxy` for app workflows and request
  hooks (`Options::validate`, with the call's `Origin`).
- **`parton-temporalize`**: models from `DATA_MODELS`, a queue per model
  (`parton.<Model>`) and one workflow queue (`parton.workflows`), named
  functions granted by SpiceDB (`function#call`) and after-call hooks,
  signed contexts (HMAC; only user id, host, system),
  rebuilt on the worker from the database, then the `TEMPORALIZE_REQUEST`
  waterfall. gqlize and temporalize are pinned by `rev` on one ormize rev
  (see the workspace `Cargo.toml`).
- **Core mutation logic runs as Temporal workflows** (row write with
  provisional authz rows, then SpiceDB, as durable steps).

### Items

- Items are rows: `items(id, site_id, parent_id, ancestor_ids, path,
  name, type, template_id, index, values)`, `path` unique per site;
  `private` template fields in `item_private_values` (own policy on
  `view_private`).
- SpiceDB `item { site, parent, viewer, editor, private_viewer; view, edit,
  view_private }`. Files are their item's: the `files` rows carry the item's
  `ancestor_ids` and the item's policies apply (no `file` definition).
- **All glob sets are subtree shaped**: `{r: true, paths: ["/news/**"]}`
  becomes a `viewer` grant on the `/news` folder; import rejects anything
  else.
- The per-SiteRole `cacheDoc` is replaced by a cache keyed by the caller's
  set memberships (from `authz_member`) and the materialized grants' version
  (`authz_version`), and indexed reads under RLS.

## Module → crate

| TS module | Crate / slice | Notes |
| --- | --- | --- |
| `system.ts` (cls sessions) | sandwich `Jam`/`Loaf` | context passed explicitly (`PartonContext`), no cls |
| `core` | `parton-core` | `RoleRef`, `PartonContext`, `CONTEXT_CREATE`, `ROLES`; no database |
| `http`, `express` | `parton-axum` | done |
| `cors` | `parton-cors` | `CorsLayer` on `HTTP_LAYERS`, `CORS_CONFIGURE` |
| `data` | `parton-data` (`DataSlice`) | Site, SiteRole, Role, User, Config; `DATA_MODELS` waterfall; site/role context; RLS helpers |
| `utils/role-upsert` | `parton-data::RoleUpsertSlice` | seeds roles on `DB_READY` |
| `utils/field-hash` | `parton-data::FieldHashSlice` | `beforeValidate` hook: `doc` → `docHash` |
| `data/event-logs` | `parton-event-log` | Postgres append-only `<table>_log` + triggers |
| `migration` | `parton-migrate` | over ormize's adapter interface, before every other `DB_READY` handler |
| `yoga` | `parton-gqlize` (per-role executors) | one executor per role from `ROLES`, picked by the request's role |
| `gqljdt` | `parton-gqljdt` | graphql-jtd-rs over gqlize's SDL, per role, JSON or CBOR |
| `auth`, `auth-jwt`, `auth-local`, `auth-bearer` | `parton-axum-oauth` | OIDC only, at `/auth.api`; user provisioning on `OAUTH_LOGIN` (a workflow) |
| `items` (+ `import-site`) | `parton-items` | item rows under RLS, SpiceDB folder grants, membership-keyed cache, `getPage` |
| `cron` | `parton-temporal` schedules | no crate; Temporal schedules |
| `healthz` | `parton-healthz` | `HEALTHZ_CHECK`, own port |
| `metrics` | `parton-metrics` | prometheus, `/metrics` |
| `cli` | `parton-cli` | clap + `CLI_CONFIGURE` |

Not ported (dead or broken): `src/index.ts`, `cache/redis.ts`,
`utils/cache.ts`, `items/logic/role.ts`, `layout-gen.ts`, `generate-types`,
the `EventLog` model, `HookDefinitions`, `@graphql-tools/stitch`,
`express-data-transaction`, the `?jwt=` query token.

TS bugs fixed rather than copied: event-logs rejects every non-system save
(`event-logs.ts:347`); log table shape differs by boot mode; inverted cron
healthz; healthz shutdown key undefined; auth-jwt passes the jwks object as a
URL, refetches per request, ignores `kid`; auth-local leaks raw errors;
migrator ordered before `data` but needs it; `data`'s context create
overwrites an explicit role; `mutationClassMethods` checks `d` instead of `w`.

## Status

Done (each with tests; stack tests run with `test-support/spicedb-stack.sh`):

- `parton-core`, `parton-data` (+ `RoleUpsertSlice`, `FieldHashSlice`, RLS
  helpers: `rls_config`, `request_txn`, `SystemDb`, `RoleResolver`).
- temporalize-rs, `parton-temporalize`.
- `parton-spicedb`: client, typed schema, materializer (change stream,
  lease, rebuild, provisional rows, sweep), RLS policy DDL, `SpiceDbRoles`
  (one role per user per site via `site_role:<id>#member`).
- `parton-workflows`: grant, assign role, provision user (`OAUTH_LOGIN`),
  system-only.
- `parton-gqlize` (deferred models, variants per role, batching),
  `parton-graphql` (`/graphql.api`, SpiceDB model visibility, context layer,
  admin mutations, `GRAPHQL_OPTIONS`), `parton-gqljdt`.
- `parton-items` (rows, import, getPage, private values, cache),
  `parton-event-log`.
- `parton-cors`, `parton-healthz`, `parton-metrics`, `parton-migrate`,
  `parton-cli`, Temporal schedules in `parton-temporal`.
- `examples/parton-server`.

- Round 4: no role documents (SpiceDB as ormize's permission plugin
  everywhere); workflow injection as an ormize mutation plugin (upstream:
  `ormize::plugin::MutationPlugin`, `ScopeCx::direct`; temporalize's
  `mutate` op); `parton-migrate` over ormize's adapter interface;
  `parton-files` on RustFS.

- Round 5: field-level visibility from SpiceDB (`model_field:<M>/<f>#hide`
  / `#readonly`); CSV uploads go through the mutation plugin
  (`MutationPlugin::csv`, temporalize's `csv` op / `csvWorkflow`; a
  multi-model import touching a claimed model is refused); items: subtree
  moves (`move_item` / `moveItem`, under RLS) and dynamic web paths.

- Round 6 (gap fixes): every GraphQL and temporalize request under RLS
  (an `RlsConfig` is always set; core
  tables gated by the role's model grants through `parton_role_can`);
  schemas and temporalize permissions rebuilt when SpiceDB changes; the
  admin `grant` / `assignRole` limited (allowlist; role membership and site
  admins on managed sites); the items cache keyed by the grants' version;
  `moveItem`'s SpiceDB parent copied by a workflow; signed contexts expire;
  `DELETE /file.api/<id>`; `parton-server` ordering and optional files.

- Round 8 (`snp-support`, for the SNP port): `parton-authz` (the
  authorization as one YAML file; conditional, foreign-key and two-hop row
  policies; relationships copied from rows, which follow their rows at run
  time through row triggers and a queue the slice drains);
  `parton-auth-local` (local login into the OIDC session, forgot / reset
  password, `setPassword`, legacy bcrypt rehash) and `parton-email`
  (templates, queue, `sendEmail` workflow); `parton-files` presigning and
  streaming; `DataSlice::core_model`; `@parton/ui` moved into
  `packages/ui` and tested live against parton-server's slices (local
  login included); `classMethods.User.getCurrentUser` in every role's
  schema; upstream moved onto the PostGIS revs.

Not done / deliberately different:

- A multi-model CSV import (`csvImport`) into a model whose writes run as
  workflows is refused rather than handed off (its cross-file references
  can't travel).
- Upstream: parton-rs pins the `postgis` branches of ormize-rs
  (`760ad2c`), gqlize-rs (`1183772`) and temporalize-rs (`6d617f5`), and
  graphql-jtd-rs `7c238e7` (0.3.0), until they merge.
- Round 7: on those revs upstream opens the RLS transaction from the config
  alone and reports only the rows the database wrote, so parton no longer
  marks every model RLS-enabled; graphql-jtd validates each role's SDL.
- Upstream: ormize has no Postgres schema-name option.

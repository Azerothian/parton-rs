# Authorization, SpiceDB & Postgres RLS

## How Authorization Works End-to-End

1. **Source of truth**: SpiceDB stores relationships (`role`, `site`, `site_role`, `model`, `model_field`, `function`, `item`, and any custom domain types).
2. **Schema visibility**: `SpiceDbPermission` / `SpiceDbPermissions` (ormize permission plugins) project SpiceDB `model:<Name>#query` / `#mutate` and `model_field:<Model>/<field>#hide` / `#readonly` into each role's GraphQL schema and temporalize engine. Schemas rebuild automatically via `ChangeWatcher` when SpiceDB changes.
3. **Row enforcement**: `MaterializerSlice` tails SpiceDB's watch stream into Postgres tables (`authz_grant` and `authz_member`). Every non-system request runs inside a transaction with `SET LOCAL ROLE parton_app` and session variables `app.user_id`, `app.site_id`, `app.role_id`. Postgres RLS policies filter/check rows against `authz_grant` / `authz_member`.
4. **Read-your-writes**: Core grant mutations (`parton-workflows`) write provisional rows into Postgres first, then write SpiceDB (retried by Temporal). Removals fail closed and apply before additions. The materializer confirms them once SpiceDB's stream catches up.
5. **Immediate role changes**: Writers of `site_role#member` call `parton_spicedb::record_role_writes` (stored in `authz_role_token`). `SpiceDbRoles` reads at least that ZedToken so the next request never sees a stale role.

## Complete `authz.yaml` Reference (`parton-authz`)

`AuthzFile` validates syntax, references, models, fields, functions, tables, columns, and SpiceDB schema before writing anything. Re-applying an unchanged file is a no-op, and only relationships recorded in `authz_file_owned` (plus copy-owned relations) are ever removed.

```yaml
sites:
  main:
    display_name: Main Site
    default: true
    hostnames: [app.example.com, localhost]

roles:
  admin:
    enabled: true
    models:
      "*": [query, mutate] # Note: Role, Site, SiteRole get query only
    functions: ["*"]
  client:
    models:
      Location: [query]
      Document: [query, mutate]
    fields:
      User.email: [hide]
      Location.state: [readonly]
    items:
      - site: main          # optional if role maps to only one site
        path: /portal/**    # must be a subtree: /x, /x/**, or /**
        grant: [viewer]     # viewer, editor, private_viewer
    functions:
      - documents.publish
  public:
    models:
      Site: [query]

site_roles:
  - { site: main, role: public, default: true }
  - { site: main, role: client }
  - { site: main, role: admin }

# Merged with slices' SPICEDB_SCHEMA definitions
definitions:
  platform:
    relations:
      staff: [role#member]
  client:
    relations:
      platform: [platform]
      member: [user]
    permissions:
      staff: [platform->staff]
      view: [staff]
      view_published: [member, view]
    # hierarchy: parent  # optional, for tables with ancestor_ids

# Static SpiceDB relationships (role, site, site_role use names: site_role:<site>/<role>)
relationships:
  - platform:main#staff@role:admin#member

# Mirror Postgres tables into SpiceDB relations at run time (via row triggers + CopyFollower)
copies:
  - table: user_clients
    resource: client
    column: client_id          # default: id
    relation: member
    subject: user
    subject_column: user_id    # use subject_column OR subject_id
    # subject_relation: member # optional, for subject sets (e.g. role#member)
    # filter: "active = true"  # optional trusted SQL filter
  - table: clients
    resource: client
    relation: platform
    subject: platform
    subject_id: main

# Extra permissions to materialize beyond those referenced by policies
materialize:
  client: [staff]

# Row-level security policies per table
policies:
  locations:
    resource: client
    foreign_key: client_id     # checks inserts against client_id too
    # id_column: id            # default id (or use foreign_key)
    # ancestors: ancestor_ids  # for hierarchical tables
    select:
      - view
      - permission: view_published
        when: "state <> 'Hidden'"   # trusted SQL, AND-ed with permission
    insert: [view]
    update:
      - permission: view
        on: platform           # optional: check a permission on another resource type
        id: main               # fixed object id (or `column: platform_id`)
    delete: [view]
    # insert_check: "true"     # optional trusted SQL replacing insert checks
```

### Important `authz.yaml` Rules

- **System models (`Role`, `Site`, `SiteRole`)**: Never grant `mutate` by name (it is a validation error). Wildcard `"*"` grants them `query` only. Assign user roles with `assignRole`, not direct writes.
- **Default role item grants**: For a site's default role (anonymous visitors and unassigned users), item grants are written to `user:*` automatically so anonymous callers can see public pages.
- **Trusted SQL**: `when`, `filter`, and `insert_check` are trusted deployment SQL — never interpolate user/request input into them.
- **Wiring in Rust**:
  ```rust
  // Reads PARTON_AUTHZ_FILE (alias AUTHZ_FILE) if set, otherwise uses built-in YAML:
  let authz = AuthzFile::from_env_or(&env, include_str!("../authz.yaml")).map_err(Error::handler)?;
  Jam::new("app")
      .slice(authz.materialize(MaterializerSlice::new().materialize("item", &MATERIALIZE)))
      .slice(AuthzFileSlice::new(authz).base_policies(|p| {
          parton_files::policies(parton_items::policies(p))
      }))
  ```
  (`AuthzFileSlice::from_env_or(builtin_yaml)` is also available when you do not need the parsed file before `LOAD`.)
- **CLI dry-run / apply**: With `CliSlice`, `AuthzFileSlice` adds `authz apply [--dry-run]`.

## Direct SQL Under RLS (`request_txn` vs `SystemDb`)

GraphQL (`parton-graphql`) and temporalize (`parton-temporalize`) open RLS transactions automatically. For custom Axum handlers or slice code querying SeaORM directly:

```rust
use parton_core::PartonContext;
use parton_data::{request_txn, SystemDb, APP_ROLE};

// Request-scoped query (enforces Postgres RLS as `parton_app`)
async fn list_for_caller(ctx: &PartonContext, db: &DatabaseConnection) -> Result<Vec<Model>, DbErr> {
    let txn = request_txn(db, ctx, APP_ROLE).await?;
    let rows = my_entity::Entity::find().all(&txn).await?;
    txn.commit().await?;
    Ok(rows)
}

// System-only query (explicitly bypasses RLS via `SystemDb` extractor)
async fn internal_job(db: SystemDb) -> Result<(), Error> {
    let _rows = my_entity::Entity::find().all(&*db).await.handler_err()?;
    Ok(())
}
```

- `request_txn` refuses non-Postgres backends for non-system callers (fail-closed).
- For GraphQL extension resolvers that receive context JSON, use `request_txn_json`.

## Row-Owned Role Membership (Optional Alternative to SpiceDB Roles)

If role changes must take effect atomically on Postgres commit regardless of SpiceDB latency/availability, use `parton_spicedb::membership`:

1. Create the membership table using `RoleMembership::default().ddl()` (default table `user_site_roles (user_id, site_id, site_role_id)`), in a migration of its own.
2. Add the copy that `RoleMembership::copy()` describes to your `authz.yaml` `copies:` (mirrors rows into `site_role#member`; copy trigger revokes removals in the writing transaction and holds them revoked in `authz_copy_pending` until SpiceDB confirms):
   ```yaml
   copies:
     - { table: user_site_roles, resource: site_role, column: site_role_id, relation: member, subject: user, subject_column: user_id }
   ```
3. Configure `DataSlice::new().role_resolver(Arc::new(RowRoles::default()))` (or `RowRoles(membership)` for a custom table: build one `RoleMembership` in one helper and pass it everywhere).
4. Add `RoleMembershipSlice::default()` to the `Jam`. (`assignRole` writes the table row; `grant` refuses direct `site_role#member` writes.)
5. Give the table row policies in `policies:` (e.g. `resource: site`, `foreign_key: site_id`, every action on `manage`), so request writers are decided by SpiceDB permissions, never by role name.

Rules once membership is row-owned:

- **The row is the role.** Write roles only with `RoleMembership::assign(&txn, user, site, Some(site_role) | None)` in the writer's own transaction (a request as the caller under RLS; a CLI/seed/migration as the system), together with the rest of that write. Read with `RoleMembership::site_role_of`.
- **Lock the user row first** (`SELECT id FROM users WHERE id = $1 FOR UPDATE` in the same transaction, under RLS: only callers that may update the user get the lock), so concurrent edits of one user's details and role serialize and none is lost.
- **Never write `site_role#member` to SpiceDB** yourself (the copy owns it and removes anything else), and never record a ZedToken for it (`record_role_writes` is for SpiceDB-owned membership).
- **Never wait a role change out** (no polling SpiceDB or the resolver): the gate, the per-role schema and RLS have the new role from the commit. "Does the caller manage this site?" is asked in the same transaction as the caller (the table's own `parton_can` policy) or with `parton_graphql::manages`, both from committed rows.
- Keep stack tests for: a demotion with SpiceDB behind (copy sync held) and with SpiceDB down, concurrent writes of one user, and a refused self-promotion.

## Admin GraphQL Mutations (`grant` and `assignRole`)

Roles listed in `GraphqlOptions::admin_roles` receive:
- `grant(changes: ...)`: Only allows relations listed in `GraphqlOptions::grantable` (defaults: model, field, and item grants), plus `site_role:<id>#member` and `site:<id>#admin` **only on sites the caller can `manage`**. Never grants `mutate` on `SYSTEM_MODELS`.
- `assignRole(userId, siteId, roleId)`: Allowed only on sites the caller can `manage`.

## Lock-Safe Startup DDL (`StartupDdl` & `ddl::run_at_start`)

If your slice creates triggers, functions, indexes, or policies on tables used by live requests during startup, wrap the SQL in `parton_sea_orm::ddl::StartupDdl` (or `ddl::run_at_start` for DDL that is not a set of catalog objects, such as row policies or dropping an obsolete copy trigger):

```rust
use parton_sea_orm::ddl::{DdlClass, DdlObject, StartupDdl};

StartupDdl::new(
    "my-slice:audit-trigger",
    sql,
    vec![
        DdlObject::function("my_trigger_fn()"),
        DdlObject::trigger("my_table", "my_trigger"),
    ],
)
.version(1)                      // monotonic; bump only with SQL changes
.compatible_from(1)              // minimum compatible older build version
.class(DdlClass::Maintenance)    // or DdlClass::Security (default, fails closed)
.ensure_at_start(&db)
.await?;
```

- **Per-part catalog check (Postgres 14+)**: Each part is current by its own SQL digest plus a fingerprint of each object's definition, trigger enabled state, **expected owner**, and **exact expected grants** (revoking out-of-band grants). Unchanged parts take **zero table locks**; triggers use `CREATE OR REPLACE TRIGGER` (Postgres 14+; constraint triggers excepted).
- **Monotonic versioning**: A build never installs over a newer version (security DDL refuses startup when incompatible; set `PARTON_DDL_ALLOW_DOWNGRADE=1` for an explicit rollback). Configuration-driven DDL (row policies, copy triggers) has no version — the last writer wins.
- **Security DDL (default)**: Retries part-by-part under a 500 ms `SET LOCAL lock_timeout` with jittered backoff (pauses >= lock timeout) up to `PARTON_DDL_DEADLINE` (default 30s), then fails startup so the process never runs against stale security triggers. Set `PARTON_DDL_ALLOW_STALE=1` to start degraded (`/readyz` -> 503, `/healthz` -> 500, and Temporal workers held on `temporal:hold`, observable via `parton_temporal_workers_running`) while retrying in the background (an incompatible newer version keeps the process held; held workers that fail to start exit with code 1).
- **Maintenance DDL**: Defers to background retries after initial lock timeout attempts without affecting `/readyz` / `/healthz` or Temporal workers.
- **Process-only policy**: `PARTON_DDL_*` (`DdlConfig`) is validated at load by `SeaOrmSlice`, but always read from the **process environment** (`ddl::env_config`), never from `.env` or `Jam::with_env`. Tests configure it with `ddl::scoped` / `set_deadline` / `set_allow_stale`.

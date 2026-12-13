# Database, SeaORM Entities & Migrations

## Directory Layout (`entities/` & `migrations/`)

Organize every slice's or app's database definitions into dedicated folders: **`entities/`** (one entity per file) and **`migrations/`** (one migration per numbered file):

```text
src/
├── entities/
│   ├── mod.rs                 # pub mod declarations + schema/model registration helpers
│   ├── author.rs              # singular snake_case, one #[sea_orm::model] per file
│   ├── book.rs
│   └── user.rs                # optional override of a core entity (via DataSlice::core_model)
├── migrations/
│   ├── mod.rs                 # builds/configures MigrateSlice in chronological order
│   ├── m0000_postgis.rs       # one migration per file (valid Rust identifier, numbered)
│   ├── m0001_library_tables.rs
│   └── m0002_book_indexes.rs
└── lib.rs                     # slice subscribes to DB_SCHEMA & DATA_MODELS
```

### Naming Conventions

| Layer | Convention | Examples |
| --- | --- | --- |
| Entity file & module | Singular `snake_case` | `book.rs`, `site_role.rs`, `email_template.rs` |
| Migration file & module | Prefixed sequential `snake_case` | `m0000_postgis.rs`, `m0001_library_tables.rs` |
| SQL `table_name` | Plural `snake_case` | `"books"`, `"site_roles"`, `"email_templates"` |
| Rust/SQL columns | `snake_case` | `author_id`, `created_at`, `doc_hash` |
| GraphQL / gqlize model name | Singular `PascalCase` | `"Book"`, `"SiteRole"`, `"EmailTemplate"` |
| GraphQL / gqlize fields | `camelCase` (auto-mapped from columns) | `authorId`, `createdAt`, `docHash` |

Keeping one entity per file keeps `#[sea_orm::model]` definitions, column attributes, relations, and helper impls cleanly separated, avoids merge conflicts as schemas grow, and makes cross-entity relations (`super::<other>::Entity`) uniform.

### Example `src/entities/` Layout

**`src/entities/mod.rs`**

```rust
use gqlize::ormize::describe;
use gqlize::Models;
use sea_orm::SchemaBuilder;

pub mod author;
pub mod book;

/// Register every entity in this module with `parton-sea-orm`'s `DB_SCHEMA`.
pub fn register_schema(b: SchemaBuilder) -> SchemaBuilder {
    // Order does not matter: SeaORM sorts tables by foreign keys.
    b.register(author::Entity).register(book::Entity)
}

/// Expose every entity in this module on `parton-data`'s `DATA_MODELS`.
pub fn register_models(m: Models) -> Models {
    m.model(
        describe::<author::Entity>("Author")
            .comment("Someone who writes books")
            .has_many("books", author::Relation::Book),
    )
    .model(
        describe::<book::Entity>("Book")
            .belongs_to("author", book::Relation::Author)
            .writable("authorId")
            .ignore("internalNotes"),
    )
}
```

**`src/entities/author.rs`**

```rust
use sea_orm::entity::prelude::*;

#[sea_orm::model]
#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "authors")]
pub struct Model {
    #[sea_orm(primary_key)]
    pub id: i32,
    #[sea_orm(unique)]
    pub name: String,
    #[sea_orm(has_many)]
    pub books: HasMany<super::book::Entity>,
}

impl ActiveModelBehavior for ActiveModel {}
```

**`src/entities/book.rs`**

```rust
use sea_orm::entity::prelude::*;

#[sea_orm::model]
#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "books")]
pub struct Model {
    #[sea_orm(primary_key)]
    pub id: i32,
    pub title: String,
    #[sea_orm(column_type = "Text", nullable)]
    pub summary: Option<String>,
    /// JSON document with a SQL default when omitted on create.
    #[sea_orm(default_expr = "Expr::cust(\"'{}'\")")]
    pub metadata: Json,
    /// Ignored in `describe::<Entity>` so it is never exposed over GraphQL.
    #[sea_orm(column_type = "Text", nullable)]
    pub internal_notes: Option<String>,
    pub created_at: DateTimeUtc,
    pub author_id: Option<i32>,
    #[sea_orm(belongs_to, from = "author_id", to = "id", on_delete = "SetNull")]
    pub author: HasOne<super::author::Entity>,
    /// Cross-crate relation to parton's core `users` table.
    pub owner_id: Option<i32>,
    #[sea_orm(belongs_to, from = "owner_id", to = "id", on_delete = "SetNull")]
    pub owner: HasOne<parton_data::user::Entity>,
}

impl ActiveModelBehavior for ActiveModel {}
```

## Wiring Entities into Your Slice

Subscribe to `DB_SCHEMA` (SeaORM tables) and `DATA_MODELS` (gqlize GraphQL + temporalize models):

```rust
use std::sync::Arc;
use gqlize::Models;
use parton_data::{DataSlice, DATA_MODELS};
use parton_sea_orm::{SeaOrmSlice, DB_SCHEMA};
use sandwich::{slice, Error};
use sea_orm::SchemaBuilder;

pub mod entities;

pub struct LibrarySlice;

#[slice(name = "library", depends(SeaOrmSlice, DataSlice))]
impl LibrarySlice {
    #[on(DB_SCHEMA)]
    async fn schema(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
        Ok(entities::register_schema(b))
    }

    #[on(DATA_MODELS)]
    async fn models(self: Arc<Self>, m: Models) -> Result<Models, Error> {
        Ok(entities::register_models(m))
    }
}
```

### Useful `describe::<Entity>` Builder Options

- `.has_many("fieldName", entity::Relation::Child)` — One-to-many GraphQL relation.
- `.belongs_to("fieldName", entity::Relation::Parent)` — Many-to-one GraphQL relation.
- `.writable("foreignKeyField")` — Explicitly allow writing a foreign-key scalar (camelCase field name, e.g. `"authorId"`, `"userId"`).
- `.ignore("fieldName")` — Omit internal/sensitive columns from GraphQL & temporalize (camelCase, e.g. `"secretData"`, `"seededHash"`, `"data"`).
- `.comment("...")` — GraphQL schema description.
- `models.global_hook("beforeValidate", |model, inst| ...)` — Global ormize hooks (used by `FieldHashSlice` to keep `docHash` in sync with `doc`).

## Extending Any Model Across Slices (`DATA_MODEL_EXTENSIONS`)

Any slice crate can extend **any** registered model (core models like `User`, `Site`, `Role`, `SiteRole`, `Config` **or** domain models like `Book`, `Order`, `Email`) by subscribing to `parton_data::DATA_MODEL_EXTENSIONS`. Multiple independent slices can extend the same model without conflicting:

```rust
use std::sync::Arc;
use parton_data::{ColumnExt, DataSlice, DataType, ModelExtensions, DATA_MODEL_EXTENSIONS};
use sandwich::{slice, Error};
use serde_json::json;

#[slice(name = "bookings", depends(DataSlice))]
impl BookingsSlice {
    #[on(DATA_MODEL_EXTENSIONS)]
    async fn extend(self: Arc<Self>, ext: ModelExtensions) -> Result<ModelExtensions, Error> {
        Ok(ext
            .extend("User", |m| {
                m.column(
                    ColumnExt::new("is_booking_target", DataType::new("BOOLEAN"))
                        .not_null()
                        .default(json!(false))
                        .description("Whether this user accepts bookings"),
                )
                .has_many("bookings", "Booking", "userId")
                .hook("beforeValidate", |v| {
                    // per-model hook
                    Ok(())
                })
            })
            .extend("Book", |m| {
                m.column(ColumnExt::new("rating_avg", DataType::new("INTEGER")))
                    .has_many("reviews", "Review", "bookId")
                    .ignore("internalCode")
            }))
    }
}
```

- **Supported operations on `ModelExtension`**: `.column(ColumnExt)`, `.belongs_to` / `.belongs_to_with`, `.has_many` / `.has_many_with`, `.has_one` / `.has_one_with`, `.hook(event, f)`, `.class_method` / `.class_mutation`, `.instance_method` / `.instance_mutation`, `.ignore(field)`, `.writable(field)`, `.readonly(field)`, `.comment(text)`.
- **Validation**: Column names must be plain SQL identifiers; duplicate fields/columns/relationships across slices fail startup cleanly; `not_null()` columns on core models must specify `.default(...)`.
- **Schema DDL**: On `DB_READY`, `DataSlice` inspects the database catalog first (taking **zero table locks** when columns already exist) and adds missing extension columns idempotently (under `SET LOCAL lock_timeout` on Postgres). Production apps managing DDL strictly via `parton-migrate` can set `DataSlice::new().auto_apply_extensions(false)` and generate SQL with `ModelExtensions::alter_statements(&registry, backend)`.
- **Reading the extended registry**: Use `parton_data::registry(&loaf)` (already used by `parton-graphql`, `parton-temporalize`, and `parton-authz`).

### Replacing a Core SeaORM Entity (`DataSlice::core_model`)

`parton-data` owns five core tables: `roles` (`Role`), `users` (`User`), `sites` (`Site`), `site_roles` (`SiteRole`), and `configs` (`Config`). If an app prefers typed SeaORM `Entity` access to its own extra columns on a core table (single-owner override), place your extended entity in `src/entities/user.rs`:
1. Use the exact core `table_name` (`"users"`).
2. Include **every** core column (`id`, `user_name`, `subject`, `email`, `first_name`, `last_name`, `disabled`, `role_id` for `users`).
3. Make every added column **nullable or defaulted** — other parton slices continue using `parton_data::user::Entity` and will not populate extra columns on insert.
4. Register it on `DataSlice::core_model`:

```rust
DataSlice::new()
    .role_resolver(Arc::new(SpiceDbRoles::new()))
    .core_model::<entities::user::Entity, _>("User", || {
        describe::<entities::user::Entity>("User")
            .belongs_to("role", entities::user::Relation::Role)
            .has_many("books", entities::user::Relation::Book)
    })
```

`DataSlice` checks the table name and required columns on startup (failing `start()` on mismatch) and automatically preserves `classMethods.User.getCurrentUser` on `User`. Note that `Role`, `Site`, and `SiteRole` (`SYSTEM_MODELS`) remain system-only for writes.

## Connection Setup, Schema Modes & Migrations

### `SeaOrmSlice` Setup

```rust
// Preferred: reads PARTON_DATABASE_URL (alias DATABASE_URL) and PARTON_DB_CONNECT_TIMEOUT
// from the jam's DbConfig section at LOAD (missing/bad values fail load cleanly):
let sea_orm = SeaOrmSlice::from_env()
    .schema_mode(SchemaMode::None); // Apply | Sync (feature `schema-sync`) | None

// Explicit URL / ConnectOptions (never reads the environment):
let mut db = ConnectOptions::new(database_url);
db.sqlx_logging(false);
// For `sqlite::memory:` in unit tests, keep a single connection so the DB persists:
// db.max_connections(1);
let sea_orm = SeaOrmSlice::new(db).schema_mode(SchemaMode::Apply);
```

- **`SchemaMode::Apply`** (default): Creates all `DB_SCHEMA` tables. Best for fresh databases and tests; fails if tables already exist.
- **`SchemaMode::Sync`** (feature `parton-sea-orm/schema-sync`): Diffs entities against an existing database and adds missing tables/columns.
- **`SchemaMode::None`**: Leaves DDL to `MigrateSlice` or external migrations (`DB_SCHEMA` still runs so slices don't need to know).

### Portable Migrations (`parton-migrate`)

Keep migrations in their own `src/migrations/` folder with **one migration per file** (numbered `m0000_...`, `m0001_...` so Rust module names are valid identifiers and sort chronologically) and a `src/migrations/mod.rs` that wires them into `MigrateSlice`.

`MigrateSlice` runs migrations through ormize's adapter interface and records applied names in `parton_migrations`. Each pending migration runs in its own transaction:

**`src/migrations/m0000_postgis.rs`**

```rust
use gqlize::ormize::adapter::Backend;
use parton_migrate::Sql;

pub fn migration() -> Sql {
    Sql::new("0000_postgis", ["CREATE EXTENSION IF NOT EXISTS postgis"]).on(Backend::Postgres)
}
```

**`src/migrations/m0001_library_tables.rs`**

```rust
use gqlize::ormize::Registry;
use parton_migrate::Tables;
use sandwich::Error;

pub fn migration(registry: &Registry) -> Result<Tables, Error> {
    Tables::new("0001_library_tables", registry, &["Author", "Book"])
}
```

**`src/migrations/m0002_book_indexes.rs`**

```rust
use parton_migrate::Sql;

pub fn migration() -> Sql {
    Sql::new(
        "0002_book_indexes",
        ["CREATE INDEX IF NOT EXISTS books_author_id ON books (author_id)"],
    )
}
```

**`src/migrations/mod.rs`**

```rust
use gqlize::ormize::Registry;
use parton_migrate::MigrateSlice;
use sandwich::Error;

mod m0000_postgis;
mod m0001_library_tables;
mod m0002_book_indexes;

pub fn slice(registry: &Registry) -> Result<MigrateSlice, Error> {
    Ok(MigrateSlice::new()
        // Runs on DB_CONNECTED (before DB_SCHEMA): extensions needed by column types
        .before_schema(m0000_postgis::migration())
        // Runs at the front of DB_READY (before any other slice's DB_READY handler)
        .migration(m0001_library_tables::migration(registry)?)
        .migration(m0002_book_indexes::migration()))
}
```

- **Custom migrations**: For complex data migrations, implement `parton_migrate::Migration` on a struct inside its own `src/migrations/m0003_<name>.rs` file and register it in `src/migrations/mod.rs`.
- **Immutability**: Never rename or edit a migration after it has run in a shared environment (`parton_migrations` tracks applied migrations by name); add a new numbered file instead. Enforce it with a test that pins each migration by digest, in order (expose the lists from `src/migrations/mod.rs` so the test can read them):
  ```rust
  // tests/migrations.rs; tests/fixtures/migrations.sha256 has one "<name> <sha256>" line per migration
  #[test]
  fn applied_migrations_are_unchanged() {
      let now: Vec<String> = my_app::migrations::all().iter()
          .map(|m| format!("{} {}", parton_migrate::Migration::name(m), parton_shared::sha256_hex(format!("{m:?}"))))
          .collect();
      let pinned: Vec<&str> = include_str!("fixtures/migrations.sha256").lines()
          .filter(|l| !l.trim().is_empty() && !l.starts_with('#')).collect();
      assert_eq!(now, pinned, "applied migrations are never edited, renamed, removed or reordered; append a new one's line");
  }
  ```
  (`Sql` derives `Debug`: name, statements and backend.) A new migration appends its line; a changed digest is a bug, not a fixture to refresh.
- **PostGIS**: With `parton-sea-orm/postgres` + `CREATE EXTENSION IF NOT EXISTS postgis` in `before_schema`, geometry columns read and write as GeoJSON through gqlize/ormize.
- **Audit logs**: Add `EventLogSlice::new().table("books")` to maintain an append-only `books_log` table populated by `SECURITY DEFINER` triggers with `app.user_id`.
- **Startup triggers/indexes on live tables**: Never run bare `DROP TRIGGER`, `ALTER TABLE`, `CREATE INDEX`, or policies on every boot — use `parton_sea_orm::ddl::StartupDdl::ensure_at_start` or `ddl::run_at_start` (see [authz-and-rls.md](authz-and-rls.md)). `PARTON_DDL_*` is process-only (`ddl::scoped` / `set_deadline` / `set_allow_stale` in tests, never `Jam::with_env`).

## Querying Safely: `Db`, `request_txn` & `SystemDb`

- **HTTP request handlers**: Extract `ctx: PartonContext` (`parton-core/axum`) and `Inject(db): Inject<Db>`, then open an RLS transaction with `parton_data::request_txn(&db, &ctx, APP_ROLE)` so queries run as `parton_app` under Postgres RLS.
- **GraphQL extension resolvers**: Use `parton_data::request_txn_json(&db, &ctx_json, APP_ROLE)`.
- **System / background operations**: Use `parton_data::SystemDb` (or `SeaOrmSlice::from_loaf(&loaf)` in Temporal activities) when intentionally bypassing RLS as the table owner.
- **Seeding on `DB_READY`**: Handlers taking `db: Db` run after `migrate:up` and can safely insert idempotent seed rows.

## After-Commit Work: a Queue Table Filled by a Trigger

Side effects that must happen only once a write commits (starting a workflow, deleting bucket objects, calling another service) never run inline in the writer (a rollback would leave them done; a crash after commit would lose them). Instead:

- **A job table** (owner only: `REVOKE ALL ... FROM PUBLIC`; e.g. `kind`, the row's id, what the job needs such as the deleted row's object keys, `attempts`, `not_before`, `queued_at`), created in a migration.
- **A `SECURITY DEFINER` trigger** (`SET search_path = pg_catalog, public`, `REVOKE ALL ON FUNCTION ... FROM PUBLIC`) on the source table inserts the job **in the writing transaction**, on exactly the transitions that need it (e.g. `status` Uploading → Ready, a `DELETE`). Every writer is covered (GraphQL, functions, workflows, plain SQL), the request role needs no grant on the queue, and a rolled-back write queues nothing.
- **A follower** in a slice (started on `READY`, stopped on `SHUTDOWN`) takes committed, due jobs with `SELECT ... FOR UPDATE SKIP LOCKED` (replicas share them), does the work, and deletes a job only once the work succeeded (else bumps `attempts` / `not_before` and retries). Make the work idempotent (a deterministic workflow id with a conflict policy; deleting a missing object is success).
- Delays are rows too (`not_before`), so a later write can make them due at once.
- **Concurrency rule**: Never hold a `std::sync::Mutex` guard across any `.await` (including database queries).

//! # parton-migrate
//!
//! The TS `migrator` module, over ormize's adapter interface: a
//! [`Migration`] runs against [`Connection`] (`ormize::adapter`), so the
//! same migrations work on any ormize adapter (SeaORM, Diesel), not one ORM's
//! migration tool.
//!
//! - [`Sql`]: statements (write them portably, or per backend with
//!   [`Sql::on`]);
//! - [`Tables`]: the `CREATE TABLE`s ormize derives for models' entities;
//! - your own `impl Migration`.
//!
//! Applied migrations are recorded by name in `parton_migrations`; each
//! pending one runs in a transaction of its own, in the order given, and a
//! failure stops the rest (and `loaf.start()`).
//!
//! ## When they run
//!
//! `SeaOrmSlice` connects and emits [`DB_READY`] inside its own `INITIALIZE`,
//! so at `LOAD` this slice puts a handler **at the front of `DB_READY`**
//! (`loaf.unshift_signal`): the migrations run right after the connection is
//! made, before any other slice's `DB_READY` handler (the TS migrator ran in
//! the wrong order). `DB_SCHEMA` still runs first: with migrations, build the
//! `SeaOrmSlice` with `SchemaMode::None`.
//!
//! Migrations added with [`MigrateSlice::before_schema`] run earlier, at the
//! front of `DB_CONNECTED` (`migrate:before-schema`): after the connection
//! is made and **before** the schema is collected and applied, for what the
//! schema step itself needs (`CREATE EXTENSION IF NOT EXISTS postgis` before
//! `SchemaMode::Sync` creates a geometry column). They are recorded in the
//! same table; a name may appear once across both lists.
//!
//! ```ignore
//! let (loaf, _) = Jam::new("app")
//!     .slice(SeaOrmSlice::from_url(url).schema_mode(SchemaMode::None))
//!     .slice(MigrateSlice::new()
//!         .migration(Tables::new("0001_tables", &registry, &["Item", "Tag"])?)
//!         .migration(Sql::new("0002_index", ["CREATE INDEX items_path ON items (path)"])))
//!     .load()
//!     .await?;
//! ```

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use gqlize::ormize::adapter::{Backend, BoxFut, ColumnSpec, Connection, Pool, Stmt};
use gqlize::ormize::{OrmError, Registry};
use parton_sea_orm::{SeaOrmSlice, DB_CONNECTED, DB_READY};
use sandwich::{events, slice, Error, Loaf};
use sea_orm::sea_query::{ColumnType, Value as SqlValue};

/// The slice name.
pub const NAME: &str = "migrate";

/// The label of the handler at the front of `DB_READY`.
pub const HANDLER: &str = "migrate:up";

/// The label of the handler at the front of `DB_CONNECTED` (the
/// [`MigrateSlice::before_schema`] migrations).
pub const BEFORE_SCHEMA_HANDLER: &str = "migrate:before-schema";

/// Where applied migrations are recorded.
pub const TABLE: &str = "parton_migrations";

/// One migration, through ormize's adapter interface.
pub trait Migration: Send + Sync {
    /// Its unique name (recorded once applied; order is the list's).
    fn name(&self) -> &str;

    /// Apply it on `db` (a transaction).
    fn up<'a>(&'a self, db: &'a dyn Connection) -> BoxFut<'a, Result<(), OrmError>>;
}

/// SQL statements, run in order.
#[derive(Debug, Clone)]
pub struct Sql {
    name: String,
    statements: Vec<String>,
    only: Option<Backend>,
}

impl Sql {
    pub fn new<I, S>(name: impl Into<String>, statements: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Sql {
            name: name.into(),
            statements: statements.into_iter().map(Into::into).collect(),
            only: None,
        }
    }

    /// Run only on `backend` (recorded as applied elsewhere too).
    pub fn on(mut self, backend: Backend) -> Self {
        self.only = Some(backend);
        self
    }
}

impl Migration for Sql {
    fn name(&self) -> &str {
        &self.name
    }

    fn up<'a>(&'a self, db: &'a dyn Connection) -> BoxFut<'a, Result<(), OrmError>> {
        Box::pin(async move {
            if self.only.is_some_and(|b| b != db.backend()) {
                return Ok(());
            }
            for s in &self.statements {
                db.execute(Stmt::new(s.clone(), vec![])).await?;
            }
            Ok(())
        })
    }
}

/// The tables of some models, as ormize builds them for the backend
/// (`DynEntity::create_table`), joins included.
#[derive(Clone)]
pub struct Tables {
    name: String,
    entities: Vec<gqlize::ormize::entity::EntityHandle>,
}

impl Tables {
    /// The tables of `models` (gqlize model names) in `registry`.
    pub fn new(
        name: impl Into<String>,
        registry: &Registry,
        models: &[&str],
    ) -> Result<Self, Error> {
        let mut entities = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        for m in models {
            let model = registry
                .model(m)
                .ok_or_else(|| Error::msg(format!("migrate: unknown model `{m}`")))?;
            let mut push = |e: &gqlize::ormize::entity::EntityHandle| {
                if seen.insert(e.0.table().to_string()) {
                    entities.push(e.clone());
                }
            };
            if let Some(e) = &model.entity {
                push(e);
            }
            for a in model.associations.values() {
                if let Some(e) = a.join.as_ref().and_then(|j| j.entity.as_ref()) {
                    push(e);
                }
            }
        }
        Ok(Tables {
            name: name.into(),
            entities,
        })
    }
}

impl Migration for Tables {
    fn name(&self) -> &str {
        &self.name
    }

    fn up<'a>(&'a self, db: &'a dyn Connection) -> BoxFut<'a, Result<(), OrmError>> {
        Box::pin(async move {
            let backend = db.backend();
            for e in &self.entities {
                db.execute(backend.build_schema(&e.0.create_table(backend)))
                    .await?;
            }
            Ok(())
        })
    }
}

/// Builds the adapter connection the migrations run on.
pub type PoolFn = Arc<dyn Fn(&Loaf) -> Result<Pool, Error> + Send + Sync>;

/// Run `migrations` on `pool`: the pending ones, in order, each in its own
/// transaction, recorded in [`TABLE`]. Returns the names applied.
pub async fn run(
    pool: &dyn Connection,
    migrations: &[Arc<dyn Migration>],
) -> Result<Vec<String>, OrmError> {
    let mut seen = std::collections::BTreeSet::new();
    for m in migrations {
        if !seen.insert(m.name()) {
            return Err(OrmError::msg(format!(
                "migrate: `{}` is listed twice",
                m.name()
            )));
        }
    }
    pool.execute(Stmt::new(
        format!("CREATE TABLE IF NOT EXISTS {TABLE} (name VARCHAR(255) PRIMARY KEY, applied_at BIGINT NOT NULL)"),
        vec![],
    ))
    .await?;
    let rows = pool
        .query(
            Stmt::new(format!("SELECT name FROM {TABLE}"), vec![]),
            &[ColumnSpec::new("name", ColumnType::Text)],
        )
        .await?;
    let done: std::collections::BTreeSet<String> = rows
        .into_iter()
        .filter_map(|r| match r.into_iter().next() {
            Some(SqlValue::String(Some(s))) => Some(s),
            _ => None,
        })
        .collect();
    let insert = match pool.backend() {
        Backend::Postgres => format!("INSERT INTO {TABLE} (name, applied_at) VALUES ($1, $2)"),
        _ => format!("INSERT INTO {TABLE} (name, applied_at) VALUES (?, ?)"),
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or_default();
    let mut applied = Vec::new();
    for m in migrations {
        if done.contains(m.name()) {
            continue;
        }
        let txn = pool.begin().await?;
        let result = async {
            m.up(txn.connection()).await?;
            txn.execute(Stmt::new(
                insert.clone(),
                vec![
                    SqlValue::String(Some(m.name().to_string())),
                    SqlValue::BigInt(Some(now)),
                ],
            ))
            .await?;
            Ok::<(), OrmError>(())
        }
        .await;
        match result {
            Ok(()) => txn.commit().await?,
            Err(e) => {
                txn.rollback().await.ok();
                return Err(OrmError::msg(format!(
                    "migrate: `{}` failed: {e}",
                    m.name()
                )));
            }
        }
        tracing::info!(migration = m.name(), "migrate: applied");
        applied.push(m.name().to_string());
    }
    Ok(applied)
}

/// The slice. See the [crate docs](crate).
pub struct MigrateSlice {
    early: Vec<Arc<dyn Migration>>,
    migrations: Vec<Arc<dyn Migration>>,
    pool: PoolFn,
    registered: AtomicBool,
}

impl std::fmt::Debug for MigrateSlice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MigrateSlice")
            .field(
                "before_schema",
                &self.early.iter().map(|m| m.name()).collect::<Vec<_>>(),
            )
            .field(
                "migrations",
                &self.migrations.iter().map(|m| m.name()).collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl Default for MigrateSlice {
    fn default() -> Self {
        Self::new()
    }
}

#[slice(name = NAME, depends(SeaOrmSlice))]
impl MigrateSlice {
    /// No migrations yet, on the `SeaOrmSlice` connection (through ormize's
    /// SeaORM adapter).
    pub fn new() -> Self {
        MigrateSlice {
            early: Vec::new(),
            migrations: Vec::new(),
            pool: Arc::new(|loaf: &Loaf| {
                Ok(gqlize::ormize::adapter::sea_orm::pool(
                    SeaOrmSlice::from_loaf(loaf)?,
                ))
            }),
            registered: AtomicBool::new(false),
        }
    }

    /// Add a migration (they run in the order added).
    pub fn migration(mut self, m: impl Migration + 'static) -> Self {
        self.migrations.push(Arc::new(m));
        self
    }

    /// Add a migration that runs before the schema is collected and
    /// applied (on `DB_CONNECTED`), in the order added: what the schema
    /// itself needs, such as `CREATE EXTENSION IF NOT EXISTS postgis` for a
    /// geometry column that `SchemaMode::Sync` (or `Apply`) creates.
    pub fn before_schema(mut self, m: impl Migration + 'static) -> Self {
        self.early.push(Arc::new(m));
        self
    }

    /// Run on another ormize adapter (say, Diesel's).
    pub fn pool<F>(mut self, f: F) -> Self
    where
        F: Fn(&Loaf) -> Result<Pool, Error> + Send + Sync + 'static,
    {
        self.pool = Arc::new(f);
        self
    }

    /// Put the migrations at the front of `DB_READY`, and the
    /// `before_schema` ones at the front of `DB_CONNECTED` (once; the
    /// handlers stay for restarts, which find nothing pending).
    #[on(events::LOAD)]
    async fn load(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        if self.registered.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        let mut seen = std::collections::BTreeSet::new();
        for m in self.early.iter().chain(&self.migrations) {
            if !seen.insert(m.name()) {
                return Err(Error::msg(format!(
                    "migrate: `{}` is listed twice",
                    m.name()
                )));
            }
        }
        if !self.early.is_empty() {
            let me = Arc::downgrade(&self);
            loaf.unshift_signal(DB_CONNECTED, BEFORE_SCHEMA_HANDLER, move |cx| {
                let me = me.upgrade();
                async move {
                    let Some(me) = me else { return Ok(()) };
                    let pool = (me.pool)(&cx.loaf)?;
                    run(&*pool, &me.early).await.map_err(Error::handler)?;
                    Ok(())
                }
            })?;
        }
        if !self.migrations.is_empty() {
            let me = Arc::downgrade(&self);
            loaf.unshift_signal(DB_READY, HANDLER, move |cx| {
                let me = me.upgrade();
                async move {
                    let Some(me) = me else { return Ok(()) };
                    let pool = (me.pool)(&cx.loaf)?;
                    run(&*pool, &me.migrations).await.map_err(Error::handler)?;
                    Ok(())
                }
            })?;
        }
        Ok(())
    }
}

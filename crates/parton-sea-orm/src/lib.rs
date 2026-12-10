//! # parton-sea-orm
//!
//! A [sandwich](https://github.com/Azerothian/sandwich-rs) slice that owns a
//! [SeaORM](https://www.sea-ql.org/SeaORM/) database connection.
//!
//! During `INITIALIZE` the slice:
//!
//! 1. connects with the [`ConnectOptions`] it was built with, or through the
//!    connector it was given ([`SeaOrmSlice::from_connector`],
//!    [`SeaOrmSlice::from_pool`]),
//! 2. emits [`DB_MIGRATE`]: run your own migrations here (raw SQL, an
//!    advisory lock, a `MigratorTrait`); the [`Db`] is already available,
//! 3. runs the [`DB_SCHEMA`] waterfall: every contributing slice registers its
//!    entities on the [`SchemaBuilder`] and returns it,
//! 4. applies the collected schema according to its [`SchemaMode`]
//!    (`SchemaMode::Migrate` runs a `sea_orm_migration` migrator instead,
//!    with the `migration` feature),
//! 5. emits [`DB_READY`] (seed data, warm caches).
//!
//! If step 2, 3 or 4 fails, the connection is closed again and `start`
//! returns the error.
//!
//! Other slices reach the connection with a [`Db`] handler parameter,
//! [`SeaOrmSlice::from_loaf`], or `loaf.get::<SeaOrmSlice>()?.db()`. With
//! `parton-axum`, an HTTP handler takes `Inject<Db>`.
//!
//! ## Bringing your own pool
//!
//! `ConnectOptions` can't express every `sqlx` pool option, such as the
//! `after_connect` / `after_release` hooks. Build the pool yourself and hand
//! it over:
//!
//! - [`SeaOrmSlice::from_connector`] takes a closure that builds the
//!   connection. It runs on every `INITIALIZE`, so the slice can start again
//!   after `SHUTDOWN`.
//! - [`SeaOrmSlice::from_pool`] takes a pool you have already built. The
//!   slice closes it on `SHUTDOWN`, so it can't start again.
//!
//! [`Db::pool`] and [`SeaOrmSlice::pool`] give the `sqlx` pool back
//! (`db.pool::<sqlx::PgPool>()`), for code that uses `sqlx` directly. The
//! `sqlx` crate SeaORM was built with is re-exported as [`sqlx`].
//!
//! On `SHUTDOWN` the connection is closed. `SHUTDOWN` runs in reverse
//! dependency order, so slices that depend on this one can still use the
//! database in their own `SHUTDOWN` handlers.
//!
//! ```no_run
//! use std::sync::Arc;
//! use parton_sea_orm::{Db, SeaOrmSlice, DB_READY, DB_SCHEMA};
//! use sandwich::{slice, Error, Jam};
//! use sea_orm::SchemaBuilder;
//! # mod note {
//! #     use sea_orm::entity::prelude::*;
//! #     #[sea_orm::model]
//! #     #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
//! #     #[sea_orm(table_name = "note")]
//! #     pub struct Model { #[sea_orm(primary_key)] pub id: i32 }
//! #     impl ActiveModelBehavior for ActiveModel {}
//! # }
//!
//! struct Notes;
//!
//! #[slice(name = "notes", depends(SeaOrmSlice))]
//! impl Notes {
//!     #[on(DB_SCHEMA)]
//!     async fn schema(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
//!         Ok(b.register(note::Entity))
//!     }
//!
//!     #[on(DB_READY)]
//!     async fn seed(self: Arc<Self>, db: Db) -> Result<(), Error> {
//!         // db derefs to a sea_orm::DatabaseConnection
//!         Ok(())
//!     }
//! }
//!
//! # async fn run() -> Result<(), Error> {
//! let (loaf, _report) = Jam::new("app")
//!     .slice(SeaOrmSlice::from_url("sqlite://app.sqlite?mode=rwc"))
//!     .slice(Notes)
//!     .load()
//!     .await?;
//! loaf.start().await?;
//! loaf.shutdown().await
//! # }
//! ```

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use sandwich::{events, slice, Error, Event, FromCall, Loaf, ResultExt, Signal};
#[cfg(any(feature = "sqlite", feature = "postgres", feature = "mysql"))]
pub use sea_orm::sqlx;
use sea_orm::Database;
pub use sea_orm::{ConnectOptions, DatabaseConnection, SchemaBuilder};
/// The `sea_orm_migration` this crate was built with (`migration` feature).
#[cfg(feature = "migration")]
pub use sea_orm_migration;

/// The slice name.
pub const NAME: &str = "sea-orm";

/// Waterfall: each contributor gets the builder, calls `.register(Entity)`
/// and returns it. SeaORM orders tables by their foreign keys, so the order
/// of contributions does not matter.
pub const DB_SCHEMA: Event<SchemaBuilder> = Event::new("sea-orm:schema");

/// Emitted right after connecting, before [`DB_SCHEMA`], still inside
/// `INITIALIZE`. Handlers take a [`Db`] and run migrations the slice doesn't
/// know about: raw SQL files, a `sea_orm_migration::MigratorTrait` under an
/// advisory lock, a check that the database isn't newer than the binary. An
/// error fails `start` and closes the connection. Handlers run in dependency
/// order, one at a time.
pub const DB_MIGRATE: Signal = Signal::new("sea-orm:migrate");

/// Emitted right after the schema is applied, still inside `INITIALIZE`.
pub const DB_READY: Signal = Signal::new("sea-orm:ready");

/// What to do with the schema collected from [`DB_SCHEMA`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SchemaMode {
    /// Create every table. Use it for a fresh database (tests, in-memory
    /// SQLite); it fails if a table already exists.
    #[default]
    Apply,
    /// Diff the entities against the existing database and add what is
    /// missing. Needs the `schema-sync` feature.
    #[cfg(feature = "schema-sync")]
    Sync,
    /// Leave the schema alone (for example, migrations run elsewhere).
    /// `DB_SCHEMA` still runs, so contributors don't need to know.
    None,
    /// Run a `sea_orm_migration` migrator's pending migrations
    /// (`Migrator::up(db, None)`) instead of applying the entities: see
    /// [`SchemaMode::migrate`]. `DB_SCHEMA` still runs, and its schema is
    /// ignored. Needs the `migration` feature.
    #[cfg(feature = "migration")]
    Migrate(Migration),
}

#[cfg(feature = "migration")]
impl SchemaMode {
    /// `SchemaMode::Migrate` for the migrator `M`.
    pub fn migrate<M: sea_orm_migration::MigratorTrait + 'static>() -> Self {
        SchemaMode::Migrate(Migration::of::<M>())
    }
}

/// A `sea_orm_migration::MigratorTrait` to run, for [`SchemaMode::Migrate`].
/// Build it with [`Migration::of`].
#[cfg(feature = "migration")]
#[derive(Clone, Copy)]
pub struct Migration {
    name: &'static str,
    up: for<'a> fn(&'a DatabaseConnection) -> MigrateFuture<'a>,
}

#[cfg(feature = "migration")]
type MigrateFuture<'a> = Pin<Box<dyn Future<Output = Result<(), sea_orm::DbErr>> + Send + 'a>>;

#[cfg(feature = "migration")]
impl Migration {
    /// The migrator `M`.
    pub fn of<M: sea_orm_migration::MigratorTrait + 'static>() -> Self {
        fn up<M: sea_orm_migration::MigratorTrait + 'static>(
            db: &DatabaseConnection,
        ) -> MigrateFuture<'_> {
            M::up(db, None)
        }
        Migration {
            name: std::any::type_name::<M>(),
            up: up::<M>,
        }
    }

    /// The migrator's type name.
    pub fn name(&self) -> &'static str {
        self.name
    }
}

#[cfg(feature = "migration")]
impl std::fmt::Debug for Migration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Migration").field(&self.name).finish()
    }
}

/// Two `Migration`s are equal if they run the same migrator type.
#[cfg(feature = "migration")]
impl PartialEq for Migration {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

#[cfg(feature = "migration")]
impl Eq for Migration {}

type ConnectFuture = Pin<Box<dyn Future<Output = Result<DatabaseConnection, Error>> + Send>>;
type ConnectFn = dyn Fn() -> ConnectFuture + Send + Sync;

/// The slice. Build it with [`SeaOrmSlice::new`], [`SeaOrmSlice::from_url`],
/// [`SeaOrmSlice::from_connector`] or [`SeaOrmSlice::from_pool`] and add it
/// to the `Jam`.
pub struct SeaOrmSlice {
    connect: Box<ConnectFn>,
    schema: SchemaMode,
    db: Mutex<Option<DatabaseConnection>>,
}

#[slice(name = NAME, allow(DB_MIGRATE, DB_SCHEMA, DB_READY))]
impl SeaOrmSlice {
    /// A slice that connects with `opts` during `INITIALIZE`.
    pub fn new(opts: impl Into<ConnectOptions>) -> Self {
        let opts = opts.into();
        Self::from_connector(move || Database::connect(opts.clone()))
    }

    /// A slice that gets its connection from `connect` during `INITIALIZE`,
    /// for pools `ConnectOptions` can't describe (`sqlx` `after_connect` /
    /// `after_release` hooks, say). It is called again on every
    /// `INITIALIZE`, so the slice can start again after `SHUTDOWN`. An error
    /// fails `INITIALIZE` like a connect error, with `err` as its source.
    ///
    /// ```no_run
    /// # #[cfg(feature = "postgres")] {
    /// use parton_sea_orm::{sqlx, SeaOrmSlice};
    /// use sea_orm::SqlxPostgresConnector;
    ///
    /// let slice = SeaOrmSlice::from_connector(|| async {
    ///     let pool = sqlx::postgres::PgPoolOptions::new()
    ///         .after_connect(|conn, _meta| {
    ///             Box::pin(async move {
    ///                 sqlx::raw_sql("SET ROLE app").execute(conn).await.map(drop)
    ///             })
    ///         })
    ///         .connect("postgres://localhost/app")
    ///         .await?;
    ///     Ok::<_, sqlx::Error>(SqlxPostgresConnector::from_sqlx_postgres_pool(pool))
    /// });
    /// # }
    /// ```
    pub fn from_connector<F, Fut, E>(connect: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<DatabaseConnection, E>> + Send + 'static,
        E: std::error::Error + Send + Sync + 'static,
    {
        SeaOrmSlice {
            connect: Box::new(move || {
                let fut = connect();
                Box::pin(async move { fut.await.handler_err() })
            }),
            schema: SchemaMode::default(),
            db: Mutex::new(None),
        }
    }

    /// A slice that uses a `sqlx` pool you built (a `PgPool`, `SqlitePool`
    /// or `MySqlPool`), with whatever `PoolOptions` hooks it has.
    ///
    /// The slice closes the pool on `SHUTDOWN`, and a closed pool can't be
    /// opened again, so a second `start` after `shutdown` fails. Use
    /// [`SeaOrmSlice::from_connector`] to build a fresh pool on every start.
    pub fn from_pool<P: SqlxPool>(pool: P) -> Self {
        Self::from_connector(move || {
            let pool = pool.clone();
            async move {
                if pool.is_closed() {
                    return Err(PoolClosed);
                }
                Ok(pool.into_connection())
            }
        })
    }

    /// A slice that connects to `url` with SeaORM's default pool options
    /// and SQL logging off.
    pub fn from_url(url: impl Into<String>) -> Self {
        let mut opts = ConnectOptions::new(url.into());
        opts.sqlx_logging(false);
        Self::new(opts)
    }

    /// Set what happens to the collected schema (default: [`SchemaMode::Apply`]).
    pub fn schema_mode(mut self, mode: SchemaMode) -> Self {
        self.schema = mode;
        self
    }

    /// The connection (a cheap clone of the pool handle). An
    /// `Error::NotReady` before `INITIALIZE` has connected, and after
    /// `SHUTDOWN` has closed it.
    pub fn db(&self) -> Result<DatabaseConnection, Error> {
        self.db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| Error::NotReady("the sea-orm connection".into()))
    }

    /// The `sqlx` pool under the connection, such as `sqlx::PgPool`: see
    /// [`SqlxPool`]. An `Error::NotReady` while there is no connection, and an
    /// error if the connection is not a pool of type `P`.
    pub fn pool<P: SqlxPool>(&self) -> Result<P, Error> {
        let db = self.db()?;
        P::from_connection(&db)
            .cloned()
            .ok_or_else(|| wrong_pool::<P>(&db))
    }

    /// Shorthand for `loaf.get::<SeaOrmSlice>()?.db()`.
    pub fn from_loaf(loaf: &Loaf) -> Result<DatabaseConnection, Error> {
        loaf.get::<SeaOrmSlice>()
            .ok_or_else(|| Error::missing(NAME))?
            .db()
    }

    #[on(events::INITIALIZE)]
    async fn initialize(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let db = (self.connect)().await?;
        // stored first, so DB_MIGRATE handlers can take a `Db`; a temporary
        // guard, dropped at the `;`: never held across `.await`
        *self.db.lock().unwrap_or_else(|e| e.into_inner()) = Some(db.clone());
        if let Err(e) = prepare(&loaf, &db, self.schema).await {
            self.db.lock().unwrap_or_else(|e| e.into_inner()).take();
            // the error that matters is `e`; closing is best effort
            let _ = db.close().await;
            return Err(e);
        }
        loaf.emit(DB_READY, ()).await
    }

    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>) -> Result<(), Error> {
        let db = self.db.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(db) = db {
            db.close().await.handler_err()?;
        }
        Ok(())
    }
}

/// `DB_MIGRATE`, then `DB_SCHEMA` and the schema mode.
async fn prepare(loaf: &Loaf, db: &DatabaseConnection, mode: SchemaMode) -> Result<(), Error> {
    loaf.emit(DB_MIGRATE, ()).await?;
    let builder = loaf.execute(DB_SCHEMA, db.get_schema_builder(), ()).await?;
    match mode {
        SchemaMode::Apply => builder.apply(db).await.handler_err(),
        #[cfg(feature = "schema-sync")]
        SchemaMode::Sync => builder.sync(db).await.handler_err(),
        #[cfg(feature = "migration")]
        SchemaMode::Migrate(m) => (m.up)(db).await.handler_err(),
        SchemaMode::None => Ok(()),
    }
}

/// A handler parameter holding the connection:
/// `async fn h(self: Arc<Self>, db: Db) -> Result<(), Error>`.
///
/// If there is no connection (before `INITIALIZE`, after `SHUTDOWN`, or no
/// `SeaOrmSlice` in the jam), the call fails and the handler doesn't run.
#[derive(Clone, Debug)]
pub struct Db(DatabaseConnection);

impl Db {
    pub fn into_inner(self) -> DatabaseConnection {
        self.0
    }

    /// The `sqlx` pool under the connection (`db.pool::<sqlx::PgPool>()`),
    /// or `None` if the connection is not a pool of type `P`.
    pub fn pool<P: SqlxPool>(&self) -> Option<&P> {
        P::from_connection(&self.0)
    }
}

impl std::ops::Deref for Db {
    type Target = DatabaseConnection;
    fn deref(&self) -> &DatabaseConnection {
        &self.0
    }
}

impl From<DatabaseConnection> for Db {
    fn from(db: DatabaseConnection) -> Self {
        Db(db)
    }
}

impl AsRef<DatabaseConnection> for Db {
    fn as_ref(&self) -> &DatabaseConnection {
        &self.0
    }
}

impl<A: Send + Sync + 'static> FromCall<A> for Db {
    fn from_call(loaf: &Loaf, _args: &Arc<A>) -> Result<Self, Error> {
        SeaOrmSlice::from_loaf(loaf).map(Db)
    }
}

/// A `sqlx` pool that SeaORM can wrap: `sqlx::PgPool` (`postgres`
/// feature), `sqlx::SqlitePool` (`sqlite`) or `sqlx::MySqlPool` (`mysql`).
/// Used by [`SeaOrmSlice::from_pool`], [`SeaOrmSlice::pool`] and
/// [`Db::pool`].
pub trait SqlxPool: Clone + Send + Sync + 'static {
    /// Wraps the pool as a SeaORM connection.
    fn into_connection(self) -> DatabaseConnection;
    /// The pool under `db`, if it is a pool of this type. Never panics, unlike
    /// `DatabaseConnection::get_postgres_connection_pool` and friends.
    fn from_connection(db: &DatabaseConnection) -> Option<&Self>;
    /// Whether the pool has been closed.
    fn is_closed(&self) -> bool;
}

macro_rules! sqlx_pool {
    ($feature:literal, $pool:ty, $variant:ident, $wrap:path, $get:ident) => {
        #[cfg(feature = $feature)]
        impl SqlxPool for $pool {
            fn into_connection(self) -> DatabaseConnection {
                $wrap(self)
            }
            fn from_connection(db: &DatabaseConnection) -> Option<&Self> {
                match &db.inner {
                    // the getter panics on any other variant; this is the one
                    sea_orm::DatabaseConnectionType::$variant(_) => Some(db.$get()),
                    #[allow(unreachable_patterns)]
                    _ => None,
                }
            }
            fn is_closed(&self) -> bool {
                sqlx::Pool::is_closed(self)
            }
        }
    };
}

sqlx_pool!(
    "postgres",
    sqlx::PgPool,
    SqlxPostgresPoolConnection,
    sea_orm::SqlxPostgresConnector::from_sqlx_postgres_pool,
    get_postgres_connection_pool
);
sqlx_pool!(
    "sqlite",
    sqlx::SqlitePool,
    SqlxSqlitePoolConnection,
    sea_orm::SqlxSqliteConnector::from_sqlx_sqlite_pool,
    get_sqlite_connection_pool
);
sqlx_pool!(
    "mysql",
    sqlx::MySqlPool,
    SqlxMySqlPoolConnection,
    sea_orm::SqlxMySqlConnector::from_sqlx_mysql_pool,
    get_mysql_connection_pool
);

/// [`SeaOrmSlice::from_pool`] was started again after `SHUTDOWN` closed its
/// pool.
#[derive(Debug)]
struct PoolClosed;

impl std::fmt::Display for PoolClosed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            "the pool given to SeaOrmSlice::from_pool was closed by SHUTDOWN; \
             use SeaOrmSlice::from_connector to start again",
        )
    }
}

impl std::error::Error for PoolClosed {}

fn wrong_pool<P>(db: &DatabaseConnection) -> Error {
    Error::msg(format!(
        "the sea-orm connection ({:?}) is not a {}",
        db.get_database_backend(),
        std::any::type_name::<P>()
    ))
}

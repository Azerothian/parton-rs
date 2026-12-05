//! # parton-sea-orm
//!
//! A [sandwich](https://github.com/Azerothian/sandwich-rs) slice that owns a
//! [SeaORM](https://www.sea-ql.org/SeaORM/) database connection.
//!
//! During `INITIALIZE` the slice:
//!
//! 1. connects with the [`ConnectOptions`] it was built with, and emits
//!    [`DB_CONNECTED`] (what the schema itself needs, such as a database
//!    extension a column type comes from),
//! 2. runs the [`DB_SCHEMA`] waterfall: every contributing slice registers its
//!    entities on the [`SchemaBuilder`] and returns it,
//! 3. applies the collected schema according to its [`SchemaMode`],
//! 4. emits [`DB_READY`] (seed data, warm caches).
//!
//! Other slices reach the connection with a [`Db`] handler parameter,
//! [`SeaOrmSlice::from_loaf`], or `loaf.get::<SeaOrmSlice>()?.db()`. With
//! `parton-axum`, an HTTP handler takes `Inject<Db>`.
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

use std::sync::{Arc, Mutex};

use sandwich::{events, slice, Error, Event, FromCall, Loaf, ResultExt, Signal};
use sea_orm::Database;
pub use sea_orm::{ConnectOptions, DatabaseConnection, SchemaBuilder};

/// The slice name.
pub const NAME: &str = "sea-orm";

/// Waterfall: each contributor gets the builder, calls `.register(Entity)`
/// and returns it. SeaORM orders tables by their foreign keys, so the order
/// of contributions does not matter.
pub const DB_SCHEMA: Event<SchemaBuilder> = Event::new("sea-orm:schema");

/// Emitted right after the schema is applied, still inside `INITIALIZE`.
pub const DB_READY: Signal = Signal::new("sea-orm:ready");

/// Emitted right after connecting, before [`DB_SCHEMA`] runs and the schema
/// is applied (still inside `INITIALIZE`). The connection is available
/// ([`Db`], [`SeaOrmSlice::db`]). For what the schema needs to exist first:
/// a database extension a column type comes from (`CREATE EXTENSION
/// postgis`), say; `parton-migrate` runs its `before_schema` migrations
/// here.
pub const DB_CONNECTED: Signal = Signal::new("sea-orm:connected");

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
}

/// The slice. Build it with [`SeaOrmSlice::new`] or
/// [`SeaOrmSlice::from_url`] and add it to the `Jam`.
pub struct SeaOrmSlice {
    opts: ConnectOptions,
    schema: SchemaMode,
    db: Mutex<Option<DatabaseConnection>>,
}

#[slice(name = NAME, allow(DB_CONNECTED, DB_SCHEMA, DB_READY))]
impl SeaOrmSlice {
    /// A slice that connects with `opts` during `INITIALIZE`.
    pub fn new(opts: impl Into<ConnectOptions>) -> Self {
        SeaOrmSlice {
            opts: opts.into(),
            schema: SchemaMode::default(),
            db: Mutex::new(None),
        }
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

    /// The connection (a cheap clone of the pool handle), from
    /// [`DB_CONNECTED`] on. An `Error::NotReady` before `INITIALIZE` has
    /// connected, and after `SHUTDOWN` has closed it.
    pub fn db(&self) -> Result<DatabaseConnection, Error> {
        self.db
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| Error::NotReady("the sea-orm connection".into()))
    }

    /// Shorthand for `loaf.get::<SeaOrmSlice>()?.db()`.
    pub fn from_loaf(loaf: &Loaf) -> Result<DatabaseConnection, Error> {
        loaf.get::<SeaOrmSlice>()
            .ok_or_else(|| Error::missing(NAME))?
            .db()
    }

    #[on(events::INITIALIZE)]
    async fn initialize(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let db = Database::connect(self.opts.clone()).await.handler_err()?;
        // available to DB_CONNECTED handlers; a temporary guard, dropped at
        // the `;`: never held across `.await`
        *self.db.lock().unwrap_or_else(|e| e.into_inner()) = Some(db.clone());
        loaf.emit(DB_CONNECTED, ()).await?;
        let builder = loaf.execute(DB_SCHEMA, db.get_schema_builder(), ()).await?;
        match self.schema {
            SchemaMode::Apply => builder.apply(&db).await.handler_err()?,
            #[cfg(feature = "schema-sync")]
            SchemaMode::Sync => builder.sync(&db).await.handler_err()?,
            SchemaMode::None => {}
        }
        // a temporary guard, dropped at the `;`: never held across `.await`
        *self.db.lock().unwrap_or_else(|e| e.into_inner()) = Some(db);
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
}

impl std::ops::Deref for Db {
    type Target = DatabaseConnection;
    fn deref(&self) -> &DatabaseConnection {
        &self.0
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

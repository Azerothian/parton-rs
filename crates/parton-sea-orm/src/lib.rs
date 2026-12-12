//! # parton-sea-orm
//!
//! A [sandwich](https://github.com/Azerothian/sandwich-rs) slice that owns a
//! [SeaORM](https://www.sea-ql.org/SeaORM/) database connection.
//!
//! During `INITIALIZE` the slice:
//!
//! 1. connects with the [`ConnectOptions`] it was built with (or through the
//!    connector it was given: [`SeaOrmSlice::from_connector`],
//!    [`SeaOrmSlice::from_pool`]), and emits [`DB_CONNECTED`] (what the schema
//!    itself needs, such as a database extension a column type comes from). For
//!    `ConnectOptions`, the driver itself waits out a refused connection and a
//!    server still starting up (for the pool's acquire timeout); a connection
//!    reset or dropped while connecting is retried (never a TLS or certificate
//!    failure) with backoff for up to the **connect timeout**
//!    ([`SeaOrmSlice::connect_timeout`], `PARTON_DB_CONNECT_TIMEOUT`,
//!    default [`DEFAULT_CONNECT_TIMEOUT`]), then start fails,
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
//! ## Readiness
//!
//! The slice declares a sandwich readiness check, `database`
//! ([`READINESS_CHECK`]): a ping on the pool (`SELECT 1`), bounded by
//! [`READINESS_TIMEOUT`], failing while there is no connection (before
//! `INITIALIZE` has connected, after `SHUTDOWN`). `parton-healthz`'s
//! `/readyz` runs it with the others; no liveness check is declared, so a
//! database outage takes the process out of rotation but never restarts
//! it. [`SeaOrmSlice::readiness_check`]`(false)` leaves it out.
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

pub mod config;
pub mod ddl;

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use sandwich::config::{Env, FromEnv};
use sandwich::{events, slice, Error, Event, FromCall, Loaf, ResultExt, Section, Signal};
#[cfg(any(feature = "sqlite", feature = "postgres", feature = "mysql"))]
pub use sea_orm::sqlx;
use sea_orm::Database;

pub use config::{DbConfig, DdlConfig, PositiveDuration, DATABASE_URL_ALIAS, DATABASE_URL_ENV};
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
    /// Run a `sea_orm_migration` migrator's pending migrations
    /// (`Migrator::up(db, None)`) instead of applying the entities: see
    /// [`SchemaMode::migrate`]. `DB_SCHEMA` still runs, and its schema is
    /// ignored. Needs the `migration` feature.
    #[cfg(feature = "migration")]
    Migrate(Migration),
}

/// The environment variable `INITIALIZE` reads for the connect timeout
/// (`30`, `30s`, `500ms`, `2m`) when [`SeaOrmSlice::connect_timeout`] was
/// not set.
pub const CONNECT_TIMEOUT_ENV: &str = "PARTON_DB_CONNECT_TIMEOUT";

/// How long `INITIALIZE` keeps retrying a connection dropped while
/// connecting, by default ([`SeaOrmSlice::connect_timeout`]).
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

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

enum Source {
    /// Explicit [`ConnectOptions`] (`SeaOrmSlice::new` / `from_url`).
    Options(Box<ConnectOptions>),
    /// [`SeaOrmSlice::from_env`]: resolved at `LOAD` into `resolved`.
    Env,
    /// Caller-supplied connector (`SeaOrmSlice::from_connector` / `from_pool`).
    Connector(Box<ConnectFn>),
}

/// The slice. Build it with [`SeaOrmSlice::new`], [`SeaOrmSlice::from_url`],
/// [`SeaOrmSlice::from_env`], [`SeaOrmSlice::from_connector`] or
/// [`SeaOrmSlice::from_pool`] and add it to the `Jam`.
pub struct SeaOrmSlice {
    source: Source,
    resolved: Mutex<Option<ConnectOptions>>,
    schema: SchemaMode,
    connect_timeout: Option<Duration>,
    readiness: bool,
    db: RwLock<Option<DatabaseConnection>>,
}

/// The name of the slice's readiness check (see the crate docs).
pub const READINESS_CHECK: &str = "database";

/// How long the readiness check's ping may take (a pool with no free
/// connection waits for one only this long).
pub const READINESS_TIMEOUT: Duration = Duration::from_secs(2);

/// `parton-healthz`'s check chain, by name (this crate does not depend on
/// it): unhealthy while a security startup DDL is deferred
/// ([`ddl::deferred_security`]).
const HEALTHZ_CHECK: Event<bool> = Event::new("healthz:check");

/// `parton-temporal`'s hold chain, by name: the reasons not to start the
/// Temporal workers yet (a deferred security startup DDL; see [`ddl`]).
const TEMPORAL_HOLD: Event<Vec<String>> = Event::new("temporal:hold");

/// `parton-metrics`' registry signal, by name: the deferred startup DDL
/// gauges ([`ddl`]).
const METRICS_REGISTRY: Signal<prometheus::Registry> = Signal::new("metrics:registry");

#[slice(
    name = NAME,
    allow(DB_CONNECTED, DB_MIGRATE, DB_SCHEMA, DB_READY, TEMPORAL_HOLD),
    sections(DbConfig, DdlConfig)
)]
impl SeaOrmSlice {
    /// A slice that connects with `opts` during `INITIALIZE`.
    pub fn new(opts: impl Into<ConnectOptions>) -> Self {
        SeaOrmSlice {
            source: Source::Options(Box::new(opts.into())),
            resolved: Mutex::new(None),
            schema: SchemaMode::default(),
            connect_timeout: None,
            readiness: true,
            db: RwLock::new(None),
        }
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
            source: Source::Connector(Box::new(move || {
                let fut = connect();
                Box::pin(async move { fut.await.handler_err() })
            })),
            resolved: Mutex::new(None),
            schema: SchemaMode::default(),
            connect_timeout: None,
            readiness: true,
            db: RwLock::new(None),
        }
    }

    /// A slice that connects to [`DbConfig::url`] (`PARTON_DATABASE_URL`,
    /// or the old `DATABASE_URL`), read from the jam's environment at `LOAD`
    /// (the process, a `.env` file, `Jam::with_env`), as
    /// [`SeaOrmSlice::from_url`]. Unset, the slice fails to load naming
    /// `PARTON_DATABASE_URL`. Never fails here (the `Result` is kept for
    /// callers of the earlier, eager version).
    pub fn from_env() -> Result<Self, Error> {
        Ok(SeaOrmSlice {
            source: Source::Env,
            resolved: Mutex::new(None),
            schema: SchemaMode::default(),
            connect_timeout: None,
            readiness: true,
            db: RwLock::new(None),
        })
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

    /// Whether the slice declares its readiness check, `database` (default
    /// on; see the crate docs).
    pub fn readiness_check(mut self, on: bool) -> Self {
        self.readiness = on;
        self
    }

    /// The readiness check: a ping within [`READINESS_TIMEOUT`]. Its reason
    /// never carries the URL.
    #[register]
    fn checks(self: &Arc<Self>, r: &mut sandwich::Registrar<Self>) {
        if !self.readiness {
            return;
        }
        r.readiness(READINESS_CHECK, |me| async move {
            let db = me
                .db()
                .map_err(|_| "no database connection (not started, or stopped)".to_string())?;
            match tokio::time::timeout(READINESS_TIMEOUT, db.ping()).await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => Err(format!("the database ping failed: {e}")),
                Err(_) => Err(format!(
                    "the database ping did not answer within {READINESS_TIMEOUT:?}"
                )),
            }
        });
    }

    /// How long `INITIALIZE` keeps retrying a connection reset or dropped
    /// while connecting before start fails. Unset: [`CONNECT_TIMEOUT_ENV`]
    /// (`PARTON_DB_CONNECT_TIMEOUT`) when set, else
    /// [`DEFAULT_CONNECT_TIMEOUT`].
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    /// The connect timeout `INITIALIZE` uses (see
    /// [`SeaOrmSlice::connect_timeout`]), with `PARTON_DB_CONNECT_TIMEOUT`
    /// read from the process environment (`INITIALIZE` reads the jam's
    /// [`DbConfig`]); an unparsable value is an error.
    pub fn connect_timeout_value(&self) -> Result<Duration, Error> {
        if let Some(t) = self.connect_timeout {
            return Ok(t);
        }
        let config = DbConfig::from_env(&Env::process()).map_err(Error::Section)?;
        Ok(self.connect_timeout_from(&config))
    }

    /// The connect timeout `INITIALIZE` uses with the jam's `config`: the
    /// builder's ([`SeaOrmSlice::connect_timeout`]), else `config`'s, else
    /// [`DEFAULT_CONNECT_TIMEOUT`].
    pub fn connect_timeout_from(&self, config: &DbConfig) -> Duration {
        self.connect_timeout
            .or(config.connect_timeout.map(PositiveDuration::get))
            .unwrap_or(DEFAULT_CONNECT_TIMEOUT)
    }

    /// [`Database::connect`], retrying a [`transient`] failure with
    /// backoff (100 ms doubling to 2 s) until the connect timeout.
    async fn connect(&self, timeout: Duration) -> Result<DatabaseConnection, Error> {
        if let Source::Connector(connect) = &self.source {
            return (connect)().await;
        }
        let deadline = Instant::now() + timeout;
        let mut backoff = Duration::from_millis(100);
        let mut attempts = 0u32;
        loop {
            attempts += 1;
            let e = match Database::connect(self.options()?).await {
                Ok(db) => return Ok(db),
                Err(e) if !transient(&e) => return Err(Error::handler(e)),
                Err(e) => e,
            };
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(Error::msg(format!(
                    "sea-orm: cannot connect to the database: still failing after {timeout:?} \
                     ({attempts} attempts; {CONNECT_TIMEOUT_ENV} sets how long to retry): {e}"
                )));
            }
            tokio::time::sleep(backoff.min(left)).await;
            backoff = (backoff * 2).min(Duration::from_secs(2));
        }
    }

    /// The connection (a cheap clone of the pool handle), from
    /// [`DB_CONNECTED`] on. An `Error::NotReady` before `INITIALIZE` has
    /// connected, and after `SHUTDOWN` has closed it.
    pub fn db(&self) -> Result<DatabaseConnection, Error> {
        self.db
            .read()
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

    /// The options to connect with: the builder's, else those resolved at
    /// `LOAD`.
    fn options(&self) -> Result<ConnectOptions, Error> {
        if let Source::Options(o) = &self.source {
            return Ok((**o).clone());
        }
        self.resolved
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| Error::NotReady("the sea-orm connection options".into()))
    }

    /// [`SeaOrmSlice::from_env`]: the URL from the jam's [`DbConfig`].
    #[on(events::LOAD)]
    async fn load(self: Arc<Self>, config: Section<DbConfig>) -> Result<(), Error> {
        if !matches!(self.source, Source::Env) {
            return Ok(());
        }
        let url = config.url.as_ref().ok_or_else(|| {
            Error::Section(sandwich::SectionError::missing(
                DbConfig::NAME,
                DATABASE_URL_ENV,
            ))
        })?;
        let mut opts = ConnectOptions::new(url.expose().clone());
        opts.sqlx_logging(false);
        *self.resolved.lock().unwrap_or_else(|e| e.into_inner()) = Some(opts);
        Ok(())
    }

    #[on(events::INITIALIZE)]
    async fn initialize(
        self: Arc<Self>,
        loaf: Loaf,
        config: Section<DbConfig>,
    ) -> Result<(), Error> {
        // `DdlConfig` is declared so a bad value fails this slice at load;
        // the startup DDL reads it from the process environment only
        // (`ddl::env_config`), so no jam's settings reach another's DDL
        let db = self.connect(self.connect_timeout_from(&config)).await?;
        // stored first, so DB_CONNECTED / DB_MIGRATE handlers can take a `Db`;
        // a temporary guard, dropped at the `;`: never held across `.await`
        *self.db.write().unwrap_or_else(|e| e.into_inner()) = Some(db.clone());
        if let Err(e) = prepare(&loaf, &db, self.schema).await {
            self.db.write().unwrap_or_else(|e| e.into_inner()).take();
            // the error that matters is `e`; closing is best effort
            let _ = db.close().await;
            return Err(e);
        }
        loaf.emit(DB_READY, ()).await
    }

    /// Unhealthy while a security startup DDL is deferred (the process
    /// started with `PARTON_DDL_ALLOW_STALE`; see [`ddl`]).
    #[on(HEALTHZ_CHECK)]
    async fn healthz(self: Arc<Self>, ok: bool) -> Result<bool, Error> {
        let stale = ddl::deferred_security();
        if !stale.is_empty() {
            tracing::warn!(ddl = ?stale, "healthz: security startup DDL deferred");
        }
        Ok(ok && stale.is_empty())
    }

    /// Hold the Temporal workers while a security startup DDL is deferred
    /// (they would run activities against the old version).
    #[on(TEMPORAL_HOLD)]
    async fn temporal_hold(self: Arc<Self>, mut why: Vec<String>) -> Result<Vec<String>, Error> {
        why.extend(
            ddl::deferred_security()
                .into_iter()
                .map(|n| format!("security startup DDL `{n}` is deferred")),
        );
        Ok(why)
    }

    /// `parton_ddl_deferred{name,security}` (1 per deferred startup DDL)
    /// and `parton_ddl_deferred_security` (how many are security DDL).
    #[on(METRICS_REGISTRY)]
    async fn metrics(self: Arc<Self>, registry: Arc<prometheus::Registry>) -> Result<(), Error> {
        registry
            .register(Box::new(DeferredDdlCollector::new()))
            .handler_err()
    }

    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>) -> Result<(), Error> {
        let db = self.db.write().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(db) = db {
            db.close().await.handler_err()?;
        }
        Ok(())
    }
}

/// The deferred startup DDL, read at each scrape.
struct DeferredDdlCollector {
    each: prometheus::IntGaugeVec,
    security: prometheus::IntGauge,
}

impl DeferredDdlCollector {
    fn new() -> Self {
        DeferredDdlCollector {
            each: prometheus::IntGaugeVec::new(
                prometheus::Opts::new(
                    "parton_ddl_deferred",
                    "Startup DDL left out of date (its tables stayed locked), retried in the background",
                ),
                &["name", "security"],
            )
            .expect("valid metric"),
            security: prometheus::IntGauge::new(
                "parton_ddl_deferred_security",
                "Security startup DDL deferred (the process reports unhealthy)",
            )
            .expect("valid metric"),
        }
    }
}

impl prometheus::core::Collector for DeferredDdlCollector {
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        let mut d = self.each.desc();
        d.extend(self.security.desc());
        d
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        self.each.reset();
        let all = ddl::deferred();
        for d in &all {
            self.each
                .with_label_values(&[d.name.as_str(), if d.security { "true" } else { "false" }])
                .set(1);
        }
        self.security
            .set(all.iter().filter(|d| d.security).count() as i64);
        let mut out = self.each.collect();
        out.extend(self.security.collect());
        out
    }
}

/// `DB_CONNECTED`, `DB_MIGRATE`, then `DB_SCHEMA` and the schema mode.
async fn prepare(loaf: &Loaf, db: &DatabaseConnection, mode: SchemaMode) -> Result<(), Error> {
    loaf.emit(DB_CONNECTED, ()).await?;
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

/// A connection the server (or something on the way) dropped while
/// connecting: reset, aborted, a broken pipe, an early end of stream, or
/// refused (after the driver's own wait). Anything else (bad credentials,
/// no such database, a bad URL, the pool's own timeout, TLS: sqlx's `Tls`
/// error, or an I/O error caused by a certificate or handshake failure,
/// [`tls_failure`]) is final.
fn transient(e: &sea_orm::DbErr) -> bool {
    #[cfg(any(feature = "sqlite", feature = "postgres", feature = "mysql"))]
    if let sea_orm::DbErr::Conn(sea_orm::RuntimeErr::SqlxError(e)) = e {
        if let sea_orm::sqlx::Error::Io(io) = &**e {
            use std::io::ErrorKind as K;
            if tls_failure(io) {
                return false;
            }
            return matches!(
                io.kind(),
                K::ConnectionReset
                    | K::ConnectionAborted
                    | K::BrokenPipe
                    | K::UnexpectedEof
                    | K::ConnectionRefused
            );
        }
    }
    let _ = e;
    false
}

/// Whether `e`, or anything in its source chain, is a TLS failure: a
/// certificate refused (unknown issuer, wrong name, expired), a handshake
/// that failed on garbage (TLS spoken to a server without it: rustls'
/// `InvalidData`), or TLS asked of a client built without it. That is the
/// configuration's, never transient. A connection dropped or refused, even
/// mid-handshake (an EOF, a reset), is not: it is the server's state.
/// Only each error's own `Display` is read (an outer `Debug` repeats the
/// whole chain).
#[cfg_attr(
    not(any(feature = "sqlite", feature = "postgres", feature = "mysql")),
    allow(dead_code)
)]
pub(crate) fn tls_failure(e: &(dyn std::error::Error + 'static)) -> bool {
    use std::io::ErrorKind as K;
    let mut next = Some(e);
    while let Some(e) = next {
        if let Some(io) = e.downcast_ref::<std::io::Error>() {
            match io.kind() {
                K::InvalidData => return true,
                K::ConnectionReset
                | K::ConnectionAborted
                | K::ConnectionRefused
                | K::BrokenPipe
                | K::UnexpectedEof => return false,
                _ => {}
            }
        }
        let text = e.to_string().to_ascii_lowercase();
        if ["certificate", "x509", "rustls", "tls"]
            .iter()
            .any(|m| text.contains(m))
        {
            return true;
        }
        next = e.source();
    }
    false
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

#[cfg(test)]
mod tests {
    #[test]
    fn the_deferred_ddl_gauges_list_each_one() {
        use prometheus::core::Collector;
        crate::ddl::remember("test.gauge", true, "locked");
        let c = super::DeferredDdlCollector::new();
        let families = c.collect();
        let each = families
            .iter()
            .find(|f| f.name() == "parton_ddl_deferred")
            .expect("the per-DDL gauge");
        assert!(each.get_metric().iter().any(|m| {
            m.get_label()
                .iter()
                .any(|l| l.name() == "name" && l.value() == "test.gauge")
                && m.get_label()
                    .iter()
                    .any(|l| l.name() == "security" && l.value() == "true")
                && m.get_gauge().get_value() == 1.0
        }));
        let security = families
            .iter()
            .find(|f| f.name() == "parton_ddl_deferred_security")
            .expect("the security count");
        assert!(security.get_metric()[0].get_gauge().get_value() >= 1.0);
        crate::ddl::forget("test.gauge");
        let again = c.collect();
        assert!(!again
            .iter()
            .flat_map(|f| f.get_metric())
            .any(|m| m.get_label().iter().any(|l| l.value() == "test.gauge")));
    }

    use super::*;

    /// An error with a message and a source, as layered transports build.
    #[derive(Debug)]
    struct Layer(
        &'static str,
        Option<Box<dyn std::error::Error + Send + Sync>>,
    );

    impl std::fmt::Display for Layer {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.0)
        }
    }

    impl std::error::Error for Layer {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            self.1.as_deref().map(|e| e as _)
        }
    }

    #[test]
    fn tls_failures_are_told_from_dropped_connections() {
        use std::io::{Error as Io, ErrorKind as K};
        let wrap = |inner: Io| Layer("error communicating with database", Some(Box::new(inner)));
        assert!(tls_failure(&wrap(Io::new(
            K::InvalidData,
            "invalid peer certificate: UnknownIssuer"
        ))));
        assert!(tls_failure(&Io::other(Layer(
            "invalid peer certificate: Expired",
            None
        ))));
        assert!(!tls_failure(&wrap(Io::new(
            K::UnexpectedEof,
            "tls handshake eof"
        ))));
        assert!(!tls_failure(&wrap(Io::new(
            K::ConnectionReset,
            "connection reset by peer"
        ))));
        assert!(!tls_failure(&Io::new(
            K::ConnectionRefused,
            "Connection refused"
        )));
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn tls_failures_are_never_retried() {
        use std::io::{Error as Io, ErrorKind as K};
        let conn = |io: Io| {
            sea_orm::DbErr::Conn(sea_orm::RuntimeErr::SqlxError(std::sync::Arc::new(
                sea_orm::sqlx::Error::Io(io),
            )))
        };
        assert!(transient(&conn(Io::new(K::ConnectionReset, "reset"))));
        assert!(transient(&conn(Io::new(
            K::UnexpectedEof,
            "tls handshake eof"
        ))));
        assert!(!transient(&conn(Io::new(
            K::InvalidData,
            "invalid peer certificate: UnknownIssuer"
        ))));
        assert!(!transient(&conn(Io::new(
            K::InvalidData,
            Layer("invalid peer certificate: NotValidForName", None)
        ))));
        assert!(!transient(&conn(Io::other(Layer(
            "invalid peer certificate: Expired",
            None
        )))));
    }
}

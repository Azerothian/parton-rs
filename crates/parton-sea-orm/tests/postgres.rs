//! `from_connector` with a Postgres pool whose hooks keep session state from
//! leaking between checkouts, the way manageware's store does.
//!
//! Needs the `postgres` feature (and `migration`, on by default, for the
//! migrate tests) and `POSTGRES_URL` (a login that may create databases and
//! roles); skipped without them. Each test makes its own database and role,
//! and drops both at the end.
#![cfg(feature = "postgres")]

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use parton_sea_orm::sqlx::{
    self,
    postgres::{PgConnectOptions, PgPoolOptions},
    Connection, PgConnection, PgPool,
};
use parton_sea_orm::{Db, SeaOrmSlice, DB_READY, DB_SCHEMA};
use sandwich::{slice, Error, Jam};
use sea_orm::{EntityTrait, SchemaBuilder, SqlxPostgresConnector};

mod note {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "note")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub title: String,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

struct Notes;

#[slice(name = "notes", depends(SeaOrmSlice))]
impl Notes {
    #[on(DB_SCHEMA)]
    async fn schema(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
        Ok(b.register(note::Entity))
    }

    /// Uses the raw pool from `Db`, as code on plain sqlx would.
    #[on(DB_READY)]
    async fn seed(self: Arc<Self>, db: Db) -> Result<(), Error> {
        let pool = db.pool::<PgPool>().ok_or_else(|| Error::msg("no PgPool"))?;
        sqlx::query("INSERT INTO note (title) VALUES ('hello')")
            .execute(pool)
            .await
            .map_err(Error::handler)?;
        Ok(())
    }
}

/// The pool, as manageware builds it: `after_release` resets the session's
/// settings and role, so the next checkout starts with no tenant.
async fn pool(options: PgConnectOptions) -> Result<PgPool, sqlx::Error> {
    PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|conn, _meta| {
            Box::pin(async move {
                sqlx::raw_sql("SET application_name = 'parton-test'")
                    .execute(conn)
                    .await
                    .map(drop)
            })
        })
        .after_release(|conn, _meta| {
            Box::pin(async move {
                sqlx::raw_sql("SELECT set_config('parton.tenant', '', false); RESET ROLE")
                    .execute(conn)
                    .await
                    .map(|_| true)
            })
        })
        .connect_with(options)
        .await
}

#[tokio::test]
async fn postgres_pool_hooks_reset_the_session_between_checkouts() {
    with_database("hooks", check).await;
}

/// Runs `test` on a database and a `NOLOGIN` role of its own (the login is
/// a member), then drops both, pass or fail. Returns early without
/// `POSTGRES_URL`.
async fn with_database<F, Fut>(tag: &str, test: F)
where
    F: FnOnce(PgConnectOptions, String) -> Fut,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let Ok(url) = std::env::var("POSTGRES_URL") else {
        eprintln!("POSTGRES_URL not set; skipping");
        return;
    };
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let run = format!("parton_test_{tag}_{}_{nanos}", std::process::id());
    let role = format!("{run}_api");

    let mut admin = PgConnection::connect(&url).await.unwrap();
    admin_sql(&mut admin, format!("CREATE DATABASE \"{run}\"")).await;
    admin_sql(&mut admin, format!("CREATE ROLE \"{role}\" NOLOGIN")).await;
    admin_sql(&mut admin, format!("GRANT \"{role}\" TO CURRENT_USER")).await;

    let options = url
        .parse::<PgConnectOptions>()
        .unwrap()
        .database(&run)
        .application_name("parton-before-hook");
    let result = tokio::spawn(test(options, role.clone())).await;

    admin_sql(&mut admin, format!("DROP DATABASE \"{run}\" WITH (FORCE)")).await;
    admin_sql(&mut admin, format!("DROP ROLE \"{role}\"")).await;
    let _ = admin.close().await;
    if let Err(e) = result {
        std::panic::resume_unwind(e.into_panic());
    }
}

/// One statement on its own (`CREATE DATABASE` can't share a batch).
async fn admin_sql(admin: &mut PgConnection, sql: String) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(admin)
        .await
        .unwrap();
}

async fn check(options: PgConnectOptions, role: String) {
    let (loaf, report) = Jam::new("t")
        .slice(SeaOrmSlice::from_connector(move || {
            let options = options.clone();
            async move {
                Ok::<_, sqlx::Error>(SqlxPostgresConnector::from_sqlx_postgres_pool(
                    pool(options).await?,
                ))
            }
        }))
        .slice(Notes)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();

    // SchemaMode::Apply made the table on our pool; DB_READY seeded it
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    assert_eq!(note::Entity::find().all(&db).await.unwrap().len(), 1);

    let pg: PgPool = loaf.get::<SeaOrmSlice>().unwrap().pool().unwrap();
    let login: String = sqlx::query_scalar("SELECT current_user::text")
        .fetch_one(&pg)
        .await
        .unwrap();
    let app: String = sqlx::query_scalar("SELECT current_setting('application_name')")
        .fetch_one(&pg)
        .await
        .unwrap();
    assert_eq!(app, "parton-test", "after_connect ran");

    // a stray session-level SET on one checkout...
    {
        let mut conn = pg.acquire().await.unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "SET ROLE \"{role}\"; SELECT set_config('parton.tenant', 't1', false)"
        )))
        .execute(&mut *conn)
        .await
        .unwrap();
    }
    // ...is gone on the next one (max_connections 1: the same connection)
    let (user, tenant): (String, String) = sqlx::query_as(
        "SELECT current_user::text, coalesce(current_setting('parton.tenant', true), '')",
    )
    .fetch_one(&pg)
    .await
    .unwrap();
    assert_eq!(user, login, "after_release reset the role");
    assert_eq!(tenant, "", "after_release reset the tenant");

    // per-transaction role and setting end with the transaction
    let mut tx = pg.begin().await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SET LOCAL ROLE \"{role}\"; SELECT set_config('parton.tenant', 't2', true)"
    )))
    .execute(&mut *tx)
    .await
    .unwrap();
    let (user, tenant): (String, String) =
        sqlx::query_as("SELECT current_user::text, current_setting('parton.tenant')")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
    assert_eq!((user.as_str(), tenant.as_str()), (role.as_str(), "t2"));
    tx.commit().await.unwrap();

    loaf.shutdown().await.unwrap();
    assert!(pg.is_closed());
}

/// manageware's migrate, on `DB_MIGRATE`: raw SQL migrations through a
/// `MigratorTrait`, under an advisory lock so two instances starting at once
/// take turns.
#[cfg(feature = "migration")]
mod migrate {
    use super::*;
    use parton_sea_orm::sea_orm_migration::{
        async_trait::async_trait, MigrationName, MigrationTrait, MigratorTrait, SchemaManager,
    };
    use parton_sea_orm::{SchemaMode, DB_MIGRATE};
    use sea_orm::{ConnectionTrait, TransactionTrait};

    struct RawSql(&'static str, &'static str);

    impl MigrationName for RawSql {
        fn name(&self) -> &str {
            self.0
        }
    }

    #[async_trait]
    impl MigrationTrait for RawSql {
        async fn up(&self, m: &SchemaManager) -> Result<(), sea_orm::DbErr> {
            m.get_connection()
                .execute_unprepared(self.1)
                .await
                .map(drop)
        }
    }

    struct Migrator;

    impl MigratorTrait for Migrator {
        fn migrations() -> Vec<Box<dyn MigrationTrait>> {
            vec![
                Box::new(RawSql(
                    "0001_things",
                    "CREATE TABLE thing (id serial PRIMARY KEY, name text NOT NULL)",
                )),
                // slow enough that the other instance has to wait on the lock
                Box::new(RawSql(
                    "0002_seed",
                    "SELECT pg_sleep(0.2); INSERT INTO thing (name) VALUES ('first')",
                )),
            ]
        }
    }

    struct Migrate;

    #[slice(name = "migrate", depends(SeaOrmSlice))]
    impl Migrate {
        #[on(DB_MIGRATE)]
        async fn migrate(self: Arc<Self>, db: Db) -> Result<(), Error> {
            let txn = db.begin().await.map_err(Error::handler)?;
            txn.execute_unprepared("SELECT pg_advisory_xact_lock(7243)")
                .await
                .map_err(Error::handler)?;
            Migrator::up(&txn, None).await.map_err(Error::handler)?;
            txn.commit().await.map_err(Error::handler)
        }
    }

    async fn instance(options: PgConnectOptions) -> sandwich::Loaf {
        let (loaf, report) = Jam::new("t")
            .slice(
                SeaOrmSlice::from_connector(move || {
                    let options = options.clone();
                    async move {
                        Ok::<_, sqlx::Error>(SqlxPostgresConnector::from_sqlx_postgres_pool(
                            pool(options).await?,
                        ))
                    }
                })
                .schema_mode(SchemaMode::None),
            )
            .slice(Migrate)
            .load()
            .await
            .unwrap();
        assert!(report.failures.is_empty(), "{:?}", report.failures);
        loaf
    }

    #[tokio::test]
    async fn two_instances_migrate_once_under_an_advisory_lock() {
        with_database("migrate", |options, _role| async move {
            let (a, b) = (instance(options.clone()).await, instance(options).await);
            let (ra, rb) = tokio::join!(a.start(), b.start());
            ra.unwrap();
            rb.unwrap();

            let pg: PgPool = a.get::<SeaOrmSlice>().unwrap().pool().unwrap();
            let things: i64 = sqlx::query_scalar("SELECT count(*) FROM thing")
                .fetch_one(&pg)
                .await
                .unwrap();
            assert_eq!(things, 1, "the seed ran once");
            let applied: i64 = sqlx::query_scalar("SELECT count(*) FROM seaql_migrations")
                .fetch_one(&pg)
                .await
                .unwrap();
            assert_eq!(applied, 2);
            a.shutdown().await.unwrap();
            b.shutdown().await.unwrap();
        })
        .await;
    }

    /// The same migrator as a schema mode, for apps that need no lock.
    #[tokio::test]
    async fn schema_mode_migrate_on_postgres() {
        with_database("mode", |options, _role| async move {
            let (loaf, _) = Jam::new("t")
                .slice(
                    SeaOrmSlice::from_connector(move || {
                        let options = options.clone();
                        async move {
                            Ok::<_, sqlx::Error>(SqlxPostgresConnector::from_sqlx_postgres_pool(
                                pool(options).await?,
                            ))
                        }
                    })
                    .schema_mode(SchemaMode::migrate::<Migrator>()),
                )
                .load()
                .await
                .unwrap();
            loaf.start().await.unwrap();
            let pg: PgPool = loaf.get::<SeaOrmSlice>().unwrap().pool().unwrap();
            let things: i64 = sqlx::query_scalar("SELECT count(*) FROM thing")
                .fetch_one(&pg)
                .await
                .unwrap();
            assert_eq!(things, 1);
            loaf.shutdown().await.unwrap();
        })
        .await;
    }
}

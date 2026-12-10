//! `from_connector` / `from_pool` and the raw pool with MySQL, and the
//! migrations on MySQL.
//!
//! Needs the `mysql` feature (and `migration`, on by default, for the
//! migrate tests) and `MYSQL_URL` (a login that may create databases);
//! skipped without them. Each test makes its own database and drops it at
//! the end.
#![cfg(feature = "mysql")]

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use parton_sea_orm::sqlx::{
    self,
    mysql::{MySqlConnectOptions, MySqlPoolOptions},
    Connection, MySqlConnection, MySqlPool,
};
use parton_sea_orm::{Db, SeaOrmSlice, DB_READY, DB_SCHEMA};
use sandwich::{slice, Error, Jam};
use sea_orm::{EntityTrait, SchemaBuilder, SqlxMySqlConnector};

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
        let pool = db
            .pool::<MySqlPool>()
            .ok_or_else(|| Error::msg("no MySqlPool"))?;
        sqlx::query("INSERT INTO note (title) VALUES ('hello')")
            .execute(pool)
            .await
            .map_err(Error::handler)?;
        Ok(())
    }
}

/// A one-connection pool: `after_connect` marks the session, and
/// `after_release` clears a session variable so it can't leak to the next
/// checkout.
async fn pool(options: MySqlConnectOptions) -> Result<MySqlPool, sqlx::Error> {
    MySqlPoolOptions::new()
        .max_connections(1)
        .after_connect(|conn, _meta| {
            Box::pin(async move {
                sqlx::raw_sql("SET @parton_hook = 'connected'")
                    .execute(conn)
                    .await
                    .map(drop)
            })
        })
        .after_release(|conn, _meta| {
            Box::pin(async move {
                sqlx::raw_sql("SET @parton_tenant = NULL")
                    .execute(conn)
                    .await
                    .map(|_| true)
            })
        })
        .connect_with(options)
        .await
}

fn connector(options: MySqlConnectOptions) -> SeaOrmSlice {
    SeaOrmSlice::from_connector(move || {
        let options = options.clone();
        async move {
            Ok::<_, sqlx::Error>(SqlxMySqlConnector::from_sqlx_mysql_pool(
                pool(options).await?,
            ))
        }
    })
}

/// Runs `test` on a database of its own, then drops it, pass or fail.
/// Returns early without `MYSQL_URL`.
async fn with_database<F, Fut>(tag: &str, test: F)
where
    F: FnOnce(MySqlConnectOptions) -> Fut,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let Ok(url) = std::env::var("MYSQL_URL") else {
        eprintln!("MYSQL_URL not set; skipping");
        return;
    };
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let run = format!("parton_test_{tag}_{}_{nanos}", std::process::id());

    let mut admin = MySqlConnection::connect(&url).await.unwrap();
    admin_sql(&mut admin, format!("CREATE DATABASE `{run}`")).await;
    let options = url.parse::<MySqlConnectOptions>().unwrap().database(&run);
    let result = tokio::spawn(test(options)).await;
    admin_sql(&mut admin, format!("DROP DATABASE `{run}`")).await;
    let _ = admin.close().await;
    if let Err(e) = result {
        std::panic::resume_unwind(e.into_panic());
    }
}

async fn admin_sql(admin: &mut MySqlConnection, sql: String) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(admin)
        .await
        .unwrap();
}

/// A session variable as text ('' when NULL).
async fn session_var(pool: &MySqlPool, name: &str) -> String {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT CAST(COALESCE(@{name}, '') AS CHAR)"
    )))
    .fetch_one(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn mysql_connector_keeps_the_hooks_and_the_schema() {
    with_database("hooks", |options| async move {
        let (loaf, report) = Jam::new("t")
            .slice(connector(options))
            .slice(Notes)
            .load()
            .await
            .unwrap();
        assert!(report.failures.is_empty(), "{:?}", report.failures);
        loaf.start().await.unwrap();

        // SchemaMode::Apply made the table on our pool; DB_READY seeded it
        let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
        assert_eq!(note::Entity::find().all(&db).await.unwrap().len(), 1);

        let my: MySqlPool = loaf.get::<SeaOrmSlice>().unwrap().pool().unwrap();
        assert_eq!(session_var(&my, "parton_hook").await, "connected");

        // a session variable set on one checkout...
        {
            let mut conn = my.acquire().await.unwrap();
            sqlx::raw_sql("SET @parton_tenant = 't1'")
                .execute(&mut *conn)
                .await
                .unwrap();
            let seen: String = sqlx::query_scalar("SELECT CAST(@parton_tenant AS CHAR)")
                .fetch_one(&mut *conn)
                .await
                .unwrap();
            assert_eq!(seen, "t1");
        }
        // ...is gone on the next one (max_connections 1: the same connection)
        assert_eq!(session_var(&my, "parton_tenant").await, "");
        assert_eq!(session_var(&my, "parton_hook").await, "connected");

        // the wrong pool type is None / an error, not a panic
        #[cfg(feature = "sqlite")]
        {
            assert!(Db::from(db.clone()).pool::<sqlx::SqlitePool>().is_none());
            let slice = loaf.get::<SeaOrmSlice>().unwrap();
            assert!(slice.pool::<sqlx::SqlitePool>().is_err());
        }

        loaf.shutdown().await.unwrap();
        assert!(my.is_closed());
    })
    .await;
}

#[tokio::test]
async fn mysql_from_pool_uses_and_closes_the_pool() {
    with_database("from_pool", |options| async move {
        let my = pool(options).await.unwrap();
        let (loaf, _) = Jam::new("t")
            .slice(SeaOrmSlice::from_pool(my.clone()))
            .slice(Notes)
            .load()
            .await
            .unwrap();
        loaf.start().await.unwrap();
        let n: i64 = sqlx::query_scalar("SELECT count(*) FROM note")
            .fetch_one(&my)
            .await
            .unwrap();
        assert_eq!(n, 1);
        let back: MySqlPool = loaf.get::<SeaOrmSlice>().unwrap().pool().unwrap();
        assert_eq!(session_var(&back, "parton_hook").await, "connected");
        loaf.shutdown().await.unwrap();
        assert!(my.is_closed(), "SHUTDOWN closed the given pool");
        let e = loaf.start().await.unwrap_err();
        assert!(e.to_string().contains("from_connector"), "{e}");
    })
    .await;
}

/// Raw SQL migrations through a `MigratorTrait`, on MySQL.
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
                    "CREATE TABLE thing (id INT AUTO_INCREMENT PRIMARY KEY, name TEXT NOT NULL)",
                )),
                // slow enough that the other instance has to wait on the lock
                Box::new(RawSql(
                    "0002_seed",
                    "INSERT INTO thing (name) SELECT 'first' FROM (SELECT SLEEP(0.2)) s",
                )),
            ]
        }
    }

    /// MySQL's advisory lock is per session: take it on the transaction's
    /// connection, run the migrator there, and release it.
    struct Migrate;

    #[slice(name = "migrate", depends(SeaOrmSlice))]
    impl Migrate {
        #[on(DB_MIGRATE)]
        async fn migrate(self: Arc<Self>, db: Db) -> Result<(), Error> {
            let txn = db.begin().await.map_err(Error::handler)?;
            txn.execute_unprepared("DO GET_LOCK('parton_migrate', 30)")
                .await
                .map_err(Error::handler)?;
            let up = Migrator::up(&txn, None).await;
            txn.execute_unprepared("DO RELEASE_LOCK('parton_migrate')")
                .await
                .map_err(Error::handler)?;
            up.map_err(Error::handler)?;
            txn.commit().await.map_err(Error::handler)
        }
    }

    async fn count(pool: &MySqlPool, table: &str) -> i64 {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT count(*) FROM {table}")))
            .fetch_one(pool)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn mysql_two_instances_migrate_once_under_get_lock() {
        with_database("migrate", |options| async move {
            let mut loaves = Vec::new();
            for _ in 0..2 {
                let (loaf, report) = Jam::new("t")
                    .slice(connector(options.clone()).schema_mode(SchemaMode::None))
                    .slice(Migrate)
                    .load()
                    .await
                    .unwrap();
                assert!(report.failures.is_empty(), "{:?}", report.failures);
                loaves.push(loaf);
            }
            let (ra, rb) = tokio::join!(loaves[0].start(), loaves[1].start());
            ra.unwrap();
            rb.unwrap();
            let my: MySqlPool = loaves[0].get::<SeaOrmSlice>().unwrap().pool().unwrap();
            assert_eq!(count(&my, "thing").await, 1, "the seed ran once");
            assert_eq!(count(&my, "seaql_migrations").await, 2);
            for loaf in &loaves {
                loaf.shutdown().await.unwrap();
            }
        })
        .await;
    }

    #[tokio::test]
    async fn mysql_schema_mode_migrate_runs_once_across_restarts() {
        with_database("mode", |options| async move {
            let (loaf, _) = Jam::new("t")
                .slice(connector(options).schema_mode(SchemaMode::migrate::<Migrator>()))
                .load()
                .await
                .unwrap();
            for _ in 0..2 {
                // the connector builds a fresh pool each time; the second
                // start finds nothing pending, so the seed isn't run twice
                loaf.start().await.unwrap();
                let my: MySqlPool = loaf.get::<SeaOrmSlice>().unwrap().pool().unwrap();
                assert_eq!(count(&my, "thing").await, 1);
                assert_eq!(count(&my, "seaql_migrations").await, 2);
                loaf.shutdown().await.unwrap();
            }
        })
        .await;
    }
}

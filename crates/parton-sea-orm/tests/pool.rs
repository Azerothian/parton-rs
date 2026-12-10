//! `SeaOrmSlice::from_connector` / `from_pool` and the raw `sqlx` pool,
//! against in-memory SQLite.
#![cfg(feature = "sqlite")]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use parton_sea_orm::sqlx::{self, sqlite::SqlitePoolOptions, SqlitePool};
use parton_sea_orm::{Db, SchemaMode, SeaOrmSlice, DB_READY, DB_SCHEMA};
use sandwich::{slice, Error, Jam};
use sea_orm::{
    ActiveModelTrait, ConnectionTrait, DatabaseConnection, EntityTrait, SchemaBuilder, Set,
    SqlxSqliteConnector, Statement,
};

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

/// Contributes `note`, seeds a row, and records what its `Db` saw.
#[derive(Default)]
struct Notes {
    pool_seen: Mutex<Option<bool>>,
}

#[slice(name = "notes", depends(SeaOrmSlice))]
impl Notes {
    #[on(DB_SCHEMA)]
    async fn schema(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
        Ok(b.register(note::Entity))
    }

    #[on(DB_READY)]
    async fn seed(self: Arc<Self>, db: Db) -> Result<(), Error> {
        note::ActiveModel {
            title: Set("hello".into()),
            ..Default::default()
        }
        .insert(&*db)
        .await
        .map_err(Error::handler)?;
        *self.pool_seen.lock().unwrap() = Some(db.pool::<SqlitePool>().is_some());
        Ok(())
    }
}

/// Counts the hooks' calls.
#[derive(Default)]
struct Hooks {
    connects: AtomicUsize,
    releases: AtomicUsize,
}

/// A one-connection in-memory pool whose `after_connect` sets
/// `PRAGMA user_version = 7` and whose `after_release` counts returns:
/// hooks `ConnectOptions` can't express.
async fn hooked_pool(hooks: Arc<Hooks>) -> Result<SqlitePool, sqlx::Error> {
    let on_connect = hooks.clone();
    SqlitePoolOptions::new()
        .max_connections(1)
        .after_connect(move |conn, _meta| {
            on_connect.connects.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                sqlx::raw_sql("PRAGMA user_version = 7")
                    .execute(conn)
                    .await
                    .map(drop)
            })
        })
        .after_release(move |_conn, _meta| {
            hooks.releases.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(true) })
        })
        .connect("sqlite::memory:")
        .await
}

async fn user_version(db: &DatabaseConnection) -> i64 {
    let row = db
        .query_one_raw(Statement::from_string(
            db.get_database_backend(),
            "PRAGMA user_version",
        ))
        .await
        .unwrap()
        .unwrap();
    row.try_get_by_index::<i64>(0).unwrap()
}

#[tokio::test]
async fn from_connector_keeps_the_pool_hooks_and_the_schema() {
    let hooks = Arc::new(Hooks::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let (h, c) = (hooks.clone(), calls.clone());
    let notes = Arc::new(Notes::default());
    let (loaf, report) = Jam::new("t")
        .slice(SeaOrmSlice::from_connector(move || {
            let (h, c) = (h.clone(), c.clone());
            async move {
                c.fetch_add(1, Ordering::SeqCst);
                Ok::<_, sqlx::Error>(SqlxSqliteConnector::from_sqlx_sqlite_pool(
                    hooked_pool(h).await?,
                ))
            }
        }))
        .slice_arc(notes.clone())
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // SchemaMode::Apply ran on the connector's pool, and DB_READY seeded it
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    assert_eq!(note::Entity::find().all(&db).await.unwrap().len(), 1);
    assert_eq!(user_version(&db).await, 7, "after_connect ran");
    assert_eq!(hooks.connects.load(Ordering::SeqCst), 1);
    assert!(
        hooks.releases.load(Ordering::SeqCst) > 0,
        "after_release ran"
    );
    assert_eq!(*notes.pool_seen.lock().unwrap(), Some(true));

    // the connector runs again on a restart, with a fresh pool
    loaf.shutdown().await.unwrap();
    assert!(db.execute_unprepared("SELECT 1").await.is_err(), "closed");
    loaf.start().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    assert_eq!(note::Entity::find().all(&db).await.unwrap().len(), 1);
    loaf.shutdown().await.unwrap();
}

#[derive(Debug)]
struct NoDatabase;
impl std::fmt::Display for NoDatabase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("no database here")
    }
}
impl std::error::Error for NoDatabase {}

#[tokio::test]
async fn connector_error_fails_start_with_its_source() {
    let (loaf, _) = Jam::new("t")
        .slice(SeaOrmSlice::from_connector(|| async {
            Err::<DatabaseConnection, _>(NoDatabase)
        }))
        .slice(Notes::default())
        .load()
        .await
        .unwrap();
    let e = loaf.start().await.unwrap_err();
    assert!(matches!(&e, Error::Handler { slice, .. } if slice == "sea-orm"));
    assert!(e.source_error().unwrap().is::<NoDatabase>());
    assert!(matches!(
        SeaOrmSlice::from_loaf(&loaf),
        Err(Error::NotReady(_))
    ));
}

#[tokio::test]
async fn from_pool_uses_the_pool_and_closes_it_on_shutdown() {
    let hooks = Arc::new(Hooks::default());
    let pool = hooked_pool(hooks.clone()).await.unwrap();
    let (loaf, _) = Jam::new("t")
        .slice(SeaOrmSlice::from_pool(pool.clone()))
        .slice(Notes::default())
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();

    // the slice's pool is the one we built: a row seeded through SeaORM is
    // visible to plain sqlx on our handle (a second in-memory pool would be
    // empty)
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM note")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(n, 1);
    let slice = loaf.get::<SeaOrmSlice>().unwrap();
    let back: SqlitePool = slice.pool().unwrap();
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM note")
        .fetch_one(&back)
        .await
        .unwrap();
    assert_eq!(n, 1);
    assert_eq!(user_version(&slice.db().unwrap()).await, 7);

    loaf.shutdown().await.unwrap();
    assert!(pool.is_closed(), "SHUTDOWN closed the given pool");
    assert!(matches!(
        slice.pool::<SqlitePool>(),
        Err(Error::NotReady(_))
    ));

    // a closed pool can't come back: a clear error, not a dead connection
    let e = loaf.start().await.unwrap_err();
    assert!(e.to_string().contains("from_connector"), "{e}");
}

#[tokio::test]
async fn from_pool_keeps_schema_mode() {
    let pool = hooked_pool(Arc::default()).await.unwrap();
    let (loaf, _) = Jam::new("t")
        .slice(SeaOrmSlice::from_pool(pool).schema_mode(SchemaMode::None))
        .slice(Notes::default())
        .load()
        .await
        .unwrap();
    // no table, so DB_READY's seed fails start
    assert!(loaf.start().await.is_err());
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn pool_of_the_wrong_type_is_an_error_not_a_panic() {
    let pool = hooked_pool(Arc::default()).await.unwrap();
    let (loaf, _) = Jam::new("t")
        .slice(SeaOrmSlice::from_pool(pool))
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let slice = loaf.get::<SeaOrmSlice>().unwrap();
    let e = slice.pool::<sqlx::PgPool>().unwrap_err();
    assert!(
        e.to_string().contains("(Sqlite) is not a") && e.to_string().contains("Postgres"),
        "{e}"
    );
    assert!(Db::from(slice.db().unwrap())
        .pool::<sqlx::PgPool>()
        .is_none());
    loaf.shutdown().await.unwrap();
}

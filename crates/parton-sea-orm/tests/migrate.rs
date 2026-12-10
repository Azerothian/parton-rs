//! `DB_MIGRATE` and `SchemaMode::Migrate`, against SQLite.
#![cfg(feature = "sqlite")]

use std::sync::{Arc, Mutex};

use parton_sea_orm::{Db, SeaOrmSlice, DB_MIGRATE, DB_READY, DB_SCHEMA};
use sandwich::{slice, Error, Jam};
use sea_orm::{ConnectOptions, ConnectionTrait, EntityTrait, SchemaBuilder};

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

/// Runs a raw SQL migration on `DB_MIGRATE`, contributes `note`, and records
/// the order things happen in.
#[derive(Default)]
struct App {
    fail_migrate: bool,
    seen: Mutex<Vec<&'static str>>,
}

#[slice(name = "app", depends(SeaOrmSlice))]
impl App {
    #[on(DB_MIGRATE)]
    async fn migrate(self: Arc<Self>, db: Db) -> Result<(), Error> {
        self.seen.lock().unwrap().push("migrate");
        if self.fail_migrate {
            return Err(Error::msg("database is newer than this binary"));
        }
        db.execute_unprepared(
            "CREATE TABLE IF NOT EXISTS audit (id INTEGER PRIMARY KEY, what TEXT NOT NULL);
             INSERT INTO audit (what) VALUES ('migrated');",
        )
        .await
        .map_err(Error::handler)?;
        Ok(())
    }

    #[on(DB_SCHEMA)]
    async fn schema(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
        self.seen.lock().unwrap().push("schema");
        Ok(b.register(note::Entity))
    }

    #[on(DB_READY)]
    async fn ready(self: Arc<Self>) -> Result<(), Error> {
        self.seen.lock().unwrap().push("ready");
        Ok(())
    }
}

fn memory() -> SeaOrmSlice {
    let mut o = ConnectOptions::new("sqlite::memory:");
    o.max_connections(1).sqlx_logging(false);
    SeaOrmSlice::new(o)
}

async fn count(db: &sea_orm::DatabaseConnection, table: &str) -> i64 {
    let row = db
        .query_one_raw(sea_orm::Statement::from_string(
            db.get_database_backend(),
            format!("SELECT count(*) FROM {table}"),
        ))
        .await
        .unwrap()
        .unwrap();
    row.try_get_by_index::<i64>(0).unwrap()
}

#[tokio::test]
async fn db_migrate_runs_before_the_schema_with_a_db() {
    let app = Arc::new(App::default());
    let (loaf, _) = Jam::new("t")
        .slice(memory())
        .slice_arc(app.clone())
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    assert_eq!(*app.seen.lock().unwrap(), ["migrate", "schema", "ready"]);
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    assert_eq!(count(&db, "audit").await, 1, "the raw SQL ran");
    assert!(note::Entity::find().all(&db).await.unwrap().is_empty());
    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn db_migrate_error_fails_start_and_closes_the_connection() {
    let app = Arc::new(App {
        fail_migrate: true,
        ..Default::default()
    });
    let (loaf, _) = Jam::new("t")
        .slice(memory())
        .slice_arc(app.clone())
        .load()
        .await
        .unwrap();
    let e = loaf.start().await.unwrap_err();
    assert!(e.to_string().contains("newer than this binary"), "{e}");
    assert_eq!(
        *app.seen.lock().unwrap(),
        ["migrate"],
        "no schema, no ready"
    );
    assert!(matches!(
        SeaOrmSlice::from_loaf(&loaf),
        Err(Error::NotReady(_))
    ));
}

#[cfg(feature = "migration")]
mod migrator {
    use super::*;
    use parton_sea_orm::SchemaMode;
    use sea_orm_migration::{
        async_trait::async_trait, MigrationName, MigrationTrait, MigratorTrait, SchemaManager,
    };

    /// Raw SQL, as embedded `.sql` files would be.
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

    pub struct Migrator;

    impl MigratorTrait for Migrator {
        fn migrations() -> Vec<Box<dyn MigrationTrait>> {
            vec![
                Box::new(RawSql(
                    "0001_things",
                    "CREATE TABLE thing (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
                )),
                Box::new(RawSql(
                    "0002_seed",
                    "INSERT INTO thing (name) VALUES ('first')",
                )),
            ]
        }
    }

    pub struct Broken;

    impl MigratorTrait for Broken {
        fn migrations() -> Vec<Box<dyn MigrationTrait>> {
            vec![Box::new(RawSql("0001_broken", "CREATE TABLE ("))]
        }
    }

    /// A file database, so a second start sees the first one's migrations.
    struct TempDb(std::path::PathBuf);
    impl TempDb {
        fn new(tag: &str) -> Self {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .subsec_nanos();
            TempDb(std::env::temp_dir().join(format!(
                "parton-sea-orm-{tag}-{}-{nanos}.sqlite",
                std::process::id()
            )))
        }
        fn url(&self) -> String {
            format!("sqlite://{}?mode=rwc", self.0.display())
        }
    }
    impl Drop for TempDb {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    #[tokio::test]
    async fn schema_mode_migrate_runs_pending_migrations_once() {
        let file = TempDb::new("migrate");
        let app = Arc::new(App::default());
        let (loaf, _) = Jam::new("t")
            .slice(SeaOrmSlice::from_url(file.url()).schema_mode(SchemaMode::migrate::<Migrator>()))
            .slice_arc(app.clone())
            .load()
            .await
            .unwrap();
        loaf.start().await.unwrap();
        let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
        assert_eq!(count(&db, "thing").await, 1);
        assert_eq!(count(&db, "seaql_migrations").await, 2);
        // DB_SCHEMA ran, but its entities were not applied
        assert_eq!(*app.seen.lock().unwrap(), ["migrate", "schema", "ready"]);
        assert!(note::Entity::find().all(&db).await.is_err());
        loaf.shutdown().await.unwrap();

        // a second start finds nothing pending: the seed isn't run twice
        loaf.start().await.unwrap();
        let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
        assert_eq!(count(&db, "thing").await, 1);
        assert_eq!(count(&db, "seaql_migrations").await, 2);
        loaf.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_failed_migration_fails_start() {
        let (loaf, _) = Jam::new("t")
            .slice(memory().schema_mode(SchemaMode::migrate::<Broken>()))
            .load()
            .await
            .unwrap();
        let e = loaf.start().await.unwrap_err();
        assert!(matches!(&e, Error::Handler { slice, .. } if slice == "sea-orm"));
        assert!(e
            .source_error()
            .unwrap()
            .downcast_ref::<sea_orm::DbErr>()
            .is_some());
        assert!(SeaOrmSlice::from_loaf(&loaf).is_err());
    }

    #[test]
    fn migrate_modes_compare_by_migrator() {
        assert_eq!(
            SchemaMode::migrate::<Migrator>(),
            SchemaMode::migrate::<Migrator>()
        );
        assert_ne!(
            SchemaMode::migrate::<Migrator>(),
            SchemaMode::migrate::<Broken>()
        );
        assert!(format!("{:?}", SchemaMode::migrate::<Migrator>()).contains("Migrator"));
    }
}

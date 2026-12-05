//! Migrations over ormize's adapter interface, on SQLite.

use std::sync::{Arc, Mutex};

use gqlize::ormize::{describe, Models};
use parton_migrate::{run, MigrateSlice, Sql, Tables};
use parton_sea_orm::{ConnectOptions, Db, SchemaMode, SeaOrmSlice, DB_READY};
use sandwich::{slice, Error, Jam, Loaf};
use sea_orm::{ConnectionTrait, DbBackend, Statement};

mod tag {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "tags")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub label: String,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

fn notes_migration() -> Sql {
    Sql::new(
        "0001_notes",
        ["CREATE TABLE notes (id INTEGER PRIMARY KEY, text TEXT NOT NULL)"],
    )
}

fn tags() -> Tables {
    let registry = Models::new()
        .model(describe::<tag::Entity>("Tag"))
        .registry()
        .unwrap();
    Tables::new("0002_tags", &registry, &["Tag"]).unwrap()
}

/// Listed before `MigrateSlice`, and with no dependency on it: its
/// `DB_READY` handler still sees the migrated table.
#[derive(Default)]
struct Notes {
    seen: Mutex<Vec<String>>,
}

#[slice(name = "notes", depends(SeaOrmSlice))]
impl Notes {
    #[on(DB_READY)]
    async fn ready(self: Arc<Self>, db: Db) -> Result<(), Error> {
        let row = db
            .query_one_raw(Statement::from_string(
                DbBackend::Sqlite,
                "SELECT count(*) AS n FROM notes",
            ))
            .await
            .map_err(|e| Error::msg(format!("notes table missing: {e}")))?;
        let n: i64 = row.unwrap().try_get("", "n").unwrap();
        self.seen.lock().unwrap().push(format!("notes:{n}"));
        Ok(())
    }
}

fn sqlite() -> SeaOrmSlice {
    // one connection, so the in-memory database is the same one throughout
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1)
        .min_connections(1)
        .sqlx_logging(false);
    SeaOrmSlice::new(opts).schema_mode(SchemaMode::None)
}

async fn load(migrate: MigrateSlice, notes: Arc<Notes>) -> Loaf {
    let (loaf, report) = Jam::new("t")
        .slice(sqlite())
        .slice_arc(notes)
        .slice(migrate)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf
}

#[tokio::test(flavor = "multi_thread")]
async fn migrations_run_before_every_other_db_ready_handler() {
    let notes = Arc::new(Notes::default());
    let loaf = load(
        MigrateSlice::new()
            .migration(notes_migration())
            .migration(tags()),
        notes.clone(),
    )
    .await;
    // the migrations are first in DB_READY, ahead of the slice chain
    assert_eq!(loaf.handler_count(DB_READY), 2);
    loaf.initialize().await.unwrap();
    assert_eq!(*notes.seen.lock().unwrap(), ["notes:0"]);

    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let applied = db
        .query_all_raw(Statement::from_string(
            DbBackend::Sqlite,
            "SELECT name FROM parton_migrations ORDER BY name",
        ))
        .await
        .unwrap();
    let names: Vec<String> = applied
        .iter()
        .map(|r| r.try_get("", "name").unwrap())
        .collect();
    assert_eq!(names, ["0001_notes", "0002_tags"]);
    // ormize's DDL made the tags table
    db.execute_unprepared("INSERT INTO tags (label) VALUES ('x')")
        .await
        .unwrap();
    // nothing pending the second time
    let pool = gqlize::ormize::adapter::sea_orm::pool(db.clone());
    let again = run(&*pool, &[Arc::new(notes_migration()), Arc::new(tags())])
        .await
        .unwrap();
    assert!(again.is_empty());
    loaf.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failing_migration_fails_start_before_other_handlers() {
    let notes = Arc::new(Notes::default());
    let broken = Sql::new(
        "0001_broken",
        [
            "CREATE TABLE notes (id INTEGER PRIMARY KEY)",
            "THIS IS NOT SQL",
        ],
    );
    let loaf = load(MigrateSlice::new().migration(broken), notes.clone()).await;
    let e = loaf.initialize().await.unwrap_err();
    assert!(e.to_string().contains("migrate"), "{e}");
    assert!(notes.seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn needs_sea_orm() {
    let (_, report) = Jam::new("t")
        .slice(MigrateSlice::new().migration(notes_migration()))
        .load()
        .await
        .unwrap();
    assert!(report.failure("migrate").is_some());
}

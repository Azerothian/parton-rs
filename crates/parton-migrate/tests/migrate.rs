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

/// What the schema step finds: `DB_SCHEMA` runs after the `before_schema`
/// migrations and before the `DB_READY` ones.
#[derive(Default)]
struct Schema(Mutex<Vec<String>>);

#[slice(name = "schema-probe", depends(SeaOrmSlice))]
impl Schema {
    #[on(parton_sea_orm::DB_SCHEMA)]
    async fn schema(
        self: Arc<Self>,
        loaf: Loaf,
        b: sea_orm::SchemaBuilder,
    ) -> Result<sea_orm::SchemaBuilder, Error> {
        let db = SeaOrmSlice::from_loaf(&loaf)?;
        let has = |t: &'static str| {
            let db = db.clone();
            async move {
                db.execute_unprepared(&format!("SELECT 1 FROM {t}"))
                    .await
                    .is_ok()
            }
        };
        let seen = format!(
            "schema: kinds={} notes={}",
            has("kinds").await,
            has("notes").await
        );
        self.0.lock().unwrap().push(seen);
        Ok(b)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn before_schema_migrations_run_before_the_schema_step() {
    let notes = Arc::new(Notes::default());
    let probe = Arc::new(Schema::default());
    let (loaf, report) = Jam::new("t")
        .slice(sqlite())
        .slice_arc(notes.clone())
        .slice_arc(probe.clone())
        .slice(
            MigrateSlice::new()
                .before_schema(Sql::new(
                    "0000_kinds",
                    ["CREATE TABLE kinds (id INTEGER PRIMARY KEY)"],
                ))
                .migration(notes_migration()),
        )
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    assert_eq!(loaf.handler_count(parton_sea_orm::DB_CONNECTED), 1);
    loaf.initialize().await.unwrap();
    assert_eq!(*probe.0.lock().unwrap(), ["schema: kinds=true notes=false"]);
    assert_eq!(*notes.seen.lock().unwrap(), ["notes:0"]);
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let n: i64 = db
        .query_one_raw(Statement::from_string(
            DbBackend::Sqlite,
            "SELECT count(*) AS n FROM parton_migrations",
        ))
        .await
        .unwrap()
        .unwrap()
        .try_get("", "n")
        .unwrap();
    assert_eq!(n, 2, "both lists are recorded in the one table");
    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_name_may_appear_once_across_both_lists() {
    let (_, report) = Jam::new("t")
        .slice(sqlite())
        .slice(
            MigrateSlice::new()
                .before_schema(notes_migration())
                .migration(notes_migration()),
        )
        .load()
        .await
        .unwrap();
    let f = report.failure("migrate").expect("refused at load");
    assert!(f.to_string().contains("listed twice"), "{f}");
}

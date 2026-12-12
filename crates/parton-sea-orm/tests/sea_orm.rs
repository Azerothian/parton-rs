//! Lifecycle tests for `SeaOrmSlice` against in-memory SQLite.

use std::sync::{Arc, Mutex};

use parton_sea_orm::{Db, SchemaMode, SeaOrmSlice, DB_CONNECTED, DB_READY, DB_SCHEMA};
use sandwich::{events, slice, testing, Ctx, Error, Jam, Loaf, Registrar, Slice};
use sea_orm::{
    ActiveModelTrait, ConnectOptions, ConnectionTrait, DbErr, EntityTrait, SchemaBuilder, Set,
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

mod tag {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "tag")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub note_id: i32,
        pub label: String,
        #[sea_orm(belongs_to, from = "note_id", to = "id")]
        pub note: BelongsTo<super::note::Entity>,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

/// Contributes `note` and seeds one row once the database is ready.
#[derive(Default)]
struct Notes {
    shutdown_saw: Mutex<Option<usize>>,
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
        Ok(())
    }

    /// Runs before sea-orm's SHUTDOWN (reverse dependency order), so the
    /// database is still open here.
    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>, db: Db) -> Result<(), Error> {
        let n = note::Entity::find()
            .all(&*db)
            .await
            .map_err(Error::handler)?
            .len();
        *self.shutdown_saw.lock().unwrap() = Some(n);
        Ok(())
    }
}

/// Contributes `tag`, which has a foreign key to `note`.
struct Tags;
impl Slice for Tags {
    fn name(&self) -> &str {
        "tags"
    }
    fn register(self: Arc<Self>, r: &mut Registrar<Self>) {
        r.on(DB_SCHEMA, |_s, _cx, b: SchemaBuilder| async move {
            Ok(b.register(tag::Entity))
        });
    }
}

#[derive(Default)]
struct Errors(Mutex<Vec<String>>);
impl Slice for Errors {
    fn name(&self) -> &str {
        "errors"
    }
    fn register(self: Arc<Self>, r: &mut Registrar<Self>) {
        r.on_signal(events::UNCAUGHT_ERROR, |s, cx: Ctx<Error>| async move {
            s.0.lock().unwrap().push(cx.args.to_string());
            Ok(())
        });
    }
}

/// `sqlite::memory:` gives every pooled connection its own database.
fn memory() -> SeaOrmSlice {
    let mut o = ConnectOptions::new("sqlite::memory:");
    o.max_connections(1).sqlx_logging(false);
    SeaOrmSlice::new(o)
}

#[tokio::test]
async fn schema_is_collected_applied_and_seeded() {
    let notes = Arc::new(Notes::default());
    let (loaf, report) = Jam::new("t")
        .slice(memory())
        .slice_arc(notes.clone())
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();

    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let all = note::Entity::find().all(&db).await.unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].title, "hello");

    loaf.shutdown().await.unwrap();
    assert_eq!(*notes.shutdown_saw.lock().unwrap(), Some(1));
    assert_eq!(
        loaf.crumb(events::SHUTDOWN).unwrap(),
        ["notes", "sea-orm"],
        "dependents shut down first"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn contribution_order_does_not_matter_for_foreign_keys() {
    // `tags` is listed first, so `tag` is registered before `note`
    let jam = Jam::new("t")
        .slice(Tags)
        .slice(memory())
        .slice(Notes::default());
    testing::run(jam, |loaf: Loaf| async move {
        assert_eq!(loaf.crumb(DB_SCHEMA).unwrap(), ["tags", "notes"]);
        let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
        db.execute_unprepared("PRAGMA foreign_keys = ON")
            .await
            .unwrap();
        let orphan = tag::ActiveModel {
            note_id: Set(99),
            label: Set("orphan".into()),
            ..Default::default()
        }
        .insert(&db)
        .await;
        assert!(orphan.is_err(), "the foreign key exists");
    })
    .await;
}

/// On `DB_CONNECTED`, a table the schema step does not know about (as an
/// extension a column type needs would be), and what it saw.
#[derive(Default)]
struct Bootstrap(Mutex<Vec<String>>);

#[slice(name = "bootstrap", depends(SeaOrmSlice))]
impl Bootstrap {
    #[on(DB_CONNECTED)]
    async fn connected(self: Arc<Self>, db: Db) -> Result<(), Error> {
        // the schema is not applied yet
        let note = db.execute_unprepared("SELECT 1 FROM note").await.is_ok();
        db.execute_unprepared("CREATE TABLE ext (id INTEGER PRIMARY KEY)")
            .await
            .map_err(Error::handler)?;
        self.0
            .lock()
            .unwrap()
            .push(format!("connected note={note}"));
        Ok(())
    }

    #[on(DB_SCHEMA)]
    async fn schema(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
        self.0.lock().unwrap().push("schema".into());
        Ok(b)
    }

    #[on(DB_READY)]
    async fn ready(self: Arc<Self>, db: Db) -> Result<(), Error> {
        let ext = db.execute_unprepared("SELECT 1 FROM ext").await.is_ok();
        self.0.lock().unwrap().push(format!("ready ext={ext}"));
        Ok(())
    }
}

#[tokio::test]
async fn db_connected_runs_before_the_schema_with_the_connection() {
    let boot = Arc::new(Bootstrap::default());
    let jam = Jam::new("t")
        .slice(memory())
        .slice(Notes::default())
        .slice_arc(boot.clone());
    testing::run(jam, |_| async {}).await;
    assert_eq!(
        *boot.0.lock().unwrap(),
        ["connected note=false", "schema", "ready ext=true"]
    );
}

#[tokio::test]
async fn schema_mode_none_creates_nothing() {
    let jam = Jam::new("t")
        .slice(memory().schema_mode(SchemaMode::None))
        .slice(Tags);
    testing::run(jam, |loaf: Loaf| async move {
        let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
        assert!(tag::Entity::find().all(&db).await.is_err());
    })
    .await;
}

#[tokio::test]
async fn db_is_not_ready_before_start_or_after_shutdown() {
    let (loaf, _) = Jam::new("t").slice(memory()).load().await.unwrap();
    assert!(matches!(
        SeaOrmSlice::from_loaf(&loaf),
        Err(Error::NotReady(_))
    ));
    loaf.start().await.unwrap();
    let before = SeaOrmSlice::from_loaf(&loaf).unwrap();
    loaf.shutdown().await.unwrap();
    assert!(matches!(
        SeaOrmSlice::from_loaf(&loaf),
        Err(Error::NotReady(_))
    ));
    assert!(
        before.execute_unprepared("SELECT 1").await.is_err(),
        "pool closed"
    );
}

/// The `database` readiness check: not ready before the connection and
/// after the shutdown, ready while connected; never a liveness check; left
/// out with `readiness_check(false)`.
#[tokio::test]
async fn the_database_readiness_check_follows_the_connection() {
    use sandwich::Probe;
    let (loaf, _) = Jam::new("t").slice(memory()).load().await.unwrap();
    assert_eq!(loaf.check_names(Probe::Readiness), ["database"]);
    assert!(loaf.check_names(Probe::Liveness).is_empty());
    let check = |loaf: Loaf| async move {
        let report = loaf.readiness().await;
        report
            .checks
            .into_iter()
            .find(|c| c.name == parton_sea_orm::READINESS_CHECK)
            .unwrap()
            .result
    };
    let before = check(loaf.clone()).await.unwrap_err();
    assert!(before.contains("no database connection"), "{before}");
    loaf.start().await.unwrap();
    assert_eq!(check(loaf.clone()).await, Ok(()));
    assert!(loaf.readiness().await.is_ok());
    loaf.shutdown().await.unwrap();
    assert!(check(loaf.clone()).await.is_err());

    let (loaf, _) = Jam::new("t")
        .slice(memory().readiness_check(false))
        .load()
        .await
        .unwrap();
    assert!(loaf.check_names(Probe::Readiness).is_empty());
}

#[tokio::test]
async fn connect_failure_fails_start_with_the_db_error() {
    let errors = Arc::new(Errors::default());
    let jam = Jam::new("t")
        .slice(SeaOrmSlice::from_url(
            "sqlite:///definitely/not/a/dir/db.sqlite?mode=rw",
        ))
        .slice_arc(errors.clone());
    let e = testing::start_fails(jam).await;
    assert!(matches!(&e, Error::Handler { slice, .. } if slice == "sea-orm"));
    assert!(e.source_error().unwrap().downcast_ref::<DbErr>().is_some());
    assert_eq!(*errors.0.lock().unwrap(), [e.to_string()]);
}

#[tokio::test]
async fn restart_after_shutdown_reconnects() {
    let (loaf, _) = Jam::new("t")
        .slice(memory())
        .slice(Notes::default())
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    loaf.shutdown().await.unwrap();
    loaf.start().await.unwrap();
    // a fresh in-memory database, created and seeded again
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    assert_eq!(note::Entity::find().all(&db).await.unwrap().len(), 1);
    loaf.shutdown().await.unwrap();
}

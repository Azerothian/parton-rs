//! On Postgres (`DATABASE_URL`); skipped without it.

use std::sync::Arc;

use std::time::{Duration, Instant};

use parton_event_log::{startup_ddl, EventLogSlice};
use parton_sea_orm::ddl::{self, DdlOutcome};
use parton_sea_orm::{ConnectOptions, Db, SeaOrmSlice, DB_READY};
use sandwich::{slice, Error, Jam, ResultExt};
use sea_orm::{ConnectionTrait, DbBackend, Statement, TransactionTrait};

/// Creates the logged table in `DB_READY`, before the event log's handler.
struct Notes;

#[slice(name = "notes")]
impl Notes {
    #[on(DB_READY)]
    async fn table(self: Arc<Self>, db: Db) -> Result<(), Error> {
        db.execute_unprepared("CREATE TABLE IF NOT EXISTS notes (id int PRIMARY KEY, text text)")
            .await
            .handler_err()?;
        Ok(())
    }
}

#[tokio::test]
async fn writes_are_logged_with_the_user_and_the_log_is_append_only() {
    let Some(url) = std::env::var("DATABASE_URL")
        .ok()
        .filter(|u| u.starts_with("postgres"))
    else {
        eprintln!("skipped: needs DATABASE_URL (Postgres)");
        return;
    };
    let mut opts = ConnectOptions::new(url);
    opts.max_connections(2).sqlx_logging(false);
    let (loaf, _) = Jam::new("event-log")
        .slice(SeaOrmSlice::new(opts))
        .slice(Notes)
        .slice(EventLogSlice::new().table("notes"))
        .load()
        .await
        .unwrap();
    loaf.initialize().await.unwrap();
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    db.execute_unprepared("DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'log_app') THEN CREATE ROLE log_app NOLOGIN; END IF; END $$; GRANT log_app TO CURRENT_USER; GRANT SELECT, INSERT, UPDATE ON notes TO log_app;").await.unwrap();

    // a system write, then a request's as user 7
    db.execute_unprepared("INSERT INTO notes VALUES (1, 'a')")
        .await
        .unwrap();
    let txn = db.begin().await.unwrap();
    txn.execute_unprepared("SET LOCAL ROLE log_app; SELECT set_config('app.user_id', '7', true); UPDATE notes SET text = 'b' WHERE id = 1;").await.unwrap();
    // the request role cannot read the log
    assert!(txn
        .execute_unprepared("SELECT * FROM notes_log")
        .await
        .is_err());
    txn.rollback().await.unwrap();
    let txn = db.begin().await.unwrap();
    txn.execute_unprepared("SET LOCAL ROLE log_app; SELECT set_config('app.user_id', '7', true); UPDATE notes SET text = 'b' WHERE id = 1;").await.unwrap();
    txn.commit().await.unwrap();

    let rows = db
        .query_all_raw(Statement::from_string(
            DbBackend::Postgres,
            "SELECT operation, row_data->>'text' AS text, user_id FROM notes_log ORDER BY id",
        ))
        .await
        .unwrap();
    let got: Vec<(String, String, Option<String>)> = rows
        .iter()
        .map(|r| {
            (
                r.try_get("", "operation").unwrap(),
                r.try_get("", "text").unwrap(),
                r.try_get("", "user_id").unwrap(),
            )
        })
        .collect();
    assert_eq!(
        got,
        [
            ("INSERT".into(), "a".into(), None),
            ("UPDATE".into(), "b".into(), Some("7".into()))
        ]
    );
    // append-only, even for the owner
    assert!(db
        .execute_unprepared("DELETE FROM notes_log")
        .await
        .is_err());
    assert!(db
        .execute_unprepared("UPDATE notes_log SET user_id = 'x'")
        .await
        .is_err());
    loaf.shutdown().await.unwrap();
}

/// Creates `memos` in `DB_READY`, before the event log's handler.
struct Memos;

#[slice(name = "memos")]
impl Memos {
    #[on(DB_READY)]
    async fn table(self: Arc<Self>, db: Db) -> Result<(), Error> {
        db.execute_unprepared("CREATE TABLE IF NOT EXISTS memos (id int PRIMARY KEY, text text)")
            .await
            .handler_err()?;
        Ok(())
    }
}

async fn memos_app(url: &str) -> sandwich::Loaf {
    let mut opts = ConnectOptions::new(url.to_string());
    opts.max_connections(2).sqlx_logging(false);
    let (loaf, report) = Jam::new("event-log-restart")
        .slice(SeaOrmSlice::new(opts))
        .slice(Memos)
        .slice(EventLogSlice::new().table("memos"))
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.initialize().await.unwrap();
    loaf
}

async fn logged(db: &sea_orm::DatabaseConnection) -> i64 {
    db.query_one_raw(Statement::from_string(
        DbBackend::Postgres,
        "SELECT count(*)::bigint AS n FROM memos_log",
    ))
    .await
    .unwrap()
    .unwrap()
    .try_get::<i64>("", "n")
    .unwrap()
}

/// A restart where the log did not change skips its DDL (no lock on the
/// logged table: a write's transaction open on it does not hold the start
/// up) and still logs. A changed log whose table stays locked is
/// maintenance DDL: deferred (the installed version keeps logging), listed
/// as not a security one (health unaffected), and applied in the background
/// once the lock is gone.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_skips_the_log_ddl_and_a_locked_change_is_deferred() {
    let Some(url) = std::env::var("DATABASE_URL")
        .ok()
        .filter(|u| u.starts_with("postgres"))
    else {
        eprintln!("skipped: needs DATABASE_URL (Postgres)");
        return;
    };
    let first = memos_app(&url).await;
    let db = SeaOrmSlice::from_loaf(&first).unwrap();
    assert!(startup_ddl("memos").unwrap().state(&db).await.unwrap().0);
    db.execute_unprepared("INSERT INTO memos VALUES (1, 'a')")
        .await
        .unwrap();
    assert_eq!(logged(&db).await, 1);
    first.shutdown().await.unwrap();

    let admin = sea_orm::Database::connect(&url).await.unwrap();
    let hold = admin.begin().await.unwrap();
    hold.execute_unprepared("INSERT INTO memos VALUES (2, 'held')")
        .await
        .unwrap();
    // the restart: nothing to do, at once
    let t = Instant::now();
    let again = memos_app(&url).await;
    let took = t.elapsed();
    assert!(took < Duration::from_secs(2), "the restart waited {took:?}");
    let db = SeaOrmSlice::from_loaf(&again).unwrap();
    db.execute_unprepared("INSERT INTO memos VALUES (3, 'b')")
        .await
        .unwrap();
    assert_eq!(logged(&db).await, 2, "the restarted app does not log");

    // another build's log, the table still locked: deferred, not security
    let current = startup_ddl("memos").unwrap();
    let changed = current
        .clone()
        .with_sql(format!("{}\n-- another build", current.sql()))
        .lock_timeout(Duration::from_millis(300))
        .attempts(1);
    let t = Instant::now();
    let out = changed.ensure_at_start(&db).await.unwrap();
    assert!(matches!(out, DdlOutcome::Deferred(_)), "{out:?}");
    assert!(t.elapsed() < Duration::from_secs(3), "{:?}", t.elapsed());
    let listed = ddl::deferred();
    assert!(
        listed
            .iter()
            .any(|d| d.name == changed.name() && !d.security),
        "{listed:?}"
    );
    assert!(!ddl::deferred_security().contains(&changed.name().to_string()));
    db.execute_unprepared("INSERT INTO memos VALUES (4, 'c')")
        .await
        .unwrap();
    assert_eq!(logged(&db).await, 3, "the installed log stopped");

    // the lock goes: applied in the background
    hold.rollback().await.unwrap();
    let t = Instant::now();
    while ddl::deferred().iter().any(|d| d.name == changed.name()) {
        assert!(
            t.elapsed() < Duration::from_secs(30),
            "not applied in the background"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(changed.ensure(&db).await.unwrap(), DdlOutcome::Current);
    // and this build's again
    assert_eq!(current.ensure(&db).await.unwrap(), DdlOutcome::Applied);
    db.execute_unprepared("INSERT INTO memos VALUES (5, 'd')")
        .await
        .unwrap();
    assert_eq!(logged(&db).await, 4);
    again.shutdown().await.unwrap();
    admin.close().await.ok();
}

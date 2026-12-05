//! On Postgres (`DATABASE_URL`); skipped without it.

use std::sync::Arc;

use parton_event_log::EventLogSlice;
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

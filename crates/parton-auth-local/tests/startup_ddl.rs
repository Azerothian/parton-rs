//! The disable trigger's startup DDL against a real Postgres
//! (`test-support/spicedb-stack.sh -p parton-auth-local --test startup_ddl`);
//! skipped without `DATABASE_URL` (Postgres). It makes a database of its own.
//!
//! A start where the trigger is current takes no lock on `users`: with a
//! login's transaction open on it (a row updated: `ROW EXCLUSIVE`, which
//! `DROP TRIGGER` waits for), the second start returns at once. A changed trigger waits at most its lock
//! timeout per try, is deferred (the installed one keeps working) and is
//! installed once the transaction ends.

use std::time::{Duration, Instant};

use parton_auth_local::disable_trigger_ddl;
use parton_sea_orm::ddl::DdlOutcome;
use sea_orm::{ConnectionTrait, Database, DbBackend, Statement, TransactionTrait};

const TABLES: &str = "
CREATE TABLE users (id serial PRIMARY KEY, user_name text NOT NULL, disabled boolean NOT NULL DEFAULT false);
CREATE TABLE password_resets (id serial PRIMARY KEY, user_id int NOT NULL, used_at timestamptz);
INSERT INTO users (user_name) VALUES ('alice'), ('bob');
INSERT INTO password_resets (user_id) VALUES (1), (2);
";

#[tokio::test(flavor = "multi_thread")]
async fn a_second_start_takes_no_lock_on_users() {
    let url = match std::env::var("DATABASE_URL") {
        Ok(u) if u.starts_with("postgres") => u,
        _ => {
            eprintln!("skipped: set DATABASE_URL (Postgres) to run");
            return;
        }
    };
    let admin = Database::connect(&url).await.unwrap();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let name = format!("auth_local_ddl_{:x}_{}", nanos, std::process::id());
    admin
        .execute_unprepared(&format!("CREATE DATABASE {name}"))
        .await
        .unwrap();
    let (base, _) = url.rsplit_once('/').unwrap();
    let db = Database::connect(format!("{base}/{name}")).await.unwrap();
    db.execute_unprepared(TABLES).await.unwrap();

    // the first start installs it; it works
    assert_eq!(
        disable_trigger_ddl().ensure(&db).await.unwrap(),
        DdlOutcome::Applied
    );
    db.execute_unprepared("UPDATE users SET disabled = true WHERE id = 2")
        .await
        .unwrap();
    let left = |db: &sea_orm::DatabaseConnection| {
        let db = db.clone();
        async move {
            db.query_one_raw(Statement::from_string(
                DbBackend::Postgres,
                "SELECT count(*)::bigint AS n FROM password_resets",
            ))
            .await
            .unwrap()
            .unwrap()
            .try_get::<i64>("", "n")
            .unwrap()
        }
    };
    assert_eq!(left(&db).await, 1, "disabling bob kept his link");

    // a login's transaction, open on `users`
    let login = db.begin().await.unwrap();
    login
        .execute_unprepared("UPDATE users SET user_name = user_name WHERE id = 1")
        .await
        .unwrap();

    // the second start: nothing to do, at once
    let t = Instant::now();
    assert_eq!(
        disable_trigger_ddl().ensure(&db).await.unwrap(),
        DdlOutcome::Current
    );
    let took = t.elapsed();
    assert!(took < Duration::from_secs(1), "the start waited {took:?}");

    // a changed trigger (another build's text): two tries of 300 ms, then
    // deferred, the installed one kept
    let current = disable_trigger_ddl();
    let changed = current
        .clone()
        .with_sql(format!("{}\n-- changed", current.sql()))
        .lock_timeout(Duration::from_millis(300))
        .attempts(2);
    let t = Instant::now();
    let out = changed.ensure(&db).await.unwrap();
    let took = t.elapsed();
    assert!(matches!(out, DdlOutcome::Deferred(_)), "{out:?}");
    assert!(
        took >= Duration::from_millis(600) && took < Duration::from_secs(5),
        "{took:?}"
    );

    // the login ends: the changed one is installed, and still works
    login.rollback().await.unwrap();
    assert_eq!(changed.ensure(&db).await.unwrap(), DdlOutcome::Applied);
    assert_eq!(changed.ensure(&db).await.unwrap(), DdlOutcome::Current);
    db.execute_unprepared("UPDATE users SET disabled = true WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(left(&db).await, 0);
    // and this build's text again: back to it
    assert_eq!(
        disable_trigger_ddl().ensure(&db).await.unwrap(),
        DdlOutcome::Applied
    );

    db.close().await.ok();
    admin
        .execute_unprepared(&format!("DROP DATABASE {name} WITH (FORCE)"))
        .await
        .unwrap();
}

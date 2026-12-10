//! The disable trigger's startup DDL against a real Postgres
//! (`test-support/spicedb-stack.sh -p parton-auth-local --test startup_ddl`);
//! skipped without `DATABASE_URL` (Postgres). It makes a database of its own.
//!
//! A start where the trigger is current takes no lock on `users`: with a
//! login's transaction open on it (a row updated: `ROW EXCLUSIVE`, which
//! `DROP TRIGGER` waits for), the second start returns at once. A changed trigger waits at most its lock
//! timeout per try, is deferred (the installed one keeps working) and is
//! installed once the transaction ends.
//!
//! The skip checks more than the marker: a trigger disabled out of band, a
//! function body or grant replaced out of band, are put back by the next
//! start, and so are a grant to a named role and an owner changed. A
//! security DDL that stays locked at a start refuses it, or (allowed)
//! starts it unhealthy until the background retry applies it. An older
//! build never replaces a newer version; a newer one restores itself, and
//! a process held on a deferred DDL that finds a newer version it cannot
//! run with stays held. A function changed alone applies while its table
//! is locked (each part is current by its own SQL); the parts it keeps take
//! its version, so an older build is refused when a newer one only added a
//! part; and a part that drops a later part's object reruns that part.

use std::sync::Arc;
use std::time::{Duration, Instant};

use parton_auth_local::disable_trigger_ddl;
use parton_healthz::HealthzSlice;
use parton_sea_orm::ddl::{self, DdlObject, DdlOutcome, DdlStatus, StartupDdl};
use parton_sea_orm::{Db, SeaOrmSlice, DB_READY};
use sandwich::{slice, Error, Jam, ResultExt};
use sea_orm::{ConnectionTrait, Database, DbBackend, Statement, TransactionTrait};

/// The tests that start with a DDL deferred, or refuse one, share the
/// process's list of deferred DDL (and the health it gives): one at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// A scratch database with the tables: `(admin, db, url, name)`.
async fn scratch(
    tag: &str,
) -> Option<(
    sea_orm::DatabaseConnection,
    sea_orm::DatabaseConnection,
    String,
    String,
)> {
    let url = match std::env::var("DATABASE_URL") {
        Ok(u) if u.starts_with("postgres") => u,
        _ => {
            eprintln!("skipped: set DATABASE_URL (Postgres) to run");
            return None;
        }
    };
    let admin = Database::connect(&url).await.unwrap();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let name = format!("auth_local_{tag}_{:x}_{}", nanos, std::process::id());
    admin
        .execute_unprepared(&format!("CREATE DATABASE {name}"))
        .await
        .unwrap();
    let (base, _) = url.rsplit_once('/').unwrap();
    let db_url = format!("{base}/{name}");
    let db = Database::connect(&db_url).await.unwrap();
    db.execute_unprepared(TABLES).await.unwrap();
    Some((admin, db, db_url, name))
}

async fn drop_db(admin: &sea_orm::DatabaseConnection, db: sea_orm::DatabaseConnection, name: &str) {
    db.close().await.ok();
    admin
        .execute_unprepared(&format!("DROP DATABASE {name} WITH (FORCE)"))
        .await
        .unwrap();
}

async fn text(db: &sea_orm::DatabaseConnection, q: &str) -> String {
    db.query_one_raw(Statement::from_string(DbBackend::Postgres, q.to_string()))
        .await
        .unwrap()
        .unwrap()
        .try_get::<String>("", "v")
        .unwrap()
}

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
    assert!(took < Duration::from_secs(2), "the start waited {took:?}");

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

/// A start puts back what was changed out of band: a disabled trigger, a
/// replaced function body, a grant added to the function.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_puts_back_a_disabled_trigger_or_a_replaced_function() {
    let Some((admin, db, _, name)) = scratch("drift").await else {
        return;
    };
    let ddl = disable_trigger_ddl();
    assert_eq!(ddl.ensure(&db).await.unwrap(), DdlOutcome::Applied);
    assert_eq!(ddl.ensure(&db).await.unwrap(), DdlOutcome::Current);
    let enabled = || {
        text(
            &db,
            "SELECT tgenabled::text AS v FROM pg_trigger WHERE tgname = 'auth_local_disabled_resets'",
        )
    };

    // disabled out of band: the restart enables it again, and it works
    db.execute_unprepared("ALTER TABLE users DISABLE TRIGGER auth_local_disabled_resets")
        .await
        .unwrap();
    assert_eq!(enabled().await, "D");
    assert!(
        !ddl.state(&db).await.unwrap().0,
        "a disabled trigger is current"
    );
    assert_eq!(ddl.ensure(&db).await.unwrap(), DdlOutcome::Applied);
    assert_eq!(enabled().await, "O");
    db.execute_unprepared("UPDATE users SET disabled = true WHERE id = 2")
        .await
        .unwrap();
    assert_eq!(
        text(
            &db,
            "SELECT count(*)::text AS v FROM password_resets WHERE user_id = 2"
        )
        .await,
        "0",
        "the re-enabled trigger revokes"
    );

    // the function's body replaced out of band (its comment kept): put back
    db.execute_unprepared(
        "CREATE OR REPLACE FUNCTION auth_local_revoke_resets() RETURNS trigger LANGUAGE plpgsql \
         SECURITY DEFINER SET search_path = pg_catalog, public AS $$ BEGIN RETURN NULL; END $$",
    )
    .await
    .unwrap();
    assert!(
        !ddl.state(&db).await.unwrap().0,
        "a replaced body is current"
    );
    assert_eq!(ddl.ensure(&db).await.unwrap(), DdlOutcome::Applied);
    assert!(text(
        &db,
        "SELECT prosrc AS v FROM pg_proc WHERE proname = 'auth_local_revoke_resets'"
    )
    .await
    .contains("DELETE FROM public.password_resets"));
    db.execute_unprepared("UPDATE users SET disabled = true WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(
        text(&db, "SELECT count(*)::text AS v FROM password_resets").await,
        "0"
    );

    // executable by everyone out of band: the grant is taken back
    db.execute_unprepared("GRANT EXECUTE ON FUNCTION auth_local_revoke_resets() TO PUBLIC")
        .await
        .unwrap();
    assert!(
        !ddl.state(&db).await.unwrap().0,
        "a changed grant is current"
    );
    assert_eq!(ddl.ensure(&db).await.unwrap(), DdlOutcome::Applied);
    assert_eq!(
        text(
            &db,
            "SELECT has_function_privilege('public', 'auth_local_revoke_resets()', 'EXECUTE')::text AS v"
        )
        .await,
        "false"
    );
    assert_eq!(ddl.ensure(&db).await.unwrap(), DdlOutcome::Current);

    // executable by a named role (the request role, say) out of band, and
    // the function given to it: the grant is taken back and the function
    // given back to the system
    let role = format!("auth_local_probe_{}", std::process::id());
    admin
        .execute_unprepared(&format!(
            "DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{role}') THEN \
             CREATE ROLE \"{role}\" NOLOGIN; END IF; END $$"
        ))
        .await
        .unwrap();
    let me = text(&db, "SELECT current_user::text AS v").await;
    let can = format!(
        "SELECT has_function_privilege('{role}', 'auth_local_revoke_resets()', 'EXECUTE')::text AS v"
    );
    let owner =
        "SELECT pg_get_userbyid(proowner)::text AS v FROM pg_proc WHERE proname = 'auth_local_revoke_resets'";
    db.execute_unprepared(&format!(
        "GRANT EXECUTE ON FUNCTION auth_local_revoke_resets() TO \"{role}\""
    ))
    .await
    .unwrap();
    assert_eq!(text(&db, &can).await, "true");
    assert!(
        !ddl.state(&db).await.unwrap().0,
        "a grant to a role is current"
    );
    assert_eq!(ddl.ensure(&db).await.unwrap(), DdlOutcome::Applied);
    assert_eq!(text(&db, &can).await, "false");
    db.execute_unprepared(&format!(
        "ALTER FUNCTION auth_local_revoke_resets() OWNER TO \"{role}\""
    ))
    .await
    .unwrap();
    assert_eq!(text(&db, owner).await, role);
    assert_eq!(text(&db, &can).await, "true", "the owner can run it");
    assert!(
        !ddl.state(&db).await.unwrap().0,
        "a changed owner is current"
    );
    assert_eq!(ddl.ensure(&db).await.unwrap(), DdlOutcome::Applied);
    assert_eq!(text(&db, owner).await, me);
    assert_eq!(text(&db, &can).await, "false");
    assert_eq!(ddl.ensure(&db).await.unwrap(), DdlOutcome::Current);
    drop_db(&admin, db, &name).await;
    admin
        .execute_unprepared(&format!("DROP ROLE IF EXISTS \"{role}\""))
        .await
        .unwrap();
}

/// Versions: an older build starting after a newer one never replaces its
/// DDL (it starts when the newer one says it may, else its start is
/// refused); a newer build starting after a downgrade (an old build from
/// before versions, or a rollback that allowed it) puts its own back.
#[tokio::test(flavor = "multi_thread")]
async fn an_older_build_never_downgrades_and_a_newer_one_restores() {
    let _one = SERIAL.lock().await;
    let Some((admin, db, _, name)) = scratch("versions").await else {
        return;
    };
    let old = disable_trigger_ddl();
    let new = old
        .clone()
        .with_sql(format!("{}\n-- version 2", old.sql()))
        .version(2);
    let trigger_marker = || {
        text(
            &db,
            "SELECT obj_description(t.oid, 'pg_trigger') AS v FROM pg_trigger t \
             WHERE tgname = 'auth_local_disabled_resets'",
        )
    };
    let is = |comment: String, marker: &str| comment.starts_with(&format!("{marker} "));
    assert_eq!(new.ensure_at_start(&db).await.unwrap(), DdlOutcome::Applied);
    let new_marker = new.markers()[1].clone();
    assert!(new_marker.contains(" v2/2 "), "{new_marker}");
    assert!(is(trigger_marker().await, &new_marker));

    // the old build (version 1) starts: the newer version is not
    // compatible with it (2 from 2): refused, nothing replaced
    let e = old
        .clone()
        .ensure_at_start(&db)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("not compatible") && e.contains("replace this process"),
        "{e}"
    );
    assert!(is(trigger_marker().await, &new_marker));
    assert_eq!(
        old.status(&db).await.unwrap(),
        DdlStatus::Newer {
            installed: 2,
            compatible_from: 2
        }
    );
    // `compatible from` changed alone (no SQL changed): nothing to install
    // (a part is current by its SQL; the version goes with the SQL)
    assert_eq!(
        new.clone().compatible_from(1).ensure(&db).await.unwrap(),
        DdlOutcome::Current
    );
    // a version 2 (another build's text) that lets version 1 run: the old
    // build starts, and leaves it as it is
    let lenient = new
        .clone()
        .with_sql(format!("{}\n-- lenient", new.sql()))
        .compatible_from(1);
    assert_eq!(lenient.ensure(&db).await.unwrap(), DdlOutcome::Applied);
    assert_eq!(
        old.clone().ensure_at_start(&db).await.unwrap(),
        DdlOutcome::Newer {
            installed: 2,
            compatible: true
        }
    );
    assert!(is(trigger_marker().await, &lenient.markers()[1]));

    // a downgrade happened anyway (a rollback that allowed it): the newer
    // build's next start puts its own back
    assert_eq!(
        old.clone().allow_downgrade(true).ensure(&db).await.unwrap(),
        DdlOutcome::Applied
    );
    assert!(is(trigger_marker().await, &old.markers()[1]));
    assert_eq!(
        new.status(&db).await.unwrap(),
        DdlStatus::Older { installed: 1 }
    );
    assert_eq!(new.ensure_at_start(&db).await.unwrap(), DdlOutcome::Applied);
    assert!(is(trigger_marker().await, &new_marker));
    // and an old build from before versions (a marker with no version)
    db.execute_unprepared(&format!(
        "COMMENT ON TRIGGER auth_local_disabled_resets ON users IS 'parton-ddl {} 0123 4567'",
        old.name()
    ))
    .await
    .unwrap();
    assert_eq!(
        new.status(&db).await.unwrap(),
        DdlStatus::Older { installed: 0 }
    );
    assert_eq!(new.ensure_at_start(&db).await.unwrap(), DdlOutcome::Applied);
    assert!(is(trigger_marker().await, &new_marker));
    assert_eq!(new.ensure_at_start(&db).await.unwrap(), DdlOutcome::Current);
    drop_db(&admin, db, &name).await;
}

/// Runs a startup DDL on `DB_READY`, as `AuthLocalSlice` does.
struct Installs(StartupDdl);

#[slice(name = "installs", depends(SeaOrmSlice))]
impl Installs {
    #[on(DB_READY)]
    async fn ready(self: Arc<Self>, db: Db) -> Result<(), Error> {
        self.0.ensure_at_start(&*db).await.handler_err()?;
        Ok(())
    }
}

async fn app(url: &str, ddl: StartupDdl) -> Result<sandwich::Loaf, Error> {
    let (loaf, report) = Jam::new("startup-ddl")
        .slice(SeaOrmSlice::from_url(url))
        .slice(HealthzSlice::bind("127.0.0.1:0"))
        .slice(Installs(ddl))
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await?;
    Ok(loaf)
}

/// A changed security DDL whose table stays locked: the start fails after
/// the deadline (the old trigger kept); allowed to start stale, the app
/// starts unhealthy, lists it, and the background retry applies it once the
/// lock is gone, when the app turns healthy.
#[tokio::test(flavor = "multi_thread")]
async fn a_deferred_security_ddl_refuses_the_start_or_starts_unhealthy() {
    let _one = SERIAL.lock().await;
    let Some((admin, db, url, name)) = scratch("deferred").await else {
        return;
    };
    assert_eq!(
        disable_trigger_ddl().ensure(&db).await.unwrap(),
        DdlOutcome::Applied
    );
    // the trigger's marker (its part's: the second)
    let installed = disable_trigger_ddl().markers()[1].clone();
    let changed = disable_trigger_ddl()
        .with_sql(format!("{}\n-- another build", disable_trigger_ddl().sql()))
        .lock_timeout(Duration::from_millis(300))
        .attempts(1)
        .deadline(Duration::from_millis(1500));
    let marker = || {
        text(
            &db,
            "SELECT split_part(obj_description(t.oid, 'pg_trigger'), ' ', 4) AS v \
             FROM pg_trigger t WHERE tgname = 'auth_local_disabled_resets'",
        )
    };
    let digest = |m: &str| m.split(' ').nth(3).unwrap().to_string();
    assert_eq!(marker().await, digest(&installed));

    // a login's transaction, open on `users`
    let login = db.begin().await.unwrap();
    login
        .execute_unprepared("UPDATE users SET user_name = user_name WHERE id = 1")
        .await
        .unwrap();

    // the default: the start fails once the deadline passes
    let t = Instant::now();
    let e = changed
        .clone()
        .allow_stale(false)
        .ensure_at_start(&db)
        .await
        .unwrap_err()
        .to_string();
    let took = t.elapsed();
    assert!(e.contains("start refused"), "{e}");
    assert!(
        took >= Duration::from_millis(1000) && took < Duration::from_secs(10),
        "{took:?}"
    );
    assert!(!ddl::deferred().iter().any(|d| d.name == changed.name()));
    let refused = app(&url, changed.clone().allow_stale(false)).await;
    let e = match refused {
        Ok(_) => panic!("the start is not refused"),
        Err(e) => e.to_string(),
    };
    assert!(e.contains("start refused"), "{e}");
    assert_eq!(
        marker().await,
        digest(&installed),
        "the old trigger is kept"
    );

    // allowed: the app starts, unhealthy, the DDL listed as deferred
    let loaf = app(&url, changed.clone().allow_stale(true)).await.unwrap();
    assert!(
        ddl::deferred_security().contains(&changed.name().to_string()),
        "{:?}",
        ddl::deferred()
    );
    assert!(!parton_healthz::check(&loaf).await, "healthy while stale");
    // and its Temporal workers held (`parton-temporal`'s hold chain)
    let held = loaf
        .execute(
            sandwich::Event::<Vec<String>>::new("temporal:hold"),
            Vec::new(),
            (),
        )
        .await
        .unwrap();
    assert!(
        held.iter().any(|w| w.contains(changed.name())),
        "workers not held: {held:?}"
    );
    assert_eq!(marker().await, digest(&installed));

    // the login ends: the background retry applies it, the app turns healthy
    login.rollback().await.unwrap();
    let t = Instant::now();
    loop {
        if parton_healthz::check(&loaf).await && ddl::deferred_security().is_empty() {
            break;
        }
        assert!(
            t.elapsed() < Duration::from_secs(30),
            "not applied in the background: {:?}",
            ddl::deferred()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(marker().await, digest(&changed.markers()[1]));
    let held = loaf
        .execute(
            sandwich::Event::<Vec<String>>::new("temporal:hold"),
            Vec::new(),
            (),
        )
        .await
        .unwrap();
    assert!(held.is_empty(), "still held: {held:?}");
    assert_eq!(changed.ensure(&db).await.unwrap(), DdlOutcome::Current);
    loaf.shutdown().await.unwrap();
    drop_db(&admin, db, &name).await;
}

/// A process started with a security DDL deferred (stale allowed) whose
/// background retry then finds a newer version it cannot run with
/// (installed meanwhile by a newer build) stays deferred, as a start that
/// found it would be refused: unhealthy, its Temporal workers held, the
/// reason saying to replace it; the newer version is left as it is.
#[tokio::test(flavor = "multi_thread")]
async fn a_held_process_that_finds_an_incompatible_newer_version_stays_held() {
    let _one = SERIAL.lock().await;
    let Some((admin, db, url, name)) = scratch("incompatible").await else {
        return;
    };
    let v1 = disable_trigger_ddl();
    assert_eq!(v1.ensure(&db).await.unwrap(), DdlOutcome::Applied);
    let v2 = v1
        .clone()
        .with_sql(format!("{}\n-- version 2", v1.sql()))
        .version(2)
        .lock_timeout(Duration::from_millis(300))
        .attempts(1)
        .deadline(Duration::from_millis(1000))
        .allow_stale(true);
    let v3 = v1
        .clone()
        .with_sql(format!("{}\n-- version 3", v1.sql()))
        .version(3)
        .compatible_from(3);

    // another process (a newer build's start) has the DDL's advisory lock:
    // version 2's start is deferred
    let other = db.begin().await.unwrap();
    other
        .execute_unprepared(&format!(
            "SELECT pg_advisory_xact_lock(hashtext('parton.ddl.{}'))",
            v1.name()
        ))
        .await
        .unwrap();
    let loaf = app(&url, v2.clone()).await.unwrap();
    assert!(
        ddl::deferred_security().contains(&v2.name().to_string()),
        "{:?}",
        ddl::deferred()
    );
    assert!(!parton_healthz::check(&loaf).await, "healthy while stale");

    // and installs version 3, which version 2 cannot run with
    other.execute_unprepared(&v3.sql()).await.unwrap();
    v3.mark(&other).await.unwrap();
    other.commit().await.unwrap();
    assert_eq!(
        v2.status(&db).await.unwrap(),
        DdlStatus::Newer {
            installed: 3,
            compatible_from: 3
        }
    );

    // the background retries (after about 1 s, then 2 s) find it: still
    // deferred, unhealthy and held, with the reason
    let t = Instant::now();
    let d = loop {
        let found = ddl::deferred()
            .into_iter()
            .find(|d| d.name == v2.name())
            .expect("released against an incompatible newer version");
        if found.error.contains("not compatible") {
            break found;
        }
        assert!(
            t.elapsed() < Duration::from_secs(15),
            "retry never saw incompatible newer version: {found:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert!(
        d.security
            && d.error.contains("not compatible")
            && d.error.contains("replace this process"),
        "{d:?}"
    );
    assert!(
        !parton_healthz::check(&loaf).await,
        "healthy against an incompatible newer version"
    );
    let held = loaf
        .execute(
            sandwich::Event::<Vec<String>>::new("temporal:hold"),
            Vec::new(),
            (),
        )
        .await
        .unwrap();
    assert!(
        held.iter().any(|w| w.contains(v2.name())),
        "workers released: {held:?}"
    );
    assert_eq!(v3.status(&db).await.unwrap(), DdlStatus::Current);

    // stopped: the retry ends with the pool
    loaf.shutdown().await.unwrap();
    let t = Instant::now();
    while ddl::deferred().iter().any(|d| d.name == v2.name()) {
        assert!(
            t.elapsed() < Duration::from_secs(30),
            "the retry outlived the process"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    drop_db(&admin, db, &name).await;
}

/// A function changed alone (with a version bump; the trigger that calls
/// it unchanged) is replaced while its table stays locked: only its part
/// runs (`CREATE OR REPLACE FUNCTION` takes no table lock) and the trigger
/// keeps the marker it had.
#[tokio::test(flavor = "multi_thread")]
async fn a_function_changed_alone_applies_while_its_table_is_locked() {
    let Some((admin, db, _, name)) = scratch("function").await else {
        return;
    };
    const TRIGGER: &str = "CREATE OR REPLACE TRIGGER c2_probe AFTER UPDATE ON users \
                           FOR EACH ROW EXECUTE FUNCTION c2_probe()";
    let build = |body: &str, version: u32| {
        StartupDdl::new(
            "test.function-alone",
            format!(
                "CREATE OR REPLACE FUNCTION c2_probe() RETURNS trigger LANGUAGE plpgsql \
                 AS $$ BEGIN {body} RETURN NULL; END $$"
            ),
            vec![DdlObject::function("c2_probe()")],
        )
        .then(TRIGGER, vec![DdlObject::trigger("users", "c2_probe")])
        .version(version)
        .lock_timeout(Duration::from_millis(300))
        .attempts(1)
    };
    let v1 = build("", 1);
    assert_eq!(v1.ensure(&db).await.unwrap(), DdlOutcome::Applied);
    let trigger = || {
        text(
            &db,
            "SELECT obj_description(t.oid, 'pg_trigger') AS v FROM pg_trigger t \
             WHERE tgname = 'c2_probe'",
        )
    };
    let before = trigger().await;
    assert!(before.contains(" v1/1 "), "{before}");

    // a login's transaction, open on `users` (the trigger's part could not
    // have its lock: one try of 300 ms, then deferred)
    let login = db.begin().await.unwrap();
    login
        .execute_unprepared("UPDATE users SET user_name = user_name WHERE id = 1")
        .await
        .unwrap();
    let v2 = build("PERFORM 2;", 2);
    let t = Instant::now();
    assert_eq!(v2.ensure(&db).await.unwrap(), DdlOutcome::Applied);
    assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
    assert!(text(
        &db,
        "SELECT prosrc AS v FROM pg_proc WHERE proname = 'c2_probe'"
    )
    .await
    .contains("PERFORM 2"));
    // the trigger's part did not run: its comment only took version 2
    // (its digest and fingerprint kept)
    assert_eq!(
        trigger().await,
        before.replacen(" v1/1 ", " v2/2 ", 1),
        "the trigger's part ran"
    );
    assert_eq!(v2.ensure(&db).await.unwrap(), DdlOutcome::Current);
    assert_eq!(v2.status(&db).await.unwrap(), DdlStatus::Current);
    // an older build (version 1) is not compatible with it: left as it is
    assert_eq!(
        v1.status(&db).await.unwrap(),
        DdlStatus::Newer {
            installed: 2,
            compatible_from: 2
        }
    );
    login.rollback().await.unwrap();
    drop_db(&admin, db, &name).await;
}

/// A newer version that only adds a part (raising `compatible from`)
/// re-marks the parts it kept with its version, so the older build, which
/// knows only those parts (all current by their digests), finds the newer
/// version and is refused rather than starting against DDL it does not
/// know.
#[tokio::test(flavor = "multi_thread")]
async fn a_newer_version_that_only_adds_a_part_refuses_the_older_build() {
    let _one = SERIAL.lock().await;
    let Some((admin, db, _, name)) = scratch("addedpart").await else {
        return;
    };
    let v1 = StartupDdl::new(
        "test.added-part",
        "CREATE OR REPLACE FUNCTION c2_added_a() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$; \
         REVOKE ALL ON FUNCTION c2_added_a() FROM PUBLIC",
        vec![DdlObject::function("c2_added_a()")],
    )
    .lock_timeout(Duration::from_millis(300))
    .attempts(1)
    .deadline(Duration::from_millis(1000));
    assert_eq!(v1.ensure_at_start(&db).await.unwrap(), DdlOutcome::Applied);
    let v2 = v1
        .clone()
        .then(
            "CREATE OR REPLACE FUNCTION c2_added_b() RETURNS int LANGUAGE sql AS $$ SELECT 2 $$; \
             REVOKE ALL ON FUNCTION c2_added_b() FROM PUBLIC",
            vec![DdlObject::function("c2_added_b()")],
        )
        .version(2)
        .compatible_from(2);
    let comment = |f: &'static str| {
        let db = db.clone();
        async move {
            text(
                &db,
                &format!("SELECT obj_description('{f}'::regprocedure, 'pg_proc') AS v"),
            )
            .await
        }
    };
    let before = comment("c2_added_a()").await;
    assert!(before.contains(" v1/1 "), "{before}");
    assert_eq!(v2.ensure_at_start(&db).await.unwrap(), DdlOutcome::Applied);
    // the kept part was not run again: only its marker's version changed
    assert_eq!(
        comment("c2_added_a()").await,
        before.replacen(" v1/1 ", " v2/2 ", 1)
    );
    assert!(comment("c2_added_b()").await.contains(" v2/2 "));
    assert_eq!(v2.status(&db).await.unwrap(), DdlStatus::Current);
    // the older build: refused, nothing replaced
    assert_eq!(
        v1.status(&db).await.unwrap(),
        DdlStatus::Newer {
            installed: 2,
            compatible_from: 2
        }
    );
    let e = v1.ensure_at_start(&db).await.unwrap_err().to_string();
    assert!(
        e.contains("not compatible") && e.contains("replace this process"),
        "{e}"
    );
    assert_eq!(v2.ensure(&db).await.unwrap(), DdlOutcome::Current);
    drop_db(&admin, db, &name).await;
}

/// A part that drops an object of a later part (`DROP FUNCTION ...
/// CASCADE` takes its trigger with it) makes that part run too: the
/// catalog is read again after each part that runs, so the start applies
/// rather than failing on a missing trigger at every try.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_that_drops_a_later_ones_object_reruns_it() {
    let Some((admin, db, _, name)) = scratch("cascade").await else {
        return;
    };
    let build = |body: &str, version: u32| {
        StartupDdl::new(
            "test.cascade",
            format!(
                "DROP FUNCTION IF EXISTS c2_cascade() CASCADE; \
                 CREATE FUNCTION c2_cascade() RETURNS trigger LANGUAGE plpgsql \
                 AS $$ BEGIN {body} RETURN NULL; END $$"
            ),
            vec![DdlObject::function("c2_cascade()")],
        )
        .then(
            "CREATE OR REPLACE TRIGGER c2_cascade AFTER UPDATE ON users \
             FOR EACH ROW EXECUTE FUNCTION c2_cascade()",
            vec![DdlObject::trigger("users", "c2_cascade")],
        )
        .version(version)
        .attempts(1)
    };
    assert_eq!(build("", 1).ensure(&db).await.unwrap(), DdlOutcome::Applied);
    let v2 = build("PERFORM 2;", 2);
    assert_eq!(v2.ensure(&db).await.unwrap(), DdlOutcome::Applied);
    assert_eq!(v2.status(&db).await.unwrap(), DdlStatus::Current);
    assert_eq!(
        text(
            &db,
            "SELECT count(*)::text AS v FROM pg_trigger WHERE tgname = 'c2_cascade'"
        )
        .await,
        "1"
    );
    drop_db(&admin, db, &name).await;
}

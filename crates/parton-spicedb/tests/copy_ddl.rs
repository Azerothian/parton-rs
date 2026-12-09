//! The copy DDL's versions and the revoke rule sets, against a real
//! Postgres. Reads `DATABASE_URL` (a superuser); skipped without it. Each
//! test makes a database of its own (the functions are per database), so
//! they run in parallel with each other and with the stack test.

use std::time::{Duration, Instant};

use parton_sea_orm::ddl::{DdlObject, DdlOutcome, StartupDdl};
use parton_spicedb::copy::{
    ensure_queue_ddl, install_triggers, repair_queue_functions, RelationCopy, COPY_DDL_VERSION,
};
use parton_spicedb::materialize::{drop_stale_rule_sets, version_ddl, RULE_SET_TTL_HOURS};
use sea_orm::{
    ConnectionTrait, Database, DatabaseConnection, DbBackend, Statement, TransactionTrait,
};

fn url() -> Option<String> {
    match std::env::var("DATABASE_URL") {
        Ok(u) if u.starts_with("postgres") => Some(u),
        _ => {
            eprintln!("skipped: set DATABASE_URL (Postgres) to run");
            None
        }
    }
}

/// A database of the test's own; dropped by [`Scratch::drop`].
struct Scratch {
    admin: DatabaseConnection,
    name: String,
    db: DatabaseConnection,
}

impl Scratch {
    async fn new(url: &str) -> Scratch {
        let admin = Database::connect(url).await.unwrap();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let name = format!("copy_ddl_{:x}_{}", nanos, std::process::id());
        admin
            .execute_unprepared(&format!("CREATE DATABASE {name}"))
            .await
            .unwrap();
        let (base, _) = url.rsplit_once('/').unwrap();
        let db = Database::connect(format!("{base}/{name}")).await.unwrap();
        Scratch { admin, name, db }
    }

    async fn drop(self) {
        self.db.close().await.ok();
        self.admin
            .execute_unprepared(&format!("DROP DATABASE {} WITH (FORCE)", self.name))
            .await
            .unwrap();
    }
}

async fn one_text(db: &DatabaseConnection, q: &str) -> Option<String> {
    db.query_one_raw(Statement::from_string(DbBackend::Postgres, q))
        .await
        .unwrap()
        .and_then(|r| r.try_get_by_index::<Option<String>>(0).ok().flatten())
}

async fn one_int(db: &DatabaseConnection, q: &str) -> i64 {
    db.query_one_raw(Statement::from_string(DbBackend::Postgres, q))
        .await
        .unwrap()
        .and_then(|r| r.try_get_by_index::<i64>(0).ok())
        .unwrap()
}

async fn rows(db: &DatabaseConnection, q: &str) -> Vec<String> {
    db.query_all_raw(Statement::from_string(DbBackend::Postgres, q))
        .await
        .unwrap()
        .iter()
        .map(|r| r.try_get_by_index::<String>(0).unwrap())
        .collect()
}

async fn src(db: &DatabaseConnection, func: &str) -> String {
    one_text(
        db,
        &format!(
            "SELECT prosrc FROM pg_proc WHERE proname = '{func}' \
             AND pronamespace = 'public'::regnamespace"
        ),
    )
    .await
    .unwrap()
}

async fn version(db: &DatabaseConnection) -> i64 {
    one_int(
        db,
        "SELECT version::bigint FROM authz_copy_ddl WHERE id = 1",
    )
    .await
}

/// Another process's functions of some version: `parton_authz_add` (the
/// copy DDL's) with a recognisable body.
const OTHER_ADD: &str = "CREATE OR REPLACE FUNCTION parton_authz_add(rt text, o text, rel text, ut text, u text, at bigint) \
     RETURNS boolean LANGUAGE plpgsql AS $f$ BEGIN /* another process */ RETURN false; END $f$";

#[tokio::test(flavor = "multi_thread")]
async fn the_copy_ddl_installs_only_over_an_older_version() {
    let Some(url) = url() else { return };
    let s = Scratch::new(&url).await;
    let db = &s.db;

    // a fresh database: installed, at this version
    assert!(ensure_queue_ddl(db).await.unwrap());
    assert_eq!(version(db).await, i64::from(COPY_DDL_VERSION));
    assert!(src(db, "parton_authz_add")
        .await
        .contains("authz_revoke_rules"));

    // the same version installed already (by another process): never again
    db.execute_unprepared(OTHER_ADD).await.unwrap();
    assert!(
        !ensure_queue_ddl(db).await.unwrap(),
        "reinstalled over the same version"
    );
    assert!(src(db, "parton_authz_add")
        .await
        .contains("another process"));
    assert_eq!(version(db).await, i64::from(COPY_DDL_VERSION));

    // a newer version's: left as they are, the version too
    db.execute_unprepared(&format!(
        "UPDATE authz_copy_ddl SET version = {}",
        COPY_DDL_VERSION + 1
    ))
    .await
    .unwrap();
    assert!(
        !ensure_queue_ddl(db).await.unwrap(),
        "reinstalled over a newer version"
    );
    assert!(src(db, "parton_authz_add")
        .await
        .contains("another process"));
    assert_eq!(version(db).await, i64::from(COPY_DDL_VERSION + 1));
    // nor repaired: the newer version's trigger function is not ours
    db.execute_unprepared(
        "CREATE OR REPLACE FUNCTION parton_copy_enqueue() RETURNS trigger LANGUAGE plpgsql AS \
         $f$ BEGIN /* newer */ RETURN NULL; END $f$",
    )
    .await
    .unwrap();
    assert!(!repair_queue_functions(db).await.unwrap());
    assert!(src(db, "parton_copy_enqueue").await.contains("newer"));

    // an older version's: replaced
    db.execute_unprepared(&format!(
        "UPDATE authz_copy_ddl SET version = {}",
        COPY_DDL_VERSION - 1
    ))
    .await
    .unwrap();
    assert!(ensure_queue_ddl(db).await.unwrap());
    assert_eq!(version(db).await, i64::from(COPY_DDL_VERSION));
    assert!(!src(db, "parton_authz_add")
        .await
        .contains("another process"));
    assert!(!src(db, "parton_copy_enqueue").await.contains("newer"));

    // a process from before the version table (v1: it replaced the
    // functions on every start, unconditionally) starts again after the
    // upgrade: its trigger function lacks this version's marker, and is put
    // back (by the next start's ensure, or the materializer's sweep)
    let v1 =
        "CREATE OR REPLACE FUNCTION parton_copy_enqueue() RETURNS trigger LANGUAGE plpgsql AS \
              $f$ BEGIN /* v1 */ RETURN NULL; END $f$";
    db.execute_unprepared(v1).await.unwrap();
    assert!(repair_queue_functions(db).await.unwrap());
    assert!(!src(db, "parton_copy_enqueue").await.contains("v1"));
    assert!(!repair_queue_functions(db).await.unwrap(), "repaired twice");
    db.execute_unprepared(v1).await.unwrap();
    assert!(!ensure_queue_ddl(db).await.unwrap());
    assert!(!src(db, "parton_copy_enqueue").await.contains("v1"));
    assert_eq!(version(db).await, i64::from(COPY_DDL_VERSION));

    s.drop().await;
}

/// The materializer's tables the copy functions write (as `store.rs`).
const TABLES: &str = "
CREATE TABLE authz_member (set_id text, user_id text, provisional_at bigint, PRIMARY KEY (set_id, user_id));
CREATE TABLE authz_grant (resource_type text, resource_id text, permission text, set_id text,
  provisional_at bigint, PRIMARY KEY (resource_type, resource_id, permission, set_id));
";

async fn rule(db: &DatabaseConnection, digest: &str, version: i32, direct: &[&str], seed: &[&str]) {
    let arr = |xs: &[&str]| {
        format!(
            "ARRAY[{}]::text[]",
            xs.iter()
                .map(|x| format!("'{x}'"))
                .collect::<Vec<_>>()
                .join(",")
        )
    };
    db.execute_unprepared(&format!(
        "INSERT INTO authz_revoke_rule_sets (digest, version) VALUES ('{digest}', {version}) \
           ON CONFLICT DO NOTHING; \
         INSERT INTO authz_revoke_rules (digest, version, resource_type, relation, user_type, \
           fallback_like, seed_perms, direct_perms, arrow_names) \
         VALUES ('{digest}', {version}, 'doc', 'viewer', 'user', ARRAY[]::text[], {}, {}, ARRAY[]::text[])",
        arr(seed),
        arr(direct)
    ))
    .await
    .unwrap();
}

async fn grants_of(db: &DatabaseConnection, user: &str) -> Vec<String> {
    rows(
        db,
        &format!(
            "SELECT permission FROM authz_grant WHERE resource_type = 'doc' \
             AND resource_id = '1' AND set_id = 'user:{user}' ORDER BY permission"
        ),
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn two_rule_sets_live_at_once_give_and_revoke_exactly_their_union() {
    let Some(url) = url() else { return };
    let s = Scratch::new(&url).await;
    let db = &s.db;
    ensure_queue_ddl(db).await.unwrap();
    db.execute_unprepared(TABLES).await.unwrap();
    let add =
        |u: &str| format!("SELECT parton_authz_add('doc', '1', 'viewer', 'user', '{u}', 1)::text");
    let revoke =
        |u: &str| format!("SELECT parton_authz_revoke('doc', '1', 'viewer', 'user', '{u}')::text");

    // no rules: nothing given (the relation is not one the rules know)
    assert_eq!(one_text(db, &add("1")).await.as_deref(), Some("false"));
    assert!(grants_of(db, "1").await.is_empty());

    // one schema version's rules: `viewer` gives `read`
    rule(db, "aaaa", COPY_DDL_VERSION, &["read"], &["read"]).await;
    assert_eq!(one_text(db, &add("1")).await.as_deref(), Some("true"));
    assert_eq!(grants_of(db, "1").await, ["read"]);

    // a second version live at once (a rolling deploy): `viewer` gives
    // `read` and `comment`; and an older format's set that would give
    // `delete`, which these functions do not read
    rule(
        db,
        "bbbb",
        COPY_DDL_VERSION,
        &["read", "comment"],
        &["comment"],
    )
    .await;
    rule(db, "cccc", COPY_DDL_VERSION - 1, &["delete"], &["delete"]).await;
    assert_eq!(one_text(db, &add("2")).await.as_deref(), Some("true"));
    assert_eq!(
        grants_of(db, "2").await,
        ["comment", "read"],
        "the union of both sets, and no more"
    );
    let sets = rows(
        db,
        "SELECT set_id FROM authz_member WHERE user_id = '2' ORDER BY set_id",
    )
    .await;
    assert_eq!(sets, ["doc:1#viewer", "user:2"]);

    // a removal revokes the union too: every grant either set gives
    assert_eq!(one_text(db, &revoke("2")).await.as_deref(), Some("true"));
    assert!(grants_of(db, "2").await.is_empty());
    assert_eq!(
        one_int(
            db,
            "SELECT count(*) FROM authz_member WHERE user_id = '2' AND set_id = 'doc:1#viewer'"
        )
        .await,
        0
    );

    // once the old set is gone, only the remaining one's
    db.execute_unprepared("DELETE FROM authz_revoke_rule_sets WHERE digest = 'bbbb'")
        .await
        .unwrap();
    assert_eq!(one_text(db, &add("3")).await.as_deref(), Some("true"));
    assert_eq!(grants_of(db, "3").await, ["read"]);

    s.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rule_sets_nobody_refreshed_for_a_day_are_swept() {
    let Some(url) = url() else { return };
    let s = Scratch::new(&url).await;
    let db = &s.db;
    ensure_queue_ddl(db).await.unwrap();
    rule(db, "mine", COPY_DDL_VERSION, &["read"], &["read"]).await;
    rule(db, "other", COPY_DDL_VERSION, &["read", "comment"], &[]).await;
    let now = one_int(db, "SELECT extract(epoch FROM now())::bigint").await;
    let hours = |h: i64| Some(now + h * 3600);
    let digests = || {
        rows(
            db,
            "SELECT digest FROM authz_revoke_rule_sets ORDER BY digest",
        )
    };

    // just written: kept now, and an hour before the day is up
    assert_eq!(drop_stale_rule_sets(db, "mine", None).await.unwrap(), 0);
    assert_eq!(
        drop_stale_rule_sets(db, "mine", hours(RULE_SET_TTL_HOURS - 1))
            .await
            .unwrap(),
        0
    );
    assert_eq!(digests().await, ["mine", "other"]);

    // a day and an hour on: the other set goes (its rules with it), this
    // process's own stays however old
    assert_eq!(
        drop_stale_rule_sets(db, "mine", hours(RULE_SET_TTL_HOURS + 1))
            .await
            .unwrap(),
        1
    );
    assert_eq!(digests().await, ["mine"]);
    assert_eq!(
        one_int(
            db,
            "SELECT count(*) FROM authz_revoke_rules WHERE digest = 'other'"
        )
        .await,
        0
    );

    // a set another process refreshes (its `seen_at` moves) stays
    rule(db, "other", COPY_DDL_VERSION, &["read", "comment"], &[]).await;
    db.execute_unprepared(&format!(
        "UPDATE authz_revoke_rule_sets SET seen_at = to_timestamp({}) WHERE digest = 'other'",
        now + RULE_SET_TTL_HOURS * 3600
    ))
    .await
    .unwrap();
    assert_eq!(
        drop_stale_rule_sets(db, "mine", hours(RULE_SET_TTL_HOURS + 1))
            .await
            .unwrap(),
        0
    );
    assert_eq!(digests().await, ["mine", "other"]);

    s.drop().await;
}

/// A start where nothing changed takes no lock on the tables requests write:
/// with another session's transaction open on them (it wrote a row to
/// `authz_member`, `authz_grant`, the copies' pending table and a copy's
/// table, as a request does, holding `ROW EXCLUSIVE`, which `DROP TRIGGER`,
/// `CREATE TRIGGER`, `ALTER TABLE` and `CREATE INDEX` all wait for), the
/// copy DDL, the materializer's version DDL and the copy triggers return at
/// once. A changed DDL waits at most its lock timeout per try and is
/// deferred (the objects exist: the old ones are kept), one whose object
/// does not exist yet fails, and both run once the transaction ends.
#[tokio::test(flavor = "multi_thread")]
async fn a_start_where_nothing_changed_takes_no_table_lock() {
    let Some(url) = url() else { return };
    let s = Scratch::new(&url).await;
    let db = &s.db;
    db.execute_unprepared(TABLES).await.unwrap();
    db.execute_unprepared("CREATE TABLE members (id int PRIMARY KEY, client_id int, user_id int)")
        .await
        .unwrap();
    let copies = [RelationCopy::new(
        "members",
        "client_id",
        "client",
        "member",
        "user",
        "user_id",
    )];
    // the first start installs everything
    assert!(ensure_queue_ddl(db).await.unwrap());
    assert_eq!(version_ddl().ensure(db).await.unwrap(), DdlOutcome::Applied);
    install_triggers(db, "app", &copies).await.unwrap();
    let probe = |sql: &str| {
        StartupDdl::new(
            "test.probe",
            format!(
                "CREATE OR REPLACE FUNCTION members_probe() RETURNS trigger LANGUAGE plpgsql AS \
                 $f$ BEGIN {sql} RETURN NULL; END $f$; \
                 DROP TRIGGER IF EXISTS members_probe ON members; \
                 CREATE TRIGGER members_probe AFTER INSERT ON members \
                 FOR EACH ROW EXECUTE FUNCTION members_probe();"
            ),
            vec![
                DdlObject::function("members_probe()"),
                DdlObject::trigger("members", "members_probe"),
            ],
        )
        .lock_timeout(Duration::from_millis(300))
        .attempts(2)
    };
    assert_eq!(probe("").ensure(db).await.unwrap(), DdlOutcome::Applied);

    // a request's transaction, open
    let hold = db.begin().await.unwrap();
    hold.execute_unprepared(
        "INSERT INTO authz_member VALUES ('client:1#member', '1', NULL); \
         INSERT INTO authz_grant VALUES ('client', '1', 'view', 'user:1', NULL); \
         INSERT INTO authz_copy_pending (copy, resource, subject) VALUES ('c', '1', '1'); \
         INSERT INTO members VALUES (1, 1, 1)",
    )
    .await
    .unwrap();

    // the second start: nothing to do, at once
    let t = Instant::now();
    assert!(!ensure_queue_ddl(db).await.unwrap());
    assert_eq!(version_ddl().ensure(db).await.unwrap(), DdlOutcome::Current);
    install_triggers(db, "app", &copies).await.unwrap();
    assert_eq!(probe("").ensure(db).await.unwrap(), DdlOutcome::Current);
    let took = t.elapsed();
    assert!(
        took < Duration::from_secs(1),
        "a current start waited {took:?}"
    );

    // a changed DDL: two tries of 300 ms, then deferred (the old trigger
    // stays); one whose trigger is new: the error
    let t = Instant::now();
    let out = probe("PERFORM 1;").ensure(db).await.unwrap();
    let took = t.elapsed();
    assert!(matches!(out, DdlOutcome::Deferred(_)), "{out:?}");
    assert!(
        took >= Duration::from_millis(600) && took < Duration::from_secs(5),
        "{took:?}"
    );
    let fresh = StartupDdl::new(
        "test.fresh",
        "CREATE TRIGGER members_fresh AFTER INSERT ON members \
         FOR EACH ROW EXECUTE FUNCTION members_probe()",
        vec![DdlObject::trigger("members", "members_fresh")],
    )
    .lock_timeout(Duration::from_millis(300))
    .attempts(1);
    let e = fresh.ensure(db).await.unwrap_err();
    assert!(parton_sea_orm::ddl::is_lock_timeout(&e), "{e}");

    // the request ends: both run
    hold.rollback().await.unwrap();
    assert_eq!(
        probe("PERFORM 1;").ensure(db).await.unwrap(),
        DdlOutcome::Applied
    );
    assert!(src(db, "members_probe").await.contains("PERFORM 1;"));
    assert_eq!(fresh.ensure(db).await.unwrap(), DdlOutcome::Applied);
    assert_eq!(fresh.ensure(db).await.unwrap(), DdlOutcome::Current);
    s.drop().await;
}

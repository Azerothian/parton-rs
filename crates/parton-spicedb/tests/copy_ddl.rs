//! The copy DDL's versions and the revoke rule sets, against a real
//! Postgres. Reads `DATABASE_URL` (a superuser); skipped without it. Each
//! test makes a database of its own (the functions are per database), so
//! they run in parallel with each other and with the stack test.

use std::time::{Duration, Instant};

use parton_sea_orm::ddl::{self, DdlObject, DdlOutcome, DdlSettings, DdlStatus, StartupDdl};
use parton_spicedb::copy::{
    ensure_queue_ddl, functions_ddl, install_triggers, repair_queue_functions, tables_ddl,
    RelationCopy, COPY_DDL_VERSION,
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
    let v = COPY_DDL_VERSION.unsigned_abs();

    // a fresh database: installed, at this version
    assert!(ensure_queue_ddl(db).await.unwrap());
    assert_eq!(version(db).await, i64::from(COPY_DDL_VERSION));
    assert!(src(db, "parton_authz_add")
        .await
        .contains("authz_revoke_rules"));
    assert_eq!(
        functions_ddl().status(db).await.unwrap(),
        DdlStatus::Current
    );

    // the same version installed already: not installed again, but a
    // function changed since (its definition no longer matches the
    // fingerprint it was marked with) is put back
    let installed = src(db, "parton_authz_add").await;
    assert!(
        !ensure_queue_ddl(db).await.unwrap(),
        "reinstalled over the same version"
    );
    db.execute_unprepared(OTHER_ADD).await.unwrap();
    assert_eq!(
        functions_ddl().status(db).await.unwrap(),
        DdlStatus::Drifted
    );
    assert!(ensure_queue_ddl(db).await.unwrap(), "not put back");
    assert_eq!(src(db, "parton_authz_add").await, installed);
    assert_eq!(version(db).await, i64::from(COPY_DDL_VERSION));

    // a newer version's (a newer build marked them), compatible with this
    // one: left as they are, the start goes on
    db.execute_unprepared(OTHER_ADD).await.unwrap();
    let newer = functions_ddl().version(v + 1).compatible_from(v);
    newer.mark(db).await.unwrap();
    assert!(
        !ensure_queue_ddl(db).await.unwrap(),
        "reinstalled over a newer version"
    );
    assert!(src(db, "parton_authz_add")
        .await
        .contains("another process"));
    // nor repaired: the newer version's functions are not this build's
    db.execute_unprepared(
        "CREATE OR REPLACE FUNCTION parton_copy_enqueue() RETURNS trigger LANGUAGE plpgsql AS \
         $f$ BEGIN /* newer */ RETURN NULL; END $f$",
    )
    .await
    .unwrap();
    assert!(!repair_queue_functions(db).await.unwrap());
    assert!(src(db, "parton_copy_enqueue").await.contains("newer"));

    // a newer version this build cannot run with: the start is refused,
    // nothing replaced
    functions_ddl()
        .version(v + 1)
        .compatible_from(v + 1)
        .mark(db)
        .await
        .unwrap();
    let e = ensure_queue_ddl(db).await.unwrap_err().to_string();
    assert!(
        e.contains("not compatible") && e.contains("replace this process"),
        "{e}"
    );
    assert!(src(db, "parton_copy_enqueue").await.contains("newer"));

    // an older version's (a downgrade by an older build): replaced
    functions_ddl()
        .with_sql(format!("{};\n-- an older build", functions_ddl().sql()))
        .version(v - 1)
        .mark(db)
        .await
        .unwrap();
    assert_eq!(
        functions_ddl().status(db).await.unwrap(),
        DdlStatus::Older { installed: v - 1 }
    );
    assert!(ensure_queue_ddl(db).await.unwrap());
    assert_eq!(version(db).await, i64::from(COPY_DDL_VERSION));
    assert!(!src(db, "parton_authz_add")
        .await
        .contains("another process"));
    assert!(!src(db, "parton_copy_enqueue").await.contains("newer"));

    // a process from before the version table (v1: it replaced the
    // functions on every start, unconditionally) starts again after the
    // upgrade: its trigger function no longer matches its fingerprint, and
    // is put back (by the materializer's sweep, or the next start)
    let v1 =
        "CREATE OR REPLACE FUNCTION parton_copy_enqueue() RETURNS trigger LANGUAGE plpgsql AS \
              $f$ BEGIN /* v1 */ RETURN NULL; END $f$";
    db.execute_unprepared(v1).await.unwrap();
    assert!(repair_queue_functions(db).await.unwrap());
    assert!(!src(db, "parton_copy_enqueue").await.contains("v1"));
    assert!(!repair_queue_functions(db).await.unwrap(), "repaired twice");
    db.execute_unprepared(v1).await.unwrap();
    assert!(ensure_queue_ddl(db).await.unwrap());
    assert!(!src(db, "parton_copy_enqueue").await.contains("v1"));
    assert_eq!(version(db).await, i64::from(COPY_DDL_VERSION));

    // another build of the same version (other text): its start installs
    // its own, but the sweep leaves it (no back and forth between builds)
    let other = functions_ddl().with_sql(format!("{};\n-- another build", functions_ddl().sql()));
    assert_eq!(other.ensure(db).await.unwrap(), DdlOutcome::Applied);
    assert_eq!(
        functions_ddl().status(db).await.unwrap(),
        DdlStatus::OtherBuild
    );
    assert!(!repair_queue_functions(db).await.unwrap());
    assert!(ensure_queue_ddl(db).await.unwrap());
    assert_eq!(
        functions_ddl().status(db).await.unwrap(),
        DdlStatus::Current
    );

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
        took < Duration::from_secs(2),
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

/// A copy function changed out of band, its version marker kept (a body
/// edited by hand, or a grant to everyone on a security definer): the
/// materializer's sweep (`repair_queue_functions`) and the next start
/// (`ensure_queue_ddl`) put this build's back.
#[tokio::test(flavor = "multi_thread")]
async fn copy_functions_changed_out_of_band_are_put_back() {
    let Some(url) = url() else { return };
    let s = Scratch::new(&url).await;
    let db = &s.db;
    db.execute_unprepared(TABLES).await.unwrap();
    assert!(ensure_queue_ddl(db).await.unwrap());
    assert!(
        !repair_queue_functions(db).await.unwrap(),
        "nothing to repair"
    );
    let original = src(db, "parton_authz_revoke").await;

    // a body edited by hand that still carries the version's marker
    let edited = format!(
        "CREATE OR REPLACE FUNCTION parton_authz_revoke(rt text, o text, rel text, ut text, u text) \
         RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public AS \
         $f$\n-- parton-copy-ddl {COPY_DDL_VERSION}\nBEGIN /* edited */ RETURN false; END $f$"
    );
    db.execute_unprepared(&edited).await.unwrap();
    assert!(
        repair_queue_functions(db).await.unwrap(),
        "the sweep missed it"
    );
    assert_eq!(src(db, "parton_authz_revoke").await, original);
    assert!(!repair_queue_functions(db).await.unwrap(), "repaired twice");
    db.execute_unprepared(&edited).await.unwrap();
    assert!(ensure_queue_ddl(db).await.unwrap(), "the start missed it");
    assert_eq!(
        src(db, "parton_authz_revoke").await,
        original,
        "the start missed it"
    );

    // a security definer made executable by everyone
    let public = "SELECT has_function_privilege('public', \
                  'parton_authz_revoke_set(text[], text[], text[], text, text[])', 'EXECUTE')::text";
    assert_eq!(one_text(db, public).await.as_deref(), Some("false"));
    db.execute_unprepared(
        "GRANT EXECUTE ON FUNCTION parton_authz_revoke_set(text[], text[], text[], text, text[]) TO PUBLIC",
    )
    .await
    .unwrap();
    assert!(ensure_queue_ddl(db).await.unwrap());
    assert_eq!(one_text(db, public).await.as_deref(), Some("false"));

    // grants to a named role (the request role, say), on a security
    // definer, a copy table and one of its columns, and an owner changed:
    // all put back by the next start
    let role = format!("copy_ddl_probe_{}", std::process::id());
    s.admin
        .execute_unprepared(&format!(
            "DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{role}') THEN \
             CREATE ROLE \"{role}\" NOLOGIN; END IF; END $$"
        ))
        .await
        .unwrap();
    let can = |what: &str| format!("SELECT {what}::text");
    let exec = can(&format!(
        "has_function_privilege('{role}', 'parton_authz_revoke(text, text, text, text, text)', 'EXECUTE')"
    ));
    let select = can(&format!(
        "has_table_privilege('{role}', 'authz_copy_pending', 'SELECT')"
    ));
    let column = can(&format!(
        "has_column_privilege('{role}', 'authz_copy_pending', 'applied_at', 'UPDATE')"
    ));
    let owner = "SELECT pg_get_userbyid(proowner)::text FROM pg_proc WHERE proname = 'parton_authz_add_set'";
    let me = one_text(db, "SELECT current_user::text").await.unwrap();
    db.execute_unprepared(&format!(
        "GRANT EXECUTE ON FUNCTION parton_authz_revoke(text, text, text, text, text) TO \"{role}\"; \
         GRANT SELECT ON authz_copy_pending TO \"{role}\"; \
         GRANT UPDATE (applied_at) ON authz_copy_pending TO \"{role}\"; \
         ALTER FUNCTION parton_authz_add_set(text[], text[], text[], text, text[], bigint) OWNER TO \"{role}\""
    ))
    .await
    .unwrap();
    for q in [&exec, &select, &column] {
        assert_eq!(one_text(db, q).await.as_deref(), Some("true"), "{q}");
    }
    assert_eq!(one_text(db, owner).await.as_deref(), Some(role.as_str()));
    assert_eq!(
        functions_ddl().status(db).await.unwrap(),
        DdlStatus::Drifted
    );
    assert_ne!(tables_ddl().status(db).await.unwrap(), DdlStatus::Current);
    assert!(ensure_queue_ddl(db).await.unwrap());
    for q in [&exec, &select, &column] {
        assert_eq!(one_text(db, q).await.as_deref(), Some("false"), "{q}");
    }
    assert_eq!(one_text(db, owner).await, Some(me));
    assert_eq!(
        functions_ddl().status(db).await.unwrap(),
        DdlStatus::Current
    );
    assert_eq!(tables_ddl().status(db).await.unwrap(), DdlStatus::Current);
    // and current again: a start reads the catalog only
    let hold = db.begin().await.unwrap();
    hold.execute_unprepared(
        "INSERT INTO authz_copy_pending (copy, resource, subject) VALUES ('c', '1', '1')",
    )
    .await
    .unwrap();
    let t = Instant::now();
    assert!(!ensure_queue_ddl(db).await.unwrap());
    assert!(t.elapsed() < Duration::from_secs(1), "{:?}", t.elapsed());
    hold.rollback().await.unwrap();
    s.db.execute_unprepared(&format!("DROP OWNED BY \"{role}\""))
        .await
        .unwrap();
    s.drop().await;
    s_admin_drop_role(&url, &role).await;
}

/// Drop a role a test made (after its database: nothing of it left).
async fn s_admin_drop_role(url: &str, role: &str) {
    let admin = Database::connect(url).await.unwrap();
    admin
        .execute_unprepared(&format!("DROP ROLE IF EXISTS \"{role}\""))
        .await
        .unwrap();
    admin.close().await.ok();
}

/// A copy whose trigger arguments changed (a filter added) while its table
/// is locked: a security DDL. The start fails after the deadline, the old
/// trigger kept; allowed to start stale, it is listed as deferred (the
/// process unhealthy) and applied in the background once the lock is gone.
/// A disabled copy trigger is enabled again by the next start.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_trigger_changed_while_its_table_is_locked_fails_closed() {
    let Some(url) = url() else { return };
    let s = Scratch::new(&url).await;
    let db = &s.db;
    db.execute_unprepared(TABLES).await.unwrap();
    db.execute_unprepared(
        "CREATE TABLE grants_t (id int PRIMARY KEY, client_id int, user_id int, on_list boolean)",
    )
    .await
    .unwrap();
    let plain = RelationCopy::new(
        "grants_t",
        "client_id",
        "client",
        "member",
        "user",
        "user_id",
    );
    let filtered = plain.clone().filter("on_list");
    let n = parton_spicedb::copy::trigger_name("app", &plain);
    assert_eq!(n, parton_spicedb::copy::trigger_name("app", &filtered));
    install_triggers(db, "app", std::slice::from_ref(&plain))
        .await
        .unwrap();
    let args_sql = format!("SELECT encode(tgargs, 'escape') FROM pg_trigger WHERE tgname = '{n}'");
    let args = || one_text(db, &args_sql);
    assert!(args().await.unwrap().contains("plain"));

    // disabled out of band: the next start enables it again
    db.execute_unprepared(&format!("ALTER TABLE grants_t DISABLE TRIGGER \"{n}\""))
        .await
        .unwrap();
    install_triggers(db, "app", std::slice::from_ref(&plain))
        .await
        .unwrap();
    assert_eq!(
        one_text(
            db,
            &format!("SELECT tgenabled::text FROM pg_trigger WHERE tgname = '{n}'")
        )
        .await
        .as_deref(),
        Some("O")
    );

    // a request's transaction, open on the table
    let hold = db.begin().await.unwrap();
    hold.execute_unprepared("INSERT INTO grants_t VALUES (1, 1, 1, true)")
        .await
        .unwrap();
    // the settings for these calls only (other tests run in parallel)
    let settings = DdlSettings::default().deadline(Duration::from_millis(1500));
    let t = Instant::now();
    let e = ddl::scoped(
        settings.allow_stale(false),
        install_triggers(db, "app", std::slice::from_ref(&filtered)),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(e.contains("start refused"), "{e}");
    assert!(t.elapsed() < Duration::from_secs(20), "{:?}", t.elapsed());
    assert!(
        args().await.unwrap().contains("plain"),
        "the old trigger is kept"
    );
    let name = format!("copy.{n}");
    assert!(!ddl::deferred().iter().any(|d| d.name == name));

    // allowed: deferred, listed (unhealthy), applied once the lock is gone
    ddl::scoped(
        settings.allow_stale(true),
        install_triggers(db, "app", std::slice::from_ref(&filtered)),
    )
    .await
    .unwrap();
    assert!(
        ddl::deferred_security().contains(&name),
        "{:?}",
        ddl::deferred()
    );
    assert!(args().await.unwrap().contains("plain"));
    hold.rollback().await.unwrap();
    let t = Instant::now();
    while ddl::deferred().iter().any(|d| d.name == name) {
        assert!(
            t.elapsed() < Duration::from_secs(30),
            "not applied in the background"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let now = args().await.unwrap();
    assert!(now.contains("filtered") && now.contains("on_list"), "{now}");
    s.drop().await;
}

/// Copy triggers are configuration-driven DDL (their arguments come from
/// the copies): no version, the last start to apply them wins. A start
/// with other copies installs its own, and one with the first copies again
/// puts those back (nothing refused, nothing left as a newer version).
#[tokio::test(flavor = "multi_thread")]
async fn configuration_driven_copy_triggers_follow_the_last_writer() {
    let Some(url) = url() else { return };
    let s = Scratch::new(&url).await;
    let db = &s.db;
    db.execute_unprepared(TABLES).await.unwrap();
    db.execute_unprepared(
        "CREATE TABLE writers_t (id int PRIMARY KEY, client_id int, user_id int, on_list boolean)",
    )
    .await
    .unwrap();
    let plain = RelationCopy::new(
        "writers_t",
        "client_id",
        "client",
        "member",
        "user",
        "user_id",
    );
    let filtered = plain.clone().filter("on_list");
    let n = parton_spicedb::copy::trigger_name("app", &plain);
    let args_sql = format!("SELECT encode(tgargs, 'escape') FROM pg_trigger WHERE tgname = '{n}'");
    for (copy, filter) in [(&plain, false), (&filtered, true), (&plain, false)] {
        install_triggers(db, "app", std::slice::from_ref(copy))
            .await
            .unwrap();
        let args = one_text(db, &args_sql).await.unwrap();
        assert_eq!(args.contains("filtered"), filter, "{args}");
        assert_eq!(args.contains("on_list"), filter, "{args}");
    }
    s.drop().await;
}

/// Reads `SELECT count(*) FROM <table>` in a loop on its own connection
/// until stopped; returns the longest read.
fn time_reads(
    db: &DatabaseConnection,
    table: &'static str,
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> tokio::task::JoinHandle<Duration> {
    let db = db.clone();
    tokio::spawn(async move {
        let mut longest = Duration::ZERO;
        while !stop.load(std::sync::atomic::Ordering::SeqCst) {
            let t = Instant::now();
            db.execute_unprepared(&format!("SELECT count(*) FROM {table}"))
                .await
                .unwrap();
            longest = longest.max(t.elapsed());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        longest
    })
}

/// While a start retries a changed DDL on a table a request holds (a
/// writer's transaction open), a reader of the table waits at most one
/// lock timeout (500 ms) at a time: `ACCESS EXCLUSIVE` (`DROP TRIGGER`)
/// queues readers only until the try gives up, then pauses (jittered) at
/// least as long; `CREATE OR REPLACE TRIGGER` (a copy's) never queues
/// them. The start is refused at its deadline.
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_waits_at_most_one_lock_timeout_while_a_start_retries() {
    let Some(url) = url() else { return };
    let s = Scratch::new(&url).await;
    let db = &s.db;
    db.execute_unprepared(TABLES).await.unwrap();
    db.execute_unprepared(
        "CREATE TABLE members (id int PRIMARY KEY, client_id int, user_id int, on_list boolean); \
         CREATE FUNCTION members_probe() RETURNS trigger LANGUAGE plpgsql AS $f$ BEGIN RETURN NULL; END $f$",
    )
    .await
    .unwrap();
    let plain = RelationCopy::new(
        "members",
        "client_id",
        "client",
        "member",
        "user",
        "user_id",
    );
    install_triggers(db, "app", std::slice::from_ref(&plain))
        .await
        .unwrap();
    let dropping = |tag: &str| {
        StartupDdl::new(
            "test.dropping",
            format!(
                "DROP TRIGGER IF EXISTS members_probe ON members; \
                 CREATE TRIGGER members_probe AFTER INSERT ON members \
                 FOR EACH ROW EXECUTE FUNCTION members_probe(); -- {tag}"
            ),
            vec![DdlObject::trigger("members", "members_probe")],
        )
        .deadline(Duration::from_secs(2))
        .allow_stale(false)
    };
    dropping("a").ensure(db).await.unwrap();

    // a request writing `members`, open
    let hold = db.begin().await.unwrap();
    hold.execute_unprepared("INSERT INTO members VALUES (1, 1, 1, true)")
        .await
        .unwrap();
    let slack = Duration::from_millis(600);

    // `ACCESS EXCLUSIVE`, retried for 2 s: readers queue, one try at a time
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reads = time_reads(db, "members", stop.clone());
    let t = Instant::now();
    let e = dropping("b")
        .ensure_at_start(db)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("start refused"), "{e}");
    // two tries at least (500 ms each, a pause of at least 500 ms between)
    assert!(
        t.elapsed() >= Duration::from_millis(1500),
        "{:?}",
        t.elapsed()
    );
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    let longest = reads.await.unwrap();
    assert!(
        longest <= ddl::DDL_LOCK_TIMEOUT + slack,
        "a reader waited {longest:?}"
    );
    assert!(
        longest >= Duration::from_millis(150),
        "no reader queued behind the tries ({longest:?}): the test measured nothing"
    );

    // a copy's trigger changed (`CREATE OR REPLACE TRIGGER`): readers never
    // queue behind it, writers do; refused at the deadline all the same
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reads = time_reads(db, "members", stop.clone());
    let filtered = plain.clone().filter("on_list");
    let e = ddl::scoped(
        DdlSettings::default()
            .deadline(Duration::from_secs(2))
            .allow_stale(false),
        install_triggers(db, "app", std::slice::from_ref(&filtered)),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(e.contains("start refused"), "{e}");
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    let longest = reads.await.unwrap();
    assert!(
        longest < Duration::from_millis(450),
        "a reader waited {longest:?} behind CREATE OR REPLACE TRIGGER"
    );

    hold.rollback().await.unwrap();
    install_triggers(db, "app", std::slice::from_ref(&filtered))
        .await
        .unwrap();
    s.drop().await;
}

//! Against a real Postgres and SpiceDB. Reads `DATABASE_URL` (a superuser on
//! a database of the run's own) and `SPICEDB_ENDPOINT` /
//! `SPICEDB_PRESHARED_KEY`; skipped without them. `test-support/spicedb-stack.sh`
//! runs it on the machine's test foundation.
//!
//! One test, in steps: the SpiceDB schema and the database are shared.

use std::sync::Arc;
use std::time::Duration;

use parton_core::{ContextRequest, PartonContext, UserRef};
use parton_data::{DataSlice, RoleResolver};
use parton_sea_orm::{ConnectOptions, SchemaMode, SeaOrmSlice};
use parton_spicedb::{
    Authz, AuthzSchema, Command, Consistency, Definition, MaterializerSlice, Object,
    PartonAuthzSlice, RlsPolicies, SpiceDbRoles, SpiceDbSlice, Subject, TablePolicy, Update,
    SPICEDB_SCHEMA,
};
use sandwich::{slice, Error, Jam, Loaf};
use sea_orm::{ConnectionTrait, DatabaseConnection, DbBackend, Statement, TransactionTrait};

struct Schema;

#[slice(name = "test-schema")]
impl Schema {
    #[on(SPICEDB_SCHEMA)]
    async fn schema(self: Arc<Self>, s: AuthzSchema) -> Result<AuthzSchema, Error> {
        Ok(s.definition(
            Definition::new("site")
                .relation("admin", &["user", "role#member"])
                .relation("viewer", &["user", "user:*", "role#member"])
                .permission("manage", &["admin"])
                .permission("view", &["viewer", "manage"]),
        )
        .definition(
            Definition::new("item")
                .relation("site", &["site"])
                .relation("parent", &["item"])
                .relation("viewer", &["user", "user:*", "role#member"])
                .relation("editor", &["user", "role#member"])
                .permission("edit", &["editor", "parent->edit", "site->manage"])
                .permission("view", &["viewer", "edit", "parent->view", "site->view"])
                .hierarchy("parent"),
        ))
    }
}

fn env() -> Option<(String, String, String)> {
    let get = |k| std::env::var(k).ok().filter(|v: &String| !v.is_empty());
    match (
        get("DATABASE_URL"),
        get("SPICEDB_ENDPOINT"),
        get("SPICEDB_PRESHARED_KEY"),
    ) {
        (Some(d), Some(e), Some(k)) if d.starts_with("postgres") => Some((d, e, k)),
        _ => {
            eprintln!("skipped: set DATABASE_URL (Postgres), SPICEDB_ENDPOINT and SPICEDB_PRESHARED_KEY to run");
            None
        }
    }
}

async fn sql(db: &DatabaseConnection, q: &str) {
    db.execute_unprepared(q)
        .await
        .unwrap_or_else(|e| panic!("{q}: {e}"));
}

/// The items `user` sees as the request role (`None`: anonymous).
async fn visible(db: &DatabaseConnection, user: Option<&str>) -> Vec<i32> {
    let txn = db.begin().await.unwrap();
    txn.execute_unprepared("SET LOCAL ROLE parton_app")
        .await
        .unwrap();
    txn.execute_raw(Statement::from_sql_and_values(
        DbBackend::Postgres,
        "SELECT set_config('app.user_id', $1, true)",
        [user.unwrap_or("").into()],
    ))
    .await
    .unwrap();
    let rows = txn
        .query_all_raw(Statement::from_string(
            DbBackend::Postgres,
            "SELECT id FROM items ORDER BY id",
        ))
        .await
        .unwrap();
    txn.rollback().await.unwrap();
    rows.iter()
        .map(|r| r.try_get::<i32>("", "id").unwrap())
        .collect()
}

/// The role a transaction runs as now.
async fn current_role(txn: &sea_orm::DatabaseTransaction) -> String {
    txn.query_one_raw(Statement::from_string(
        DbBackend::Postgres,
        "SELECT current_user::text AS r",
    ))
    .await
    .unwrap()
    .unwrap()
    .try_get::<String>("", "r")
    .unwrap()
}

/// Insert an item as `user`; `Err` when the policy refuses.
async fn insert_as(
    db: &DatabaseConnection,
    user: &str,
    id: i32,
    parent: i32,
    ancestors: &str,
) -> Result<(), String> {
    let txn = db.begin().await.unwrap();
    txn.execute_unprepared("SET LOCAL ROLE parton_app")
        .await
        .unwrap();
    txn.execute_raw(Statement::from_sql_and_values(
        DbBackend::Postgres,
        "SELECT set_config('app.user_id', $1, true)",
        [user.into()],
    ))
    .await
    .unwrap();
    let r = txn
        .execute_unprepared(&format!(
            "INSERT INTO items (id, site_id, parent_id, ancestor_ids, name) VALUES ({id}, 1, {parent}, '{ancestors}', 'n{id}')"
        ))
        .await;
    match r {
        Ok(_) => {
            txn.commit().await.unwrap();
            Ok(())
        }
        Err(e) => {
            txn.rollback().await.ok();
            Err(e.to_string())
        }
    }
}

/// Poll until `f` holds (the materializer follows the stream).
async fn eventually<F, Fut>(what: &str, mut f: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while tokio::time::Instant::now() < deadline {
        if f().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("timed out waiting for: {what}");
}

/// Every user's RLS view agrees with SpiceDB's own answer.
async fn agrees_with_spicedb(
    db: &DatabaseConnection,
    authz: &Authz,
    users: &[&str],
    items: &[i32],
) {
    for u in users {
        let seen = visible(db, Some(u)).await;
        for i in items {
            let can = authz
                .check(
                    &Object::new("item", i),
                    "view",
                    &Subject::user(u),
                    Consistency::Full,
                )
                .await
                .unwrap();
            assert_eq!(
                seen.contains(i),
                can,
                "user {u}, item {i}: RLS {seen:?}, SpiceDB {can}"
            );
        }
    }
}

fn rel(s: &str) -> Update {
    Update::Touch(s.parse().unwrap())
}

fn unrel(s: &str) -> Update {
    Update::Delete(s.parse().unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn rls_follows_spicedb() {
    let Some((url, endpoint, key)) = env() else {
        return;
    };
    let mut opts = ConnectOptions::new(url);
    opts.max_connections(4).sqlx_logging(false);
    let (loaf, report) = Jam::new("spicedb-stack")
        .slice(SeaOrmSlice::new(opts).schema_mode(SchemaMode::Apply))
        .slice(DataSlice::new().role_resolver(Arc::new(SpiceDbRoles::new().fully_consistent())))
        .slice(SpiceDbSlice::new(endpoint, key))
        .slice(PartonAuthzSlice)
        .slice(Schema)
        .slice(
            MaterializerSlice::new()
                .materialize("item", &["view", "edit"])
                .lease(Duration::from_secs(3))
                .provisional_ttl(Duration::from_secs(2)),
        )
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    // INITIALIZE connects both; the materializer starts on READY
    loaf.initialize().await.unwrap();
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    sql(&db, "CREATE TABLE items (id int PRIMARY KEY, site_id int NOT NULL, parent_id int, ancestor_ids int[] NOT NULL DEFAULT '{}', name text)").await;
    sql(&db, "INSERT INTO items VALUES (1, 1, NULL, '{}', '/'), (2, 1, 1, '{1}', '/news'), (3, 1, 2, '{1,2}', '/news/a'), (4, 1, 1, '{1}', '/private'), (5, 1, 1, '{1}', '/public')").await;
    let policies = RlsPolicies::new("parton_app").table(
        TablePolicy::new("items", "item")
            .ancestors("ancestor_ids")
            .rule(Command::Select, "view")
            .rule(Command::Insert, "edit")
            .rule(Command::Update, "edit")
            .rule(Command::Delete, "edit"),
    );
    sql(&db, &policies.sql().unwrap()).await;

    let authz = loaf.get::<SpiceDbSlice>().unwrap().authz().unwrap();
    authz
        .write(&[
            rel("item:1#site@site:1"),
            rel("item:2#parent@item:1"),
            rel("item:3#parent@item:2"),
            rel("item:4#parent@item:1"),
            rel("item:5#parent@item:1"),
            rel("item:2#viewer@role:1#member"),
            rel("role:1#member@user:7"),
            rel("site:1#admin@user:9"),
            rel("item:4#viewer@user:8"),
            rel("item:5#viewer@user:*"),
        ])
        .await
        .unwrap();
    loaf.ready().await.unwrap();

    // the rebuild, then the change stream, bring the tables up to date
    eventually("user 7 sees /news", || async {
        visible(&db, Some("7")).await == [2, 3, 5]
    })
    .await;
    assert_eq!(visible(&db, Some("8")).await, [4, 5]);
    assert_eq!(visible(&db, Some("9")).await, [1, 2, 3, 4, 5]);
    assert_eq!(visible(&db, None).await, [5]);
    assert_eq!(visible(&db, Some("10")).await, [5]);
    let users = ["7", "8", "9", "10"];
    let items = [1, 2, 3, 4, 5];
    agrees_with_spicedb(&db, &authz, &users, &items).await;

    // incremental: a new member of a role, a removed grant
    authz.write(&[rel("role:1#member@user:10")]).await.unwrap();
    authz.write(&[unrel("item:4#viewer@user:8")]).await.unwrap();
    eventually("user 10 joins readers", || async {
        visible(&db, Some("10")).await == [2, 3, 5]
    })
    .await;
    eventually("user 8 loses /private", || async {
        visible(&db, Some("8")).await == [5]
    })
    .await;
    agrees_with_spicedb(&db, &authz, &users, &items).await;

    // inserts are checked against the new row's ancestors
    assert!(
        insert_as(&db, "7", 6, 2, "{1,2}").await.is_err(),
        "a viewer may not add"
    );
    authz
        .write(&[rel("item:2#editor@user:7"), rel("item:6#parent@item:2")])
        .await
        .unwrap();
    eventually("user 7 may edit /news", || async {
        insert_as(&db, "7", 6, 2, "{1,2}").await.is_ok()
    })
    .await;
    assert_eq!(visible(&db, Some("7")).await, [2, 3, 5, 6]);

    // provisional: visible at once, recomputed from SpiceDB when it never
    // arrives
    let materializer = loaf.get::<MaterializerSlice>().unwrap();
    let txn = db.begin().await.unwrap();
    materializer
        .provisional(&txn, &[rel("item:4#viewer@user:11")])
        .await
        .unwrap();
    txn.commit().await.unwrap();
    assert_eq!(
        visible(&db, Some("11")).await,
        [4, 5],
        "provisional grant is visible at once"
    );
    eventually("an unconfirmed provisional grant is dropped", || async {
        visible(&db, Some("11")).await == [5]
    })
    .await;

    // provisional removal fails closed; the real change keeps it removed
    let txn = db.begin().await.unwrap();
    materializer
        .provisional(&txn, &[unrel("role:1#member@user:10")])
        .await
        .unwrap();
    txn.commit().await.unwrap();
    assert_eq!(
        visible(&db, Some("10")).await,
        [5],
        "removal applies at once"
    );
    authz
        .write(&[unrel("role:1#member@user:10")])
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(visible(&db, Some("10")).await, [5]);
    agrees_with_spicedb(&db, &authz, &users, &[1, 2, 3, 4, 5, 6]).await;

    // from inside a request's transaction (as parton_app, which may not
    // write the materialized tables): written as the owner, the request
    // role put back, and gone with a rollback; kept with a commit
    let as_request = |user: &'static str| {
        let db = db.clone();
        async move {
            let txn = db.begin().await.unwrap();
            txn.execute_unprepared("SET LOCAL ROLE parton_app")
                .await
                .unwrap();
            txn.execute_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                "SELECT set_config('app.user_id', $1, true)",
                [user.into()],
            ))
            .await
            .unwrap();
            txn
        }
    };
    let txn = as_request("7").await;
    assert!(
        materializer
            .provisional(&txn, &[rel("item:4#viewer@user:12")])
            .await
            .is_err(),
        "the request role may not write them itself"
    );
    txn.rollback().await.unwrap();
    let txn = as_request("7").await;
    materializer
        .provisional_in_request(&txn, &[rel("item:4#viewer@user:12")])
        .await
        .unwrap();
    assert_eq!(
        current_role(&txn).await,
        "parton_app",
        "the request role is back"
    );
    txn.rollback().await.unwrap();
    assert_eq!(
        visible(&db, Some("12")).await,
        [5],
        "rolled back with the request"
    );
    // the commit bumps authz_version as the owner: a request role without
    // the sequence still commits
    db.execute_unprepared("REVOKE ALL ON SEQUENCE authz_version FROM parton_app")
        .await
        .unwrap();
    let txn = as_request("7").await;
    materializer
        .provisional_in_request(&txn, &[rel("item:4#viewer@user:12")])
        .await
        .unwrap();
    txn.commit().await.unwrap();
    assert_eq!(visible(&db, Some("12")).await, [4, 5], "committed with it");

    // a change batch read before a rebuild never commits after it: held
    // after reading SpiceDB, released once a rebuild has committed newer
    // state, it is dropped (it used to put item 4's grants back to its own
    // revision, and user 21 lost item 4 until the stream caught up)
    let gate = materializer.gate_applies();
    authz.write(&[rel("item:4#viewer@user:20")]).await.unwrap();
    let held = gate
        .hold(Duration::from_secs(20))
        .await
        .expect("the batch reaches the gate");
    authz.write(&[rel("item:4#viewer@user:21")]).await.unwrap();
    materializer.rebuild(&db, &authz).await.unwrap();
    assert_eq!(visible(&db, Some("20")).await, [4, 5]);
    assert_eq!(visible(&db, Some("21")).await, [4, 5]);
    held.release().await;
    assert_eq!(
        visible(&db, Some("21")).await,
        [4, 5],
        "a batch older than the rebuild took a grant back"
    );
    assert_eq!(visible(&db, Some("20")).await, [4, 5]);
    // the stream restarts from the rebuild's revision: nothing older comes
    assert!(
        gate.hold(Duration::from_secs(2)).await.is_none(),
        "no batch older than the rebuild is applied"
    );
    drop(gate);

    // waiting for a revision: once it returns, RLS has the change
    let at = authz.write(&[rel("item:4#viewer@user:22")]).await.unwrap();
    materializer
        .wait_materialized(&db, &authz, Some(&at), Duration::from_secs(20))
        .await
        .unwrap();
    assert_eq!(visible(&db, Some("22")).await, [4, 5], "materialized");
    authz
        .write(&[unrel("item:4#viewer@user:22")])
        .await
        .unwrap();
    materializer
        .wait_materialized(&db, &authz, None, Duration::from_secs(20))
        .await
        .unwrap();
    assert_eq!(visible(&db, Some("22")).await, [5], "removal materialized");
    let fences = db
        .query_one_raw(Statement::from_string(
            DbBackend::Postgres,
            "SELECT count(*)::int AS n FROM authz_fence",
        ))
        .await
        .unwrap()
        .unwrap()
        .try_get::<i32>("", "n")
        .unwrap();
    assert_eq!(fences, 0, "a waiter removes its fence row");
    agrees_with_spicedb(
        &db,
        &authz,
        &["7", "8", "9", "10", "20", "21", "22"],
        &[1, 2, 3, 4, 5, 6],
    )
    .await;

    // a request's role on a site comes from SpiceDB role membership
    sql(
        &db,
        "INSERT INTO roles (id, name, enabled) VALUES (1, 'readers', true), (2, 'guests', true)",
    )
    .await;
    sql(&db, "INSERT INTO sites (id, name, is_default, doc) VALUES (1, 'main', true, '{\"hostnames\": [\"www.example\"]}')").await;
    sql(&db, "INSERT INTO site_roles (id, site_id, role_id, is_default, doc) VALUES (1, 1, 1, false, '{}'), (2, 1, 2, true, '{}')").await;
    authz
        .write(&[rel("site_role:1#member@user:7")])
        .await
        .unwrap();
    let role_of = |id: i64| {
        let loaf = loaf.clone();
        async move {
            PartonContext::user(UserRef {
                id,
                user_name: String::new(),
                email: None,
                role_id: None,
            })
            .create(&loaf, ContextRequest::host("www.example"))
            .await
            .unwrap()
            .role
            .map(|r| r.name)
        }
    };
    assert_eq!(role_of(7).await.as_deref(), Some("readers"));
    // not a member of any site role: the site's default
    assert_eq!(role_of(99).await.as_deref(), Some("guests"));

    // a role change applies to every following request, with SpiceDB's
    // default 5 s quantization (the stack runs it with the defaults): the
    // writer records the write's token, and the default resolver (any
    // replica: the token is in Postgres) reads at least that fresh
    let resolver = SpiceDbRoles::new();
    let candidates = [(1i64, 1i64), (2, 2)];
    let user30 = UserRef {
        id: 30,
        user_name: String::new(),
        email: None,
        role_id: None,
    };
    let role30 = |r: SpiceDbRoles| {
        let loaf = loaf.clone();
        let user = user30.clone();
        async move { r.role_for(&loaf, &user, 1, &candidates).await.unwrap() }
    };
    let assign = |from: i64, to: i64| {
        let (authz, db) = (authz.clone(), db.clone());
        async move {
            let updates = [
                unrel(&format!("site_role:{from}#member@user:30")),
                rel(&format!("site_role:{to}#member@user:30")),
            ];
            let token = authz.write(&updates).await.unwrap();
            parton_spicedb::record_role_writes(&db, &updates, &token)
                .await
                .unwrap();
        }
    };
    assign(2, 1).await;
    assert_eq!(role30(resolver.clone()).await, Some(1));
    // let SpiceDB's cached revision catch up with the first role, so a
    // stale read would answer it
    tokio::time::sleep(Duration::from_secs(6)).await;
    let mut stale_without_token = 0;
    for (from, to) in [(1, 2), (2, 1), (1, 2)] {
        assign(from, to).await;
        // Exercise a fixed count of requests after each flip (instead of a 6 s
        // wall-clock loop with a load-sensitive `n > 50` count assertion),
        // keeping SpiceDB's default quantization active so a stale read would
        // have failed without the recorded ZedToken.
        for n in 0..30 {
            // another replica: a fresh resolver, the token from Postgres
            assert_eq!(
                role30(SpiceDbRoles::new()).await,
                Some(to),
                "request {n} after the change from site role {from} to {to} saw the old role"
            );
            if n % 5 == 0 {
                // what minimize_latency alone would have answered
                let held = authz
                    .lookup_resources(
                        "site_role",
                        "member",
                        &Subject::user(30),
                        Consistency::MinimizeLatency,
                    )
                    .await
                    .unwrap();
                if !held.contains(&to.to_string()) {
                    stale_without_token += 1;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    eprintln!("minimize_latency alone answered the old role {stale_without_token} times");

    // the system (the connecting role) is not filtered
    let all = db
        .query_all_raw(Statement::from_string(
            DbBackend::Postgres,
            "SELECT id FROM items",
        ))
        .await
        .unwrap();
    assert_eq!(all.len(), 6);

    shutdown(&loaf).await;
}

async fn shutdown(loaf: &Loaf) {
    loaf.shutdown().await.unwrap();
}

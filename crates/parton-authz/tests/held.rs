//! Held removals against Postgres and SpiceDB
//! (`test-support/spicedb-stack.sh -p parton-authz`); skipped without
//! `DATABASE_URL` (Postgres) and `SPICEDB_*`.
//!
//! Each test makes a database of its own (SpiceDB is shared: its objects
//! have ids no other test uses, and it removes its relationships), and the
//! tests run one at a time (their materializers follow the same SpiceDB).
//! The copies are synced by hand here (no follower), so a removed row
//! stays held (SpiceDB still has it) until the test syncs it.
//!
//! - What a batch spends on held removals does not grow with their number
//!   unless it writes rows for their users, and then it is set-based:
//!   1,001 and 10,000 held removals.
//! - A batch over held users' sets leaves out the memberships the revoke
//!   would take at once, and keeps one another grant still gives.
//! - The ways back in the put-back weighs (`parton_authz_put_back`), each
//!   on the stored `authz_member` rows: a grant to everyone (`user:*`)
//!   keeps a held member's membership; a direct grant to the user keeps
//!   it (with the user's own set row, `user:<id>`, taken out: that row
//!   supports it through the set branch too), unless it is the grant the
//!   revoke deletes (the held relation gives the permission directly),
//!   which is no support (fails closed until SpiceDB takes the removal); a
//!   member with neither loses it.
//! - A removal marked applied without a usable fence (synced without a
//!   materializer, its fence expired, marked before fences existed) gets a
//!   new fence from the sweep and is cleared, never held forever.

use std::sync::Arc;
use std::time::{Duration, Instant};

use parton_authz::{AuthzFile, AuthzFileSlice};
use parton_data::DataSlice;
use parton_sea_orm::{SchemaMode, SeaOrmSlice};
use parton_spicedb::materialize::BatchStats;
use parton_spicedb::{
    Authz, MaterializerSlice, PartonAuthzSlice, RelationCopy, RoleMembership, RoleMembershipSlice,
    SpiceDbRoles, SpiceDbSlice, Update,
};
use sandwich::{Jam, Loaf};
use sea_orm::{ConnectionTrait, Database, DatabaseConnection, TransactionTrait};

mod common;
use common::*;

/// One test at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The materializer's wait in the app (`wait_materialized`'s callers).
const MATERIALIZER_WAIT: Duration = Duration::from_secs(60);

/// A database of the test's own, dropped at the end.
struct Scratch {
    admin: DatabaseConnection,
    name: String,
    url: String,
}

impl Scratch {
    async fn new(url: &str, prefix: &str) -> Scratch {
        let admin = Database::connect(url).await.unwrap();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let name = format!("{prefix}_{:x}_{}", nanos, std::process::id());
        sql(&admin, &format!("CREATE DATABASE {name}")).await;
        // a statement over 5 s logs its plan (nested ones too: the
        // materializer's functions) to the server log, which
        // test-support/spicedb-stack.sh prints when the run fails
        for set in [
            "session_preload_libraries = 'auto_explain'",
            "auto_explain.log_min_duration = '5s'",
            "auto_explain.log_nested_statements = on",
        ] {
            sql(&admin, &format!("ALTER DATABASE {name} SET {set}")).await;
        }
        let (base, _) = url.rsplit_once('/').unwrap();
        Scratch {
            admin,
            url: format!("{base}/{name}"),
            name,
        }
    }

    async fn drop(self) {
        sql(
            &self.admin,
            &format!("DROP DATABASE {} WITH (FORCE)", self.name),
        )
        .await;
    }
}

struct App {
    loaf: Loaf,
    db: DatabaseConnection,
    authz: Authz,
    m: Arc<MaterializerSlice>,
    /// `user_clients` → `client#member@user`.
    copy: RelationCopy,
    /// `clients` → `client#platform`, `locations` → `location#client`.
    structure: Vec<RelationCopy>,
    admin: i32,
}

/// The file's app on a database of its own, applied, with no copy
/// follower.
async fn start(url: &str, endpoint: &str, key: &str, file: &str) -> App {
    // the materializer's warnings (a batch that failed) in the output
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "parton_spicedb=warn".into()),
        )
        .with_test_writer()
        .try_init();
    let text = file;
    let file = AuthzFile::from_yaml(text).unwrap();
    let copy = file
        .copies()
        .into_iter()
        .find(|c| c.table == "user_clients")
        .unwrap();
    let structure: Vec<RelationCopy> = file
        .copies()
        .into_iter()
        .filter(|c| c.table == "clients" || c.table == "locations")
        .collect();
    let (loaf, report) = Jam::new("authz-held")
        .slice(connect(url, SchemaMode::Apply))
        .slice(DataSlice::new().role_resolver(Arc::new(SpiceDbRoles::new().fully_consistent())))
        .slice(SpiceDbSlice::new(endpoint.to_string(), key.to_string()))
        .slice(PartonAuthzSlice)
        .slice(common::App)
        .slice(RoleMembershipSlice::default())
        .slice(
            file.materialize(MaterializerSlice::new())
                .lease(Duration::from_secs(3)),
        )
        .slice(
            AuthzFileSlice::new(AuthzFile::from_yaml(text).unwrap())
                .on_start(false)
                .follow_copies(false),
        )
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.initialize().await.unwrap();
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let authz = loaf.get::<SpiceDbSlice>().unwrap().authz().unwrap();
    for q in RoleMembership::default().ddl() {
        sql(&db, &q).await;
    }
    sql(
        &db,
        "CREATE TABLE items (id int PRIMARY KEY, site_id int NOT NULL, path text NOT NULL)",
    )
    .await;
    sql(
        &db,
        "INSERT INTO sites (name, is_default, doc) VALUES ('main', true, '{}')",
    )
    .await;
    let main = id_of(&db, "SELECT id FROM sites WHERE name = 'main'").await;
    sql(&db, &format!("INSERT INTO items VALUES (1, {main}, '/'), (2, {main}, '/portal'), (3, {main}, '/private'), (4, {main}, '/login')")).await;
    apply(&loaf, text, false).await.unwrap();
    loaf.ready().await.unwrap();
    let m = loaf.get::<MaterializerSlice>().unwrap();
    let admin = id_of(&db, "SELECT id FROM roles WHERE name = 'admin'").await;
    App {
        loaf,
        db,
        authz,
        m,
        copy,
        structure,
        admin,
    }
}

impl App {
    /// A client `c` with one visible location `c * 10`, in SpiceDB.
    async fn client(&self, c: i32, name: &str) {
        sql(
            &self.db,
            &format!("INSERT INTO clients VALUES ({c}, '{name}')"),
        )
        .await;
        sql(
            &self.db,
            &format!("INSERT INTO locations VALUES ({}, {c}, 'Visible')", c * 10),
        )
        .await;
        self.structure_sync(c).await;
    }

    /// Remove client `c` (and its location), from SpiceDB too.
    async fn drop_client(&self, c: i32) {
        sql(
            &self.db,
            &format!("DELETE FROM locations WHERE client_id = {c}"),
        )
        .await;
        sql(&self.db, &format!("DELETE FROM clients WHERE id = {c}")).await;
        self.structure_sync(c).await;
    }

    async fn structure_sync(&self, c: i32) {
        for copy in &self.structure {
            let id = if copy.table == "locations" { c * 10 } else { c };
            copy.sync_resource(&self.db, &self.authz, Some(&self.m), &id.to_string())
                .await
                .unwrap();
        }
    }

    /// Sync client `c`'s members (as the follower would).
    async fn sync(&self, c: i32, with_materializer: bool) {
        let m = with_materializer.then_some(&*self.m);
        self.copy
            .sync_resource(&self.db, &self.authz, m, &c.to_string())
            .await
            .unwrap();
    }

    /// Write `rel` to SpiceDB and wait until the tables include it;
    /// returns how long that took and the batches applied meanwhile.
    async fn batch(&self, rel: Update) -> (Duration, Vec<BatchStats>) {
        let before = self.m.batch_log().last().map_or(0, |b| b.seq);
        let t = Instant::now();
        let token = self.authz.write(&[rel]).await.unwrap();
        self.m
            .wait_materialized(&self.db, &self.authz, Some(&token), MATERIALIZER_WAIT)
            .await
            .unwrap();
        let took = t.elapsed();
        let batches = self
            .m
            .batch_log()
            .into_iter()
            .filter(|b| b.seq > before)
            .collect();
        (took, batches)
    }

    async fn count(&self, q: &str) -> i32 {
        id_of(
            &self.db,
            &format!("SELECT count(*)::int AS id FROM ({q}) q"),
        )
        .await
    }

    /// Stop, and leave SpiceDB empty (the binaries of a run share it, one
    /// after another).
    async fn stop(self) {
        let schema = self.loaf.get::<SpiceDbSlice>().unwrap().schema().unwrap();
        for ty in schema.types() {
            self.authz
                .delete(&parton_spicedb::Filter::resource_type(ty))
                .await
                .unwrap();
        }
        self.loaf.shutdown().await.unwrap();
        self.db.close().await.ok();
    }
}

/// Each batch's time and what of it the pending removals took: their SQL,
/// the SpiceDB reads and the revoke (`HELD_TIMING` lines, so a failure
/// names the slow part).
fn breakdown(batches: &[BatchStats]) -> String {
    batches
        .iter()
        .map(|b| {
            format!(
                "\nHELD_TIMING #{} {}: {:?} total, pending SQL {:?}, SpiceDB reads {:?} ({}), \
                 revoke {:?} (put back {:?}, {} rounds), held {} revoked again {} cleared {} statements {}",
                b.seq,
                b.kind,
                b.elapsed,
                b.pending_sql_time,
                b.spicedb_read_time,
                b.spicedb_reads,
                b.revoke_time,
                b.put_back_time,
                b.put_back_rounds,
                b.held,
                b.revoked_again,
                b.cleared,
                b.statements
            )
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn held_removals_cost_what_the_batch_touches_not_their_number() {
    let Some((url, endpoint, key)) = env() else {
        return;
    };
    let _one = SERIAL.lock().await;
    let scratch = Scratch::new(&url, "authz_held").await;
    let app = start(&scratch.url, &endpoint, &key, FILE).await;
    let mut untouched_statements = Vec::new();
    let large_tier = if std::env::var_os("PARTON_HELD_STRESS").is_some() {
        10_000
    } else {
        2_500
    };
    for (c, n, base) in [(9001, 1001, 100_000), (9002, large_tier, 200_000)] {
        let users = format!(
            "(SELECT g::text FROM generate_series({base}, {}) g)",
            base + n - 1
        );
        let in_view = format!(
            "SELECT 1 FROM authz_member WHERE set_id = 'client:{c}#view_published' AND user_id IN {users}"
        );
        app.client(c, &format!("held{c}")).await;
        sql(
            &app.db,
            &format!(
                "INSERT INTO user_clients (user_id, client_id) SELECT g, {c} FROM generate_series({base}, {}) g",
                base + n - 1
            ),
        )
        .await;
        app.sync(c, true).await;
        // setup, not measured: the sync's 500-relationship writes each make
        // a batch over the client's members
        let deadline = Instant::now() + Duration::from_secs(300);
        while app
            .count(&format!("{in_view} AND provisional_at IS NULL"))
            .await
            != n
        {
            assert!(
                Instant::now() < deadline,
                "SpiceDB and RLS never followed the members"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert_eq!(
            visible(&app.db, "locations", &base.to_string()).await,
            [c * 10]
        );

        // every member removed while SpiceDB still has them: held
        let t = Instant::now();
        sql(
            &app.db,
            &format!("DELETE FROM user_clients WHERE client_id = {c}"),
        )
        .await;
        let delete = t.elapsed();
        assert_eq!(app.count(&in_view).await, 0, "revoked at the commit");
        assert_eq!(
            app.count(&format!(
                "SELECT 1 FROM authz_copy_pending WHERE resource = '{c}'"
            ))
            .await,
            n
        );

        // a batch that writes no row for them: no work for them, however
        // many are held
        let (took, batches) = app
            .batch(Update::Touch(
                format!("item:3#viewer@user:{}", 70_000 + c)
                    .parse()
                    .unwrap(),
            ))
            .await;
        eprintln!("{n} held: an unrelated batch took {took:?}: {batches:?}");
        assert!(!batches.is_empty());
        for b in &batches {
            assert_eq!(b.revoked_again, 0, "{b:?}");
            assert_eq!(b.spicedb_reads, 0, "{b:?}");
            // a few per copy, whatever is held
            assert!(b.statements <= 8, "{b:?}");
        }
        untouched_statements.push(batches.iter().map(|b| b.statements).max().unwrap_or(0));
        assert!(took < Duration::from_secs(5), "{n} held: {took:?}");
        assert_eq!(app.count(&in_view).await, 0);

        // a batch that recomputes their sets (a staff change: every
        // client's view_published) writes them back from SpiceDB: all
        // revoked again, set-based, well inside the wait
        let staff = format!("role:{}#member@user:{}", app.admin, 80_000 + c);
        let (took, batches) = app.batch(Update::Touch(staff.parse().unwrap())).await;
        eprintln!(
            "{n} held: a batch over their sets took {took:?}: {}",
            breakdown(&batches)
        );
        let b = batches
            .iter()
            .find(|b| b.revoked_again == n as usize)
            .unwrap_or_else(|| panic!("no batch revoked the {n} again: {batches:?}"));
        assert!(b.statements <= 12, "{b:?}");
        assert!(b.spicedb_reads <= 2, "{b:?}");
        assert!(
            took < MATERIALIZER_WAIT / 2,
            "{n} held: {took:?} (the wait is {MATERIALIZER_WAIT:?}): {}",
            breakdown(&batches)
        );
        assert_eq!(
            visible(&app.db, "locations", &(80_000 + c).to_string())
                .await
                .len() as i32,
            app.count("SELECT 1 FROM locations").await,
            "the batch was not applied"
        );
        assert_eq!(app.count(&in_view).await, 0, "a batch brought one back");
        assert_eq!(
            app.count(&format!(
                "SELECT 1 FROM authz_grant WHERE resource_type = 'client' AND resource_id = '{c}' \
                 AND set_id IN (SELECT 'user:' || g FROM {users} u(g))"
            ))
            .await,
            0,
            "a batch gave one client {c}'s grants back"
        );
        assert!(visible(&app.db, "locations", &base.to_string())
            .await
            .is_empty());
        app.authz
            .write(&[Update::Delete(staff.parse().unwrap())])
            .await
            .unwrap();

        // SpiceDB takes them (the sync, with its fence): cleared
        let since = app.m.batch_log().last().map_or(0, |b| b.seq);
        let t = Instant::now();
        app.sync(c, true).await;
        let sync = t.elapsed();
        // the sync's writes (500 relationships each) make batches over the
        // members SpiceDB still has (the materializer merges the writes it
        // has read by then into one), all held: revoked again, each inside
        // the wait; the batch with the last one's fence clears them
        let deadline = Instant::now() + MATERIALIZER_WAIT * 3;
        while app
            .count(&format!(
                "SELECT 1 FROM authz_copy_pending WHERE resource = '{c}'"
            ))
            .await
            != 0
        {
            if Instant::now() >= deadline {
                // what the materializer is doing (or waiting for)
                for r in app
                    .db
                    .query_all_raw(sea_orm::Statement::from_string(
                        sea_orm::DbBackend::Postgres,
                        "SELECT format('%s %s/%s %s: %s', state, wait_event_type, wait_event, \
                         now() - query_start, left(query, 300)) AS a \
                         FROM pg_stat_activity WHERE datname = current_database()",
                    ))
                    .await
                    .unwrap()
                {
                    eprintln!(
                        "PG_ACTIVITY {}",
                        r.try_get::<String>("", "a").unwrap_or_default()
                    );
                }
            }
            assert!(
                Instant::now() < deadline,
                "{n} removals never cleared ({} left): {}",
                app.count(&format!(
                    "SELECT 1 FROM authz_copy_pending WHERE resource = '{c}'"
                ))
                .await,
                breakdown(&app.m.batch_log())
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let slow: Vec<BatchStats> = app
            .m
            .batch_log()
            .into_iter()
            // the sync's batches (a setup batch may wait behind the setup's
            // inserts, which hold the checkpoint's lock)
            .filter(|b| b.seq > since && b.elapsed > Duration::from_secs(1))
            .collect();
        eprintln!("{n} held: batches over 1 s: {}", breakdown(&slow));
        assert!(
            slow.iter().all(|b| b.elapsed < MATERIALIZER_WAIT / 2),
            "{n} held: a batch over {:?}: {}",
            MATERIALIZER_WAIT / 2,
            breakdown(&slow)
        );
        eprintln!(
            "{n} held: the delete took {delete:?}, the sync {sync:?}, cleared after {:?}",
            t.elapsed()
        );
        // the put-backs of the sync's batches (each one call)
        let backs: Vec<Duration> = app
            .m
            .batch_log()
            .into_iter()
            .filter(|b| b.seq > since && b.revoked_again > 0)
            .map(|b| b.put_back_time)
            .collect();
        eprintln!(
            "PUT_BACK {n} held: {} batches, max {:?}, total {:?}",
            backs.len(),
            backs.iter().max().copied().unwrap_or_default(),
            backs.iter().sum::<Duration>()
        );
        assert_eq!(app.count(&in_view).await, 0);
        assert!(visible(&app.db, "locations", &base.to_string())
            .await
            .is_empty());
    }
    // the same work at 1,001 and 10,000 held
    assert_eq!(
        untouched_statements[0], untouched_statements[1],
        "an unrelated batch's statements grew with the removals held"
    );
    // SpiceDB is shared: what this test wrote goes
    for c in [9001, 9002] {
        app.drop_client(c).await;
        app.authz
            .write(&[Update::Delete(
                format!("item:3#viewer@user:{}", 70_000 + c)
                    .parse()
                    .unwrap(),
            )])
            .await
            .unwrap();
    }
    app.stop().await;
    scratch.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_leaves_held_memberships_out_but_keeps_another_path() {
    let Some((url, endpoint, key)) = env() else {
        return;
    };
    let _one = SERIAL.lock().await;
    let scratch = Scratch::new(&url, "authz_heldpath").await;
    let app = start(&scratch.url, &endpoint, &key, FILE).await;
    let c = 9200;
    // 9201 a member only; 9202 a member and staff (view_published through
    // the platform's team as well)
    let (only, staff) = (9201, 9202);
    app.client(c, "heldpath").await;
    sql(
        &app.db,
        &format!(
            "INSERT INTO user_clients (user_id, client_id) VALUES ({only}, {c}), ({staff}, {c})"
        ),
    )
    .await;
    app.sync(c, true).await;
    let staff_rel = format!("role:{}#member@user:{staff}", app.admin);
    app.batch(Update::Touch(staff_rel.parse().unwrap())).await;
    eventually("RLS follows the two members", || async {
        visible(&app.db, "locations", &only.to_string()).await == [c * 10]
            && visible(&app.db, "locations", &staff.to_string())
                .await
                .contains(&(c * 10))
    })
    .await;
    let member_of = |set: String, u: i32| {
        format!("SELECT 1 FROM authz_member WHERE set_id = '{set}' AND user_id = '{u}'")
    };
    let view = format!("client:{c}#view_published");
    let member = format!("client:{c}#member");

    // both removed while SpiceDB still has them: held
    sql(
        &app.db,
        &format!("DELETE FROM user_clients WHERE client_id = {c}"),
    )
    .await;
    // a batch over their sets (a staff change) leaves the held
    // memberships out, and keeps the one the platform still gives
    let other = format!("role:{}#member@user:{}", app.admin, 9299);
    let (_, batches) = app.batch(Update::Touch(other.parse().unwrap())).await;
    eprintln!("a batch over two held: {}", breakdown(&batches));
    assert!(batches.iter().any(|b| b.revoked_again == 2), "{batches:?}");
    assert_eq!(app.count(&member_of(view.clone(), only)).await, 0);
    assert_eq!(app.count(&member_of(member.clone(), only)).await, 0);
    assert_eq!(app.count(&member_of(member.clone(), staff)).await, 0);
    assert_eq!(
        app.count(&member_of(view.clone(), staff)).await,
        1,
        "the staff member lost the client it still sees as staff"
    );
    assert!(visible(&app.db, "locations", &only.to_string())
        .await
        .is_empty());
    assert!(visible(&app.db, "locations", &staff.to_string())
        .await
        .contains(&(c * 10)));

    // no longer staff: the held removal takes the client too
    let (_, _) = app.batch(Update::Delete(staff_rel.parse().unwrap())).await;
    assert_eq!(app.count(&member_of(view.clone(), staff)).await, 0);
    assert!(visible(&app.db, "locations", &staff.to_string())
        .await
        .is_empty());

    app.authz
        .write(&[Update::Delete(other.parse().unwrap())])
        .await
        .unwrap();
    app.sync(c, true).await;
    app.drop_client(c).await;
    app.stop().await;
    scratch.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_marked_removal_without_a_usable_fence_is_fenced_and_cleared() {
    let Some((url, endpoint, key)) = env() else {
        return;
    };
    let _one = SERIAL.lock().await;
    let scratch = Scratch::new(&url, "authz_fence").await;
    let app = start(&scratch.url, &endpoint, &key, FILE).await;
    let c = 9100;
    app.client(c, "fenced").await;
    // (user, the mark a sync left): synced without a materializer (no
    // fence); a fence that expired unseen; marked before fences existed
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let expired = format!("{}-dead", now - 7200);
    let cases: [(i32, Option<&str>, Option<&str>); 3] = [
        (9101, None, Some("token")),
        (9102, Some(expired.as_str()), Some("token")),
        (9103, Some("legacy"), None),
    ];
    sql(
        &app.db,
        &format!(
            "INSERT INTO user_clients (user_id, client_id) VALUES (9101, {c}), (9102, {c}), (9103, {c})"
        ),
    )
    .await;
    app.sync(c, true).await;
    eventually("RLS follows the three members", || async {
        for (u, _, _) in &cases {
            if visible(&app.db, "locations", &u.to_string()).await != [c * 10] {
                return false;
            }
        }
        true
    })
    .await;
    for (u, fence, token) in &cases {
        // the removal, marked applied as the case left it, then SpiceDB
        // without it (as that sync wrote)
        let txn = app.db.begin().await.unwrap();
        txn.execute_unprepared(&format!("DELETE FROM user_clients WHERE user_id = {u}"))
            .await
            .unwrap();
        txn.execute_raw(sea_orm::Statement::from_sql_and_values(
            sea_orm::DbBackend::Postgres,
            "UPDATE authz_copy_pending SET applied_at = now(), applied_fence = $2, applied_token = $3 \
             WHERE subject = $1",
            [
                u.to_string().into(),
                fence.map(str::to_string).into(),
                token.map(str::to_string).into(),
            ],
        ))
        .await
        .unwrap();
        txn.commit().await.unwrap();
        assert!(visible(&app.db, "locations", &u.to_string())
            .await
            .is_empty());
        app.authz
            .write(&[Update::Delete(
                format!("client:{c}#member@user:{u}").parse().unwrap(),
            )])
            .await
            .unwrap();
    }
    let pending = "SELECT 1 FROM authz_copy_pending WHERE subject IN ('9101', '9102', '9103')";
    // the sweep gives each a new fence (a lease of 3 s sweeps every
    // second); the batch that applies it clears them
    let mut fresh = std::collections::BTreeSet::new();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let rows = app
            .db
            .query_all_raw(sea_orm::Statement::from_string(
                sea_orm::DbBackend::Postgres,
                "SELECT subject, applied_fence FROM authz_copy_pending \
                 WHERE subject IN ('9101', '9102', '9103')",
            ))
            .await
            .unwrap();
        if rows.is_empty() {
            break;
        }
        for r in rows {
            let f: Option<String> = r.try_get("", "applied_fence").unwrap();
            if let Some(f) = f {
                if f != expired && f != "legacy" {
                    fresh.insert(f);
                }
            }
        }
        for (u, _, _) in &cases {
            assert!(
                visible(&app.db, "locations", &u.to_string())
                    .await
                    .is_empty(),
                "user {u} was given client {c} back while held"
            );
        }
        assert!(
            Instant::now() < deadline,
            "held forever: {:?}",
            app.count(pending).await
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    eprintln!("new fences seen: {fresh:?}");
    for (u, _, _) in &cases {
        assert!(visible(&app.db, "locations", &u.to_string())
            .await
            .is_empty());
        assert!(!exists(&app.authz, &format!("client:{c}#member@user:{u}")).await);
    }
    // a member added back is visible again (nothing left held)
    sql(
        &app.db,
        &format!("INSERT INTO user_clients (user_id, client_id) VALUES (9101, {c})"),
    )
    .await;
    assert_eq!(visible(&app.db, "locations", "9101").await, [c * 10]);
    sql(&app.db, "DELETE FROM user_clients WHERE user_id = 9101").await;
    app.sync(c, true).await;
    app.drop_client(c).await;
    app.stop().await;
    scratch.drop().await;
}

/// [`FILE`] with more ways to a client: `guest` (a user, or everyone with
/// `user:*`) gives `view_published` and `browse` directly, and a member's
/// delegates `browse` through `member->delegate` (so a member's removal
/// feeds `browse` through an arrow only: the user's own grant there is not
/// one the revoke deletes). `browse` is materialized on clients and on
/// locations (`client->browse`), so `client:<id>#browse` is a set a grant
/// references.
fn paths_file() -> String {
    let mut s = FILE.to_string();
    for (from, to) in [
        (
            "definitions:\n",
            "definitions:\n  user:\n    relations: { delegate: [user] }\n",
        ),
        (
            "relations: { platform: [platform], member: [user] }",
            "relations: { platform: [platform], member: [user], guest: [user, \"user:*\"] }",
        ),
        (
            "      view_published: [member, view]\n",
            "      view_published: [member, view, guest]\n      browse: [guest, \"member->delegate\"]\n",
        ),
        (
            "      view_published: [\"client->view_published\"]\n",
            "      view_published: [\"client->view_published\"]\n      browse: [\"client->browse\"]\n",
        ),
        (
            "materialize:\n  platform: [team]\n",
            "materialize:\n  platform: [team]\n  client: [browse]\n  location: [browse]\n",
        ),
    ] {
        assert_eq!(s.matches(from).count(), 1, "{from}");
        s = s.replace(from, to);
    }
    s
}

impl App {
    /// Whether `user` has a stored row in `set` (confirmed or not).
    async fn in_set(&self, set: &str, user: i32) -> bool {
        self.count(&format!(
            "SELECT 1 FROM authz_member WHERE set_id = '{set}' AND user_id = '{user}'"
        ))
        .await
            == 1
    }

    /// Whether `user` has a confirmed row in `set`.
    async fn confirmed_in(&self, set: &str, user: i32) -> bool {
        self.count(&format!(
            "SELECT 1 FROM authz_member WHERE set_id = '{set}' AND user_id = '{user}' \
             AND provisional_at IS NULL"
        ))
        .await
            == 1
    }

    /// Wait until no removal of client `c` is pending.
    async fn cleared(&self, c: i32) {
        let q = format!("SELECT 1 FROM authz_copy_pending WHERE resource = '{c}'");
        let deadline = Instant::now() + MATERIALIZER_WAIT;
        while self.count(&q).await != 0 {
            assert!(
                Instant::now() < deadline,
                "client {c}'s removals never cleared: {}",
                breakdown(&self.m.batch_log())
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wildcard_grant_keeps_a_held_member() {
    let Some((url, endpoint, key)) = env() else {
        return;
    };
    let _one = SERIAL.lock().await;
    let scratch = Scratch::new(&url, "authz_heldstar").await;
    let file = paths_file();
    let app = start(&scratch.url, &endpoint, &key, &file).await;
    // client 9400 is open to everyone (`guest@user:*`), 9410 is not; one
    // member of each
    let (open, closed) = (9400, 9410);
    let (w, o) = (9401, 9411);
    app.client(open, "open").await;
    app.client(closed, "closed").await;
    sql(
        &app.db,
        &format!(
            "INSERT INTO user_clients (user_id, client_id) VALUES ({w}, {open}), ({o}, {closed})"
        ),
    )
    .await;
    app.sync(open, true).await;
    app.sync(closed, true).await;
    app.batch(Update::Touch(
        format!("client:{open}#guest@user:*").parse().unwrap(),
    ))
    .await;
    let open_view = format!("client:{open}#view_published");
    let closed_view = format!("client:{closed}#view_published");
    eventually("the members' rows are confirmed", || async {
        app.confirmed_in(&open_view, w).await
            && app.confirmed_in(&closed_view, o).await
            && app
                .count(&format!(
                    "SELECT 1 FROM authz_grant WHERE resource_type = 'client' \
                     AND resource_id = '{open}' AND permission = 'view_published' \
                     AND set_id = '*' AND provisional_at IS NULL"
                ))
                .await
                == 1
    })
    .await;

    // both removed while SpiceDB still has them: held
    sql(
        &app.db,
        &format!("DELETE FROM user_clients WHERE client_id IN ({open}, {closed})"),
    )
    .await;
    assert!(!app.in_set(&closed_view, o).await, "revoked at the commit");
    // a batch over every client's view_published (a staff change) leaves
    // both memberships out; the grant to everyone puts w's back, o has none
    let other = format!("role:{}#member@user:{}", app.admin, 9499);
    let (_, batches) = app.batch(Update::Touch(other.parse().unwrap())).await;
    eprintln!("a batch over two held: {}", breakdown(&batches));
    assert!(batches.iter().any(|b| b.revoked_again >= 2), "{batches:?}");
    assert!(
        app.confirmed_in(&open_view, w).await,
        "a held member lost a client open to everyone"
    );
    assert!(
        !app.in_set(&closed_view, o).await,
        "a held member with no other way kept the client"
    );
    // the put-back wrote one row: a round that inserts, one that finds
    // nothing more
    assert!(
        batches.iter().any(|b| b.put_back_rounds == 2),
        "{batches:?}"
    );
    assert!(!app.in_set(&format!("client:{closed}#member"), o).await);
    // (everyone sees the open client's location, o too)
    assert_eq!(
        visible(&app.db, "locations", &o.to_string()).await,
        [open * 10]
    );
    assert!(visible(&app.db, "locations", &w.to_string())
        .await
        .contains(&(open * 10)));

    // SpiceDB takes them: w keeps the open client (everyone has it)
    app.sync(open, true).await;
    app.sync(closed, true).await;
    app.cleared(open).await;
    app.cleared(closed).await;
    assert!(visible(&app.db, "locations", &w.to_string())
        .await
        .contains(&(open * 10)));
    assert!(!visible(&app.db, "locations", &o.to_string())
        .await
        .contains(&(closed * 10)));

    app.drop_client(open).await;
    app.drop_client(closed).await;
    app.stop().await;
    scratch.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_direct_grant_keeps_a_held_member_unless_the_revoke_deletes_it() {
    let Some((url, endpoint, key)) = env() else {
        return;
    };
    let _one = SERIAL.lock().await;
    let scratch = Scratch::new(&url, "authz_helddirect").await;
    let file = paths_file();
    let app = start(&scratch.url, &endpoint, &key, &file).await;
    let c = 9300;
    // g: a member and a guest (`browse` and `view_published` directly as
    // well); d: a member and its own delegate (`browse` through
    // `member->delegate` only)
    let (g, d) = (9301, 9302);
    app.client(c, "direct").await;
    sql(
        &app.db,
        &format!("INSERT INTO user_clients (user_id, client_id) VALUES ({g}, {c}), ({d}, {c})"),
    )
    .await;
    app.sync(c, true).await;
    app.batch(Update::Touch(
        format!("client:{c}#guest@user:{g}").parse().unwrap(),
    ))
    .await;
    app.batch(Update::Touch(
        format!("user:{d}#delegate@user:{d}").parse().unwrap(),
    ))
    .await;
    let browse = format!("client:{c}#browse");
    let view = format!("client:{c}#view_published");
    eventually("the members' rows are confirmed", || async {
        app.confirmed_in(&browse, g).await
            && app.confirmed_in(&browse, d).await
            && app.confirmed_in(&view, g).await
            && app.confirmed_in(&view, d).await
    })
    .await;
    let grant = |p: &str, set: String| {
        format!(
            "SELECT 1 FROM authz_grant WHERE resource_type = 'client' AND resource_id = '{c}' \
             AND permission = '{p}' AND set_id = '{set}'"
        )
    };

    // both removed while SpiceDB still has them: held. The revoke deletes
    // the grants the relationship gave: g's own on view_published (member
    // gives it directly; guest gives the same grant, so it goes too) and
    // d's delegates' on browse; g's own on browse (guest's alone) stays
    sql(
        &app.db,
        &format!("DELETE FROM user_clients WHERE client_id = {c}"),
    )
    .await;
    assert_eq!(
        app.count(&grant("view_published", format!("user:{g}")))
            .await,
        0
    );
    assert_eq!(
        app.count(&grant("browse", format!("user:{d}#delegate")))
            .await,
        0
    );
    assert_eq!(app.count(&grant("browse", format!("user:{g}"))).await, 1);
    assert!(app.in_set(&browse, g).await, "the revoke took g's browse");
    assert!(!app.in_set(&browse, d).await, "the revoke kept d's browse");
    assert!(!app.in_set(&view, g).await, "the revoke kept g's view");

    // a batch over every client's browse (a delegate change) leaves g's and
    // d's memberships out (it rewrites the set from SpiceDB, which still
    // has them); g's own grant there puts g's back, d's is the arrow's,
    // which the revoke deletes: no support
    // g's own set row (`user:<g>`, which the grant references) supports
    // that membership through the set branch as well: take it out, so only
    // the direct grant can put g's back (the revoke never takes it, so
    // normally both would)
    let own = format!("SELECT 1 FROM authz_member WHERE set_id = 'user:{g}' AND user_id = '{g}'");
    assert_eq!(app.count(&own).await, 1);
    sql(
        &app.db,
        &format!("DELETE FROM authz_member WHERE set_id = 'user:{g}' AND user_id = '{g}'"),
    )
    .await;
    let other = "user:9399#delegate@user:9398";
    let (_, batches) = app.batch(Update::Touch(other.parse().unwrap())).await;
    eprintln!("a batch over browse: {}", breakdown(&batches));
    assert!(batches.iter().any(|b| b.revoked_again >= 2), "{batches:?}");
    assert!(
        app.confirmed_in(&browse, g).await,
        "a held member lost browse its own direct grant still gives"
    );
    assert!(
        !app.in_set(&browse, d).await,
        "d kept browse through its held membership"
    );
    // the put-back wrote one row (g's): a round that inserts, one that
    // finds nothing more
    assert!(
        batches.iter().any(|b| b.put_back_rounds == 2),
        "{batches:?}"
    );

    // a batch over every client's view_published (a staff change): g is
    // left out there too, and its own grant (deleted by the revoke: member
    // gives view_published directly) is skipped, so g stays out until
    // SpiceDB takes the removal (fails closed), as does d
    let staff = format!("role:{}#member@user:{}", app.admin, 9397);
    let (_, batches) = app.batch(Update::Touch(staff.parse().unwrap())).await;
    eprintln!("a batch over view_published: {}", breakdown(&batches));
    assert!(batches.iter().any(|b| b.revoked_again >= 2), "{batches:?}");
    assert!(
        !app.in_set(&view, g).await,
        "g kept view through the grant the revoke deletes"
    );
    assert!(!app.in_set(&view, d).await);
    assert!(app.confirmed_in(&browse, g).await);

    // SpiceDB takes them: g has the client again as a guest, d has nothing
    app.sync(c, true).await;
    app.cleared(c).await;
    eventually("g is back as a guest", || async {
        app.confirmed_in(&view, g).await
            && visible(&app.db, "locations", &g.to_string())
                .await
                .contains(&(c * 10))
    })
    .await;
    assert!(!app.in_set(&view, d).await);
    assert!(!app.in_set(&browse, d).await);
    assert!(visible(&app.db, "locations", &d.to_string())
        .await
        .is_empty());

    app.drop_client(c).await;
    app.stop().await;
    scratch.drop().await;
}

/// The row policies' DDL as security startup DDL: a changed file whose
/// policy table stays locked (a request's transaction open on it) is tried
/// under `DDL_LOCK_TIMEOUT` with backoff until its deadline, then fails; the
/// policies and `authz_file_state` are as they were, and a start that
/// applies the file (`on_start`) is refused. Once the transaction ends the
/// file applies.
#[tokio::test(flavor = "multi_thread")]
async fn a_locked_policy_table_fails_the_apply_and_the_start() {
    let Some((url, endpoint, key)) = env() else {
        return;
    };
    let _one = SERIAL.lock().await;
    let scratch = Scratch::new(&url, "authz_policylock").await;
    let app = start(&scratch.url, &endpoint, &key, FILE).await;
    let changed = FILE.replace("state <> 'Hidden'", "state <> 'Gone'");
    assert_ne!(changed, FILE);
    let policies = || async {
        let db = &app.db;
        db.query_one_raw(sea_orm::Statement::from_string(
            sea_orm::DbBackend::Postgres,
            "SELECT string_agg(tablename || '.' || policyname || ':' || coalesce(qual, '') || '/' || coalesce(with_check, ''), '|' ORDER BY tablename, policyname) AS p, \
             (SELECT string_agg(source || '=' || policies_sha, ',' ORDER BY source) FROM authz_file_state) AS s \
             FROM pg_policies",
        ))
        .await
        .unwrap()
        .map(|r| {
            (
                r.try_get::<String>("", "p").unwrap(),
                r.try_get::<String>("", "s").unwrap(),
            )
        })
        .unwrap()
    };
    let before = policies().await;
    assert!(before.0.contains("'Hidden'"), "{}", before.0);

    // a request's transaction, open on `locations`
    let hold = app.db.begin().await.unwrap();
    hold.execute_unprepared("INSERT INTO clients VALUES (9500, 'held'); INSERT INTO locations VALUES (95000, 9500, 'Visible')")
        .await
        .unwrap();
    // security startup DDL: retried until its deadline (2 s here, for
    // these calls only), then refused
    let settings = parton_sea_orm::ddl::DdlSettings::default()
        .deadline(Duration::from_secs(2))
        .allow_stale(false);
    let t = Instant::now();
    let e = parton_sea_orm::ddl::scoped(settings, apply(&app.loaf, &changed, false))
        .await
        .expect_err("applied through the lock")
        .to_string();
    let took = t.elapsed();
    assert!(
        parton_sea_orm::ddl::is_lock_timeout_message(&e) && e.contains("start refused"),
        "not a lock timeout: {e}"
    );
    assert!(
        took >= Duration::from_millis(1500) && took < Duration::from_secs(12),
        "{took:?}"
    );
    assert_eq!(
        policies().await,
        before,
        "the policies or their state changed"
    );

    // a start that applies the file is refused
    // (the tables exist: the schema is not applied again)
    let (second, report) = Jam::new("authz-policylock")
        .slice(connect(&scratch.url, SchemaMode::None))
        .slice(DataSlice::new().role_resolver(Arc::new(SpiceDbRoles::new().fully_consistent())))
        .slice(SpiceDbSlice::new(endpoint.to_string(), key.to_string()))
        .slice(PartonAuthzSlice)
        .slice(common::App)
        .slice(RoleMembershipSlice::default())
        .slice(
            AuthzFile::from_yaml(&changed)
                .unwrap()
                .materialize(MaterializerSlice::new()),
        )
        .slice(
            AuthzFileSlice::new(AuthzFile::from_yaml(&changed).unwrap())
                .on_start(true)
                .follow_copies(false)
                .ddl_settings(settings),
        )
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let e = second
        .initialize()
        .await
        .expect_err("the start applied through the lock")
        .to_string();
    assert!(
        parton_sea_orm::ddl::is_lock_timeout_message(&e),
        "the start failed otherwise: {e}"
    );
    second.shutdown().await.ok();
    assert_eq!(policies().await, before);

    // the transaction ends: the file applies
    hold.rollback().await.unwrap();
    apply(&app.loaf, &changed, false).await.unwrap();
    let after = policies().await;
    assert!(after.0.contains("'Gone'"), "{}", after.0);
    assert_ne!(after.1, before.1, "authz_file_state did not follow");
    // config-driven DDL has no version: the last file applied wins, so the
    // first file applied again puts its policies back (nothing refuses it)
    apply(&app.loaf, FILE, false).await.unwrap();
    assert_eq!(policies().await, before, "the first file's policies");
    app.loaf.shutdown().await.ok();
    scratch.drop().await;
}

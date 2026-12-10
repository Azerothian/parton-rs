//! Removals of an object's relationship (a client's, a location's) revoked
//! at commit, against Postgres and SpiceDB
//! (`test-support/spicedb-stack.sh -p parton-authz`); skipped without
//! `DATABASE_URL` (Postgres) and `SPICEDB_*`.
//!
//! SNPhotography's shape: a location is `listed_by` its client while it is
//! not Hidden, and a document is `released_in` its location while it is
//! released (both filtered copies); a member reaches a location's
//! documents through `listed_by->view_published` and downloads a document
//! through `released_in->view_published`. Hiding a location, locking a
//! document and moving a location to another client remove such a
//! relationship: every user it reached loses what derives from it in the
//! writing transaction, and keeps it lost until SpiceDB has the removal,
//! however long the copy's sync takes (held here: no follower, synced by
//! hand) and with SpiceDB down (paused, when the run gives this test a
//! SpiceDB of its own: `SPICEDB_RESTART_*`). Access comes back only once
//! the change that gives it back has synced (additions are eventual).
//!
//! And none of it comes back from a change still in flight at the removal's
//! commit: the join's batch (read before the removal, applied after), the
//! join's copy sync (it read the row before the removal committed), the
//! sync that lists a location again while it is hidden
//! (`a_removal_is_never_undone_by_a_join_in_flight`).
//!
//! And a process that writes a copied row and ends before the follower's
//! next poll has it in SpiceDB when it has shut down
//! (`a_write_just_before_shutdown_reaches_spicedb`).

use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use parton_authz::{AuthzFile, AuthzFileSlice};
use parton_data::DataSlice;
use parton_sea_orm::{SchemaMode, SeaOrmSlice};
use parton_spicedb::{
    Authz, MaterializerSlice, PartonAuthzSlice, RelationCopy, SpiceDbRoles, SpiceDbSlice, Update,
};
use sandwich::{Jam, Loaf};
use sea_orm::{
    ConnectionTrait, Database, DatabaseConnection, DbBackend, Statement, TransactionTrait,
};

mod common;
use common::*;

const OBJ_FILE: &str = r#"
sites:
  main: { default: true, hostnames: [www.example] }
roles:
  admin:
    models: { "*": [query, mutate] }
  client:
    models: { Client: [query], Location: [query], Document: [query] }
  public:
    models: { Site: [query] }
site_roles:
  - { site: main, role: public, default: true }
  - { site: main, role: client }
  - { site: main, role: admin }
definitions:
  platform:
    relations: { staff: ["role#member"] }
    permissions:
      team: [staff]
  client:
    relations: { platform: [platform], member: [user] }
    permissions:
      view: ["platform->team"]
      view_published: [member, view]
      edit: ["platform->team"]
  location:
    relations: { client: [client], listed_by: [client] }
    permissions:
      view: ["client->view"]
      view_published: ["listed_by->view_published"]
      edit: ["client->edit"]
  document:
    relations: { location: [location], released_in: [location] }
    permissions:
      download: ["location->view", "released_in->view_published"]
relationships:
  - platform:main#staff@role:admin#member
materialize:
  platform: [team]
  document: [download]
copies:
  - { table: user_clients, resource: client, column: client_id, relation: member, subject: user, subject_column: user_id }
  - { table: clients, resource: client, relation: platform, subject: platform, subject_id: main }
  - { table: locations, resource: location, relation: client, subject: client, subject_column: client_id }
  - { table: locations, resource: location, relation: listed_by, subject: client, subject_column: client_id, filter: "state <> 'Hidden'" }
  - { table: documents, resource: document, column: id, relation: location, subject: location, subject_column: location_id }
  - { table: documents, resource: document, column: id, relation: released_in, subject: location, subject_column: location_id, filter: "released AND published AND processed" }
policies:
  clients:
    resource: client
    select: [view_published]
  locations:
    resource: location
    select: [view, view_published]
  documents:
    resource: location
    foreign_key: location_id
    select: [view, { permission: view_published, when: "published AND processed" }]
  user_clients:
    resource: client
    foreign_key: client_id
    select: [edit]
"#;

/// One test at a time (their materializers follow the same SpiceDB).
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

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

struct Fx {
    loaf: Loaf,
    db: DatabaseConnection,
    authz: Authz,
    m: Arc<MaterializerSlice>,
    copies: Vec<RelationCopy>,
}

/// The file's app, applied, with no copy follower (each copy is synced by
/// hand: until then SpiceDB keeps what the rows no longer imply).
async fn start(url: &str, endpoint: &str, key: &str) -> Fx {
    let file = AuthzFile::from_yaml(OBJ_FILE).unwrap();
    let copies = file.copies();
    let (loaf, report) = Jam::new("authz-objects")
        .slice(connect(url, SchemaMode::Apply))
        .slice(DataSlice::new().role_resolver(Arc::new(SpiceDbRoles::new().fully_consistent())))
        .slice(SpiceDbSlice::new(endpoint.to_string(), key.to_string()))
        .slice(PartonAuthzSlice)
        .slice(common::App)
        .slice(
            file.materialize(MaterializerSlice::new())
                .lease(Duration::from_secs(3)),
        )
        .slice(
            AuthzFileSlice::new(AuthzFile::from_yaml(OBJ_FILE).unwrap())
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
    sql(
        &db,
        "ALTER TABLE documents ADD COLUMN released boolean NOT NULL DEFAULT false",
    )
    .await;
    sql(
        &db,
        "INSERT INTO sites (name, is_default, doc) VALUES ('main', true, '{}')",
    )
    .await;
    // clients 1 and 2, a location each (10, 20) and Hidden 11; documents
    // 100 (released) and 101 (not) in 10, 200 in 20
    sql(&db, "INSERT INTO clients VALUES (1, 'acme'), (2, 'globex')").await;
    sql(
        &db,
        "INSERT INTO locations VALUES (10, 1, 'Visible'), (11, 1, 'Hidden'), (20, 2, 'Visible')",
    )
    .await;
    sql(
        &db,
        "INSERT INTO documents (id, location_id, published, processed, released) VALUES \
        (100, 10, true, true, true), (101, 10, true, true, false), (200, 20, true, true, true)",
    )
    .await;
    sql(
        &db,
        "INSERT INTO user_clients (user_id, client_id) VALUES (7, 1), (9, 2)",
    )
    .await;
    apply(&loaf, OBJ_FILE, false).await.unwrap();
    let admin = id_of(&db, "SELECT id FROM roles WHERE name = 'admin'").await;
    authz
        .write(&[Update::Touch(
            format!("role:{admin}#member@user:8").parse().unwrap(),
        )])
        .await
        .unwrap();
    loaf.ready().await.unwrap();
    let m = loaf.get::<MaterializerSlice>().unwrap();
    let fx = Fx {
        loaf,
        db,
        authz,
        m,
        copies,
    };
    fx.sync().await;
    fx
}

impl Fx {
    /// Sync every copy (as the follower would), then wait for the tables.
    async fn sync(&self) {
        for c in &self.copies {
            c.sync_all(&self.db, &self.authz, Some(&self.m))
                .await
                .unwrap();
        }
        self.settled().await;
    }

    async fn settled(&self) {
        self.m
            .wait_materialized(&self.db, &self.authz, None, Duration::from_secs(60))
            .await
            .unwrap();
    }

    /// Whether `user` may download `doc` (`parton_can`, as the request role).
    async fn download(&self, user: &str, doc: i32) -> bool {
        let txn = self.db.begin().await.unwrap();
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
        let ok = txn
            .query_one_raw(Statement::from_string(
                DbBackend::Postgres,
                format!("SELECT parton_can('document', ARRAY['{doc}'], 'download') AS ok"),
            ))
            .await
            .unwrap()
            .unwrap()
            .try_get::<bool>("", "ok")
            .unwrap();
        txn.rollback().await.ok();
        ok
    }

    /// The member's view: locations, documents, and which documents of
    /// `docs` they may download.
    async fn view(&self, user: &str, docs: &[i32]) -> (Vec<i32>, Vec<i32>, Vec<i32>) {
        let mut down = Vec::new();
        for d in docs {
            if self.download(user, *d).await {
                down.push(*d);
            }
        }
        (
            visible(&self.db, "locations", user).await,
            visible(&self.db, "documents", user).await,
            down,
        )
    }

    async fn pending(&self) -> i32 {
        id_of(
            &self.db,
            "SELECT count(*)::int AS id FROM authz_copy_pending",
        )
        .await
    }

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

/// `POST` to the Docker Engine API over its socket.
fn docker(path: &str) {
    let out = Command::new("curl")
        .args([
            "-sf",
            "--unix-socket",
            "/var/run/docker.sock",
            "-X",
            "POST",
            &format!("http://localhost{path}"),
        ])
        .output()
        .expect("curl");
    assert!(
        out.status.success(),
        "docker {path}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn hide_lock_and_move_revoke_members_at_commit() {
    let Some((url, endpoint, key)) = env() else {
        return;
    };
    let _serial = SERIAL.lock().await;
    // a SpiceDB of the test's own when the run has one (it is paused below)
    let restart = std::env::var("SPICEDB_RESTART_ENDPOINT")
        .ok()
        .zip(std::env::var("SPICEDB_RESTART_CONTAINER").ok());
    let endpoint = restart.as_ref().map_or(endpoint, |(e, _)| e.clone());
    let scratch = Scratch::new(&url, "authz_objects").await;
    let fx = start(&scratch.url, &endpoint, &key).await;
    let docs = [100, 101, 200];
    eventually("the member sees location 10's documents", || async {
        fx.view("7", &docs).await == (vec![10], vec![100, 101], vec![100])
    })
    .await;
    assert_eq!(fx.view("9", &docs).await, (vec![20], vec![200], vec![200]));
    // staff (8) see and download everything, through `location->view`
    let staff = (vec![10, 11, 20], vec![100, 101, 200], vec![100, 101, 200]);
    eventually("staff see everything", || async {
        fx.view("8", &docs).await == staff
    })
    .await;

    // hide location 10: at its commit (no sync yet: SpiceDB still lists it)
    // the member loses its documents and the download
    sql(
        &fx.db,
        "UPDATE locations SET state = 'Hidden' WHERE id = 10",
    )
    .await;
    assert!(exists(&fx.authz, "location:10#listed_by@client:1").await);
    assert_eq!(fx.view("7", &docs).await, (vec![], vec![], vec![]));
    assert_eq!(fx.view("8", &docs).await, staff, "staff keep it");
    assert_eq!(fx.pending().await, 1);
    // ... and through a batch that recomputes location 10 from SpiceDB
    // (which still has the relationship): held
    let token = fx
        .authz
        .write(&[Update::Touch(
            "document:100#location@location:10".parse().unwrap(),
        )])
        .await
        .unwrap();
    fx.m.wait_materialized(&fx.db, &fx.authz, Some(&token), Duration::from_secs(60))
        .await
        .unwrap();
    fx.m.rebuild(&fx.db, &fx.authz).await.unwrap();
    assert_eq!(fx.view("7", &docs).await, (vec![], vec![], vec![]), "held");
    // an unrelated update of the hidden location keeps it hidden; one of a
    // released document neither takes nor gives anything
    sql(
        &fx.db,
        "UPDATE locations SET state = 'Hidden' WHERE id = 10",
    )
    .await;
    sql(
        &fx.db,
        "UPDATE documents SET published = true WHERE id = 200",
    )
    .await;
    assert_eq!(fx.view("9", &docs).await, (vec![20], vec![200], vec![200]));
    // shown again: nothing until SpiceDB has it (additions are eventual)
    sql(
        &fx.db,
        "UPDATE locations SET state = 'Visible' WHERE id = 10",
    )
    .await;
    assert_eq!(fx.view("7", &docs).await, (vec![], vec![], vec![]));
    fx.sync().await;
    eventually("back once synced", || async {
        fx.view("7", &docs).await == (vec![10], vec![100, 101], vec![100])
    })
    .await;
    assert_eq!(fx.pending().await, 0, "cleared once SpiceDB agreed");

    // lock document 100 (no longer released): the member keeps the list
    // but loses the download at commit; staff keep it
    sql(
        &fx.db,
        "UPDATE documents SET released = false WHERE id = 100",
    )
    .await;
    assert!(exists(&fx.authz, "document:100#released_in@location:10").await);
    assert_eq!(
        fx.view("7", &docs).await,
        (vec![10], vec![100, 101], vec![])
    );
    assert!(fx.download("8", 100).await);
    fx.m.rebuild(&fx.db, &fx.authz).await.unwrap();
    assert!(!fx.download("7", 100).await, "held through a rebuild");
    // released again: back only after the sync
    sql(
        &fx.db,
        "UPDATE documents SET released = true WHERE id = 100",
    )
    .await;
    assert!(!fx.download("7", 100).await);
    fx.sync().await;
    eventually("the download is back once synced", || async {
        fx.download("7", 100).await
    })
    .await;

    // move location 10 to client 2: client 1's member loses it at commit,
    // client 2's member gets it only once synced
    sql(&fx.db, "UPDATE locations SET client_id = 2 WHERE id = 10").await;
    assert_eq!(fx.view("7", &docs).await, (vec![], vec![], vec![]));
    assert_eq!(fx.view("9", &docs).await, (vec![20], vec![200], vec![200]));
    // held until the sync: through a rebuild (SpiceDB still lists location
    // 10 under client 1) ...
    assert!(exists(&fx.authz, "location:10#listed_by@client:1").await);
    fx.m.rebuild(&fx.db, &fx.authz).await.unwrap();
    assert_eq!(
        fx.view("7", &docs).await,
        (vec![], vec![], vec![]),
        "the move held through a rebuild"
    );
    // ... and through a change batch on something else
    let token = fx
        .authz
        .write(&[Update::Touch(
            "document:200#location@location:20".parse().unwrap(),
        )])
        .await
        .unwrap();
    fx.m.wait_materialized(&fx.db, &fx.authz, Some(&token), Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(
        fx.view("7", &docs).await,
        (vec![], vec![], vec![]),
        "the move held through an unrelated batch"
    );
    assert_eq!(fx.view("9", &docs).await, (vec![20], vec![200], vec![200]));
    assert!(fx.pending().await >= 1, "still pending until the sync");
    assert!(exists(&fx.authz, "location:10#listed_by@client:1").await);
    fx.sync().await;
    eventually("the new client's member has it once synced", || async {
        fx.view("9", &docs).await == (vec![10, 20], vec![100, 101, 200], vec![100, 200])
    })
    .await;
    assert_eq!(fx.view("7", &docs).await, (vec![], vec![], vec![]));
    sql(&fx.db, "UPDATE locations SET client_id = 1 WHERE id = 10").await;
    fx.sync().await;
    eventually("moved back", || async {
        fx.view("7", &docs).await == (vec![10], vec![100, 101], vec![100])
    })
    .await;

    // SpiceDB down: the same, revoked at commit; nothing comes back until
    // SpiceDB is up and the reverse change has synced
    if let Some((_, container)) = &restart {
        struct UnpauseGuard(Option<String>);
        impl Drop for UnpauseGuard {
            fn drop(&mut self) {
                if let Some(c) = self.0.take() {
                    let _ = std::process::Command::new("curl")
                        .args([
                            "-sf",
                            "--unix-socket",
                            "/var/run/docker.sock",
                            "-X",
                            "POST",
                            &format!("http://localhost/containers/{c}/unpause"),
                        ])
                        .output();
                }
            }
        }
        docker(&format!("/containers/{container}/pause"));
        let mut unpause = UnpauseGuard(Some(container.clone()));
        sql(
            &fx.db,
            "UPDATE locations SET state = 'Hidden' WHERE id = 10",
        )
        .await;
        sql(
            &fx.db,
            "UPDATE documents SET released = false WHERE id = 200",
        )
        .await;
        assert_eq!(fx.view("7", &docs).await, (vec![], vec![], vec![]));
        assert_eq!(fx.view("9", &docs).await, (vec![20], vec![200], vec![]));
        sql(
            &fx.db,
            "UPDATE locations SET state = 'Visible' WHERE id = 10",
        )
        .await;
        sql(
            &fx.db,
            "UPDATE documents SET released = true WHERE id = 200",
        )
        .await;
        tokio::time::sleep(Duration::from_millis(800)).await;
        assert_eq!(fx.view("7", &docs).await, (vec![], vec![], vec![]), "down");
        assert_eq!(
            fx.view("9", &docs).await,
            (vec![20], vec![200], vec![]),
            "down"
        );
        unpause.0 = None;
        docker(&format!("/containers/{container}/unpause"));
        fx.sync().await;
        eventually("back once SpiceDB is up and synced", || async {
            fx.view("7", &docs).await == (vec![10], vec![100, 101], vec![100])
                && fx.view("9", &docs).await == (vec![20], vec![200], vec![200])
        })
        .await;
    } else {
        eprintln!("SpiceDB down: skipped (no SPICEDB_RESTART_ENDPOINT / _CONTAINER)");
    }
    assert_eq!(fx.view("8", &docs).await, staff);
    fx.stop().await;
    scratch.drop().await;
}

/// The outsider's (user 5) view: clients, locations, documents and the
/// downloads of `docs`.
async fn outsider(fx: &Fx, docs: &[i32]) -> (Vec<i32>, Vec<i32>, Vec<i32>, Vec<i32>) {
    let (l, d, down) = fx.view("5", docs).await;
    (visible(&fx.db, "clients", "5").await, l, d, down)
}

/// Run `work` (a copy's sync) while `txn` (a removal, revoked in it, not
/// yet committed) is open: once the sync has finished or waits on a lock
/// (not the materializer's own checkpoint reads), commit `txn`, then wait
/// for the sync.
async fn sync_across<F>(fx: &Fx, txn: sea_orm::DatabaseTransaction, work: F)
where
    F: std::future::Future<Output = Result<Vec<Update>, parton_spicedb::SyncError>>
        + Send
        + 'static,
{
    let task = tokio::spawn(work);
    let blocked = "SELECT count(*)::int AS id FROM pg_stat_activity \
        WHERE datname = current_database() AND wait_event_type = 'Lock' \
        AND query NOT LIKE 'SELECT \"authz_checkpoint\".%'";
    eventually("the sync waits on the removal (or is done)", || async {
        task.is_finished() || id_of(&fx.db, blocked).await > 0
    })
    .await;
    txn.commit().await.unwrap();
    task.await.unwrap().unwrap();
}

/// Release every batch the gate holds (one at a time), checking `check`
/// after each; returns how many.
async fn release_all<F, Fut>(gate: &parton_spicedb::materialize::ApplyGate, mut check: F) -> usize
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let mut n = 0;
    while let Some(b) = gate.hold(Duration::from_millis(800)).await {
        b.release().await;
        check().await;
        n += 1;
    }
    n
}

/// A member removed while their join is still in flight (its batch read
/// before the removal and applied after it; its copy's sync read the row
/// before the removal committed and wrote after it) never sees the client
/// or its documents again from the removal's commit: through every batch,
/// a rebuild and the sync. Likewise a location hidden while the sync that
/// lists it is in flight. SNPhotography's shape (`listed_by`,
/// `released_in`); the copies synced by hand, the batches held at the gate.
#[tokio::test(flavor = "multi_thread")]
async fn a_removal_is_never_undone_by_a_join_in_flight() {
    let Some((url, endpoint, key)) = env() else {
        return;
    };
    let _serial = SERIAL.lock().await;
    let scratch = Scratch::new(&url, "authz_inflight").await;
    let fx = start(&scratch.url, &endpoint, &key).await;
    let docs = [100, 101, 200];
    let nothing = (vec![], vec![], vec![], vec![]);
    let member = (vec![1], vec![10], vec![100, 101], vec![100]);
    let copy = |table: &str, relation: &str| {
        fx.copies
            .iter()
            .find(|c| c.table == table && c.relation == relation)
            .unwrap()
            .clone()
    };
    let members = copy("user_clients", "member");
    let listed = copy("locations", "listed_by");
    let fxr = &fx;
    let nothing_ref = &nothing;
    let removed = move |step: &'static str| async move {
        assert_eq!(
            &outsider(fxr, &docs).await,
            nothing_ref,
            "after the removal: {step}"
        );
    };

    // 1. the join's batch, read before the removal, applied after it
    sql(
        &fx.db,
        "INSERT INTO user_clients (user_id, client_id) VALUES (5, 1)",
    )
    .await;
    eventually("the outsider joins client 1", || async {
        outsider(&fx, &docs).await == member
    })
    .await;
    let gate = fx.m.gate_applies();
    members
        .sync_resource(&fx.db, &fx.authz, Some(&fx.m), "1")
        .await
        .unwrap();
    let batch = gate
        .hold(Duration::from_secs(30))
        .await
        .expect("the join's batch");
    sql(&fx.db, "DELETE FROM user_clients WHERE user_id = 5").await;
    removed("at the removal's commit").await;
    batch.release().await;
    removed("the join's batch applied").await;
    release_all(&gate, || removed("a later batch")).await;
    drop(gate);
    fx.m.rebuild(&fx.db, &fx.authz).await.unwrap();
    removed("a rebuild").await;
    fx.sync().await;
    removed("the sync").await;
    assert_eq!(fx.pending().await, 0, "cleared once SpiceDB agreed");

    // 2. the join's sync read the row before the removal committed (the
    // removal waits, revoked, in its transaction) and writes after it
    sql(
        &fx.db,
        "INSERT INTO user_clients (user_id, client_id) VALUES (5, 1)",
    )
    .await;
    eventually("the outsider joins client 1 again", || async {
        outsider(&fx, &docs).await == member
    })
    .await;
    let gate = fx.m.gate_applies();
    let txn = fx.db.begin().await.unwrap();
    txn.execute_unprepared("DELETE FROM user_clients WHERE user_id = 5")
        .await
        .unwrap();
    let (db, authz, m) = (fx.db.clone(), fx.authz.clone(), fx.m.clone());
    let c = members.clone();
    sync_across(&fx, txn, async move {
        c.sync_resource(&db, &authz, Some(&m), "1").await
    })
    .await;
    removed("the join's late sync committed").await;
    release_all(&gate, || removed("a later batch")).await;
    drop(gate);
    let token = fx
        .authz
        .write(&[Update::Touch(
            "document:200#location@location:20".parse().unwrap(),
        )])
        .await
        .unwrap();
    fx.m.wait_materialized(&fx.db, &fx.authz, Some(&token), Duration::from_secs(60))
        .await
        .unwrap();
    removed("a later batch").await;
    fx.m.rebuild(&fx.db, &fx.authz).await.unwrap();
    removed("a rebuild").await;
    fx.sync().await;
    removed("the sync").await;
    assert_eq!(fx.pending().await, 0, "cleared once SpiceDB agreed");

    // 3. a location hidden while the sync that lists it again is in
    // flight: its member (7) never sees it from the hide's commit
    let seven = || async { fx.view("7", &docs).await };
    sql(
        &fx.db,
        "UPDATE locations SET state = 'Hidden' WHERE id = 10",
    )
    .await;
    fx.sync().await;
    assert_eq!(seven().await, (vec![], vec![], vec![]));
    sql(
        &fx.db,
        "UPDATE locations SET state = 'Visible' WHERE id = 10",
    )
    .await;
    let hidden = move |step: &'static str| async move {
        assert_eq!(
            fxr.view("7", &docs).await,
            (vec![], vec![], vec![]),
            "after the hide: {step}"
        );
    };
    let gate = fx.m.gate_applies();
    let txn = fx.db.begin().await.unwrap();
    txn.execute_unprepared("UPDATE locations SET state = 'Hidden' WHERE id = 10")
        .await
        .unwrap();
    let (db, authz, m) = (fx.db.clone(), fx.authz.clone(), fx.m.clone());
    let c = listed.clone();
    sync_across(&fx, txn, async move {
        c.sync_resource(&db, &authz, Some(&m), "10").await
    })
    .await;
    hidden("the late sync committed").await;
    release_all(&gate, || hidden("a later batch")).await;
    drop(gate);
    fx.m.rebuild(&fx.db, &fx.authz).await.unwrap();
    hidden("a rebuild").await;
    fx.sync().await;
    hidden("the sync").await;
    assert_eq!(fx.pending().await, 0, "cleared once SpiceDB agreed");
    // shown again: back once synced
    sql(
        &fx.db,
        "UPDATE locations SET state = 'Visible' WHERE id = 10",
    )
    .await;
    fx.sync().await;
    eventually("shown again once synced", || async {
        seven().await == (vec![10], vec![100, 101], vec![100])
    })
    .await;
    fx.stop().await;
    scratch.drop().await;
}

/// A process that writes a copied row and ends before the follower's next
/// poll (a command such as SNPhotography's `create-admin`) has it in
/// SpiceDB once it has shut down: the follower drains the queue when it
/// stops. Its poll is an hour here, so only that drain can sync it
/// (before: the row stayed queued and SpiceDB never had it).
#[tokio::test(flavor = "multi_thread")]
async fn a_write_just_before_shutdown_reaches_spicedb() {
    let Some((url, endpoint, key)) = env() else {
        return;
    };
    let _serial = SERIAL.lock().await;
    let scratch = Scratch::new(&url, "authz_last_drain").await;
    let (loaf, report) = Jam::new("authz-last-drain")
        .slice(connect(&scratch.url, SchemaMode::Apply))
        .slice(DataSlice::new().role_resolver(Arc::new(SpiceDbRoles::new().fully_consistent())))
        .slice(SpiceDbSlice::new(endpoint.clone(), key.clone()))
        .slice(PartonAuthzSlice)
        .slice(common::App)
        .slice(
            AuthzFile::from_yaml(OBJ_FILE)
                .unwrap()
                .materialize(MaterializerSlice::new())
                .lease(Duration::from_secs(3)),
        )
        .slice(
            AuthzFileSlice::new(AuthzFile::from_yaml(OBJ_FILE).unwrap())
                .on_start(false)
                .follow_every(Duration::from_secs(3600)),
        )
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.initialize().await.unwrap();
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    sql(
        &db,
        "ALTER TABLE documents ADD COLUMN released boolean NOT NULL DEFAULT false",
    )
    .await;
    sql(
        &db,
        "INSERT INTO sites (name, is_default, doc) VALUES ('main', true, '{}')",
    )
    .await;
    sql(&db, "INSERT INTO clients VALUES (1, 'acme')").await;
    apply(&loaf, OBJ_FILE, false).await.unwrap();
    loaf.ready().await.unwrap();
    let direct = Authz::connect(&endpoint, &key).await.unwrap();
    let members = parton_spicedb::Filter::resource_type("client").relation("member");
    let in_spicedb = || async {
        direct
            .read(&members, parton_spicedb::Consistency::Full)
            .await
            .unwrap()
            .0
            .iter()
            .map(|r| r.to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(in_spicedb().await, Vec::<String>::new());

    // the row, committed; the process ends at once
    sql(
        &db,
        "INSERT INTO user_clients (user_id, client_id) VALUES (7, 1)",
    )
    .await;
    loaf.shutdown().await.unwrap();
    db.close().await.ok();
    assert_eq!(
        in_spicedb().await,
        ["client:1#member@user:7".to_string()],
        "synced before the process ended"
    );
    let left = Database::connect(scratch.url.as_str()).await.unwrap();
    assert_eq!(
        id_of(&left, "SELECT count(*)::int AS id FROM authz_copy_queue").await,
        0,
        "nothing left queued"
    );
    left.close().await.ok();

    for ty in ["platform", "client", "location", "document", "role"] {
        direct
            .delete(&parton_spicedb::Filter::resource_type(ty))
            .await
            .unwrap();
    }
    scratch.drop().await;
}

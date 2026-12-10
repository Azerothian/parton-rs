//! The materializer's change stream through a TCP proxy that breaks it,
//! against a real Postgres and SpiceDB (`DATABASE_URL`, `SPICEDB_ENDPOINT`,
//! `SPICEDB_PRESHARED_KEY`; skipped without them;
//! `test-support/spicedb-stack.sh` runs it).
//!
//! - The connection is dropped mid-stream and refused for a while: the
//!   materializer restarts the stream from its checkpoint, with backoff,
//!   and applies what changed meanwhile (a removal cleared, an addition
//!   applied).
//! - The proxy stops forwarding but keeps the sockets open (a hung
//!   connection; keepalive is turned off here, so only the materializer's
//!   own liveness check can find it): the stall is found and the stream
//!   restarted over a new connection within the liveness bound.
//!
//! A restart on a quiet system (`a_quiet_start_probes_and_sweeps`): SpiceDB
//! answers a `Watch` with nothing (not even its response headers) until
//! the first change after the cursor, so a fresh materializer resuming
//! from its checkpoint must not wait for the stream to open before it
//! probes and sweeps: both run within the liveness bound.
//!
//! A `ChangeWatcher` on a quiet system (`a_change_watcher_on_a_quiet_system`):
//! its period runs before anything changes, and a first change at any
//! moment after a quiet start is followed at once.
//!
//! A `ChangeWatcher` through a SpiceDB outage
//! (`a_change_watcher_through_an_outage`): with SpiceDB unreachable for
//! 10 s it runs at most two refreshes (none is expected; each one rebuilds
//! every role's schema in parton-graphql), and after the recovery one
//! refresh picks up a change made meanwhile.
//!
//! A `ChangeWatcher` whose stream reconnects while its probe still fails
//! (`a_change_watcher_reprobes_until_answered`): the probe is retried on
//! its own short timer and the one refresh for the gap runs soon after the
//! probe is answered, not at the period. A poke during that outage whose
//! refresh fails (`a_failed_refresh_leaves_the_gap_to_the_probe`) leaves
//! the gap: the refresh still runs once the probe is answered.
//!
//! And, straight to SpiceDB (`merged_batches_overflows_and_old_fences`):
//! changes arriving while a batch runs are applied as one merged batch,
//! with the last change's revision as the checkpoint; more than the read
//! ahead capacity restarts the stream from the checkpoint without loss;
//! a fence relationship no batch ever saw is removed by the sweep.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parton_data::DataSlice;
use parton_sea_orm::{ConnectOptions, SchemaMode, SeaOrmSlice};
use parton_spicedb::{
    Authz, AuthzOptions, AuthzSchema, ChangeWatcher, Definition, Filter, MaterializerSlice,
    PartonAuthzSlice, SpiceDbRoles, SpiceDbSlice, Update, SPICEDB_SCHEMA,
};
use sandwich::{slice, Error, Jam};
use sea_orm::{ConnectionTrait, Database, DatabaseConnection, DbBackend, Statement};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

/// The stack test's schema (the binaries of a run share SpiceDB, one after
/// another).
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
        // written only by `a_change_watcher_reprobes_until_answered`, so
        // nothing else's changes reach its watcher
        .definition(Definition::new("reprobe").relation("viewer", &["user"]))
        // written only by `a_failed_refresh_leaves_the_gap_to_the_probe`
        .definition(Definition::new("reprobe2").relation("viewer", &["user"]))
        // written only by `a_change_watcher_on_a_quiet_system` (one per trial,
        // so trials start genuinely quiet with no 6 s quantization waits)
        .definition(Definition::new("quiet0").relation("viewer", &["user"]))
        .definition(Definition::new("quiet1").relation("viewer", &["user"]))
        .definition(Definition::new("quiet2").relation("viewer", &["user"]))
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

/// What the proxy does with its connections.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mode {
    Forward,
    /// New connections are closed at once.
    Refuse,
}

/// A TCP proxy to SpiceDB that can drop its connections, refuse new ones,
/// or stop forwarding on the open ones while keeping them open.
struct Proxy {
    port: u16,
    mode: watch::Sender<Mode>,
    /// Bumped to drop every open connection.
    kills: watch::Sender<u64>,
    /// Connections opened before the last bump stop forwarding (their
    /// sockets stay open).
    stalls: watch::Sender<u64>,
    accepted: Arc<AtomicU64>,
}

impl Proxy {
    async fn start(upstream: String) -> Proxy {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (mode, _) = watch::channel(Mode::Forward);
        let (kills, _) = watch::channel(0u64);
        let (stalls, _) = watch::channel(0u64);
        let accepted = Arc::new(AtomicU64::new(0));
        let (m, k, s, a) = (
            mode.subscribe(),
            kills.subscribe(),
            stalls.subscribe(),
            accepted.clone(),
        );
        tokio::spawn(async move {
            loop {
                let Ok((client, _)) = listener.accept().await else {
                    return;
                };
                if *m.borrow() == Mode::Refuse {
                    drop(client);
                    continue;
                }
                a.fetch_add(1, Ordering::SeqCst);
                let Ok(server) = TcpStream::connect(&upstream).await else {
                    continue;
                };
                let (k, s) = (k.clone(), s.clone());
                let born = *s.borrow();
                tokio::spawn(async move {
                    let (cr, cw) = client.into_split();
                    let (sr, sw) = server.into_split();
                    tokio::join!(
                        pump(cr, sw, k.clone(), s.clone(), born),
                        pump(sr, cw, k, s, born)
                    );
                });
            }
        });
        Proxy {
            port,
            mode,
            kills,
            stalls,
            accepted,
        }
    }

    fn endpoint(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    fn kill(&self) {
        self.kills.send_modify(|n| *n += 1);
    }

    fn stall(&self) {
        self.stalls.send_modify(|n| *n += 1);
    }

    fn set(&self, m: Mode) {
        self.mode.send_replace(m);
    }
}

/// Copy `from` to `to` until either closes or the connection is killed;
/// once stalled, stop reading (the socket stays open) until killed.
async fn pump(
    mut from: tokio::net::tcp::OwnedReadHalf,
    mut to: tokio::net::tcp::OwnedWriteHalf,
    mut kills: watch::Receiver<u64>,
    mut stalls: watch::Receiver<u64>,
    born: u64,
) {
    // (a clone has not seen the bumps before it)
    let killed_at = *kills.borrow_and_update();
    stalls.borrow_and_update();
    let mut buf = vec![0u8; 16 * 1024];
    loop {
        if *kills.borrow() != killed_at {
            return;
        }
        if *stalls.borrow() != born {
            // hung: hold both sockets, read nothing
            let _ = kills.changed().await;
            return;
        }
        tokio::select! {
            _ = kills.changed() => return,
            _ = stalls.changed() => continue,
            n = from.read(&mut buf) => match n {
                Ok(0) | Err(_) => return,
                Ok(n) => {
                    if to.write_all(&buf[..n]).await.is_err() {
                        return;
                    }
                }
            },
        }
    }
}

async fn count(db: &DatabaseConnection, q: &str) -> i64 {
    db.query_one_raw(Statement::from_string(
        DbBackend::Postgres,
        format!("SELECT count(*) AS n FROM ({q}) q"),
    ))
    .await
    .unwrap()
    .unwrap()
    .try_get::<i64>("", "n")
    .unwrap()
}

/// `item:<id>#view` is granted to `user:<user>` in the tables.
async fn granted(db: &DatabaseConnection, id: u32, user: u32) -> bool {
    count(
        db,
        &format!(
            "SELECT 1 FROM authz_grant WHERE resource_type = 'item' AND resource_id = '{id}' \
             AND permission = 'view' AND set_id = 'user:{user}'"
        ),
    )
    .await
        == 1
}

async fn within<F, Fut>(what: &str, limit: Duration, mut f: F) -> Duration
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let t = Instant::now();
    while !f().await {
        assert!(t.elapsed() < limit, "{what}: not within {limit:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    t.elapsed()
}

fn rel(s: &str) -> Update {
    Update::Touch(s.parse().unwrap())
}

fn unrel(s: &str) -> Update {
    Update::Delete(s.parse().unwrap())
}

/// The tests share SpiceDB's `item` and fence relationships (each removes
/// them all when it is done): one at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test(flavor = "multi_thread")]
async fn the_change_stream_survives_drops_and_stalls() {
    let Some((url, endpoint, key)) = env() else {
        return;
    };
    let _serial = SERIAL.lock().await;
    // the materializer's warnings (each restart, with its cause)
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "parton_spicedb=debug".into()),
        )
        .with_test_writer()
        .try_init();
    // a database of the test's own
    let admin = Database::connect(&url).await.unwrap();
    let name = format!("authz_watch_{}", std::process::id());
    admin
        .execute_unprepared(&format!("CREATE DATABASE {name}"))
        .await
        .unwrap();
    let (base, _) = url.rsplit_once('/').unwrap();
    let mut opts = ConnectOptions::new(format!("{base}/{name}"));
    opts.max_connections(4).sqlx_logging(false);

    let upstream = endpoint
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_string();
    let proxy = Proxy::start(upstream).await;
    // no keepalive to speak of: a hung connection is found by the
    // materializer's liveness check alone
    let options = AuthzOptions::default()
        .keepalive(Duration::from_secs(3600), Duration::from_secs(3600))
        .request_timeout(Some(Duration::from_secs(3)));
    let liveness = Duration::from_secs(4);
    let (loaf, report) = Jam::new("spicedb-watch")
        .slice(SeaOrmSlice::new(opts).schema_mode(SchemaMode::Apply))
        .slice(DataSlice::new().role_resolver(Arc::new(SpiceDbRoles::new().fully_consistent())))
        .slice(SpiceDbSlice::new(proxy.endpoint(), key.clone()).options(options))
        .slice(PartonAuthzSlice)
        .slice(Schema)
        .slice(
            MaterializerSlice::new()
                .materialize("item", &["view", "edit"])
                .lease(Duration::from_secs(3))
                .watch_liveness(liveness),
        )
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.initialize().await.unwrap();
    loaf.ready().await.unwrap();
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let m = loaf.get::<MaterializerSlice>().unwrap();
    // writes go straight to SpiceDB, never through the proxy
    let direct = Authz::connect(&endpoint, &key).await.unwrap();

    // following
    direct
        .write(&[rel("item:9101#viewer@user:9101")])
        .await
        .unwrap();
    within("the first grant", Duration::from_secs(30), || {
        granted(&db, 9101, 9101)
    })
    .await;
    assert_eq!(m.watch_stats().restarts, 0, "{:?}", m.watch_stats());

    // dropped mid-stream, and refused for a while: what changed meanwhile
    // is applied once it reconnects
    proxy.set(Mode::Refuse);
    proxy.kill();
    direct
        .write(&[
            unrel("item:9101#viewer@user:9101"),
            rel("item:9102#viewer@user:9102"),
        ])
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(
        granted(&db, 9101, 9101).await,
        "applied while the stream was down?"
    );
    direct
        .write(&[rel("item:9103#viewer@user:9103")])
        .await
        .unwrap();
    proxy.set(Mode::Forward);
    let took = within(
        "caught up after the drop",
        Duration::from_secs(30),
        || async {
            !granted(&db, 9101, 9101).await
                && granted(&db, 9102, 9102).await
                && granted(&db, 9103, 9103).await
        },
    )
    .await;
    let stats = m.watch_stats();
    eprintln!("caught up {took:?} after the drop: {stats:?}");
    assert!(stats.restarts >= 1 && stats.errors >= 1, "{stats:?}");

    // hung: the open connections stop forwarding but stay open
    let before = m.watch_stats();
    let accepted = proxy.accepted.load(Ordering::SeqCst);
    proxy.stall();
    let t = Instant::now();
    direct
        .write(&[
            unrel("item:9102#viewer@user:9102"),
            rel("item:9104#viewer@user:9104"),
        ])
        .await
        .unwrap();
    // found within the liveness bound (plus the restart's backoff and the
    // batch), over a new connection
    within(
        "caught up after the stall",
        liveness * 3 + Duration::from_secs(5),
        || async { !granted(&db, 9102, 9102).await && granted(&db, 9104, 9104).await },
    )
    .await;
    let stats = m.watch_stats();
    eprintln!("caught up {:?} after the stall: {stats:?}", t.elapsed());
    assert!(stats.stalls > before.stalls, "{stats:?}");
    assert!(stats.probes > before.probes, "{stats:?}");
    assert!(
        proxy.accepted.load(Ordering::SeqCst) > accepted,
        "no new connection"
    );

    // quiet but alive: probes keep it, no restart
    let before = m.watch_stats();
    tokio::time::sleep(liveness * 2).await;
    let stats = m.watch_stats();
    assert_eq!(stats.restarts, before.restarts, "{stats:?}");
    assert!(stats.probes > before.probes, "{stats:?}");

    // SpiceDB is shared: what this test wrote goes
    loaf.shutdown().await.unwrap();
    for ty in ["item", parton_spicedb::materialize::FENCE_TYPE] {
        direct.delete(&Filter::resource_type(ty)).await.unwrap();
    }
    proxy.kill();
    db.close().await.ok();
    admin
        .execute_unprepared(&format!("DROP DATABASE {name} WITH (FORCE)"))
        .await
        .unwrap();
}

/// The materializer's checkpoint revision.
async fn checkpoint(db: &DatabaseConnection) -> Option<String> {
    db.query_one_raw(Statement::from_string(
        DbBackend::Postgres,
        "SELECT revision FROM authz_checkpoint WHERE id = 1",
    ))
    .await
    .unwrap()
    .and_then(|r| r.try_get::<Option<String>>("", "revision").unwrap())
}

/// Whether SpiceDB has fence `id`.
async fn has_fence(authz: &Authz, id: &str) -> bool {
    authz
        .read(
            &Filter::resource_type(parton_spicedb::materialize::FENCE_TYPE),
            parton_spicedb::Consistency::Full,
        )
        .await
        .unwrap()
        .0
        .iter()
        .any(|r| r.resource.id == id)
}

fn fence(id: &str) -> String {
    format!(
        "{ty}:{id}#seen@{ty}:{id}",
        ty = parton_spicedb::materialize::FENCE_TYPE
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn merged_batches_overflows_and_old_fences() {
    let Some((url, endpoint, key)) = env() else {
        return;
    };
    let _serial = SERIAL.lock().await;
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "parton_spicedb=debug".into()),
        )
        .with_test_writer()
        .try_init();
    let admin = Database::connect(&url).await.unwrap();
    let name = format!("authz_merge_{}", std::process::id());
    admin
        .execute_unprepared(&format!("CREATE DATABASE {name}"))
        .await
        .unwrap();
    let (base, _) = url.rsplit_once('/').unwrap();
    // read ahead at most this many messages
    let capacity = 32;
    let jam = |mode: SchemaMode| {
        let mut opts = ConnectOptions::new(format!("{base}/{name}"));
        opts.max_connections(4).sqlx_logging(false);
        Jam::new("spicedb-merge")
            .slice(SeaOrmSlice::new(opts).schema_mode(mode))
            .slice(DataSlice::new().role_resolver(Arc::new(SpiceDbRoles::new().fully_consistent())))
            .slice(SpiceDbSlice::new(endpoint.clone(), key.clone()))
            .slice(PartonAuthzSlice)
            .slice(Schema)
            .slice(
                MaterializerSlice::new()
                    .materialize("item", &["view", "edit"])
                    .lease(Duration::from_secs(3))
                    .watch_capacity(capacity)
                    .fence_scan(Duration::from_secs(1)),
            )
    };
    let (loaf, report) = jam(SchemaMode::Apply).load().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.initialize().await.unwrap();
    loaf.ready().await.unwrap();
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let m = loaf.get::<MaterializerSlice>().unwrap();
    let direct = Authz::connect(&endpoint, &key).await.unwrap();
    direct
        .write(&[rel("item:9300#viewer@user:9300")])
        .await
        .unwrap();
    within("following", Duration::from_secs(30), || {
        granted(&db, 9300, 9300)
    })
    .await;

    // merged: 20 changes (each a write of its own, a message of its own)
    // arrive while a batch is held; the next batch takes them all, through
    // the last one's revision
    let gate = m.gate_applies();
    direct
        .write(&[rel("item:9301#viewer@user:9301")])
        .await
        .unwrap();
    let held = gate.hold(Duration::from_secs(30)).await.expect("a batch");
    let mut last = String::new();
    for i in 2..=21u32 {
        last = direct
            .write(&[rel(&format!("item:93{i:02}#viewer@user:93{i:02}"))])
            .await
            .unwrap();
    }
    // the stream has read them meanwhile
    tokio::time::sleep(Duration::from_secs(1)).await;
    held.release().await;
    let merged = gate
        .hold(Duration::from_secs(10))
        .await
        .expect("the merged batch");
    merged.release().await;
    for i in 1..=21u32 {
        assert!(granted(&db, 9300 + i, 9300 + i).await, "item:{}", 9300 + i);
    }
    assert!(
        gate.hold(Duration::from_secs(2)).await.is_none(),
        "one merged batch, no other"
    );
    assert_eq!(checkpoint(&db).await.as_deref(), Some(last.as_str()));

    // overflow: more than `capacity` changes while a batch is held; the
    // stream is dropped and restarted from the checkpoint, and nothing is
    // lost
    let before = m.watch_stats();
    let gate = m.gate_applies();
    direct
        .write(&[rel("item:9400#viewer@user:9400")])
        .await
        .unwrap();
    let held = gate.hold(Duration::from_secs(30)).await.expect("a batch");
    let n = capacity as u32 + 16;
    for i in 1..=n {
        last = direct
            .write(&[rel(&format!("item:{}#viewer@user:{}", 9400 + i, 9400 + i))])
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    // the batches after this one go through
    drop(gate);
    held.release().await;
    within(
        "caught up after the overflow",
        Duration::from_secs(30),
        || async {
            let mut all = true;
            for i in 0..=n {
                all &= granted(&db, 9400 + i, 9400 + i).await;
            }
            all
        },
    )
    .await;
    let stats = m.watch_stats();
    eprintln!("after the overflow: {stats:?}");
    assert!(stats.overflows > before.overflows, "{stats:?}");
    within(
        "the checkpoint at the last change",
        Duration::from_secs(10),
        || {
            let (db, last) = (db.clone(), last.clone());
            async move { checkpoint(&db).await.as_deref() == Some(last.as_str()) }
        },
    )
    .await;

    // a fence relationship no batch saw (written while no materializer
    // ran, and the checkpoint moved past it, as after a stream that died
    // under a probe): the sweep removes it once it is older than the
    // fence TTL (an hour), and leaves a fresh one
    loaf.shutdown().await.unwrap();
    db.close().await.ok();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let (old, fresh) = (
        format!("{}-{:x}", now - 7200, std::process::id()),
        format!("{now}-{:x}", std::process::id()),
    );
    let past = direct
        .write(&[rel(&fence(&old)), rel(&fence(&fresh))])
        .await
        .unwrap();
    let db = Database::connect(format!("{base}/{name}")).await.unwrap();
    db.execute_unprepared(&format!(
        "UPDATE authz_checkpoint SET revision = '{past}' WHERE id = 1"
    ))
    .await
    .unwrap();
    db.close().await.ok();
    let (loaf, report) = jam(SchemaMode::None).load().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.initialize().await.unwrap();
    loaf.ready().await.unwrap();
    let m = loaf.get::<MaterializerSlice>().unwrap();
    // a change after the checkpoint (SpiceDB answers a Watch only with its
    // first message), which no fence is part of
    direct
        .write(&[rel("item:9500#viewer@user:9500")])
        .await
        .unwrap();
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    within("following again", Duration::from_secs(30), || {
        granted(&db, 9500, 9500)
    })
    .await;
    within("the old fence swept", Duration::from_secs(30), || {
        let direct = direct.clone();
        let old = old.clone();
        async move { !has_fence(&direct, &old).await }
    })
    .await;
    assert!(has_fence(&direct, &fresh).await, "a fresh fence stays");
    assert!(
        m.batch_log().iter().all(|b| b.kind != "rebuild"),
        "the sweep, not a rebuild: {:?}",
        m.batch_log()
    );

    loaf.shutdown().await.unwrap();
    for ty in ["item", parton_spicedb::materialize::FENCE_TYPE] {
        direct.delete(&Filter::resource_type(ty)).await.unwrap();
    }
    admin
        .execute_unprepared(&format!("DROP DATABASE {name} WITH (FORCE)"))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_quiet_start_probes_and_sweeps() {
    let Some((url, endpoint, key)) = env() else {
        return;
    };
    let _serial = SERIAL.lock().await;
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "parton_spicedb=debug".into()),
        )
        .with_test_writer()
        .try_init();
    let admin = Database::connect(&url).await.unwrap();
    let name = format!("authz_quiet_{}", std::process::id());
    admin
        .execute_unprepared(&format!("CREATE DATABASE {name}"))
        .await
        .unwrap();
    let (base, _) = url.rsplit_once('/').unwrap();
    let lease = Duration::from_secs(2);
    let jam = |mode: SchemaMode, liveness: Duration| {
        let mut opts = ConnectOptions::new(format!("{base}/{name}"));
        opts.max_connections(4).sqlx_logging(false);
        Jam::new("spicedb-quiet")
            .slice(SeaOrmSlice::new(opts).schema_mode(mode))
            .slice(DataSlice::new().role_resolver(Arc::new(SpiceDbRoles::new().fully_consistent())))
            .slice(SpiceDbSlice::new(endpoint.clone(), key.clone()))
            .slice(PartonAuthzSlice)
            .slice(Schema)
            .slice(
                MaterializerSlice::new()
                    .materialize("item", &["view", "edit"])
                    .lease(lease)
                    .watch_liveness(liveness),
            )
    };
    // the first run rebuilds (a checkpoint to resume from) and stops before
    // it would probe: nothing changes in SpiceDB after the checkpoint
    let (loaf, report) = jam(SchemaMode::Apply, Duration::from_secs(600))
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.initialize().await.unwrap();
    loaf.ready().await.unwrap();
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    within("a checkpoint", Duration::from_secs(30), || async {
        checkpoint(&db).await.is_some()
    })
    .await;
    let resumed = checkpoint(&db).await;
    loaf.shutdown().await.unwrap();
    db.close().await.ok();

    // restarted on the quiet system, with a fence row past its TTL that
    // only the sweep removes
    let liveness = Duration::from_secs(4);
    let (loaf, report) = jam(SchemaMode::None, liveness).load().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.initialize().await.unwrap();
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    db.execute_unprepared(&format!(
        "INSERT INTO authz_fence (id, seen_at) VALUES ('1-quiet', {})",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64
            - 7200
    ))
    .await
    .unwrap();
    let t = Instant::now();
    loaf.ready().await.unwrap();
    let m = loaf.get::<MaterializerSlice>().unwrap();
    // the lease the first run held expires, then the probe (half the
    // bound) and a sweep (every third of the lease)
    let bound = lease + liveness + Duration::from_secs(4);
    within("the sweep on a quiet start", bound, || async {
        count(&db, "SELECT 1 FROM authz_fence WHERE id = '1-quiet'").await == 0
    })
    .await;
    within(
        "a probe on a quiet start",
        bound
            .saturating_sub(t.elapsed())
            .max(Duration::from_secs(2)),
        || async { m.watch_stats().probes >= 1 },
    )
    .await;
    // the probe came back through the stream: a batch moved the checkpoint
    within("the probe's batch", liveness * 2, || async {
        checkpoint(&db).await != resumed
    })
    .await;
    let stats = m.watch_stats();
    eprintln!(
        "quiet start: probed and swept within {:?}: {stats:?}",
        t.elapsed()
    );
    assert_eq!(stats.restarts, 0, "the stream opened once: {stats:?}");

    loaf.shutdown().await.unwrap();
    let direct = Authz::connect(&endpoint, &key).await.unwrap();
    for ty in ["item", parton_spicedb::materialize::FENCE_TYPE] {
        direct.delete(&Filter::resource_type(ty)).await.unwrap();
    }
    db.close().await.ok();
    admin
        .execute_unprepared(&format!("DROP DATABASE {name} WITH (FORCE)"))
        .await
        .unwrap();
}

/// A [`ChangeWatcher`] on a quiet SpiceDB (nothing written to its types):
/// SpiceDB answers its `Watch` with nothing, headers included, until the
/// first change. The watcher still refreshes every period, and a first
/// change at any moment is followed (before: the open was awaited, bounded
/// by the request timeout, and opened again a second later, so the period
/// never ran and a change in between was missed: SNPhotography's split
/// test, a model grant one process never followed).
#[tokio::test(flavor = "multi_thread")]
async fn a_change_watcher_on_a_quiet_system() {
    let Some((url, endpoint, key)) = env() else {
        return;
    };
    let _serial = SERIAL.lock().await;
    // the schema (the `site` definition), through a jam of the test's own
    let admin = Database::connect(&url).await.unwrap();
    let name = format!("authz_quiet_watcher_{}", std::process::id());
    admin
        .execute_unprepared(&format!("CREATE DATABASE {name}"))
        .await
        .unwrap();
    let (base, _) = url.rsplit_once('/').unwrap();
    let mut opts = ConnectOptions::new(format!("{base}/{name}"));
    opts.max_connections(4).sqlx_logging(false);
    let (loaf, report) = Jam::new("spicedb-quiet-watcher")
        .slice(SeaOrmSlice::new(opts).schema_mode(SchemaMode::Apply))
        .slice(DataSlice::new().role_resolver(Arc::new(SpiceDbRoles::new().fully_consistent())))
        .slice(SpiceDbSlice::new(endpoint.clone(), key.clone()))
        .slice(PartonAuthzSlice)
        .slice(Schema)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.initialize().await.unwrap();
    loaf.ready().await.unwrap();
    let direct = Authz::connect(&endpoint, &key).await.unwrap();
    // a short request timeout: the old open timed out every second
    let quick = || {
        Authz::connect_with(
            &endpoint,
            &key,
            AuthzOptions::default().request_timeout(Some(Duration::from_secs(1))),
        )
    };
    let counter = || {
        let n = Arc::new(AtomicU64::new(0));
        let m = n.clone();
        (n, move || {
            let m = m.clone();
            async move {
                m.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        })
    };

    // the period runs with nothing to watch
    let (periodic, refresh) = counter();
    let w = ChangeWatcher::spawn(
        quick().await.unwrap(),
        &["site"],
        Duration::from_secs(1),
        refresh,
    );
    within("two periodic refreshes", Duration::from_secs(5), || async {
        periodic.load(Ordering::SeqCst) >= 2
    })
    .await;
    w.stop().await;

    // a first change, at several moments after a quiet start (no period
    // to fall back on): each is followed at once. Each trial watches its own
    // never-written resource type (`quiet0`/`quiet1`/`quiet2`) concurrently,
    // so there is nothing in SpiceDB's 5 s quantization window to wait out.
    let trial = |ty: &'static str, i: u64| {
        let direct = direct.clone();
        let endpoint = endpoint.clone();
        let key = key.clone();
        async move {
            let (changes, refresh) = counter();
            let client = Authz::connect_with(
                &endpoint,
                &key,
                AuthzOptions::default().request_timeout(Some(Duration::from_secs(1))),
            )
            .await
            .unwrap();
            let w = ChangeWatcher::spawn(client, &[ty], Duration::from_secs(3600), refresh);
            tokio::time::sleep(Duration::from_millis(1200 + 400 * i)).await;
            assert_eq!(changes.load(Ordering::SeqCst), 0, "nothing changed yet");
            let r = format!("{ty}:{}#viewer@user:{}", 9700 + i, 9700 + i);
            direct.write(&[rel(&r)]).await.unwrap();
            let took = within(
                &format!("the first change after {} ms", 1200 + 400 * i),
                Duration::from_secs(4),
                || async { changes.load(Ordering::SeqCst) >= 1 },
            )
            .await;
            eprintln!("quiet watcher {i}: followed in {took:?}");
            w.stop().await;
            r
        }
    };
    let (r0, r1, r2) = tokio::join!(trial("quiet0", 0), trial("quiet1", 1), trial("quiet2", 2));
    let written = [r0, r1, r2];

    let gone: Vec<Update> = written.iter().map(|r| unrel(r)).collect();
    direct.write(&gone).await.unwrap();
    loaf.shutdown().await.unwrap();
    admin
        .execute_unprepared(&format!("DROP DATABASE {name} WITH (FORCE)"))
        .await
        .unwrap();
}

/// A [`ChangeWatcher`] whose SpiceDB is unreachable for 10 s (the proxy
/// drops its connections and refuses new ones): it reopens the stream with
/// backoff and runs no refresh per failed attempt (before: one a second,
/// each rebuilding every role's GraphQL schema and temporalize's
/// permissions); after the recovery one refresh sees a relationship
/// written meanwhile (straight to SpiceDB, past the proxy), and no storm
/// follows.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_watcher_through_an_outage() {
    let Some((url, endpoint, key)) = env() else {
        return;
    };
    let _serial = SERIAL.lock().await;
    let admin = Database::connect(&url).await.unwrap();
    let name = format!("authz_outage_watcher_{}", std::process::id());
    admin
        .execute_unprepared(&format!("CREATE DATABASE {name}"))
        .await
        .unwrap();
    let (base, _) = url.rsplit_once('/').unwrap();
    let mut opts = ConnectOptions::new(format!("{base}/{name}"));
    opts.max_connections(4).sqlx_logging(false);
    let (loaf, report) = Jam::new("spicedb-outage-watcher")
        .slice(SeaOrmSlice::new(opts).schema_mode(SchemaMode::Apply))
        .slice(DataSlice::new().role_resolver(Arc::new(SpiceDbRoles::new().fully_consistent())))
        .slice(SpiceDbSlice::new(endpoint.clone(), key.clone()))
        .slice(PartonAuthzSlice)
        .slice(Schema)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.initialize().await.unwrap();
    loaf.ready().await.unwrap();
    let direct = Authz::connect(&endpoint, &key).await.unwrap();
    let upstream = endpoint
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_string();
    let proxy = Proxy::start(upstream).await;
    let through = Authz::connect_with(
        &proxy.endpoint(),
        &key,
        AuthzOptions::default().request_timeout(Some(Duration::from_secs(2))),
    )
    .await
    .unwrap();

    // each refresh reads `site:9800`'s viewers through the proxy (as the
    // owners' refreshes read SpiceDB): how many ran, and whether the last
    // answered one saw the relationship written during the outage
    let runs = Arc::new(AtomicU64::new(0));
    let saw = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (r, sw, reader) = (runs.clone(), saw.clone(), through.clone());
    let w = ChangeWatcher::spawn(
        through.clone(),
        &["site"],
        Duration::from_secs(3600),
        move || {
            let (r, sw, reader) = (r.clone(), sw.clone(), reader.clone());
            async move {
                r.fetch_add(1, Ordering::SeqCst);
                let (rels, _) = reader
                    .read(
                        &Filter::resource(&parton_spicedb::Object::new("site", 9800)),
                        parton_spicedb::Consistency::Full,
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                sw.store(!rels.is_empty(), Ordering::SeqCst);
                Ok(())
            }
        },
    );
    // following: a change is refreshed for (written again until one is:
    // the stream opens in the background, from now, so a write before it
    // is open is not followed; a new relationship each time: touching one
    // that is there already announces nothing)
    let mut followed = Vec::new();
    for n in 0..20u32 {
        let r = format!("site:9801#viewer@user:{}", 9801 + n);
        direct.write(&[rel(&r)]).await.unwrap();
        followed.push(r);
        let t = Instant::now();
        while runs.load(Ordering::SeqCst) == 0 && t.elapsed() < Duration::from_secs(1) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        if runs.load(Ordering::SeqCst) > 0 {
            break;
        }
    }
    assert!(
        runs.load(Ordering::SeqCst) >= 1,
        "the first change: not followed"
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    let before = runs.load(Ordering::SeqCst);

    // SpiceDB unreachable for 5 s; a relationship written meanwhile
    proxy.set(Mode::Refuse);
    proxy.kill();
    tokio::time::sleep(Duration::from_secs(1)).await;
    direct
        .write(&[rel("site:9800#viewer@user:9800")])
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(4)).await;
    let during = runs.load(Ordering::SeqCst) - before;
    eprintln!("outage watcher: {during} refreshes in the 5 s outage");
    assert!(
        during <= 2,
        "{during} refreshes while SpiceDB was down (a storm)"
    );

    // back: one refresh, which sees the change made meanwhile
    proxy.set(Mode::Forward);
    let took = within(
        "the refresh after the recovery",
        Duration::from_secs(30),
        || async { saw.load(Ordering::SeqCst) },
    )
    .await;
    eprintln!("outage watcher: recovered, refreshed in {took:?}");
    let at_recovery = runs.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(2)).await;
    let after = runs.load(Ordering::SeqCst);
    assert!(
        after - before - during <= 2,
        "{} refreshes around the recovery",
        after - before - during
    );
    assert_eq!(after, at_recovery, "no refreshes after the recovery's");

    w.stop().await;
    let mut undo: Vec<Update> = followed.iter().map(|r| unrel(r)).collect();
    undo.push(unrel("site:9800#viewer@user:9800"));
    direct.write(&undo).await.unwrap();
    loaf.shutdown().await.unwrap();
    admin
        .execute_unprepared(&format!("DROP DATABASE {name} WITH (FORCE)"))
        .await
        .unwrap();
}

/// A [`ChangeWatcher`] whose stream drops and reopens (through one proxy)
/// while its probe (through another, refusing) fails: no refresh while the
/// probe fails, then, once the probe is answered again, the one refresh for
/// the gap within the re-probe backoff (never the hour-long period; before,
/// a failed probe after the reopen left the gap to the period), and no
/// more after it.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_watcher_reprobes_until_answered() {
    let Some((url, endpoint, key)) = env() else {
        return;
    };
    let _serial = SERIAL.lock().await;
    let admin = Database::connect(&url).await.unwrap();
    let name = format!("authz_reprobe_watcher_{}", std::process::id());
    admin
        .execute_unprepared(&format!("CREATE DATABASE {name}"))
        .await
        .unwrap();
    let (base, _) = url.rsplit_once('/').unwrap();
    let mut opts = ConnectOptions::new(format!("{base}/{name}"));
    opts.max_connections(4).sqlx_logging(false);
    let (loaf, report) = Jam::new("spicedb-reprobe-watcher")
        .slice(SeaOrmSlice::new(opts).schema_mode(SchemaMode::Apply))
        .slice(DataSlice::new().role_resolver(Arc::new(SpiceDbRoles::new().fully_consistent())))
        .slice(SpiceDbSlice::new(endpoint.clone(), key.clone()))
        .slice(PartonAuthzSlice)
        .slice(Schema)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.initialize().await.unwrap();
    loaf.ready().await.unwrap();
    let direct = Authz::connect(&endpoint, &key).await.unwrap();
    let upstream = endpoint
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_string();
    let watched = Proxy::start(upstream.clone()).await;
    let probed = Proxy::start(upstream).await;
    let client = |p: &Proxy| {
        let e = p.endpoint();
        let key = key.clone();
        async move {
            Authz::connect_with(
                &e,
                &key,
                AuthzOptions::default().request_timeout(Some(Duration::from_secs(2))),
            )
            .await
            .unwrap()
        }
    };
    let through = client(&watched).await;
    let probe = client(&probed).await;
    let runs = Arc::new(AtomicU64::new(0));
    let r = runs.clone();
    let w = ChangeWatcher::spawn_probed(
        through,
        probe,
        &["reprobe"],
        Duration::from_secs(3600),
        move || {
            let r = r.clone();
            async move {
                r.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        },
    );
    // following: a change is refreshed for (written again until one is:
    // the stream opens in the background, from now)
    let mut written = Vec::new();
    for n in 0..20u32 {
        let r = format!("reprobe:1#viewer@user:{}", 9810 + n);
        direct.write(&[rel(&r)]).await.unwrap();
        written.push(r);
        let t = Instant::now();
        while runs.load(Ordering::SeqCst) == 0 && t.elapsed() < Duration::from_secs(1) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        if runs.load(Ordering::SeqCst) > 0 {
            break;
        }
    }
    assert!(runs.load(Ordering::SeqCst) > 0, "no change was followed");
    // past SpiceDB's revision quantization (5 s by default): a watch
    // reopened from now starts at the quantized revision and would replay
    // these writes (a change, refreshed for: not what this test is about)
    tokio::time::sleep(Duration::from_secs(6)).await;
    let before = runs.load(Ordering::SeqCst);

    // the probe fails; the stream drops and reconnects (its proxy forwards)
    probed.set(Mode::Refuse);
    probed.kill();
    let accepted = watched.accepted.load(Ordering::SeqCst);
    watched.kill();
    within(
        "the stream reconnected",
        Duration::from_secs(10),
        || async { watched.accepted.load(Ordering::SeqCst) > accepted },
    )
    .await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        runs.load(Ordering::SeqCst),
        before,
        "a refresh ran while the probe failed"
    );

    // the probe is answered again: the gap's one refresh, within the
    // re-probe backoff (at most 10 s) plus a probe
    probed.set(Mode::Forward);
    let took = within(
        "the refresh once the probe is answered",
        Duration::from_secs(20),
        || async { runs.load(Ordering::SeqCst) > before },
    )
    .await;
    eprintln!("reprobe watcher: refreshed {took:?} after the probe recovered");
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        runs.load(Ordering::SeqCst),
        before + 1,
        "one refresh for the gap"
    );

    w.stop().await;
    let undo: Vec<Update> = written.iter().map(|r| unrel(r)).collect();
    direct.write(&undo).await.unwrap();
    loaf.shutdown().await.unwrap();
    admin
        .execute_unprepared(&format!("DROP DATABASE {name} WITH (FORCE)"))
        .await
        .unwrap();
}

/// A [`ChangeWatcher`] poked during an outage (the stream dropped and
/// reopened, the probe refused) whose refresh fails: the gap stays, and the
/// refresh for it runs once the probe is answered again (before, the poke
/// cleared the gap whether or not its refresh worked, and the changes the
/// gap missed waited for the period).
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_refresh_leaves_the_gap_to_the_probe() {
    let Some((url, endpoint, key)) = env() else {
        return;
    };
    let _serial = SERIAL.lock().await;
    let admin = Database::connect(&url).await.unwrap();
    let name = format!("authz_failed_refresh_{}", std::process::id());
    admin
        .execute_unprepared(&format!("CREATE DATABASE {name}"))
        .await
        .unwrap();
    let (base, _) = url.rsplit_once('/').unwrap();
    let mut opts = ConnectOptions::new(format!("{base}/{name}"));
    opts.max_connections(4).sqlx_logging(false);
    let (loaf, report) = Jam::new("spicedb-failed-refresh")
        .slice(SeaOrmSlice::new(opts).schema_mode(SchemaMode::Apply))
        .slice(DataSlice::new().role_resolver(Arc::new(SpiceDbRoles::new().fully_consistent())))
        .slice(SpiceDbSlice::new(endpoint.clone(), key.clone()))
        .slice(PartonAuthzSlice)
        .slice(Schema)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.initialize().await.unwrap();
    loaf.ready().await.unwrap();
    let direct = Authz::connect(&endpoint, &key).await.unwrap();
    let upstream = endpoint
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_string();
    let watched = Proxy::start(upstream.clone()).await;
    let probed = Proxy::start(upstream).await;
    let client = |p: &Proxy| {
        let e = p.endpoint();
        let key = key.clone();
        async move {
            Authz::connect_with(
                &e,
                &key,
                AuthzOptions::default().request_timeout(Some(Duration::from_secs(2))),
            )
            .await
            .unwrap()
        }
    };
    let through = client(&watched).await;
    let probe = client(&probed).await;
    // refreshes run, and those that succeeded
    let runs = Arc::new(AtomicU64::new(0));
    let ok = Arc::new(AtomicU64::new(0));
    let failing = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (r, o, f) = (runs.clone(), ok.clone(), failing.clone());
    let w = ChangeWatcher::spawn_probed(
        through,
        probe,
        &["reprobe2"],
        Duration::from_secs(3600),
        move || {
            let (r, o, f) = (r.clone(), o.clone(), f.clone());
            async move {
                r.fetch_add(1, Ordering::SeqCst);
                if f.load(Ordering::SeqCst) {
                    return Err("SpiceDB is down".to_string());
                }
                o.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        },
    );
    let mut written = Vec::new();
    for n in 0..20u32 {
        let r = format!("reprobe2:1#viewer@user:{}", 9840 + n);
        direct.write(&[rel(&r)]).await.unwrap();
        written.push(r);
        let t = Instant::now();
        while runs.load(Ordering::SeqCst) == 0 && t.elapsed() < Duration::from_secs(1) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        if runs.load(Ordering::SeqCst) > 0 {
            break;
        }
    }
    assert!(runs.load(Ordering::SeqCst) > 0, "no change was followed");
    // past SpiceDB's revision quantization (see the test above)
    tokio::time::sleep(Duration::from_secs(6)).await;

    // the outage: the probe refused, the stream dropped (and reopened
    // through its proxy), refreshes failing
    failing.store(true, Ordering::SeqCst);
    probed.set(Mode::Refuse);
    probed.kill();
    let accepted = watched.accepted.load(Ordering::SeqCst);
    watched.kill();
    within(
        "the stream reconnected",
        Duration::from_secs(10),
        || async { watched.accepted.load(Ordering::SeqCst) > accepted },
    )
    .await;
    // a poke meanwhile: its refresh runs and fails
    let before = runs.load(Ordering::SeqCst);
    w.poke();
    within("the poke's refresh", Duration::from_secs(5), || async {
        runs.load(Ordering::SeqCst) > before
    })
    .await;
    let succeeded = ok.load(Ordering::SeqCst);

    // SpiceDB is back: the gap's refresh still runs, once
    failing.store(false, Ordering::SeqCst);
    probed.set(Mode::Forward);
    let took = within(
        "the gap's refresh after a failed poke",
        Duration::from_secs(20),
        || async { ok.load(Ordering::SeqCst) > succeeded },
    )
    .await;
    eprintln!("failed refresh: the gap refreshed {took:?} after the probe recovered");
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        ok.load(Ordering::SeqCst),
        succeeded + 1,
        "one refresh for the gap"
    );

    w.stop().await;
    let undo: Vec<Update> = written.iter().map(|r| unrel(r)).collect();
    direct.write(&undo).await.unwrap();
    loaf.shutdown().await.unwrap();
    admin
        .execute_unprepared(&format!("DROP DATABASE {name} WITH (FORCE)"))
        .await
        .unwrap();
}

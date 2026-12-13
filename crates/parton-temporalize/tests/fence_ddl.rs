//! The write fence's startup DDL against a real Postgres
//! (`test-support/spicedb-stack.sh -p parton-temporalize --test fence_ddl`);
//! skipped without `DATABASE_URL` (Postgres). It makes a database of its own.
//!
//! A restart where the fence is current reads the catalog only (a fenced
//! write's transaction open on `parton_write_fences` does not hold it up)
//! and the fence still records; one changed out of band (the function's
//! grant or body, the table's grants) is put back; a changed fence whose
//! table stays locked is security DDL: the start fails after the deadline,
//! and goes through once the lock is gone. Grants made to a named role (on
//! the table, a column, the function) are revoked and an owner changed is
//! given back by the next start.
//!
//! End to end with a real `TemporalSlice` (and `TEMPORAL_ADDRESS`): a
//! security startup DDL deferred at `SeaOrmSlice`'s start holds the
//! process's Temporal workers, so a workflow queued meanwhile runs only
//! once the background retry has applied the DDL.
//!
//! The fence for named functions (`Function::write` called through
//! Temporal under a `WRITE_FENCE_PREFIX` workflow id): one that committed
//! is `Committed` with its result for its caller (`Unknown` for anyone
//! else), one whose caller took the key first can no longer commit (it
//! rolls back: `Abandoned`), and one whose caller timed out is
//! `Abandoned` with nothing saved.

use std::sync::Arc;
use std::time::{Duration, Instant};

use parton_data::{role, site, site_role, user, DataSlice, RoleUpsertSlice};
use parton_sea_orm::ddl::{self, DdlObject, DdlOutcome, DdlStatus, StartupDdl};
use parton_sea_orm::{Db, SeaOrmSlice, DB_READY};
use parton_spicedb::{SpiceDbPermission, SpiceDbPermissions};
use parton_temporal::{TemporalSlice, WorkerOptions, TEMPORAL_WORKER};
use parton_temporalize::fence::{
    abandoned, record_now, startup_ddl, take, Fenced, WRITE_FENCE_PREFIX,
};
use parton_temporalize::{
    handler, ErrorType, Failure, Function, TemporalizeSlice, TEMPORALIZE_FUNCTIONS,
};
use sandwich::{slice, Error, Jam, ResultExt};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, Database, DbBackend, EntityTrait, QueryFilter,
    Set, Statement, TransactionTrait,
};
use serde_json::{json, Value};
use temporalio_client::{WorkflowGetResultOptions, WorkflowStartOptions};
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{WorkflowContext, WorkflowContextView, WorkflowResult};

async fn text(db: &sea_orm::DatabaseConnection, q: &str) -> String {
    db.query_one_raw(Statement::from_string(DbBackend::Postgres, q.to_string()))
        .await
        .unwrap()
        .unwrap()
        .try_get::<String>("", "v")
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_fence_ddl_restarts_without_a_lock_and_fails_closed() {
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
    let name = format!("fence_ddl_{:x}_{}", nanos, std::process::id());
    admin
        .execute_unprepared(&format!("CREATE DATABASE {name}"))
        .await
        .unwrap();
    let (base, _) = url.rsplit_once('/').unwrap();
    let db = Database::connect(format!("{base}/{name}")).await.unwrap();

    // the first start installs it; it records a fenced write
    assert_eq!(
        startup_ddl().ensure_at_start(&db).await.unwrap(),
        DdlOutcome::Applied
    );
    let record = |id: &'static str| {
        let db = db.clone();
        async move {
            db.execute_unprepared(&format!(
                "SELECT parton_write_committed('parton-write-{id}', '{{}}'::jsonb)"
            ))
            .await
        }
    };
    record("a").await.unwrap();

    // a fenced write's transaction, open on the table
    let write = db.begin().await.unwrap();
    write
        .execute_unprepared("SELECT parton_write_committed('parton-write-held', '{}'::jsonb)")
        .await
        .unwrap();
    // the restart: nothing to do, at once, and it still records
    let t = Instant::now();
    assert_eq!(
        startup_ddl().ensure_at_start(&db).await.unwrap(),
        DdlOutcome::Current
    );
    assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
    record("b").await.unwrap();

    // another build's fence, the table still locked: a security DDL, so the
    // start is refused after the deadline (the installed one kept)
    let current = startup_ddl();
    let changed = current
        .clone()
        .with_sql(format!("{};\n-- another build", current.sql()))
        .lock_timeout(Duration::from_millis(300))
        .attempts(1)
        .deadline(Duration::from_millis(1500))
        .allow_stale(false);
    let t = Instant::now();
    let e = changed.ensure_at_start(&db).await.unwrap_err().to_string();
    assert!(e.contains("start refused"), "{e}");
    assert!(t.elapsed() < Duration::from_secs(10), "{:?}", t.elapsed());
    assert!(!ddl::deferred().iter().any(|d| d.name == changed.name()));
    assert!(
        current.state(&db).await.unwrap().0,
        "the installed fence changed"
    );
    // the write ends: the next start applies it
    write.commit().await.unwrap();
    assert_eq!(
        changed.ensure_at_start(&db).await.unwrap(),
        DdlOutcome::Applied
    );
    assert_eq!(
        current.ensure_at_start(&db).await.unwrap(),
        DdlOutcome::Applied
    );

    // changed out of band: the function made unexecutable, the table opened
    // to everyone; the next start puts both back
    db.execute_unprepared(
        "REVOKE EXECUTE ON FUNCTION parton_write_committed(text, jsonb) FROM PUBLIC; \
         GRANT SELECT ON parton_write_fences TO PUBLIC",
    )
    .await
    .unwrap();
    assert!(!current.state(&db).await.unwrap().0);
    assert_eq!(
        current.ensure_at_start(&db).await.unwrap(),
        DdlOutcome::Applied
    );
    assert_eq!(
        text(
            &db,
            "SELECT has_function_privilege('public', 'parton_write_committed(text, jsonb)', 'EXECUTE')::text AS v"
        )
        .await,
        "true"
    );
    assert_eq!(
        text(
            &db,
            "SELECT has_table_privilege('public', 'parton_write_fences', 'SELECT')::text AS v"
        )
        .await,
        "false"
    );
    record("c").await.unwrap();
    assert_eq!(
        text(&db, "SELECT count(*)::text AS v FROM parton_write_fences").await,
        "4"
    );
    // and a function body replaced out of band
    db.execute_unprepared(
        "CREATE OR REPLACE FUNCTION parton_write_committed(p_workflow text, p_result jsonb) \
         RETURNS void LANGUAGE plpgsql SECURITY DEFINER AS $fn$ BEGIN END $fn$",
    )
    .await
    .unwrap();
    assert_eq!(
        current.ensure_at_start(&db).await.unwrap(),
        DdlOutcome::Applied
    );
    assert!(text(
        &db,
        "SELECT prosrc AS v FROM pg_proc WHERE proname = 'parton_write_committed'"
    )
    .await
    .contains("not a fenced write"));
    assert_eq!(
        current.ensure_at_start(&db).await.unwrap(),
        DdlOutcome::Current
    );

    // a named role (the request role, say) granted the table, one of its
    // columns and the function by hand, and the table given to it: the
    // next start revokes the grants and gives the table back
    let role = format!("fence_ddl_probe_{}", std::process::id());
    admin
        .execute_unprepared(&format!(
            "DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{role}') THEN \
             CREATE ROLE \"{role}\" NOLOGIN; END IF; END $$"
        ))
        .await
        .unwrap();
    let me = text(&db, "SELECT current_user::text AS v").await;
    let checks = [
        format!("SELECT has_table_privilege('{role}', 'parton_write_fences', 'SELECT')::text AS v"),
        format!(
            "SELECT has_column_privilege('{role}', 'parton_write_fences', 'state', 'UPDATE')::text AS v"
        ),
        format!(
            "SELECT has_table_privilege('{role}', 'parton_write_fences', 'DELETE')::text AS v"
        ),
    ];
    let owner = "SELECT pg_get_userbyid(relowner)::text AS v FROM pg_class WHERE relname = 'parton_write_fences'";
    db.execute_unprepared(&format!(
        "GRANT SELECT ON parton_write_fences TO \"{role}\"; \
         GRANT UPDATE (state) ON parton_write_fences TO \"{role}\"; \
         GRANT EXECUTE ON FUNCTION parton_write_committed(text, jsonb) TO \"{role}\" WITH GRANT OPTION"
    ))
    .await
    .unwrap();
    for q in &checks[..2] {
        assert_eq!(text(&db, q).await, "true", "{q}");
    }
    assert!(
        !current.state(&db).await.unwrap().0,
        "a grant to a role is current"
    );
    assert_eq!(
        current.ensure_at_start(&db).await.unwrap(),
        DdlOutcome::Applied
    );
    for q in &checks {
        assert_eq!(text(&db, q).await, "false", "{q}");
    }
    assert_eq!(
        text(
            &db,
            &format!(
                "SELECT count(*)::text AS v FROM pg_proc p, aclexplode(p.proacl) a \
                 WHERE p.proname = 'parton_write_committed' AND a.grantee = '{role}'::regrole"
            )
        )
        .await,
        "0",
        "the role's grant on the function is left"
    );
    // the table given away: the owner (as the new owner) holds every
    // privilege on it, so it is the owner the start must take back
    db.execute_unprepared(&format!(
        "ALTER TABLE parton_write_fences OWNER TO \"{role}\""
    ))
    .await
    .unwrap();
    assert_eq!(text(&db, owner).await, role);
    assert!(
        !current.state(&db).await.unwrap().0,
        "a changed owner is current"
    );
    assert_eq!(
        current.ensure_at_start(&db).await.unwrap(),
        DdlOutcome::Applied
    );
    assert_eq!(text(&db, owner).await, me);
    for q in &checks {
        assert_eq!(text(&db, q).await, "false", "{q}");
    }
    assert_eq!(
        current.ensure_at_start(&db).await.unwrap(),
        DdlOutcome::Current
    );
    record("d").await.unwrap();

    db.close().await.ok();
    admin
        .execute_unprepared(&format!("DROP DATABASE {name} WITH (FORCE)"))
        .await
        .unwrap();
    admin
        .execute_unprepared(&format!("DROP ROLE IF EXISTS \"{role}\""))
        .await
        .unwrap();
}

/// A workflow with no activity: it runs as soon as a worker polls its queue.
#[workflow]
pub struct EchoWorkflow {
    input: String,
}

#[workflow_methods]
impl EchoWorkflow {
    #[init]
    fn new(_ctx: &WorkflowContextView, input: String) -> Self {
        Self { input }
    }

    #[run]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<String> {
        Ok(ctx.state(|s| s.input.clone()))
    }
}

/// Runs a startup DDL on `DB_READY` with `ensure_at_start`, as parton's
/// slices do.
struct Installs(StartupDdl);

#[slice(name = "installs", depends(SeaOrmSlice))]
impl Installs {
    #[on(DB_READY)]
    async fn ready(self: Arc<Self>, db: Db) -> Result<(), Error> {
        self.0.ensure_at_start(&*db).await.handler_err()?;
        Ok(())
    }
}

/// Registers [`EchoWorkflow`] on its queue.
struct Echo(String);

#[slice(name = "echo", depends(TemporalSlice))]
impl Echo {
    #[on(TEMPORAL_WORKER)]
    async fn worker(self: Arc<Self>, mut opts: WorkerOptions) -> Result<WorkerOptions, Error> {
        if opts.task_queue == self.0 {
            opts.register_workflow::<EchoWorkflow>().handler_err()?;
        }
        Ok(opts)
    }
}

/// A security startup DDL deferred at the start (stale allowed: a writer's
/// transaction holds its table) holds the real Temporal workers: they do
/// not poll, and a workflow queued meanwhile waits; once the transaction
/// ends the background retry applies the DDL, the workers start, and the
/// workflow runs.
#[tokio::test(flavor = "multi_thread")]
async fn a_deferred_security_ddl_holds_the_temporal_workers_until_applied() {
    let (Ok(url), Ok(address)) = (
        std::env::var("DATABASE_URL"),
        std::env::var("TEMPORAL_ADDRESS"),
    ) else {
        eprintln!("skipped: set DATABASE_URL (Postgres) and TEMPORAL_ADDRESS to run");
        return;
    };
    if !url.starts_with("postgres") || address.is_empty() {
        eprintln!("skipped: set DATABASE_URL (Postgres) and TEMPORAL_ADDRESS to run");
        return;
    }
    let namespace = std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into());
    let admin = Database::connect(&url).await.unwrap();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let name = format!("held_ddl_{:x}_{}", nanos, std::process::id());
    admin
        .execute_unprepared(&format!("CREATE DATABASE {name}"))
        .await
        .unwrap();
    let (base, _) = url.rsplit_once('/').unwrap();
    let db_url = format!("{base}/{name}");
    let db = Database::connect(&db_url).await.unwrap();
    db.execute_unprepared("CREATE TABLE held_t (id int PRIMARY KEY)")
        .await
        .unwrap();
    let sql = "CREATE OR REPLACE FUNCTION held_probe() RETURNS trigger LANGUAGE plpgsql \
               AS $$ BEGIN RETURN NULL; END $$; \
               CREATE OR REPLACE TRIGGER held_probe AFTER INSERT ON held_t \
               FOR EACH ROW EXECUTE FUNCTION held_probe()";
    let objects = vec![
        DdlObject::function("held_probe()"),
        DdlObject::trigger("held_t", "held_probe"),
    ];
    let installed = StartupDdl::new("test.held-workers", sql, objects);
    assert_eq!(installed.ensure(&db).await.unwrap(), DdlOutcome::Applied);
    let changed = installed
        .clone()
        .with_sql(format!("{sql};\n-- another build"))
        .lock_timeout(Duration::from_millis(300))
        .attempts(1)
        .deadline(Duration::from_millis(1000))
        .allow_stale(true);

    // a writer's transaction, open on the table
    let write = db.begin().await.unwrap();
    write
        .execute_unprepared("INSERT INTO held_t VALUES (1)")
        .await
        .unwrap();

    let queue = format!("parton-held-ddl-{nanos:x}");
    let (loaf, report) = Jam::new("held-ddl")
        .slice(SeaOrmSlice::from_url(&db_url))
        .slice(Installs(changed.clone()))
        .slice(Echo(queue.clone()))
        .slice(
            TemporalSlice::connect(&address, namespace)
                .unwrap()
                .worker(&queue)
                .shutdown_timeout(Duration::from_secs(10)),
        )
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    let deferred = || ddl::deferred_security().iter().any(|n| n == changed.name());
    assert!(deferred(), "{:?}", ddl::deferred());
    let temporal = loaf.get::<TemporalSlice>().unwrap();

    // a workflow queued while the DDL is deferred: not run
    let client = TemporalSlice::client_from_loaf(&loaf).unwrap();
    let handle = client
        .start_workflow(
            EchoWorkflow::run,
            "queued while held".to_string(),
            WorkflowStartOptions::new(queue.as_str(), format!("held-ddl-{nanos:x}")).build(),
        )
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(
            Duration::from_millis(1500),
            handle.get_result(WorkflowGetResultOptions::default())
        )
        .await
        .is_err(),
        "the workflow ran while the DDL was deferred"
    );
    assert!(temporal.running_workers().is_empty(), "polling while held");
    assert!(deferred());

    // the write ends: the DDL applies in the background, then the workers
    // start and the queued workflow runs (never while it is deferred)
    write.rollback().await.unwrap();
    let t = Instant::now();
    let result = loop {
        if deferred() {
            assert!(
                temporal.running_workers().is_empty(),
                "polling while the DDL is deferred"
            );
        }
        if let Ok(r) = tokio::time::timeout(
            Duration::from_millis(500),
            handle.get_result(WorkflowGetResultOptions::default()),
        )
        .await
        {
            break r.unwrap();
        }
        assert!(
            t.elapsed() < Duration::from_secs(60),
            "never ran: deferred {:?}, workers {:?}",
            ddl::deferred(),
            temporal.running_workers()
        );
    };
    assert_eq!(result, "queued while held");
    assert!(!deferred(), "ran while the DDL was deferred");
    assert_eq!(changed.status(&db).await.unwrap(), DdlStatus::Current);
    assert_eq!(temporal.running_workers(), std::slice::from_ref(&queue));

    loaf.shutdown().await.unwrap();
    db.close().await.ok();
    admin
        .execute_unprepared(&format!("DROP DATABASE {name} WITH (FORCE)"))
        .await
        .unwrap();
}

// ----- the fence for named functions -------------------------------------------

const KEY: &[u8] = b"0123456789abcdef0123456789abcdef";

/// `admin` and its user `root`, on the site `main`.
struct FenceSeed;

#[slice(name = "fence-seed", depends(RoleUpsertSlice))]
impl FenceSeed {
    #[on(DB_READY)]
    async fn seed(self: Arc<Self>, db: Db) -> Result<(), Error> {
        let admin = role::Entity::find()
            .filter(role::Column::Name.eq("admin"))
            .one(&*db)
            .await
            .handler_err()?
            .ok_or_else(|| Error::msg("no role"))?;
        let main = site::ActiveModel {
            name: Set("main".into()),
            is_default: Set(true),
            doc: Set(json!({})),
            ..Default::default()
        }
        .insert(&*db)
        .await
        .handler_err()?;
        site_role::ActiveModel {
            site_id: Set(main.id),
            role_id: Set(admin.id),
            is_default: Set(true),
            doc: Set(json!({})),
            ..Default::default()
        }
        .insert(&*db)
        .await
        .handler_err()?;
        for name in ["root", "other"] {
            user::ActiveModel {
                user_name: Set(name.into()),
                disabled: Set(false),
                role_id: Set(Some(admin.id)),
                ..Default::default()
            }
            .insert(&*db)
            .await
            .handler_err()?;
        }
        Ok(())
    }
}

/// How many `fence.note` calls finished their handler (inserted, before
/// the commit fence).
static NOTES_RAN: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// How many `fence.note` calls recorded their fence early (`early`).
static EARLY_RECORDED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// `fence.note`: a write that inserts `input.text` into `fence_notes` in
/// the call's transaction (as the caller, under its RLS role), after
/// `input.sleepMs`, and answers the row.
struct Notes;

#[slice(name = "fence-notes", depends(TemporalizeSlice))]
impl Notes {
    #[on(TEMPORALIZE_FUNCTIONS)]
    async fn functions(self: Arc<Self>, mut f: Vec<Function>) -> Result<Vec<Function>, Error> {
        f.push(Function::write(
            "fence.note",
            handler(|cx, input| {
                Box::pin(async move {
                    if let Some(ms) = input["sleepMs"].as_u64() {
                        tokio::time::sleep(Duration::from_millis(ms)).await;
                    }
                    let text = input["text"].as_str().unwrap_or_default().to_string();
                    let txn = cx
                        .scope()
                        .txn
                        .clone()
                        .ok_or_else(|| Failure::transient("no transaction"))?;
                    txn.connection()
                        .execute(gqlize::ormize::adapter::Stmt::new(
                            "INSERT INTO fence_notes (text, by_user) \
                             VALUES ($1, nullif(current_setting('app.user_id', true), '')::bigint)",
                            vec![sea_orm::sea_query::Value::String(Some(text.clone()))],
                        ))
                        .await
                        .map_err(|e| Failure::transient(e.message))?;
                    NOTES_RAN.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    // `early`: the fence recorded now (as before an effect
                    // outside the transaction), then `afterMs` (that effect)
                    if input["early"].as_bool() == Some(true) {
                        record_now(cx, &json!({"text": text})).await?;
                        EARLY_RECORDED.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        if let Some(ms) = input["afterMs"].as_u64() {
                            tokio::time::sleep(Duration::from_millis(ms)).await;
                        }
                    }
                    Ok(json!({"text": text}))
                })
            }),
        ));
        Ok(f)
    }
}

/// A fenced `Function::write` called through Temporal answers truthfully
/// from the fence: committed (its result, for its caller only), abandoned
/// before it could commit (rolled back), and timed out (nothing saved); and
/// recorded early (`fence::record_now`): committed, a caller giving up after
/// the record answered from the commit it waits for, and one that gave up
/// before it refusing the call (`fence::abandoned` saying so).
#[tokio::test(flavor = "multi_thread")]
async fn a_fenced_function_write_is_answered_from_its_fence() {
    let (Ok(url), Ok(address)) = (
        std::env::var("DATABASE_URL"),
        std::env::var("TEMPORAL_ADDRESS"),
    ) else {
        eprintln!("skipped: set DATABASE_URL (Postgres) and TEMPORAL_ADDRESS to run");
        return;
    };
    if !url.starts_with("postgres") || address.is_empty() {
        eprintln!("skipped: set DATABASE_URL (Postgres) and TEMPORAL_ADDRESS to run");
        return;
    }
    let namespace = std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into());
    let admin = Database::connect(&url).await.unwrap();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let name = format!("fence_fn_{:x}_{}", nanos, std::process::id());
    admin
        .execute_unprepared(&format!("CREATE DATABASE {name}"))
        .await
        .unwrap();
    // the request role of this test's own (the calls run as it)
    let app_role = name.clone();
    admin
        .execute_unprepared(&format!(
            "CREATE ROLE \"{app_role}\" NOLOGIN; GRANT \"{app_role}\" TO CURRENT_USER"
        ))
        .await
        .unwrap();
    let (base, _) = url.rsplit_once('/').unwrap();
    let db_url = format!("{base}/{name}");
    let db = Database::connect(&db_url).await.unwrap();
    db.execute_unprepared(&format!(
        "CREATE TABLE fence_notes (id bigserial PRIMARY KEY, text text NOT NULL, by_user bigint); \
         GRANT SELECT, INSERT ON fence_notes TO \"{app_role}\"; \
         GRANT USAGE ON SEQUENCE fence_notes_id_seq TO \"{app_role}\""
    ))
    .await
    .unwrap();

    let queue = format!("parton-fence-fn-{nanos:x}");
    let perms = SpiceDbPermissions::new();
    let (loaf, report) = Jam::new("fence-fn")
        .with_env("PARTON_ENV", "testing")
        .slice(SeaOrmSlice::from_url(&db_url))
        .slice(DataSlice::new())
        .slice(RoleUpsertSlice::new().role("admin"))
        .slice(FenceSeed)
        .slice(
            TemporalSlice::connect(&address, namespace)
                .unwrap()
                .workflow_queue(&queue)
                .worker(&queue)
                .call_timeout(Duration::from_secs(8))
                .shutdown_timeout(Duration::from_secs(20)),
        )
        .slice(
            TemporalizeSlice::new(KEY)
                .permissions(perms.clone())
                .queue(&queue)
                .rls(&app_role),
        )
        .slice(Notes)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    for r in parton_core::roles(&loaf).await.unwrap() {
        perms.set(
            r.id,
            SpiceDbPermission::from_models(Vec::<String>::new(), Vec::<String>::new())
                .call(["fence.note"]),
        );
    }
    // ready: the workers poll (another test in this binary may hold every
    // process's workers for a while: its deferred security DDL)
    let t = Instant::now();
    loop {
        let report = loaf.readiness().await;
        if report.is_ok() {
            break;
        }
        assert!(
            t.elapsed() < Duration::from_secs(90),
            "never ready: {report}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let outcome = tokio::spawn({
        let (loaf, db) = (loaf.clone(), db.clone());
        async move {
            let id_of = |q: &'static str| {
                let db = db.clone();
                async move {
                    db.query_one_raw(Statement::from_string(DbBackend::Postgres, q.to_string()))
                        .await
                        .unwrap()
                        .unwrap()
                        .try_get::<i64>("", "id")
                        .unwrap()
                }
            };
            let root = id_of("SELECT id::bigint AS id FROM users WHERE user_name = 'root'").await;
            let other = id_of("SELECT id::bigint AS id FROM users WHERE user_name = 'other'").await;
            let site = id_of("SELECT id::bigint AS id FROM sites WHERE name = 'main'").await;
            let caller = json!({"user": {"id": root}, "site": {"id": site}});
            let tz = loaf.get::<TemporalizeSlice>().unwrap();
            let call = |id: String, input: Value| {
                let (loaf, tz, caller) = (loaf.clone(), tz.clone(), caller.clone());
                async move {
                    tokio::time::timeout(
                        Duration::from_secs(60),
                        tz.call_function_as(&loaf, &caller, "fence.note", input, None, Some(id)),
                    )
                    .await
                    .expect("the call finished")
                }
            };
            let notes = |text: &'static str| {
                let db = db.clone();
                async move {
                    db.query_one_raw(Statement::from_sql_and_values(
                        DbBackend::Postgres,
                        "SELECT count(*)::bigint AS id FROM fence_notes WHERE text = $1",
                        vec![text.into()],
                    ))
                    .await
                    .unwrap()
                    .unwrap()
                    .try_get::<i64>("", "id")
                    .unwrap()
                }
            };
            let id = |tag: &str| format!("{WRITE_FENCE_PREFIX}fn-{tag}-{nanos:x}");

            // committed: the function recorded itself in its own
            // transaction, as its caller; the fence answers its result
            let done = id("done");
            let v = call(done.clone(), json!({"text": "done"})).await.unwrap();
            assert_eq!(v, json!({"text": "done"}));
            assert_eq!(notes("done").await, 1);
            let by = id_of("SELECT by_user AS id FROM fence_notes WHERE text = 'done'").await;
            assert_eq!(by, root, "ran as the caller");
            assert_eq!(
                take(&loaf, &done, Some(root)).await,
                Fenced::Committed(json!({"text": "done"}))
            );
            // the record names the transaction's user: anyone else's
            // answer is unknown, never this result
            assert_eq!(take(&loaf, &done, Some(other)).await, Fenced::Unknown);
            assert_eq!(take(&loaf, &done, None).await, Fenced::Unknown);

            // abandoned first (a caller that gave up before the call
            // committed): the call can no longer commit, and rolls back
            let late = id("late");
            assert_eq!(take(&loaf, &late, Some(root)).await, Fenced::Abandoned);
            let e = call(late.clone(), json!({"text": "late"}))
                .await
                .unwrap_err();
            assert_eq!(e.kind, Some(ErrorType::Unavailable), "{e:?}");
            assert_eq!(notes("late").await, 0, "rolled back");
            assert_eq!(take(&loaf, &late, Some(root)).await, Fenced::Abandoned);

            // timed out (the function outlasts the call timeout): the
            // caller's answer is the fence's, and nothing is ever saved
            let slow = id("slow");
            let ran = NOTES_RAN.load(std::sync::atomic::Ordering::SeqCst);
            let e = call(slow.clone(), json!({"text": "slow", "sleepMs": 10000}))
                .await
                .unwrap_err();
            assert!(!e.refused(), "{e:?}");
            assert_eq!(take(&loaf, &slow, Some(root)).await, Fenced::Abandoned);
            // the handler then ran to its end (inserted), and its commit
            // was refused: nothing saved, ever
            let t = Instant::now();
            while NOTES_RAN.load(std::sync::atomic::Ordering::SeqCst) == ran {
                assert!(
                    t.elapsed() < Duration::from_secs(30),
                    "the slow call never finished"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert_eq!(notes("slow").await, 0, "never saved");
            assert_eq!(take(&loaf, &slow, Some(root)).await, Fenced::Abandoned);

            // recorded early (record_now, before an effect outside the
            // transaction): the engine's record after the handler only sets
            // the final result, and the call commits
            let early = id("early");
            let v = call(early.clone(), json!({"text": "early", "early": true}))
                .await
                .unwrap();
            assert_eq!(v, json!({"text": "early"}));
            assert_eq!(notes("early").await, 1);
            assert_eq!(
                take(&loaf, &early, Some(root)).await,
                Fenced::Committed(json!({"text": "early"}))
            );

            // a caller giving up once the early record is in waits for the
            // commit, and is answered from it
            let waits = id("waits");
            let recorded = EARLY_RECORDED.load(std::sync::atomic::Ordering::SeqCst);
            let running = tokio::spawn(call(
                waits.clone(),
                json!({"text": "waits", "early": true, "afterMs": 2000}),
            ));
            let t = Instant::now();
            while EARLY_RECORDED.load(std::sync::atomic::Ordering::SeqCst) == recorded {
                assert!(
                    t.elapsed() < Duration::from_secs(30),
                    "the call never recorded its fence"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert!(!abandoned(&db, &waits).await.unwrap());
            assert_eq!(
                take(&loaf, &waits, Some(root)).await,
                Fenced::Committed(json!({"text": "waits"}))
            );
            assert_eq!(running.await.unwrap().unwrap(), json!({"text": "waits"}));
            assert_eq!(notes("waits").await, 1);

            // a caller that gave up before the early record: the record is
            // refused and the call rolls back; `abandoned` says so
            let gone = id("gone");
            assert!(!abandoned(&db, &gone).await.unwrap());
            assert_eq!(take(&loaf, &gone, Some(root)).await, Fenced::Abandoned);
            assert!(abandoned(&db, &gone).await.unwrap());
            let e = call(gone.clone(), json!({"text": "gone", "early": true}))
                .await
                .unwrap_err();
            assert_eq!(e.kind, Some(ErrorType::Unavailable), "{e:?}");
            assert_eq!(notes("gone").await, 0, "rolled back");
        }
    })
    .await;
    loaf.shutdown().await.unwrap();
    db.close().await.ok();
    admin
        .execute_unprepared(&format!("DROP DATABASE {name} WITH (FORCE)"))
        .await
        .unwrap();
    admin
        .execute_unprepared(&format!("DROP ROLE IF EXISTS \"{app_role}\""))
        .await
        .unwrap();
    if let Err(e) = outcome {
        std::panic::resume_unwind(e.into_panic());
    }
}

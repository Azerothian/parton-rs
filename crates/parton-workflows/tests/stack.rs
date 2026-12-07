//! Against Temporal, Postgres and SpiceDB (`test-support/spicedb-stack.sh -p
//! parton-workflows`). Reads `DATABASE_URL`, `SPICEDB_ENDPOINT`,
//! `SPICEDB_PRESHARED_KEY`, `TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE`;
//! skipped without them.

use std::sync::Arc;
use std::time::Duration;

use parton_axum_oauth::{AuthUser, OAUTH_LOGIN};
use parton_core::{ContextRequest, PartonContext, UserRef};
use parton_data::DataSlice;
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use parton_spicedb::{
    AuthzSchema, Command, Definition, MaterializerSlice, PartonAuthzSlice, RlsPolicies,
    SpiceDbRoles, SpiceDbSlice, TablePolicy, SPICEDB_SCHEMA,
};
use parton_temporal::{QueueSet, TemporalSlice};
use parton_temporalize::TemporalizeSlice;
use parton_workflows::{Changes, ProvisionInput, Workflows, WorkflowsSlice, PARTON_USER_ID_CLAIM};
use sandwich::{slice, Error, Jam, Loaf};
use sea_orm::{ConnectionTrait, DatabaseConnection, DbBackend, Statement, TransactionTrait};
use serde_json::{json, Value};

const KEY: &[u8] = b"0123456789abcdef0123456789abcdef";

struct Schema;

#[slice(name = "test-schema")]
impl Schema {
    #[on(SPICEDB_SCHEMA)]
    async fn schema(self: Arc<Self>, s: AuthzSchema) -> Result<AuthzSchema, Error> {
        Ok(s.definition(
            Definition::new("item")
                .relation("parent", &["item"])
                .relation(
                    "viewer",
                    &["user", "user:*", "role#member", "site_role#member"],
                )
                .permission("view", &["viewer", "parent->view"])
                .hierarchy("parent"),
        ))
    }
}

fn env() -> Option<[String; 5]> {
    let get = |k| std::env::var(k).ok().filter(|v: &String| !v.is_empty());
    match (
        get("DATABASE_URL"),
        get("SPICEDB_ENDPOINT"),
        get("SPICEDB_PRESHARED_KEY"),
        get("TEMPORAL_ADDRESS"),
        get("TEMPORAL_NAMESPACE"),
    ) {
        (Some(d), Some(e), Some(k), Some(a), Some(n)) if d.starts_with("postgres") => {
            Some([d, e, k, a, n])
        }
        _ => {
            eprintln!("skipped: needs DATABASE_URL (Postgres), SPICEDB_*, TEMPORAL_ADDRESS and TEMPORAL_NAMESPACE");
            None
        }
    }
}

async fn sql(db: &DatabaseConnection, q: &str) {
    db.execute_unprepared(q)
        .await
        .unwrap_or_else(|e| panic!("{q}: {e}"));
}

async fn visible(db: &DatabaseConnection, user: &str) -> Vec<i32> {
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

async fn within<F: std::future::Future>(f: F) -> Result<F::Output, tokio::time::error::Elapsed> {
    tokio::time::timeout(Duration::from_secs(60), f).await
}

async fn role_of(loaf: &Loaf, id: i64) -> Option<String> {
    PartonContext::user(UserRef {
        id,
        user_name: String::new(),
        email: None,
        role_id: None,
    })
    .create(loaf, ContextRequest::host("www.example"))
    .await
    .unwrap()
    .role
    .map(|r| r.name)
}

#[tokio::test(flavor = "multi_thread")]
async fn core_mutations_run_as_workflows() {
    let Some([url, endpoint, key, address, namespace]) = env() else {
        return;
    };
    let mut opts = ConnectOptions::new(url);
    opts.max_connections(4).sqlx_logging(false);
    let (loaf, report) = Jam::new("workflows-stack")
        .slice(SeaOrmSlice::new(opts))
        .slice(DataSlice::new().role_resolver(Arc::new(SpiceDbRoles::new().fully_consistent())))
        .slice(SpiceDbSlice::new(endpoint, key))
        .slice(PartonAuthzSlice)
        .slice(Schema)
        .slice(
            MaterializerSlice::new()
                .materialize("item", &["view"])
                .lease(Duration::from_secs(3)),
        )
        .slice(TemporalizeSlice::new(KEY))
        .slice(WorkflowsSlice)
        .slice(
            TemporalSlice::connect(&address, namespace)
                .unwrap()
                // every queue the slices serve: parton.workflows, parton.core,
                // parton.<Model>
                .poll(QueueSet::All),
        )
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.initialize().await.unwrap();
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    sql(&db, "CREATE TABLE items (id int PRIMARY KEY, ancestor_ids int[] NOT NULL DEFAULT '{}', name text)").await;
    sql(
        &db,
        "INSERT INTO items VALUES (1, '{}', 'members only'), (2, '{}', 'nobody')",
    )
    .await;
    let policies = RlsPolicies::new("parton_app").table(
        TablePolicy::new("items", "item")
            .ancestors("ancestor_ids")
            .rule(Command::Select, "view"),
    );
    sql(&db, &policies.sql().unwrap()).await;
    sql(
        &db,
        "INSERT INTO roles (id, name, enabled) VALUES (1, 'readers', true), (2, 'guests', true)",
    )
    .await;
    sql(&db, "INSERT INTO sites (id, name, is_default, doc) VALUES (1, 'main', true, '{\"hostnames\": [\"www.example\"]}')").await;
    sql(&db, "INSERT INTO site_roles (id, site_id, role_id, is_default, doc) VALUES (1, 1, 1, false, '{}'), (2, 1, 2, true, '{}')").await;
    loaf.ready().await.unwrap();

    // the steps run in a task, so a failure still shuts the loaf down (the
    // Temporal worker's thread would otherwise keep the runtime alive)
    let steps = tokio::spawn(steps(loaf.clone(), db.clone()));
    let outcome = steps.await;
    loaf.shutdown().await.unwrap();
    if let Err(e) = outcome {
        std::panic::resume_unwind(e.into_panic());
    }
}

async fn steps(loaf: Loaf, db: DatabaseConnection) {
    let temporalize = loaf.get::<TemporalizeSlice>().unwrap();
    let system = temporalize.sign(&PartonContext::system(), None);
    let wf = Workflows::from_loaf(&loaf).unwrap();

    // a grant by the system: the readers of site 1 may see item 1
    within(wf.grant(
        system.clone(),
        Changes {
            touch: vec!["item:1#viewer@site_role:1#member".into()],
            delete: vec![],
        },
    ))
    .await
    .unwrap()
    .unwrap();

    // assigning the role is visible to RLS as soon as the workflow returns
    within(wf.assign_role(system.clone(), 7, 1, Some(1)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(visible(&db, "7").await, [1]);
    assert_eq!(role_of(&loaf, 7).await.as_deref(), Some("readers"));

    // system-only: a user's signed context is refused, without retries
    let mut as_user = PartonContext::user(UserRef {
        id: 7,
        user_name: "ann".into(),
        email: None,
        role_id: None,
    });
    as_user.override_ = false;
    let user_ctx = temporalize.sign(&as_user, Some("www.example"));
    let refused = within(wf.grant(
        user_ctx,
        Changes {
            touch: vec!["item:2#viewer@user:7".into()],
            delete: vec![],
        },
    ))
    .await
    .unwrap()
    .unwrap_err();
    assert!(
        format!("{refused:?}").contains("Parton.Forbidden"),
        "{refused:?}"
    );
    assert_eq!(visible(&db, "7").await, [1]);

    // one role per site: taking it away removes access at once
    within(wf.assign_role(system.clone(), 7, 1, None))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(visible(&db, "7").await, Vec::<i32>::new());
    assert_eq!(role_of(&loaf, 7).await.as_deref(), Some("guests"));

    // provisioning by subject is idempotent and updates the profile
    let provision = |email: &str| ProvisionInput {
        context: system.clone(),
        subject: "kc-123".into(),
        user_name: "kim".into(),
        email: Some(email.into()),
        first_name: None,
        last_name: None,
        activity_queue: None,
    };
    let first = within(wf.provision_user(provision("a@example")))
        .await
        .unwrap()
        .unwrap();
    let second = within(wf.provision_user(provision("b@example")))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first, second);
    let row = db
        .query_one_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT email FROM users WHERE id = $1",
            [(first as i32).into()],
        ))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.try_get::<Option<String>>("", "email")
            .unwrap()
            .as_deref(),
        Some("b@example")
    );

    // a new subject with a user name another user has fails at once (not
    // retried for ever), and creates nothing
    let taken = ProvisionInput {
        subject: "kc-789".into(),
        ..provision("c@example")
    };
    let refused = tokio::time::timeout(Duration::from_secs(20), wf.provision_user(taken))
        .await
        .expect("a taken user name must fail, not retry")
        .unwrap_err();
    eprintln!("taken user name refused: {refused}");
    let n = db
        .query_one_raw(Statement::from_string(
            DbBackend::Postgres,
            "SELECT count(*)::int AS n FROM users WHERE subject = 'kc-789'",
        ))
        .await
        .unwrap()
        .unwrap()
        .try_get::<i32>("", "n")
        .unwrap();
    assert_eq!(n, 0);

    // OAUTH_LOGIN provisions and records the parton user id
    let login = AuthUser {
        subject: "kc-456".into(),
        name: None,
        email: Some("lee@example".into()),
        username: Some("lee".into()),
        roles: vec![],
        expires_at: None,
        source: Default::default(),
        claims: json!({"sub": "kc-456"}),
    };
    let after = within(loaf.execute(OAUTH_LOGIN, login, ()))
        .await
        .unwrap()
        .unwrap();
    assert!(
        after.claims[PARTON_USER_ID_CLAIM].as_i64().is_some(),
        "{:?}",
        after.claims
    );
    assert_ne!(after.claims[PARTON_USER_ID_CLAIM], Value::from(first));
}

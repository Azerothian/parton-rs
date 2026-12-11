//! Against Temporal, Postgres and SpiceDB (`test-support/spicedb-stack.sh -p
//! parton-workflows`). Reads `DATABASE_URL`, `SPICEDB_ENDPOINT`,
//! `SPICEDB_PRESHARED_KEY`, `TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE`;
//! skipped without them.

use std::sync::Arc;
use std::time::Duration;

use parton_axum_oauth::{AuthContext, AuthUser, OAUTH_LOGIN};
use parton_core::{ContextRequest, PartonContext, UserRef};
use parton_data::DataSlice;
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use parton_spicedb::{
    AuthzSchema, Command, Definition, MaterializerSlice, PartonAuthzSlice, RlsPolicies,
    SpiceDbRoles, SpiceDbSlice, TablePolicy, Update, SPICEDB_SCHEMA,
};
use parton_temporal::{QueueSet, TemporalSlice};
use parton_temporalize::TemporalizeSlice;
use parton_workflows::{
    link_subject, Changes, EmailLinking, LinkError, ProvisionInput, Workflows, WorkflowsSlice,
    PARTON_USER_ID_CLAIM,
};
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
        )
        // parton-items' site: an admin by a direct relationship holds no
        // role row
        .definition(
            Definition::new("site")
                .relation("admin", &["user", "site_role#member", "role#member"])
                .permission("manage", &["admin"]),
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
        // logins link to existing users by verified email
        .slice(WorkflowsSlice::new().link_verified_email(EmailLinking::default()))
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
        email_verified: true,
        link: None,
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
        auth_time: None,
        acr: None,
        source: Default::default(),
        claims: json!({"sub": "kc-456"}),
    };
    let after = within(loaf.execute(OAUTH_LOGIN, login, AuthContext::detached()))
        .await
        .unwrap()
        .unwrap();
    assert!(
        after.claims[PARTON_USER_ID_CLAIM].as_i64().is_some(),
        "{:?}",
        after.claims
    );
    assert_ne!(after.claims[PARTON_USER_ID_CLAIM], Value::from(first));

    // linking a new subject to an existing user by verified email: the
    // existing users (no subject: migrated or made with a local password)
    let user = |name: &str, email: &str, disabled: bool, subject: Option<&str>| {
        let db = db.clone();
        let (name, email, subject) = (
            name.to_string(),
            email.to_string(),
            subject.map(str::to_string),
        );
        async move {
            db.query_one_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                "INSERT INTO users (user_name, email, disabled, subject) VALUES ($1, $2, $3, $4) RETURNING id",
                [name.into(), email.into(), disabled.into(), subject.into()],
            ))
            .await
            .unwrap()
            .unwrap()
            .try_get::<i32>("", "id")
            .unwrap() as i64
        }
    };
    let subject_of = |id: i64| {
        let db = db.clone();
        async move {
            db.query_one_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                "SELECT subject FROM users WHERE id = $1",
                [(id as i32).into()],
            ))
            .await
            .unwrap()
            .unwrap()
            .try_get::<Option<String>>("", "subject")
            .unwrap()
        }
    };
    let users_with_subject = |subject: &str| {
        let db = db.clone();
        let subject = subject.to_string();
        async move {
            db.query_one_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                "SELECT count(*)::int AS n FROM users WHERE subject = $1",
                [subject.into()],
            ))
            .await
            .unwrap()
            .unwrap()
            .try_get::<i32>("", "n")
            .unwrap()
        }
    };
    let link = |subject: &str, email: &str, verified: bool, policy: EmailLinking| ProvisionInput {
        context: system.clone(),
        subject: subject.into(),
        user_name: format!("sso-{subject}"),
        email: Some(email.into()),
        first_name: None,
        last_name: None,
        activity_queue: None,
        email_verified: verified,
        link: Some(policy),
    };
    // a refusal is final (not retried) and says nothing of why
    let refused = |input: ProvisionInput| {
        let wf = &wf;
        async move {
            let subject = input.subject.clone();
            let e = tokio::time::timeout(Duration::from_secs(20), wf.provision_user(input))
                .await
                .expect("a refused link must fail, not retry")
                .unwrap_err()
                .to_string();
            for why in [
                "verif",
                "disabled",
                "password",
                "more than one",
                "linked",
                "role",
                "excluded",
            ] {
                assert!(!e.contains(why), "{subject}: the refusal says why: {e}");
            }
        }
    };
    sql(
        &db,
        "CREATE TABLE user_passwords (user_id int PRIMARY KEY, hash text NOT NULL)",
    )
    .await;
    let migrated = user("mig-1", " Mig.One@Example ", false, None).await;
    let unverified = user("mig-2", "mig2@example", false, None).await;
    user("mig-3a", "dup@example", false, None).await;
    user("mig-3b", "DUP@example", false, None).await;
    let disabled = user("mig-4", "dis@example", true, None).await;
    let with_pw = user("mig-5", "pw@example", false, None).await;
    sql(
        &db,
        &format!("INSERT INTO user_passwords VALUES ({with_pw}, 'x')"),
    )
    .await;
    let other = user("mig-6", "six@example", false, Some("kc-other")).await;
    // verified, one user (trimmed, any case): linked, same id
    let id = within(wf.provision_user(link(
        "kc-l1",
        "MIG.one@example",
        true,
        EmailLinking::default(),
    )))
    .await
    .unwrap()
    .unwrap();
    assert_eq!(id, migrated, "a verified email links the existing user");
    assert_eq!(subject_of(migrated).await.as_deref(), Some("kc-l1"));
    // and the next login finds it by subject
    let again = within(wf.provision_user(link(
        "kc-l1",
        "mig.one@example",
        true,
        EmailLinking::default(),
    )))
    .await
    .unwrap()
    .unwrap();
    assert_eq!(again, migrated);
    // unverified: refused, nothing linked or made
    refused(link(
        "kc-l2",
        "mig2@example",
        false,
        EmailLinking::default(),
    ))
    .await;
    assert_eq!(subject_of(unverified).await, None);
    assert_eq!(users_with_subject("kc-l2").await, 0);
    // ambiguous (two users, by case): refused
    refused(link("kc-l3", "dup@example", true, EmailLinking::default())).await;
    assert_eq!(users_with_subject("kc-l3").await, 0);
    // disabled: refused
    refused(link("kc-l4", "dis@example", true, EmailLinking::default())).await;
    assert_eq!(subject_of(disabled).await, None);
    // a local password: refused unless the policy allows it
    refused(link("kc-l5", "pw@example", true, EmailLinking::default())).await;
    assert_eq!(subject_of(with_pw).await, None);
    let id = within(wf.provision_user(link(
        "kc-l5",
        "pw@example",
        true,
        EmailLinking::default().with_password(true),
    )))
    .await
    .unwrap()
    .unwrap();
    assert_eq!(id, with_pw);
    // already another subject's: refused
    refused(link("kc-l6", "six@example", true, EmailLinking::default())).await;
    assert_eq!(subject_of(other).await.as_deref(), Some("kc-other"));
    // a privileged account (by default a holder of `admin`, as its own
    // role or as a membership row on any site): never linked
    // automatically, nothing changed; an admin links it explicitly
    sql(
        &db,
        // explicit ids: rows made earlier with theirs leave the sequences behind
        "INSERT INTO roles (id, name, enabled) SELECT (SELECT coalesce(max(id), 0) + 1 FROM roles), 'admin', true \
           WHERE NOT EXISTS (SELECT 1 FROM roles WHERE name = 'admin'); \
         INSERT INTO roles (id, name, enabled) SELECT (SELECT coalesce(max(id), 0) + 1 FROM roles), 'editor', true \
           WHERE NOT EXISTS (SELECT 1 FROM roles WHERE name = 'editor')",
    )
    .await;
    let admin_own = user("adm-10", "adm10@example", false, None).await;
    sql(
        &db,
        &format!("UPDATE users SET role_id = (SELECT id FROM roles WHERE name = 'admin') WHERE id = {admin_own}"),
    )
    .await;
    refused(link(
        "kc-a10",
        "adm10@example",
        true,
        EmailLinking::default(),
    ))
    .await;
    assert_eq!(
        subject_of(admin_own).await,
        None,
        "an admin is not auto-linked"
    );
    assert_eq!(users_with_subject("kc-a10").await, 0, "and no user made");
    sql(
        &db,
        "CREATE TABLE IF NOT EXISTS user_site_roles (user_id int NOT NULL, site_id int NOT NULL, \
         site_role_id int NOT NULL, PRIMARY KEY (user_id, site_id)); \
         INSERT INTO sites (id, name, is_default, doc) \
           SELECT (SELECT coalesce(max(id), 0) + 1 FROM sites), 'link-site', false, '{}'; \
         INSERT INTO site_roles (id, site_id, role_id, is_default, doc) \
           SELECT (SELECT coalesce(max(id), 0) FROM site_roles) + row_number() OVER (), s.id, r.id, false, '{}' \
           FROM sites s, roles r WHERE s.name = 'link-site' AND r.name IN ('admin', 'editor')",
    )
    .await;
    let member_of = |id: i64, role: &str| {
        format!(
            "INSERT INTO user_site_roles (user_id, site_id, site_role_id) \
             SELECT {id}, sr.site_id, sr.id FROM site_roles sr JOIN sites s ON s.id = sr.site_id \
             JOIN roles r ON r.id = sr.role_id WHERE s.name = 'link-site' AND r.name = '{role}'"
        )
    };
    let admin_row = user("adm-11", "adm11@example", false, None).await;
    sql(&db, &member_of(admin_row, "admin")).await;
    refused(link(
        "kc-a11",
        "adm11@example",
        true,
        EmailLinking::default(),
    ))
    .await;
    assert_eq!(
        subject_of(admin_row).await,
        None,
        "an admin by membership row"
    );
    // another role is linked as before; the list is the app's
    let editor = user("adm-12", "adm12@example", false, None).await;
    sql(&db, &member_of(editor, "editor")).await;
    let id = within(wf.provision_user(link(
        "kc-a12",
        "adm12@example",
        true,
        EmailLinking::default(),
    )))
    .await
    .unwrap()
    .unwrap();
    assert_eq!(id, editor);
    let editor2 = user("adm-13", "adm13@example", false, None).await;
    sql(&db, &member_of(editor2, "editor")).await;
    refused(link(
        "kc-a13",
        "adm13@example",
        true,
        EmailLinking::default().exclude_roles(["editor"]),
    ))
    .await;
    assert_eq!(subject_of(editor2).await, None);
    // a site admin by a direct SpiceDB relationship (no role row, as the
    // admin `grant` mutation writes it): refused too, unless the app says
    let authz = loaf.get::<SpiceDbSlice>().unwrap().authz().unwrap();
    let site_admin = user("adm-15", "adm15@example", false, None).await;
    let direct = format!("site:1#admin@user:{site_admin}");
    authz
        .write(&[Update::Touch(direct.parse().unwrap())])
        .await
        .unwrap();
    refused(link(
        "kc-a15",
        "adm15@example",
        true,
        EmailLinking::default(),
    ))
    .await;
    assert_eq!(subject_of(site_admin).await, None, "a direct site admin");
    assert_eq!(users_with_subject("kc-a15").await, 0);
    let id = within(wf.provision_user(link(
        "kc-a15",
        "adm15@example",
        true,
        EmailLinking::default().exclude_site_managers(false),
    )))
    .await
    .unwrap()
    .unwrap();
    assert_eq!(id, site_admin, "the app may link site managers");
    authz
        .write(&[Update::Delete(direct.parse().unwrap())])
        .await
        .unwrap();
    // the explicit link: the admin's account takes the subject; its next
    // login finds it by subject
    link_subject(&db, admin_own as i32, " kc-a10 ")
        .await
        .unwrap();
    assert_eq!(subject_of(admin_own).await.as_deref(), Some("kc-a10"));
    let again = within(wf.provision_user(link(
        "kc-a10",
        "adm10@example",
        true,
        EmailLinking::default(),
    )))
    .await
    .unwrap()
    .unwrap();
    assert_eq!(again, admin_own, "the linked admin signs in as themself");
    // and its refusals: linked already, a subject another user has, no
    // such user, an empty subject; nothing changed by any
    assert_eq!(
        link_subject(&db, admin_own as i32, "kc-other-2").await,
        Err(LinkError::Linked)
    );
    assert_eq!(
        link_subject(&db, admin_row as i32, "kc-other").await,
        Err(LinkError::SubjectTaken)
    );
    assert_eq!(
        link_subject(&db, i32::MAX, "kc-a14").await,
        Err(LinkError::NoUser)
    );
    assert_eq!(
        link_subject(&db, admin_row as i32, "  ").await,
        Err(LinkError::Invalid)
    );
    assert_eq!(subject_of(admin_own).await.as_deref(), Some("kc-a10"));
    assert_eq!(subject_of(admin_row).await, None);
    // no user has the email: a new user
    let fresh =
        within(wf.provision_user(link("kc-l7", "new@example", true, EmailLinking::default())))
            .await
            .unwrap()
            .unwrap();
    assert!(![migrated, unverified, disabled, with_pw, other].contains(&fresh));
    // never by user name alone: an existing user name with another email
    // is the user-name conflict, not a link
    let by_name = ProvisionInput {
        user_name: "mig-2".into(),
        ..link("kc-l8", "elsewhere@example", true, EmailLinking::default())
    };
    tokio::time::timeout(Duration::from_secs(20), wf.provision_user(by_name))
        .await
        .expect("a taken user name must fail")
        .unwrap_err();
    assert_eq!(subject_of(unverified).await, None);
    assert_eq!(users_with_subject("kc-l8").await, 0);
    // OAUTH_LOGIN links with the slice's policy and the provider's claim
    let mig9 = user("mig-9", "nine@example", false, None).await;
    let login = AuthUser {
        subject: "kc-l9".into(),
        name: None,
        email: Some("nine@example".into()),
        username: Some("nine".into()),
        roles: vec![],
        expires_at: None,
        auth_time: None,
        acr: None,
        source: Default::default(),
        claims: json!({"sub": "kc-l9", "email_verified": true}),
    };
    let after = within(loaf.execute(OAUTH_LOGIN, login, AuthContext::detached()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after.claims[PARTON_USER_ID_CLAIM], Value::from(mig9));
    let mig10 = user("mig-10", "ten@example", false, None).await;
    let login = AuthUser {
        subject: "kc-l10".into(),
        name: None,
        email: Some("ten@example".into()),
        username: Some("ten".into()),
        roles: vec![],
        expires_at: None,
        auth_time: None,
        acr: None,
        source: Default::default(),
        claims: json!({"sub": "kc-l10", "email_verified": false}),
    };
    assert!(
        within(loaf.execute(OAUTH_LOGIN, login, AuthContext::detached()))
            .await
            .unwrap()
            .is_err()
    );
    assert_eq!(subject_of(mig10).await, None);

    // with PARTON_RECORD_HISTORIES: one syncStructure (no other step runs
    // it), then every history for tests/replay.rs
    if std::env::var(parton_temporal::replay::RECORD_ENV).is_ok() {
        sql(
            &db,
            "ALTER TABLE items ADD COLUMN IF NOT EXISTS parent_id int",
        )
        .await;
        sql(&db, "UPDATE items SET parent_id = 1 WHERE id = 2").await;
        let wid = wf
            .start_sync_structure(
                system.clone(),
                parton_spicedb::StructureSpec::item_parent(),
                2,
            )
            .await
            .unwrap();
        let client = TemporalSlice::client_from_loaf(&loaf).unwrap();
        within(
            client
                .get_workflow_handle::<temporalio_client::UntypedWorkflow>(wid)
                .get_result(temporalio_client::WorkflowGetResultOptions::default()),
        )
        .await
        .unwrap()
        .unwrap();
        parton_temporal::replay::record_from_env(
            &client,
            &[&parton_temporal::workflow_queue(&loaf)],
        )
        .await
        .unwrap();
    }
}

//! The authorization file against Postgres and SpiceDB
//! (`test-support/spicedb-stack.sh -p parton-authz --test stack`); skipped
//! without `DATABASE_URL` (Postgres) and `SPICEDB_*`.
//!
//! One test, in steps (the database and SpiceDB are shared): a dry run
//! changes nothing; apply; re-apply is a no-op; relationships the file does
//! not own are never touched; a removed grant is revoked; copies follow
//! their rows at run time (writes through GraphQL and plain SQL, synced by
//! the slice's follower); every user's RLS view of `locations` and `documents` (a
//! foreign key, a condition per permission, and a two-hop resource through
//! a materialized arrow) agrees with SpiceDB plus the condition; and the
//! checks that need the app name their place in the file.

use std::sync::Arc;
use std::time::Duration;

use gqlize::engine::Engine;
use gqlize::exec::{Executor, Request as GqlRequest};
use gqlize::ormize::describe;
use gqlize::Models;
use parton_authz::{AuthzFile, AuthzFileSlice};
use parton_cli::{CliOutcome, CliSlice};
use parton_core::PartonContext;
use parton_data::{DataSlice, DATA_MODELS};
use parton_sea_orm::{ConnectOptions, SchemaMode, SeaOrmSlice, DB_SCHEMA};
use parton_spicedb::{
    function_schema, model_schema, Authz, AuthzSchema, Consistency, MaterializerSlice, Object,
    PartonAuthzSlice, Rel, RelationCopy, RoleMembership, RoleMembershipSlice, RowRoles,
    SpiceDbRoles, SpiceDbSlice, Subject, Update, AUTHZ_FUNCTIONS, SPICEDB_SCHEMA,
};
use sandwich::{slice, Error, Jam, Loaf};
use sea_orm::{
    ConnectionTrait, DatabaseConnection, DbBackend, SchemaBuilder, Statement, TransactionTrait,
};

mod client {
    use sea_orm::entity::prelude::*;
    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "clients")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub name: String,
    }
    impl ActiveModelBehavior for ActiveModel {}
}

mod location {
    use sea_orm::entity::prelude::*;
    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "locations")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub client_id: i32,
        pub state: String,
    }
    impl ActiveModelBehavior for ActiveModel {}
}

mod document {
    use sea_orm::entity::prelude::*;
    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "documents")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub location_id: i32,
        pub published: bool,
        pub processed: bool,
    }
    impl ActiveModelBehavior for ActiveModel {}
}

mod user_client {
    use sea_orm::entity::prelude::*;
    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "user_clients")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub user_id: i32,
        pub client_id: i32,
    }
    impl ActiveModelBehavior for ActiveModel {}
}

/// The app: its tables, models and the model definitions.
struct App;

#[slice(name = "test-app", depends(DataSlice))]
impl App {
    #[on(DB_SCHEMA)]
    async fn tables(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
        Ok(b.register(client::Entity)
            .register(location::Entity)
            .register(document::Entity)
            .register(user_client::Entity))
    }

    #[on(DATA_MODELS)]
    async fn models(self: Arc<Self>, m: Models) -> Result<Models, Error> {
        Ok(m.model(describe::<client::Entity>("Client"))
            .model(describe::<location::Entity>("Location"))
            .model(describe::<document::Entity>("Document"))
            .model(describe::<user_client::Entity>("UserClient")))
    }

    #[on(SPICEDB_SCHEMA)]
    async fn schema(self: Arc<Self>, s: AuthzSchema) -> Result<AuthzSchema, Error> {
        Ok(function_schema(model_schema(s)))
    }

    /// The named functions a role can be granted (as parton-temporalize
    /// answers for its functions).
    #[on(AUTHZ_FUNCTIONS)]
    async fn functions(self: Arc<Self>, mut f: Vec<String>) -> Result<Vec<String>, Error> {
        f.extend(["notes.archive".to_string(), "notes.restore".to_string()]);
        Ok(f)
    }
}

const FILE: &str = r#"
sites:
  main: { default: true, hostnames: [www.example] }
roles:
  admin:
    models: { "*": [query, mutate] }
    functions: ["*"]
  client:
    models: { Client: [query], Location: [query], Document: [query] }
    functions: [notes.archive]
    fields: { Location.state: [readonly], User.email: [hide] }
    items: [{ path: /portal/**, grant: [viewer] }]
  public:
    models: { Site: [query] }
    items: [{ path: /login, grant: [viewer] }]
site_roles:
  - { site: main, role: public, default: true }
  - { site: main, role: client }
  - { site: main, role: admin }
definitions:
  platform:
    relations: { staff: ["role#member"], staff_role: ["site_role#member"] }
    permissions:
      team: [staff, staff_role]
  client:
    relations: { platform: [platform], member: [user] }
    permissions:
      staff: ["platform->team"]
      view: [staff]
      view_published: [member, view]
      edit: [staff]
  location:
    relations: { client: [client] }
    permissions:
      view: ["client->view"]
      view_published: ["client->view_published"]
      edit: ["client->edit"]
  item:
    relations: { viewer: ["site_role#member", "user", "user:*"] }
    permissions: { view: [viewer] }
relationships:
  - platform:main#staff@role:admin#member
  - platform:main#staff_role@site_role:main/admin#member
materialize:
  platform: [team]
copies:
  - { table: user_clients, resource: client, column: client_id, relation: member, subject: user, subject_column: user_id }
  - { table: clients, resource: client, relation: platform, subject: platform, subject_id: main }
  - { table: locations, resource: location, relation: client, subject: client, subject_column: client_id }
  - { table: user_site_roles, resource: site_role, column: site_role_id, relation: member, subject: user, subject_column: user_id }
policies:
  clients:
    resource: client
    select: [view_published]
    update: [edit]
  locations:
    resource: client
    foreign_key: client_id
    select: [view, { permission: view_published, when: "state <> 'Hidden'" }]
    insert: [edit]
    update: [edit]
    delete: [edit]
  documents:
    resource: location
    foreign_key: location_id
    select: [view, { permission: view_published, when: "published AND processed" }]
    insert: [edit]
    update: [edit]
    delete: [edit]
  user_clients:
    resource: client
    foreign_key: client_id
    select: [edit]
  items:
    resource: item
    select: [view]
"#;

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

/// The ids of `table` `user` sees as the request role.
async fn visible(db: &DatabaseConnection, table: &str, user: &str) -> Vec<i32> {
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
            format!("SELECT id FROM {table} ORDER BY id"),
        ))
        .await
        .unwrap();
    txn.rollback().await.unwrap();
    rows.iter()
        .map(|r| r.try_get::<i32>("", "id").unwrap())
        .collect()
}

/// As `user`: run `q`; `Err` when a policy refuses it.
async fn run_as(db: &DatabaseConnection, user: &str, q: &str) -> Result<u64, String> {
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
    let r = txn.execute_unprepared(q).await;
    txn.rollback().await.ok();
    r.map(|r| r.rows_affected()).map_err(|e| e.to_string())
}

async fn eventually<F, Fut>(what: &str, mut f: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while tokio::time::Instant::now() < deadline {
        if f().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("timed out waiting for: {what}");
}

async fn can(authz: &Authz, ty: &str, id: i32, perm: &str, user: &str) -> bool {
    authz
        .check(
            &Object::new(ty, id),
            perm,
            &Subject::user(user),
            Consistency::Full,
        )
        .await
        .unwrap()
}

/// The rows SpiceDB plus the condition give `user`.
async fn expected(db: &DatabaseConnection, authz: &Authz, user: &str) -> (Vec<i32>, Vec<i32>) {
    let rows = |q: &str| {
        let q = q.to_string();
        async move {
            db.query_all_raw(Statement::from_string(DbBackend::Postgres, q))
                .await
                .unwrap()
        }
    };
    let mut locations = Vec::new();
    for r in rows("SELECT id, client_id, state FROM locations ORDER BY id").await {
        let (id, client, state): (i32, i32, String) = (
            r.try_get("", "id").unwrap(),
            r.try_get("", "client_id").unwrap(),
            r.try_get("", "state").unwrap(),
        );
        if can(authz, "client", client, "view", user).await
            || (can(authz, "client", client, "view_published", user).await && state != "Hidden")
        {
            locations.push(id);
        }
    }
    let mut documents = Vec::new();
    for r in rows("SELECT id, location_id, published, processed FROM documents ORDER BY id").await {
        let (id, loc, published, processed): (i32, i32, bool, bool) = (
            r.try_get("", "id").unwrap(),
            r.try_get("", "location_id").unwrap(),
            r.try_get("", "published").unwrap(),
            r.try_get("", "processed").unwrap(),
        );
        if can(authz, "location", loc, "view", user).await
            || (can(authz, "location", loc, "view_published", user).await && published && processed)
        {
            documents.push(id);
        }
    }
    (locations, documents)
}

async fn agrees(db: &DatabaseConnection, authz: &Authz, users: &[&str]) {
    for u in users {
        let (l, d) = expected(db, authz, u).await;
        assert_eq!(visible(db, "locations", u).await, l, "user {u}: locations");
        assert_eq!(visible(db, "documents", u).await, d, "user {u}: documents");
    }
}

async fn exists(authz: &Authz, rel: &str) -> bool {
    let r: Rel = rel.parse().unwrap();
    let (rels, _) = authz
        .read(
            &parton_spicedb::Filter::resource(&r.resource).relation(r.relation.clone()),
            Consistency::Full,
        )
        .await
        .unwrap();
    rels.contains(&r)
}

async fn id_of(db: &DatabaseConnection, q: &str) -> i32 {
    db.query_one_raw(Statement::from_string(DbBackend::Postgres, q))
        .await
        .unwrap()
        .unwrap_or_else(|| panic!("no row: {q}"))
        .try_get("", "id")
        .unwrap()
}

fn connect(url: &str, mode: SchemaMode) -> SeaOrmSlice {
    let mut opts = ConnectOptions::new(url.to_string());
    opts.max_connections(4).sqlx_logging(false);
    SeaOrmSlice::new(opts).schema_mode(mode)
}

fn apply_slice(file: &str, on_start: bool) -> AuthzFileSlice {
    AuthzFileSlice::new(AuthzFile::from_yaml(file).unwrap()).on_start(on_start)
}

async fn apply(loaf: &Loaf, file: &str, dry_run: bool) -> Result<parton_authz::Report, Error> {
    // the same slice applies another version of the file: the ledger
    // (source `authz`) carries over
    let f = AuthzFile::from_yaml(file).map_err(Error::handler)?;
    AuthzFileSlice::new(f).apply(loaf, dry_run).await
}

#[tokio::test(flavor = "multi_thread")]
async fn the_file_applies_idempotently_and_rls_follows_it() {
    let Some((url, endpoint, key)) = env() else {
        return;
    };
    let file = AuthzFile::from_yaml(FILE).unwrap();
    let (loaf, report) = Jam::new("authz-stack")
        .slice(connect(&url, SchemaMode::Apply))
        .slice(DataSlice::new().role_resolver(Arc::new(SpiceDbRoles::new().fully_consistent())))
        .slice(SpiceDbSlice::new(endpoint.clone(), key.clone()))
        .slice(PartonAuthzSlice)
        .slice(App)
        // role membership owned by rows (user_site_roles and its copy)
        .slice(RoleMembershipSlice::default())
        .slice(
            file.materialize(MaterializerSlice::new())
                .lease(Duration::from_secs(3))
                .provisional_ttl(Duration::from_secs(5)),
        )
        // applied by hand below (the tables need rows first)
        .slice(apply_slice(FILE, false))
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.initialize().await.unwrap();
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let authz = loaf.get::<SpiceDbSlice>().unwrap().authz().unwrap();

    // the row-owned role membership table
    for q in RoleMembership::default().ddl() {
        sql(&db, &q).await;
    }
    // the app's rows; items as a plain table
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
    sql(&db, "INSERT INTO clients VALUES (1, 'acme'), (2, 'globex')").await;
    sql(
        &db,
        "INSERT INTO locations VALUES (10, 1, 'Visible'), (11, 1, 'Hidden'), (20, 2, 'Visible')",
    )
    .await;
    sql(&db, "INSERT INTO documents VALUES (100, 10, true, true), (101, 10, false, true), (102, 11, true, true), (103, 10, true, false), (200, 20, true, true)").await;
    sql(
        &db,
        "INSERT INTO user_clients (user_id, client_id) VALUES (7, 1), (9, 2)",
    )
    .await;

    // relationships the file does not own: written by others, never touched
    let unowned = [
        "model:Client#query@role:999#member",
        "item:3#viewer@user:77",
    ];
    authz
        .write(&unowned.map(|r| Update::Touch(r.parse().unwrap())))
        .await
        .unwrap();

    // a dry run reports and changes nothing
    let dry = apply(&loaf, FILE, true).await.unwrap();
    assert!(dry.dry_run && !dry.is_noop());
    let text = dry.to_string();
    for want in [
        "+ role admin",
        "+ site role main/public (default)",
        "~ site main",
        "+ model:Client#query@role:new(client)#member",
        "+ platform:main#staff@role:new(admin)#member",
        "+ client:1#member@user:7 (copy client#member@user)",
        "~ row policies",
    ] {
        assert!(text.contains(want), "`{want}` not in:\n{text}");
    }
    assert_eq!(
        id_of(&db, "SELECT count(*)::int AS id FROM roles").await,
        0,
        "the dry run wrote roles"
    );
    assert!(!exists(&authz, "client:1#member@user:7").await);

    // apply
    let first = apply(&loaf, FILE, false).await.unwrap();
    assert!(!first.is_noop());
    println!("{first}");
    let admin = id_of(&db, "SELECT id FROM roles WHERE name = 'admin'").await;
    let client = id_of(&db, "SELECT id FROM roles WHERE name = 'client'").await;
    let sr_client = id_of(
        &db,
        &format!("SELECT id FROM site_roles WHERE role_id = {client}"),
    )
    .await;
    for r in [
        format!("model:Location#query@role:{client}#member"),
        format!("model:UserClient#mutate@role:{admin}#member"),
        // function grants: by name, and `*` for every function
        format!("function:notes/archive#call@role:{client}#member"),
        format!("function:notes/archive#call@role:{admin}#member"),
        format!("function:notes/restore#call@role:{admin}#member"),
        format!("model_field:User/email#hide@role:{client}#member"),
        format!("item:2#viewer@site_role:{sr_client}#member"),
        // the default (anonymous) role's pages are everyone's
        "item:4#viewer@user:*".into(),
        format!("platform:main#staff@role:{admin}#member"),
        "client:1#member@user:7".into(),
        "client:2#platform@platform:main".into(),
        "location:11#client@client:1".into(),
    ] {
        assert!(exists(&authz, &r).await, "{r} missing");
    }
    // `"*": [query, mutate]` reads the system models but never writes them
    for m in parton_data::SYSTEM_MODELS {
        let q = format!("model:{m}#query@role:{admin}#member");
        assert!(exists(&authz, &q).await, "{q} missing");
        let w = format!("model:{m}#mutate@role:{admin}#member");
        assert!(!exists(&authz, &w).await, "{w} written");
    }
    // the anonymous default
    assert_eq!(
        id_of(&db, "SELECT role_id AS id FROM site_roles WHERE is_default").await,
        id_of(&db, "SELECT id FROM roles WHERE name = 'public'").await
    );

    // re-apply: nothing to do
    let again = apply(&loaf, FILE, false).await.unwrap();
    assert!(again.is_noop(), "re-apply changed:\n{again}");
    assert!(apply(&loaf, FILE, true).await.unwrap().is_noop());

    // the users: 8 is admin (staff), 7 a member of client 1, 9 of client 2,
    // 10 nobody
    authz
        .write(&[Update::Touch(
            format!("role:{admin}#member@user:8").parse().unwrap(),
        )])
        .await
        .unwrap();
    loaf.ready().await.unwrap();
    eventually("staff see every location", || async {
        visible(&db, "locations", "8").await == [10, 11, 20]
    })
    .await;
    eventually("members see their client's", || async {
        visible(&db, "locations", "7").await == [10]
    })
    .await;
    eventually("anonymous callers see the default role's pages", || async {
        visible(&db, "items", "").await == [4]
    })
    .await;
    // a member: published and processed documents of their visible client's
    // locations, through location->client (materialized arrow)
    assert_eq!(visible(&db, "documents", "7").await, [100, 102]);
    assert_eq!(
        visible(&db, "documents", "8").await,
        [100, 101, 102, 103, 200]
    );
    assert_eq!(visible(&db, "locations", "9").await, [20]);
    assert_eq!(visible(&db, "documents", "9").await, [200]);
    assert!(visible(&db, "locations", "10").await.is_empty());
    assert!(visible(&db, "documents", "10").await.is_empty());
    assert_eq!(visible(&db, "clients", "7").await, [1]);
    let users = ["7", "8", "9", "10"];
    agrees(&db, &authz, &users).await;

    // the foreign key gates inserts and updates too
    assert!(
        run_as(&db, "7", "INSERT INTO locations VALUES (12, 1, 'Visible')")
            .await
            .is_err()
    );
    assert!(
        run_as(&db, "8", "INSERT INTO locations VALUES (12, 1, 'Visible')")
            .await
            .is_ok()
    );
    assert_eq!(
        run_as(&db, "7", "UPDATE locations SET state = 'x'").await,
        Ok(0)
    );
    assert_eq!(
        run_as(&db, "8", "UPDATE locations SET state = state").await,
        Ok(3)
    );
    // a model table without row grants follows the role's model grants
    assert!(
        visible(&db, "roles", "7").await.is_empty(),
        "no role in context"
    );

    // copies follow their rows at run time: a membership added, then one
    // removed, through GraphQL (the slice's follower syncs what the copy
    // triggers queued; nobody calls a sync)
    let copy = RelationCopy::new(
        "user_clients",
        "client_id",
        "client",
        "member",
        "user",
        "user_id",
    );
    let registry = Arc::new(
        parton_data::models(&loaf)
            .await
            .unwrap()
            .registry()
            .unwrap(),
    );
    let schema = gqlize::try_build(
        &registry,
        &parton_data::with_current_user(gqlize::SchemaOptions::default()),
    )
    .unwrap();
    let gql = Executor::new(schema, Arc::new(Engine::new(registry, db.clone())));
    let mutate = |q: &'static str| {
        let gql = &gql;
        async move {
            let out = gql
                .execute(GqlRequest::new(q).context(PartonContext::system().to_json()))
                .await
                .to_json();
            assert!(out.get("errors").is_none(), "{q}: {out}");
            out
        }
    };
    mutate("mutation { models { UserClient(create: [{ userId: 10, clientId: 2 }]) { id } } }")
        .await;
    eventually("SpiceDB follows the new row", || async {
        exists(&authz, "client:2#member@user:10").await
    })
    .await;
    eventually("RLS follows the new row", || async {
        visible(&db, "locations", "10").await == [20]
    })
    .await;
    mutate("mutation { models { UserClient(delete: [{ userId: { eq: 9 } }]) { id } } }").await;
    eventually("SpiceDB follows the removed row", || async {
        !exists(&authz, "client:2#member@user:9").await
    })
    .await;
    eventually("RLS follows the removed row", || async {
        visible(&db, "locations", "9").await.is_empty()
    })
    .await;
    // an update that moves a membership: the old client and the new one
    mutate("mutation { models { UserClient(update: [{ where: { userId: { eq: 10 } }, input: { clientId: 1 } }]) { id } } }").await;
    eventually("SpiceDB follows the moved row", || async {
        exists(&authz, "client:1#member@user:10").await
            && !exists(&authz, "client:2#member@user:10").await
    })
    .await;
    eventually("RLS follows the moved row", || async {
        visible(&db, "locations", "10").await == [10]
    })
    .await;
    // and plain SQL is followed too; a rolled-back write queues nothing
    sql(
        &db,
        "INSERT INTO user_clients (user_id, client_id) VALUES (9, 2)",
    )
    .await;
    {
        let txn = db.begin().await.unwrap();
        txn.execute_unprepared("INSERT INTO user_clients (user_id, client_id) VALUES (10, 2)")
            .await
            .unwrap();
        txn.rollback().await.unwrap();
    }
    eventually("the materializer confirms", || async {
        visible(&db, "locations", "9").await == [20]
            && visible(&db, "locations", "10").await == [10]
    })
    .await;
    eventually("the queue drains", || async {
        id_of(&db, "SELECT count(*)::int AS id FROM authz_copy_queue").await == 0
    })
    .await;
    assert!(!exists(&authz, "client:2#member@user:10").await);
    let materializer = loaf.get::<MaterializerSlice>().unwrap();
    assert!(copy
        .sync_all(&db, &authz, Some(&materializer))
        .await
        .unwrap()
        .is_empty());
    agrees(&db, &authz, &users).await;

    // a removed grant is revoked; unowned relationships are untouched
    let revoked = FILE
        .replace(
            "Client: [query], Location: [query], Document: [query]",
            "Client: [query], Location: [query]",
        )
        .replace("  - platform:main#staff@role:admin#member\n", "");
    let report = apply(&loaf, &revoked, false).await.unwrap();
    let text = report.to_string();
    assert!(
        text.contains(&format!("- model:Document#query@role:{client}#member")),
        "{text}"
    );
    assert!(
        text.contains(&format!("- platform:main#staff@role:{admin}#member")),
        "{text}"
    );
    assert!(
        !exists(
            &authz,
            &format!("model:Document#query@role:{client}#member")
        )
        .await
    );
    for r in unowned {
        assert!(exists(&authz, r).await, "{r} was touched");
    }
    eventually("staff lose the platform", || async {
        visible(&db, "locations", "8").await.is_empty()
    })
    .await;
    agrees(&db, &authz, &users).await;
    assert!(apply(&loaf, &revoked, false).await.unwrap().is_noop());
    // and back
    apply(&loaf, FILE, false).await.unwrap();
    assert!(exists(&authz, &format!("platform:main#staff@role:{admin}#member")).await);
    for r in unowned {
        assert!(exists(&authz, r).await, "{r} was touched");
    }

    // the checks that need the app name their place in the file
    let bad = FILE
        .replace("Document: [query]", "Documnet: [query]")
        .replace("User.email: [hide]", "User.mail: [hide]")
        .replace(
            "permission: view_published, when: \"state",
            "permission: view_publishd, when: \"state",
        )
        .replace("subject_column: user_id", "subject_column: person_id")
        .replace("functions: [notes.archive]", "functions: [notes.archiv]");
    let e = apply(&loaf, &bad, false).await.unwrap_err().to_string();
    for want in [
        "roles.client.models.Documnet: unknown model",
        "roles.client.functions.notes.archiv: unknown function",
        "roles.client.fields.User.mail: `User` has no field `mail`",
        "policies.locations.select: `client` has no `view_publishd`",
        "copies[0]: `user_clients` has no column `person_id`",
    ] {
        assert!(e.contains(want), "`{want}` not in {e}");
    }
    let unmaterialized = FILE.replace(
        "insert: [edit]\n    update: [edit]\n    delete: [edit]\n  documents",
        "insert: [edit]\n    update: [{ permission: staff }]\n    delete: [edit]\n  documents",
    );
    let e = apply(&loaf, &unmaterialized, true)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        e.contains(
            "policies.locations.update: the materializer does not materialize `client#staff`"
        ),
        "{e}"
    );

    // role membership owned by rows: a role given is a row (written in the
    // writer's transaction), copied to SpiceDB; the resolver reads the row
    let membership = RoleMembership::default();
    let u30 = id_of(
        &db,
        "INSERT INTO users (user_name, disabled) VALUES ('u30', false) RETURNING id",
    )
    .await;
    let u30s = u30.to_string();
    let candidates: Vec<(i64, i64)> = db
        .query_all_raw(Statement::from_string(
            DbBackend::Postgres,
            format!("SELECT id::bigint AS sr, role_id::bigint AS r FROM site_roles WHERE site_id = {main} ORDER BY id"),
        ))
        .await
        .unwrap()
        .iter()
        .map(|r| (r.try_get("", "sr").unwrap(), r.try_get("", "r").unwrap()))
        .collect();
    let role_of = |resolver: RowRoles| {
        let loaf = loaf.clone();
        let candidates = candidates.clone();
        async move {
            let user = parton_core::UserRef {
                id: u30.into(),
                user_name: "u30".into(),
                email: None,
                role_id: None,
            };
            parton_data::RoleResolver::role_for(&resolver, &loaf, &user, main.into(), &candidates)
                .await
                .unwrap()
        }
    };
    {
        let txn = db.begin().await.unwrap();
        assert!(membership
            .assign(&txn, u30.into(), main.into(), Some(sr_client.into()))
            .await
            .unwrap());
        // the same role again changes nothing
        assert!(!membership
            .assign(&txn, u30.into(), main.into(), Some(sr_client.into()))
            .await
            .unwrap());
        txn.commit().await.unwrap();
    }
    assert_eq!(
        role_of(RowRoles::default()).await,
        Some(client.into()),
        "the committed row is the role"
    );
    let member = format!("site_role:{sr_client}#member@user:{u30}");
    eventually("the copy writes the membership", || async {
        exists(&authz, &member).await
    })
    .await;
    eventually("RLS follows the membership", || async {
        visible(&db, "items", &u30s).await.contains(&2)
    })
    .await;
    // grant cannot write a row-owned relation
    let rel: Rel = member.parse().unwrap();
    assert_eq!(
        parton_spicedb::membership::refuse_membership_grant(&loaf, &rel).as_deref(),
        Some(format!("not allowed: {member}: role membership is set with assignRole").as_str())
    );
    // a removal fails closed at its commit, and stays so while SpiceDB has
    // not taken it: the copy's sync is held (its advisory lock), so SpiceDB
    // still has the membership through a rebuild and a change batch
    let hold = db.begin().await.unwrap();
    hold.execute_unprepared(&format!(
        "SELECT pg_advisory_xact_lock(hashtext('parton.copy.user_site_roles.{}'))",
        membership.copy().owns()
    ))
    .await
    .unwrap();
    {
        let txn = db.begin().await.unwrap();
        assert!(membership
            .assign(&txn, u30.into(), main.into(), None)
            .await
            .unwrap());
        txn.commit().await.unwrap();
    }
    assert!(
        !visible(&db, "items", &u30s).await.contains(&2),
        "the removal is not revoked at its commit"
    );
    assert_eq!(role_of(RowRoles::default()).await, None);
    assert!(
        exists(&authz, &member).await,
        "SpiceDB took the removal early"
    );
    materializer.rebuild(&db, &authz).await.unwrap();
    assert!(
        !visible(&db, "items", &u30s).await.contains(&2),
        "a rebuild brought the removed membership back"
    );
    // a change batch recomputing the site role sets (another user's
    // membership written straight to SpiceDB)
    let other = format!("site_role:{sr_client}#member@user:31");
    let token = authz
        .write(&[Update::Touch(other.parse().unwrap())])
        .await
        .unwrap();
    materializer
        .wait_materialized(&db, &authz, Some(&token), Duration::from_secs(30))
        .await
        .unwrap();
    assert!(
        visible(&db, "items", "31").await.contains(&2),
        "the batch was not applied"
    );
    assert!(
        !visible(&db, "items", &u30s).await.contains(&2),
        "a change batch brought the removed membership back"
    );
    assert!(
        id_of(&db, "SELECT count(*)::int AS id FROM authz_copy_pending").await > 0,
        "the removal is not pending"
    );
    // SpiceDB takes it once the sync can run: the pending removal clears
    hold.rollback().await.unwrap();
    eventually("the copy removes the membership", || async {
        !exists(&authz, &member).await && !exists(&authz, &other).await
    })
    .await;
    eventually("the pending removal clears", || async {
        id_of(&db, "SELECT count(*)::int AS id FROM authz_copy_pending").await == 0
    })
    .await;
    assert!(!visible(&db, "items", &u30s).await.contains(&2));
    // and back: the role again, visible at its commit (the copy trigger's
    // provisional row), before SpiceDB has it (the sync held again)
    let hold = db.begin().await.unwrap();
    hold.execute_unprepared(&format!(
        "SELECT pg_advisory_xact_lock(hashtext('parton.copy.user_site_roles.{}'))",
        membership.copy().owns()
    ))
    .await
    .unwrap();
    {
        let txn = db.begin().await.unwrap();
        membership
            .assign(&txn, u30.into(), main.into(), Some(sr_client.into()))
            .await
            .unwrap();
        txn.commit().await.unwrap();
    }
    assert!(
        visible(&db, "items", &u30s).await.contains(&2),
        "the role given is not visible at its commit"
    );
    assert!(!exists(&authz, &member).await, "SpiceDB took it early");
    materializer.rebuild(&db, &authz).await.unwrap();
    assert!(
        visible(&db, "items", &u30s).await.contains(&2),
        "a rebuild dropped the fresh provisional membership"
    );
    hold.rollback().await.unwrap();
    eventually("SpiceDB follows the role given back", || async {
        exists(&authz, &member).await
    })
    .await;
    eventually("RLS follows the role given back", || async {
        visible(&db, "items", &u30s).await.contains(&2)
    })
    .await;
    agrees(&db, &authz, &users).await;

    // the revoke at a removal's commit is precise: a member of clients 1
    // and 2 removed from 1 keeps 2's locations and documents while the
    // copy is held (SpiceDB still has the membership), through a rebuild
    // and a change batch
    let uc_lock = format!(
        "SELECT pg_advisory_xact_lock(hashtext('parton.copy.user_clients.{}'))",
        copy.owns()
    );
    let role_lock = format!(
        "SELECT pg_advisory_xact_lock(hashtext('parton.copy.user_site_roles.{}'))",
        membership.copy().owns()
    );
    sql(
        &db,
        "INSERT INTO user_clients (user_id, client_id) VALUES (41, 1), (41, 2)",
    )
    .await;
    eventually("SpiceDB and RLS follow 41's memberships", || async {
        exists(&authz, "client:1#member@user:41").await
            && exists(&authz, "client:2#member@user:41").await
            && visible(&db, "locations", "41").await == [10, 20]
    })
    .await;
    let token = authz
        .write(&[Update::Touch("item:3#viewer@user:78".parse().unwrap())])
        .await
        .unwrap();
    materializer
        .wait_materialized(&db, &authz, Some(&token), Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(visible(&db, "documents", "41").await, [100, 102, 200]);
    let hold = db.begin().await.unwrap();
    hold.execute_unprepared(&uc_lock).await.unwrap();
    sql(
        &db,
        "DELETE FROM user_clients WHERE user_id = 41 AND client_id = 1",
    )
    .await;
    assert_eq!(
        visible(&db, "locations", "41").await,
        [20],
        "removed from client 1: client 2's locations at the commit"
    );
    assert_eq!(visible(&db, "documents", "41").await, [200]);
    assert!(exists(&authz, "client:1#member@user:41").await);
    materializer.rebuild(&db, &authz).await.unwrap();
    assert_eq!(
        visible(&db, "locations", "41").await,
        [20],
        "after a rebuild"
    );
    let token = authz
        .write(&[Update::Touch("item:3#viewer@user:79".parse().unwrap())])
        .await
        .unwrap();
    materializer
        .wait_materialized(&db, &authz, Some(&token), Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(
        visible(&db, "locations", "41").await,
        [20],
        "after a change batch"
    );
    assert_eq!(visible(&db, "documents", "41").await, [200]);
    hold.rollback().await.unwrap();
    eventually("SpiceDB takes 41's removal", || async {
        !exists(&authz, "client:1#member@user:41").await
    })
    .await;
    eventually("41's pending removal clears", || async {
        id_of(
            &db,
            "SELECT count(*)::int AS id FROM authz_copy_pending WHERE subject = '41'",
        )
        .await
            == 0
    })
    .await;
    assert_eq!(visible(&db, "locations", "41").await, [20]);

    // a role changed (client -> admin, one row updated) keeps the member's
    // client access at its commit, and the new role's access (staff, by
    // platform:main#staff_role) is there at once, while the copy is held
    let sr_admin = id_of(
        &db,
        &format!("SELECT id FROM site_roles WHERE role_id = {admin}"),
    )
    .await;
    let u43 = id_of(
        &db,
        "INSERT INTO users (user_name, disabled) VALUES ('u43', false) RETURNING id",
    )
    .await;
    let u43s = u43.to_string();
    {
        let txn = db.begin().await.unwrap();
        membership
            .assign(&txn, u43.into(), main.into(), Some(sr_client.into()))
            .await
            .unwrap();
        txn.commit().await.unwrap();
    }
    sql(
        &db,
        &format!("INSERT INTO user_clients (user_id, client_id) VALUES ({u43}, 2)"),
    )
    .await;
    eventually("SpiceDB and RLS follow 43's role and client", || async {
        exists(&authz, &format!("site_role:{sr_client}#member@user:{u43}")).await
            && exists(&authz, &format!("client:2#member@user:{u43}")).await
            && visible(&db, "locations", &u43s).await == [20]
            && visible(&db, "items", &u43s).await.contains(&2)
    })
    .await;
    let hold = db.begin().await.unwrap();
    hold.execute_unprepared(&role_lock).await.unwrap();
    {
        let txn = db.begin().await.unwrap();
        assert!(membership
            .assign(&txn, u43.into(), main.into(), Some(sr_admin.into()))
            .await
            .unwrap());
        txn.commit().await.unwrap();
    }
    assert_eq!(
        visible(&db, "locations", &u43s).await,
        [10, 11, 20],
        "the new role's access (and client 2's) at the role change's commit"
    );
    assert!(
        !visible(&db, "items", &u43s).await.contains(&2),
        "the old role's pages stay at the commit"
    );
    assert!(exists(&authz, &format!("site_role:{sr_client}#member@user:{u43}")).await);
    assert!(!exists(&authz, &format!("site_role:{sr_admin}#member@user:{u43}")).await);
    materializer.rebuild(&db, &authz).await.unwrap();
    assert_eq!(
        visible(&db, "locations", &u43s).await,
        [10, 11, 20],
        "after a rebuild"
    );
    assert!(!visible(&db, "items", &u43s).await.contains(&2));
    hold.rollback().await.unwrap();
    eventually("SpiceDB follows 43's role change", || async {
        exists(&authz, &format!("site_role:{sr_admin}#member@user:{u43}")).await
            && !exists(&authz, &format!("site_role:{sr_client}#member@user:{u43}")).await
    })
    .await;
    eventually("RLS confirms 43's role change", || async {
        visible(&db, "locations", &u43s).await == [10, 11, 20]
            && !visible(&db, "items", &u43s).await.contains(&2)
            && id_of(
                &db,
                &format!(
                    "SELECT count(*)::int AS id FROM authz_copy_pending WHERE subject = '{u43}'"
                ),
            )
            .await
                == 0
    })
    .await;

    // more than 1000 pending removals are all held: 1001 members of client
    // 2 removed while the copy is held, and a batch recomputing client 2's
    // sets (a staff change) brings none of them back
    let many = "(SELECT g::text FROM generate_series(5000, 6000) g)";
    let many_in = |set: &str| {
        format!("SELECT count(*)::int AS id FROM authz_member WHERE set_id = '{set}' AND user_id IN {many}")
    };
    sql(
        &db,
        "INSERT INTO user_clients (user_id, client_id) SELECT g, 2 FROM generate_series(5000, 6000) g",
    )
    .await;
    eventually("SpiceDB and RLS follow the 1001 members", || async {
        id_of(
            &db,
            &format!(
                "{} AND provisional_at IS NULL",
                many_in("client:2#view_published")
            ),
        )
        .await
            == 1001
            && id_of(&db, "SELECT count(*)::int AS id FROM authz_copy_queue").await == 0
    })
    .await;
    let hold = db.begin().await.unwrap();
    hold.execute_unprepared(&uc_lock).await.unwrap();
    sql(
        &db,
        "DELETE FROM user_clients WHERE user_id BETWEEN 5000 AND 6000",
    )
    .await;
    assert_eq!(id_of(&db, &many_in("client:2#view_published")).await, 0);
    assert_eq!(
        id_of(
            &db,
            "SELECT count(*)::int AS id FROM authz_copy_pending WHERE subject::int BETWEEN 5000 AND 6000",
        )
        .await,
        1001
    );
    let staff = format!("role:{admin}#member@user:7777");
    let token = authz
        .write(&[Update::Touch(staff.parse().unwrap())])
        .await
        .unwrap();
    materializer
        .wait_materialized(&db, &authz, Some(&token), Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(
        visible(&db, "locations", "7777").await,
        [10, 11, 20],
        "the batch was not applied"
    );
    assert_eq!(
        id_of(&db, &many_in("client:2#view_published")).await,
        0,
        "a batch brought a removed member back"
    );
    assert_eq!(
        id_of(
            &db,
            &format!("SELECT count(*)::int AS id FROM authz_grant WHERE resource_type = 'client' AND resource_id = '2' AND set_id IN (SELECT 'user:' || g FROM {many} q(g))")
        )
        .await,
        0,
        "a batch gave a removed member client 2's grants back"
    );
    hold.rollback().await.unwrap();
    eventually("the 1001 removals clear", || async {
        id_of(&db, "SELECT count(*)::int AS id FROM authz_copy_pending").await == 0
    })
    .await;
    assert_eq!(id_of(&db, &many_in("client:2#view_published")).await, 0);
    authz
        .write(&[Update::Delete(staff.parse().unwrap())])
        .await
        .unwrap();

    // a pending removal is cleared only at a revision that includes the
    // copy's own delete: a batch read before a stale write of the removed
    // relationship (held at the gate) clears nothing, so the write's batch
    // finds it still pending and keeps it revoked
    let hold = db.begin().await.unwrap();
    hold.execute_unprepared(&uc_lock).await.unwrap();
    sql(
        &db,
        "INSERT INTO user_clients (user_id, client_id) VALUES (51, 2)",
    )
    .await;
    assert_eq!(
        visible(&db, "locations", "51").await,
        [20],
        "an added membership at its commit"
    );
    sql(&db, "DELETE FROM user_clients WHERE user_id = 51").await;
    assert!(visible(&db, "locations", "51").await.is_empty());
    let gate = materializer.gate_applies();
    authz
        .write(&[Update::Touch("item:3#viewer@user:80".parse().unwrap())])
        .await
        .unwrap();
    let batch = gate
        .hold(Duration::from_secs(30))
        .await
        .expect("a change batch");
    // the stale write (a sync that read the row before its delete)
    let stale = authz
        .write(&[Update::Touch("client:2#member@user:51".parse().unwrap())])
        .await
        .unwrap();
    batch.release().await;
    drop(gate);
    materializer
        .wait_materialized(&db, &authz, Some(&stale), Duration::from_secs(30))
        .await
        .unwrap();
    assert!(
        visible(&db, "locations", "51").await.is_empty(),
        "the pending removal cleared before the stale write's batch"
    );
    assert!(
        id_of(
            &db,
            "SELECT count(*)::int AS id FROM authz_copy_pending WHERE subject = '51'",
        )
        .await
            > 0
    );
    hold.rollback().await.unwrap();
    eventually("the copy deletes the stale relationship", || async {
        !exists(&authz, "client:2#member@user:51").await
    })
    .await;
    eventually("51's removal clears once the sync applied it", || async {
        id_of(
            &db,
            "SELECT count(*)::int AS id FROM authz_copy_pending WHERE subject = '51'",
        )
        .await
            == 0
    })
    .await;
    assert!(visible(&db, "locations", "51").await.is_empty());
    agrees(&db, &authz, &["7", "8", "9", "10", "41", &u43s]).await;

    // remove, re-add, remove again, with the materializer behind all
    // three syncs: the first removal's change batch (which deletes the
    // relationship too) must not clear the second removal, which only a
    // batch that includes its own sync may clear; else the re-add's batch
    // grants it again until the second removal's batch arrives
    let pending_52 = "SELECT count(*)::int AS id FROM authz_copy_pending WHERE subject = '52'";
    sql(
        &db,
        "INSERT INTO user_clients (user_id, client_id) VALUES (52, 2)",
    )
    .await;
    eventually("52 joins client 2", || async {
        exists(&authz, "client:2#member@user:52").await
    })
    .await;
    let token = authz
        .write(&[Update::Touch("item:3#viewer@user:82".parse().unwrap())])
        .await
        .unwrap();
    materializer
        .wait_materialized(&db, &authz, Some(&token), Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(visible(&db, "locations", "52").await, [20]);
    let gate = materializer.gate_applies();
    authz
        .write(&[Update::Touch("item:3#viewer@user:83".parse().unwrap())])
        .await
        .unwrap();
    let batch = gate
        .hold(Duration::from_secs(30))
        .await
        .expect("a change batch");
    sql(&db, "DELETE FROM user_clients WHERE user_id = 52").await;
    eventually("the first removal's sync", || async {
        !exists(&authz, "client:2#member@user:52").await
    })
    .await;
    sql(
        &db,
        "INSERT INTO user_clients (user_id, client_id) VALUES (52, 2)",
    )
    .await;
    eventually("the re-add's sync", || async {
        exists(&authz, "client:2#member@user:52").await
    })
    .await;
    sql(&db, "DELETE FROM user_clients WHERE user_id = 52").await;
    eventually("the second removal's sync marks both applied", || async {
        !exists(&authz, "client:2#member@user:52").await
            && id_of(&db, &format!("{pending_52} AND applied_at IS NULL")).await == 0
    })
    .await;
    assert_eq!(id_of(&db, pending_52).await, 2);
    assert!(visible(&db, "locations", "52").await.is_empty());
    batch.release().await;
    // every later batch, one at a time: removed at each
    let mut batches = 0;
    while let Some(b) = gate.hold(Duration::from_secs(5)).await {
        b.release().await;
        batches += 1;
        assert!(
            visible(&db, "locations", "52").await.is_empty(),
            "batch {batches} gave a twice-removed member client 2 back"
        );
    }
    assert!(batches >= 1, "the syncs' batches were not seen");
    drop(gate);
    eventually("52's removals clear", || async {
        id_of(&db, pending_52).await == 0
    })
    .await;
    assert!(visible(&db, "locations", "52").await.is_empty());
    assert!(!exists(&authz, "client:2#member@user:52").await);

    // with SpiceDB out of reach (no process here talks to it below): set up
    // a member of clients 1 and 2 and a member of client 2 with the client
    // role, confirmed, then stop every follower and materializer
    sql(
        &db,
        "INSERT INTO user_clients (user_id, client_id) VALUES (44, 1), (44, 2)",
    )
    .await;
    let u45 = id_of(
        &db,
        "INSERT INTO users (user_name, disabled) VALUES ('u45', false) RETURNING id",
    )
    .await;
    let u45s = u45.to_string();
    {
        let txn = db.begin().await.unwrap();
        membership
            .assign(&txn, u45.into(), main.into(), Some(sr_client.into()))
            .await
            .unwrap();
        txn.commit().await.unwrap();
    }
    sql(
        &db,
        &format!("INSERT INTO user_clients (user_id, client_id) VALUES ({u45}, 2)"),
    )
    .await;
    eventually("SpiceDB and RLS follow 44 and 45", || async {
        exists(&authz, "client:1#member@user:44").await
            && exists(&authz, &format!("client:2#member@user:{u45}")).await
            && exists(&authz, &format!("site_role:{sr_client}#member@user:{u45}")).await
            && visible(&db, "locations", "44").await == [10, 20]
            && visible(&db, "locations", &u45s).await == [20]
    })
    .await;
    let token = authz
        .write(&[Update::Touch("item:3#viewer@user:81".parse().unwrap())])
        .await
        .unwrap();
    materializer
        .wait_materialized(&db, &authz, Some(&token), Duration::from_secs(30))
        .await
        .unwrap();

    // from the command line: a dry run of the applied file is a no-op
    let outcome = parton_cli::run(
        Jam::new("authz-cli")
            .slice(connect(&url, SchemaMode::None))
            .slice(DataSlice::new())
            .slice(SpiceDbSlice::new(endpoint, key).write_schema(false))
            .slice(PartonAuthzSlice)
            .slice(App)
            .slice(apply_slice(FILE, false))
            .slice(CliSlice::new()),
        ["app", "authz", "apply", "--dry-run"],
    )
    .await
    .unwrap();
    assert_eq!(outcome, CliOutcome::Exit(0));

    loaf.shutdown().await.unwrap();
    // nothing follows the rows or SpiceDB now: what RLS shows at each
    // commit is the copy triggers' alone
    let db = sea_orm::Database::connect(url.as_str()).await.unwrap();
    sql(
        &db,
        "DELETE FROM user_clients WHERE user_id = 44 AND client_id = 1",
    )
    .await;
    assert_eq!(
        visible(&db, "locations", "44").await,
        [20],
        "removed from client 1 without SpiceDB: client 2's locations stay"
    );
    assert_eq!(visible(&db, "documents", "44").await, [200]);
    {
        let txn = db.begin().await.unwrap();
        assert!(membership
            .assign(&txn, u45.into(), main.into(), Some(sr_admin.into()))
            .await
            .unwrap());
        txn.commit().await.unwrap();
    }
    assert_eq!(
        visible(&db, "locations", &u45s).await,
        [10, 11, 20],
        "a role change without SpiceDB keeps client 2 and gives the new role"
    );
    assert!(!visible(&db, "items", &u45s).await.contains(&2));
    {
        let txn = db.begin().await.unwrap();
        assert!(membership
            .assign(&txn, u45.into(), main.into(), Some(sr_client.into()))
            .await
            .unwrap());
        txn.commit().await.unwrap();
    }
    assert_eq!(
        visible(&db, "locations", &u45s).await,
        [20],
        "back to the client role without SpiceDB: client 2's locations stay"
    );
    assert!(visible(&db, "items", &u45s).await.contains(&2));
    db.close().await.ok();
}

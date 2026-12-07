//! The authorization stack tests' shared fixture: the app, its file, and
//! helpers (each test binary uses part of it).
#![allow(dead_code)]

use std::sync::Arc;
use std::time::Duration;

use gqlize::ormize::describe;
use gqlize::Models;
use parton_authz::{AuthzFile, AuthzFileSlice};
use parton_data::{DataSlice, DATA_MODELS};
use parton_sea_orm::{ConnectOptions, SchemaMode, SeaOrmSlice, DB_SCHEMA};
use parton_spicedb::{
    function_schema, model_schema, Authz, AuthzSchema, Consistency, Object, Rel, Subject,
    AUTHZ_FUNCTIONS, SPICEDB_SCHEMA,
};
use sandwich::{slice, Error, Loaf};
use sea_orm::{
    ConnectionTrait, DatabaseConnection, DbBackend, SchemaBuilder, Statement, TransactionTrait,
};

pub mod client {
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

pub mod location {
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

pub mod document {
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

pub mod user_client {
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
pub struct App;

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

pub const FILE: &str = r#"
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

pub fn env() -> Option<(String, String, String)> {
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

pub async fn sql(db: &DatabaseConnection, q: &str) {
    db.execute_unprepared(q)
        .await
        .unwrap_or_else(|e| panic!("{q}: {e}"));
}

/// The ids of `table` `user` sees as the request role.
pub async fn visible(db: &DatabaseConnection, table: &str, user: &str) -> Vec<i32> {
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
pub async fn run_as(db: &DatabaseConnection, user: &str, q: &str) -> Result<u64, String> {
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

pub async fn eventually<F, Fut>(what: &str, mut f: F)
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

pub async fn can(authz: &Authz, ty: &str, id: i32, perm: &str, user: &str) -> bool {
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
pub async fn expected(db: &DatabaseConnection, authz: &Authz, user: &str) -> (Vec<i32>, Vec<i32>) {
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

pub async fn agrees(db: &DatabaseConnection, authz: &Authz, users: &[&str]) {
    for u in users {
        let (l, d) = expected(db, authz, u).await;
        assert_eq!(visible(db, "locations", u).await, l, "user {u}: locations");
        assert_eq!(visible(db, "documents", u).await, d, "user {u}: documents");
    }
}

pub async fn exists(authz: &Authz, rel: &str) -> bool {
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

pub async fn id_of(db: &DatabaseConnection, q: &str) -> i32 {
    db.query_one_raw(Statement::from_string(DbBackend::Postgres, q))
        .await
        .unwrap()
        .unwrap_or_else(|| panic!("no row: {q}"))
        .try_get("", "id")
        .unwrap()
}

pub fn connect(url: &str, mode: SchemaMode) -> SeaOrmSlice {
    let mut opts = ConnectOptions::new(url.to_string());
    opts.max_connections(4).sqlx_logging(false);
    SeaOrmSlice::new(opts).schema_mode(mode)
}

pub fn apply_slice(file: &str, on_start: bool) -> AuthzFileSlice {
    AuthzFileSlice::new(AuthzFile::from_yaml(file).unwrap()).on_start(on_start)
}

pub async fn apply(loaf: &Loaf, file: &str, dry_run: bool) -> Result<parton_authz::Report, Error> {
    // the same slice applies another version of the file: the ledger
    // (source `authz`) carries over
    let f = AuthzFile::from_yaml(file).map_err(Error::handler)?;
    AuthzFileSlice::new(f).apply(loaf, dry_run).await
}

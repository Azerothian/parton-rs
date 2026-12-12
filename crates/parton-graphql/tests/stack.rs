//! `/graphql.api` over HTTP against Postgres, SpiceDB and Temporal
//! (`test-support/spicedb-stack.sh -p parton-graphql`); skipped without
//! them.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::Request;
use axum::middleware::Next;
use axum::Router;
use parton_axum::{AxumSlice, HTTP_LAYERS};
use parton_core::UserRef;
use parton_data::DataSlice;
use parton_data::DATA_MODELS;
use parton_graphql::{graphql, ContextSlice, GraphqlOptions, ModelSchemaSlice};
use parton_sea_orm::DB_SCHEMA;
use parton_sea_orm::{ConnectOptions, SchemaMode, SeaOrmSlice};
use parton_spicedb::{
    AuthzSchema, Command, Definition, MaterializerSlice, PartonAuthzSlice, Rel, RlsPolicies,
    SpiceDbRoles, SpiceDbSlice, TablePolicy, Update, MODEL_PERMISSIONS, SPICEDB_SCHEMA,
};
use parton_temporal::{QueueSet, TemporalSlice};
use parton_temporalize::TemporalizeSlice;
use parton_temporalize::{Op, Request as TzRequest, RequestInfo, TEMPORALIZE_REQUEST};
use parton_workflows::{WorkflowMutationsSlice, WorkflowsSlice};
use std::sync::Mutex;

/// One temporalize request a worker ran: the op, the workflow type, the
/// caller's role.
/// `(op, workflow type, role, activity type, the activity's model's own
/// activity name)`.
type Seen = (Op, Option<String>, Option<String>, Option<String>, String);

/// Records the temporalize requests the workers run.
#[derive(Default)]
struct Recorder {
    seen: Mutex<Vec<Seen>>,
}

#[slice(name = "recorder", depends(TemporalizeSlice))]
impl Recorder {
    #[on(TEMPORALIZE_REQUEST)]
    async fn record(
        self: Arc<Self>,
        info: Arc<RequestInfo>,
        req: TzRequest,
    ) -> Result<TzRequest, Error> {
        self.seen.lock().unwrap().push((
            info.op,
            info.origin.workflow_type.clone(),
            info.context.role.as_ref().map(|r| r.name.clone()),
            info.origin.activity_type.clone(),
            info.op.activity(&req.model),
        ));
        Ok(req)
    }
}
use sandwich::{slice, Error, Jam, Loaf};
use sea_orm::{ConnectionTrait, SchemaBuilder};
use serde_json::{json, Value};

/// A model with row-level grants of its own, to see RLS at work through
/// `/graphql.api` and temporalize.
mod note {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "notes")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub body: String,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

/// `Note` (table `notes`; SpiceDB `note { viewer, editor; view, edit }`)
/// and the `site` definition the grant limits check.
struct Notes;

#[slice(name = "notes", depends(DataSlice))]
impl Notes {
    #[on(DB_SCHEMA)]
    async fn tables(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
        Ok(b.register(note::Entity))
    }

    #[on(DATA_MODELS)]
    async fn models(self: Arc<Self>, m: gqlize::Models) -> Result<gqlize::Models, Error> {
        Ok(m.model(gqlize::ormize::describe::<note::Entity>("Note")))
    }

    #[on(SPICEDB_SCHEMA)]
    async fn authz(self: Arc<Self>, s: AuthzSchema) -> Result<AuthzSchema, Error> {
        Ok(s.definition(
            Definition::new("note")
                .relation("viewer", &["user", "user:*"])
                .relation("editor", &["user"])
                .permission("edit", &["editor"])
                .permission("view", &["viewer", "edit"]),
        )
        .definition(
            Definition::new("site")
                .relation("admin", &["user"])
                .permission("manage", &["admin"]),
        ))
    }
}

async fn scalar(db: &sea_orm::DatabaseConnection, sql: &str) -> Value {
    db.query_one_raw(sea_orm::Statement::from_string(
        sea_orm::DbBackend::Postgres,
        sql,
    ))
    .await
    .unwrap()
    .unwrap()
    .try_get::<Value>("", "v")
    .unwrap()
}

/// Signs a request in as `x-test-user` (an outer layer, as a real auth
/// layer would be).
struct TestAuth;

#[slice(name = "test-auth", depends(ContextSlice))]
impl TestAuth {
    #[on(HTTP_LAYERS)]
    async fn layer(self: Arc<Self>, app: Router) -> Result<Router, Error> {
        Ok(app.layer(axum::middleware::from_fn(
            |mut req: Request, next: Next| async move {
                let id = req
                    .headers()
                    .get("x-test-user")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<i64>().ok());
                if let Some(id) = id {
                    req.extensions_mut().insert(UserRef {
                        id,
                        user_name: format!("u{id}"),
                        email: None,
                        role_id: None,
                    });
                }
                next.run(req).await
            },
        )))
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

async fn gql(base: &str, user: Option<i64>, body: Value) -> Value {
    let mut req = reqwest::Client::new()
        .post(format!("{base}/graphql.api"))
        .header("content-type", "application/json")
        .body(body.to_string());
    if let Some(u) = user {
        req = req.header("x-test-user", u.to_string());
    }
    let res = tokio::time::timeout(Duration::from_secs(60), req.send())
        .await
        .unwrap()
        .unwrap();
    res.json().await.unwrap()
}

/// The test's jam: `poll` the queues this process works (`QueueSet::All`:
/// every queue the slices serve, parton.workflows, parton.core,
/// parton.<Model>, parton.functions), `call_timeout` how long a request
/// waits for them (with one, the schema is the first jam's).
fn jam(env: &[String; 5], poll: QueueSet, call_timeout: Option<Duration>) -> Jam {
    let temporal = TemporalSlice::connect(&env[3], env[4].clone()).unwrap();
    jam_with(env, temporal, poll, call_timeout)
}

/// [`jam`] with a Temporal slice of its own (its connection's options).
fn jam_with(
    env: &[String; 5],
    temporal: TemporalSlice,
    poll: QueueSet,
    call_timeout: Option<Duration>,
) -> Jam {
    let [url, endpoint, key, _, _] = env.clone();
    let mut opts = ConnectOptions::new(url);
    opts.max_connections(4).sqlx_logging(false);
    let mode = if call_timeout.is_some() {
        SchemaMode::None
    } else {
        SchemaMode::Apply
    };
    let mut temporal = temporal.poll(poll);
    if let Some(t) = call_timeout {
        temporal = temporal.call_timeout(t);
    }
    Jam::new("graphql-stack")
        .slice(SeaOrmSlice::new(opts).schema_mode(mode))
        .slice(DataSlice::new().role_resolver(Arc::new(SpiceDbRoles::new().fully_consistent())))
        .slice(SpiceDbSlice::new(endpoint, key))
        .slice(PartonAuthzSlice)
        .slice(ModelSchemaSlice)
        .slice(Notes)
        .slice(
            MaterializerSlice::new()
                .materialize("model", &MODEL_PERMISSIONS)
                .materialize("note", &["view", "edit"])
                .lease(Duration::from_secs(3)),
        )
        .slice(TemporalizeSlice::new(
            b"0123456789abcdef0123456789abcdef".to_vec(),
        ))
        .slice(WorkflowsSlice::new())
        .slice(WorkflowMutationsSlice::new(["Config", "Note"]))
        .slice(Recorder::default())
        .slice(temporal)
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(ContextSlice::new())
        .slice(TestAuth)
        .slice(graphql(GraphqlOptions {
            admin_roles: vec!["admin".into()],
            csv: Some(Default::default()),
            ..Default::default()
        }))
}

#[tokio::test(flavor = "multi_thread")]
async fn each_role_gets_its_schema_at_graphql_api() {
    let Some([url, endpoint, key, address, namespace]) = env() else {
        return;
    };
    let env = [url, endpoint, key, address, namespace];
    let (loaf, report) = jam(&env, QueueSet::All, None).load().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.initialize().await.unwrap();
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    for q in [
        "INSERT INTO roles (id, name, enabled) VALUES (1, 'admin', true), (2, 'reader', true)",
        "INSERT INTO sites (id, name, is_default, doc) VALUES (1, 'main', true, '{}')",
        "INSERT INTO site_roles (id, site_id, role_id, is_default, doc) VALUES (1, 1, 1, false, '{}'), (2, 1, 2, true, '{}')",
        "INSERT INTO users (id, user_name, disabled) VALUES (9, 'root', false), (10, 'other', false)",
        "INSERT INTO notes (id, body) VALUES (1, 'mine'), (2, 'public'), (3, 'hidden')",
    ] {
        db.execute_unprepared(q).await.unwrap();
    }
    // every table the request role touches: the core models by their model
    // grants, notes by their own
    let mut policies = RlsPolicies::new("parton_app").table(
        TablePolicy::new("notes", "note")
            .rule(Command::Select, "view")
            .rule(Command::Update, "edit")
            .rule(Command::Delete, "edit"),
    );
    for (table, model) in [
        ("roles", "Role"),
        ("users", "User"),
        ("sites", "Site"),
        ("site_roles", "SiteRole"),
        ("configs", "Config"),
    ] {
        policies = policies.model(table, model);
    }
    db.execute_unprepared(&policies.sql().unwrap())
        .await
        .unwrap();
    let authz = loaf.get::<SpiceDbSlice>().unwrap().authz().unwrap();
    let touch = |s: &str| Update::Touch(s.parse::<Rel>().unwrap());
    authz
        .write(&[
            touch("site_role:1#member@user:9"),
            touch("model:Site#query@role:2#member"),
            touch("model:Site#query@role:1#member"),
            touch("model:Site#mutate@role:1#member"),
            touch("model:User#query@role:1#member"),
            touch("model:Config#query@role:1#member"),
            touch("model:Config#mutate@role:1#member"),
            touch("model_field:User/email#hide@role:1#member"),
            touch("model_field:Site/name#readonly@role:1#member"),
            touch("model:Note#query@role:1#member"),
            touch("model:Note#mutate@role:1#member"),
            touch("model:Note#query@role:2#member"),
            touch("note:1#editor@user:9"),
            touch("note:2#viewer@user:*"),
        ])
        .await
        .unwrap();
    loaf.ready().await.unwrap();
    // the materializer's first rebuild (it reads what was written above)
    let mut applied = loaf.get::<MaterializerSlice>().unwrap().applied();
    tokio::time::timeout(Duration::from_secs(30), applied.wait_for(|n| *n >= 1))
        .await
        .expect("the materializer never rebuilt")
        .unwrap();
    // every role's schema is one graphql-jtd accepts (it validates the SDL),
    // the reader's (no mutations, few models) included
    let sdls = loaf.get::<parton_gqlize::GqlizeSlice>().unwrap().sdls();
    assert_eq!(sdls.len(), 2);
    for (key, sdl) in sdls {
        parton_gqljdt::jtd_min(&sdl).unwrap_or_else(|e| panic!("{key}: {e}\n{sdl}"));
    }
    let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
    let base = format!("http://{addr}");

    let db2 = db.clone();
    let recorder = loaf.get::<Recorder>().unwrap();
    let authz2 = authz.clone();
    let outcome = tokio::spawn(async move {
        let authz = authz2;
        // row-level security through /graphql.api: user 9 edits note 1 and
        // (like everyone) sees note 2; note 3 is nobody's. The schema shows
        // `Note` to both roles: the rows are RLS's
        let notes = |user: Option<i64>| {
            let base = base.clone();
            async move {
                let r = gql(
                    &base,
                    user,
                    json!({"query": "{ models { Note { total edges { node { body } } } } }"}),
                )
                .await;
                let mut bodies: Vec<String> = r["data"]["models"]["Note"]["edges"]
                    .as_array()
                    .unwrap_or_else(|| panic!("{r}"))
                    .iter()
                    .map(|e| e["node"]["body"].as_str().unwrap().to_string())
                    .collect();
                bodies.sort();
                (r["data"]["models"]["Note"]["total"].clone(), bodies)
            }
        };
        assert_eq!(notes(Some(9)).await, (json!(2), vec!["mine".to_string(), "public".to_string()]));
        assert_eq!(notes(None).await, (json!(1), vec!["public".to_string()]));

        // temporalize runs the write as the caller under RLS too: a note the
        // caller cannot see, or only sees, does not change
        let update = |id: i64, body: &str| {
            let base = base.clone();
            let q = format!(
                "mutation {{ models {{ Note(update: [{{ where: {{ id: {{ eq: {id} }} }}, input: {{ body: \"{body}\" }} }}]) {{ body }} }} }}"
            );
            async move { gql(&base, Some(9), json!({ "query": q })).await }
        };
        let r = update(3, "hacked").await;
        assert!(
            r["errors"].is_array() || r["data"]["models"]["Note"].as_array().is_some_and(|a| a.is_empty()),
            "{r}"
        );
        // a write the database refuses is not in the answer either
        let r = update(2, "hacked").await;
        assert!(
            r["errors"].is_array() || r["data"]["models"]["Note"].as_array().is_some_and(|a| a.is_empty()),
            "{r}"
        );
        assert_eq!(
            scalar(&db2, "SELECT to_jsonb(array_agg(body ORDER BY id)) AS v FROM notes").await,
            json!(["mine", "public", "hidden"])
        );
        let r = update(1, "edited").await;
        assert_eq!(r["data"]["models"]["Note"][0]["body"], json!("edited"), "{r}");
        assert_eq!(
            scalar(&db2, "SELECT to_jsonb(body) AS v FROM notes WHERE id = 1").await,
            json!("edited")
        );

        // a write to a claimed model runs as a workflow: the row is there,
        // written by the worker for the caller's role
        let created = gql(
            &base,
            Some(9),
            json!({"query": "mutation { models { Config(create: [{ kind: \"theme\", config: {} }]) { kind } } }"}),
        )
        .await;
        assert_eq!(created["data"]["models"]["Config"][0]["kind"], json!("theme"), "{created}");
        let n = db2
            .query_one_raw(sea_orm::Statement::from_string(
                sea_orm::DbBackend::Postgres,
                "SELECT count(*)::int AS n FROM configs WHERE kind = 'theme'",
            ))
            .await
            .unwrap()
            .unwrap()
            .try_get::<i32>("", "n")
            .unwrap();
        assert_eq!(n, 1);
        // a claimed write the database refuses (`configs.kind` is unique):
        // tried a few times, then answered with ormize's constraint wording,
        // as a direct write would be (Temporal's default would retry it for
        // ever, and the request would never end)
        let again = tokio::time::timeout(std::time::Duration::from_secs(30), gql(
            &base,
            Some(9),
            json!({"query": "mutation { models { Config(create: [{ kind: \"theme\", config: {} }]) { kind } } }"}),
        ))
        .await
        .expect("a refused claimed write answers");
        assert_eq!(again["errors"][0]["message"], json!("Validation error"), "{again}");
        // field level: a hidden field is not in the schema; a read-only one
        // reads but is not in the inputs
        let email = gql(&base, Some(9), json!({"query": "{ models { User { edges { node { email } } } } }"})).await;
        assert!(email["errors"].is_array(), "{email}");
        let name = gql(&base, Some(9), json!({"query": "{ models { Site { edges { node { name } } } } }"})).await;
        assert_eq!(name["data"]["models"]["Site"]["edges"][0]["node"]["name"], json!("main"), "{name}");
        let rename = gql(
            &base,
            Some(9),
            json!({"query": "mutation { models { Site(update: [{ where: { id: { eq: 1 } }, input: { name: \"x\" } }]) { id } } }"}),
        )
        .await;
        assert!(rename["errors"].is_array(), "{rename}");
        // the system models (Role, Site, SiteRole) are never written by a
        // role: `model:Site#mutate` granted above is ignored, so the admin's
        // schema writes Config and Note but none of them (no nested writes
        // into them either)
        let t = gql(
            &base,
            Some(9),
            json!({"query": "{ __schema { mutationType { fields { name type { name } } } } }"}),
        )
        .await;
        let models_ty = t["data"]["__schema"]["mutationType"]["fields"]
            .as_array()
            .unwrap()
            .iter()
            .find(|f| f["name"] == "models")
            .unwrap_or_else(|| panic!("{t}"))["type"]["name"]
            .as_str()
            .unwrap()
            .to_string();
        let t = gql(
            &base,
            Some(9),
            json!({"query": format!("{{ __type(name: \"{models_ty}\") {{ fields {{ name }} }} }}")}),
        )
        .await;
        let writable: Vec<&str> = t["data"]["__type"]["fields"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|f| f["name"].as_str())
            .collect();
        assert!(writable.contains(&"Config") && writable.contains(&"Note"), "{t}");
        for m in parton_data::SYSTEM_MODELS {
            assert!(!writable.contains(&m), "{m} is writable: {t}");
            let input = gql(
                &base,
                Some(9),
                json!({"query": format!("{{ __type(name: \"{m}RequiredInput\") {{ name }} }}")}),
            )
            .await;
            assert!(input["data"]["__type"].is_null(), "{m}: {input}");
        }

        // a CSV upload to a claimed model runs as a workflow too
        let form = reqwest::multipart::Form::new()
            .text(
                "operations",
                json!({
                    "query": "mutation($f: GQLTUpload) { models { Config(createCsv: $f) { kind } } }",
                    "variables": {"f": null}
                })
                .to_string(),
            )
            .text("map", json!({"0": ["variables.f"]}).to_string())
            .part(
                "0",
                reqwest::multipart::Part::bytes(&b"kind,config\nlayout,{}\n"[..])
                    .file_name("configs.csv")
                    .mime_str("text/csv")
                    .unwrap(),
            );
        let csv: Value = reqwest::Client::new()
            .post(format!("{base}/graphql.api"))
            .header("x-test-user", "9")
            .header("graphql-require-preflight", "1")
            .multipart(form)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(csv["data"]["models"]["Config"][0]["kind"], json!("layout"), "{csv}");
        let seen = recorder.seen.lock().unwrap().clone();
        assert!(
            seen.iter().any(|(op, wf, role, _, _)| *op == Op::Mutate
                && wf.as_deref() == Some("mutateWorkflow")
                && role.as_deref() == Some("admin")),
            "{seen:?}"
        );
        assert!(
            seen.iter().any(|(op, wf, _, activity, _)| *op == Op::Csv
                && wf.as_deref() == Some("csvWorkflow")
                && activity.as_deref() == Some("config.csv")),
            "{seen:?}"
        );
        // every request came through its model's own activity
        // (`<model-service>.<op>`)
        assert!(
            seen.iter().all(|(_, _, _, activity, own)| activity.as_deref() == Some(own.as_str())),
            "{seen:?}"
        );

        // anonymous: the site's default role (reader) sees sites, not users
        let sites = gql(
            &base,
            None,
            json!({"query": "{ models { Site { total } } }"}),
        )
        .await;
        assert_eq!(
            sites["data"]["models"]["Site"]["total"],
            json!(1),
            "{sites}"
        );
        let users = gql(
            &base,
            None,
            json!({"query": "{ models { User { total } } }"}),
        )
        .await;
        assert!(users["errors"].is_array(), "{users}");
        let no_mutation = gql(&base, None, json!({"query": "mutation { __typename }"})).await;
        assert!(no_mutation["errors"].is_array(), "{no_mutation}");

        // user 9 holds admin on the site: users, mutations, the admin ones
        let users = gql(
            &base,
            Some(9),
            json!({"query": "{ models { User { total } } }"}),
        )
        .await;
        assert_eq!(
            users["data"]["models"]["User"]["total"],
            json!(2),
            "{users}"
        );
        let grant = gql(
            &base,
            Some(9),
            json!({"query": "mutation { grant(touch: [\"model:User#query@role:2#member\"]) }"}),
        )
        .await;
        assert!(grant["data"]["grant"].is_string(), "{grant}");
        // the grant applies without a restart: the reader's schema has
        // users now, and RLS lets it read them (provisional rows)
        let users = gql(&base, None, json!({"query": "{ models { User { total } } }"})).await;
        assert_eq!(users["data"]["models"]["User"]["total"], json!(2), "{users}");

        // so does a change made in SpiceDB directly (followed by its watch)
        authz
            .write(&[Update::Touch(
                "model:Config#query@role:2#member".parse::<Rel>().unwrap(),
            )])
            .await
            .unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let configs = gql(&base, None, json!({"query": "{ models { Config { total } } }"})).await;
            if configs["data"]["models"]["Config"]["total"] == json!(2) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the reader never got configs: {configs}"
            );
            tokio::time::sleep(Duration::from_millis(300)).await;
        }

        // an admin may not grant anything: structure, global roles, and role
        // membership or site admin on a site it does not manage are refused
        let refused = |touch: &'static str| {
            let base = base.clone();
            async move {
                let q = format!("mutation {{ grant(touch: [\"{touch}\"]) }}");
                let r = gql(&base, Some(9), json!({ "query": q })).await;
                assert!(r["data"]["grant"].is_null(), "{touch}: {r}");
                assert!(
                    r["errors"][0]["message"].as_str().is_some_and(|m| m.contains("not allowed")),
                    "{touch}: {r}"
                );
            }
        };
        refused("role:1#member@user:10").await;
        refused("site_role:1#member@user:10").await;
        refused("site:1#admin@user:9").await;
        refused("note:1#editor@user:10").await;
        // nor mutate on a system model, with the reason
        for m in parton_data::SYSTEM_MODELS {
            let q = format!("mutation {{ grant(touch: [\"model:{m}#mutate@role:2#member\"]) }}");
            let r = gql(&base, Some(9), json!({ "query": q })).await;
            assert!(r["data"]["grant"].is_null(), "{m}: {r}");
            assert!(
                r["errors"][0]["message"]
                    .as_str()
                    .is_some_and(|x| x.contains("written only by the system")),
                "{m}: {r}"
            );
        }
        // a relationship SpiceDB's schema does not take, or one naming rows
        // that do not exist, is refused before anything is queued or
        // written, even of an allowlisted kind (`model#query`), with why
        for (touch, why) in [
            ("model:Note#query@user:10", "does not take `user` subjects"),
            ("model:Note#query@role:2", "does not take `role` subjects"),
            ("model:Note#query@user:*", "does not take `user:*` subjects"),
            ("note:1#editor@user:*", "does not take `user:*` subjects"),
            ("note:1#view@user:10", "has no relation `view`"),
            ("nothing:1#member@user:10", "there is no type `nothing`"),
            ("model:Note#query@role:02#member", "is not a role id"),
            ("model:Note#query@role:999#member", "there is no role 999"),
            ("note:1#editor@user:99999", "there is no user 99999"),
        ] {
            let q = format!("mutation {{ grant(touch: [\"{touch}\"]) }}");
            let r = gql(&base, Some(9), json!({ "query": q })).await;
            assert!(r["data"]["grant"].is_null(), "{touch}: {r}");
            let message = r["errors"][0]["message"].as_str().unwrap_or_default();
            assert!(
                message.contains("invalid relationship") && message.contains(why),
                "{touch}: {r}"
            );
        }
        let (in_spicedb, _) = authz
            .read(
                &parton_spicedb::Filter::resource_type("model").relation("query"),
                parton_spicedb::Consistency::Full,
            )
            .await
            .unwrap();
        let (editors, _) = authz
            .read(
                &parton_spicedb::Filter::resource_type("note").relation("editor"),
                parton_spicedb::Consistency::Full,
            )
            .await
            .unwrap();
        let invalid = |r: &&Rel| {
            r.subject.object.ty == "user" && r.resource.ty == "model"
                || r.resource.ty == "model" && r.subject.relation.is_none()
                || ["*", "02", "999", "99999"].contains(&r.subject.object.id.as_str())
        };
        assert!(
            !in_spicedb.iter().chain(&editors).any(|r| invalid(&r)),
            "no invalid grant reached SpiceDB: {in_spicedb:?} {editors:?}"
        );
        let assign = |base: String| async move {
            gql(
                &base,
                Some(9),
                json!({"query": "mutation { assignRole(userId: 10, siteId: 1, roleId: 2) }"}),
            )
            .await
        };
        let r = assign(base.clone()).await;
        assert!(r["data"]["assignRole"].is_null() && r["errors"].is_array(), "{r}");
        let member = |id: &str| {
            let authz = authz.clone();
            let id = id.to_string();
            async move {
                authz
                    .check(
                        &parton_spicedb::Object::new("site_role", &id),
                        "member",
                        &parton_spicedb::Subject::user(10),
                        parton_spicedb::Consistency::Full,
                    )
                    .await
                    .unwrap()
            }
        };
        assert!(!member("1").await && !member("2").await, "nothing was written");
        // once user 9 manages the site, both are allowed
        authz
            .write(&[Update::Touch("site:1#admin@user:9".parse::<Rel>().unwrap())])
            .await
            .unwrap();
        let ok = gql(
            &base,
            Some(9),
            json!({"query": "mutation { grant(touch: [\"site_role:2#member@user:10\"]) }"}),
        )
        .await;
        assert!(ok["data"]["grant"].is_string(), "{ok}");
        let r = assign(base.clone()).await;
        assert!(r["data"]["assignRole"].is_string(), "{r}");
        let reader_grant = gql(
            &base,
            None,
            json!({"query": "mutation { grant(touch: []) }"}),
        )
        .await;
        assert!(reader_grant["errors"].is_array(), "{reader_grant}");

        // batching: answers in order
        let batch = gql(
            &base,
            Some(9),
            json!([
                {"query": "{ models { Site { total } } }"},
                {"query": "{ models { User { total } } }"}
            ]),
        )
        .await;
        assert_eq!(batch.as_array().map(Vec::len), Some(2), "{batch}");
        assert_eq!(batch[0]["data"]["models"]["Site"]["total"], json!(1));
    })
    .await;
    shutdown(&loaf).await;
    if let Err(e) = outcome {
        std::panic::resume_unwind(e.into_panic());
    }
    // the first loaf's connection closed with it: the next jams have their own
    no_worker_writes_fail_in_time_and_never_apply(&env).await;
    failed_writes_are_answered_from_their_fence(&env).await;
}

/// A claimed write (`Config`) from an API-only process with no worker
/// anywhere fails within the call timeout with `NO_WORKER`, and is never
/// applied, even once a worker polls its queues; its fence is taken as
/// abandoned. A fenced write a caller abandoned can no longer record its
/// commit (so it rolls back), and one that committed is the caller's
/// answer.
async fn no_worker_writes_fail_in_time_and_never_apply(env: &[String; 5]) {
    use parton_temporalize::fence::{take, Fenced};
    let timeout = Duration::from_secs(3);
    let (api, report) = jam(env, QueueSet::None, Some(timeout))
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    api.initialize().await.unwrap();
    api.ready().await.unwrap();
    let addr = api.get::<AxumSlice>().unwrap().local_addr().unwrap();
    let base = format!("http://{addr}");
    let (api2, db2) = (api.clone(), SeaOrmSlice::from_loaf(&api).unwrap());
    let outcome = tokio::spawn(async move {
        let (api, db) = (api2, db2);
        let abandoned = || {
            scalar(
                &db,
                "SELECT to_jsonb(count(*)) AS v FROM parton_write_fences WHERE workflow_id LIKE 'parton-write-Config-%' AND state = 'abandoned'",
            )
        };
        let before = abandoned().await;
        let t0 = std::time::Instant::now();
        let r = gql(
            &base,
            Some(9),
            json!({"query": "mutation { models { Config(create: [{ kind: \"no-worker\", config: {} }]) { kind } } }"}),
        )
        .await;
        let took = t0.elapsed();
        assert_eq!(r["errors"][0]["message"], json!(parton_temporal::NO_WORKER), "{r}");
        // the timeout, the server's answer and the fence: well within the
        // timeout and the wait's grace
        assert!(took < timeout + Duration::from_secs(8), "{took:?}");
        // its fence was taken as abandoned (the earlier Config writes that
        // failed took theirs too)
        assert_eq!(
            abandoned().await.as_i64().unwrap(),
            before.as_i64().unwrap() + 1
        );

        // the fence itself, as the request role records it
        let record = |id: &str| {
            format!("SELECT parton_write_committed('{id}', '[{{\"kind\": \"x\"}}]'::jsonb)")
        };
        let as_app = |q: String| {
            let db = db.clone();
            async move {
                let txn = sea_orm::TransactionTrait::begin(&db).await.unwrap();
                txn.execute_unprepared("SET LOCAL ROLE parton_app").await.unwrap();
                txn.execute_unprepared("SELECT set_config('app.user_id', '9', true)")
                    .await
                    .unwrap();
                let out = txn.execute_unprepared(&q).await.map(|_| ());
                if out.is_ok() {
                    txn.commit().await.unwrap();
                }
                out
            }
        };
        db.execute_unprepared(
            "INSERT INTO parton_write_fences (workflow_id, state) VALUES ('parton-write-late', 'abandoned')",
        )
        .await
        .unwrap();
        let late = as_app(record("parton-write-late")).await;
        assert!(
            late.as_ref()
                .is_err_and(|e| e.to_string().contains("parton_write_fence: abandoned")),
            "{late:?}"
        );
        assert!(as_app(record("temporalize-x")).await.is_err(), "only fenced ids");
        as_app(record("parton-write-done")).await.unwrap();
        assert_eq!(
            take(&api, "parton-write-done", Some(9)).await,
            Fenced::Committed(json!([{"kind": "x"}]))
        );
        // someone else's record is not this caller's answer
        assert_eq!(take(&api, "parton-write-done", Some(10)).await, Fenced::Unknown);
        assert_eq!(take(&api, "parton-write-late", Some(9)).await, Fenced::Abandoned);
        assert_eq!(take(&api, "parton-write-new", None).await, Fenced::Abandoned);
    })
    .await;
    shutdown(&api).await;
    if let Err(e) = outcome {
        std::panic::resume_unwind(e.into_panic());
    }
    // a worker now polls every queue: the write never runs
    let (worker, report) = jam(env, QueueSet::All, Some(timeout)).load().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    worker.initialize().await.unwrap();
    worker.ready().await.unwrap();
    tokio::time::sleep(Duration::from_secs(5)).await;
    let applied = scalar(
        &SeaOrmSlice::from_loaf(&worker).unwrap(),
        "SELECT to_jsonb(count(*)) AS v FROM configs WHERE kind = 'no-worker'",
    )
    .await;
    shutdown(&worker).await;
    assert_eq!(applied, json!(0), "never applied");
}

async fn shutdown(loaf: &Loaf) {
    loaf.shutdown().await.unwrap();
}

/// What the proxy does with new connections.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mode {
    Forward,
    /// New connections are closed at once.
    Refuse,
}

/// A TCP proxy between the API process's Temporal client and the server
/// that can drop its connections, refuse new ones, or stop forwarding on
/// the open ones while keeping them open (as `parton-spicedb`'s
/// `tests/watch.rs`).
struct Proxy {
    port: u16,
    mode: tokio::sync::watch::Sender<Mode>,
    kills: tokio::sync::watch::Sender<u64>,
    stalls: tokio::sync::watch::Sender<u64>,
}

impl Proxy {
    async fn start(upstream: String) -> Proxy {
        use tokio::net::{TcpListener, TcpStream};
        use tokio::sync::watch;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (mode, _) = watch::channel(Mode::Forward);
        let (kills, _) = watch::channel(0u64);
        let (stalls, _) = watch::channel(0u64);
        let (m, k, s) = (mode.subscribe(), kills.subscribe(), stalls.subscribe());
        tokio::spawn(async move {
            loop {
                let Ok((client, _)) = listener.accept().await else {
                    return;
                };
                if *m.borrow() == Mode::Refuse {
                    drop(client);
                    continue;
                }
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
        }
    }

    fn address(&self) -> String {
        format!("127.0.0.1:{}", self.port)
    }

    /// Drop every open connection.
    fn kill(&self) {
        self.kills.send_modify(|n| *n += 1);
    }

    /// The open connections stop forwarding (their sockets stay open).
    fn stall(&self) {
        self.stalls.send_modify(|n| *n += 1);
    }

    fn set(&self, m: Mode) {
        self.mode.send_replace(m);
    }
}

/// Copy `from` to `to` until either closes or the connection is killed;
/// once stalled, read nothing (the socket stays open) until killed.
async fn pump(
    mut from: tokio::net::tcp::OwnedReadHalf,
    mut to: tokio::net::tcp::OwnedWriteHalf,
    mut kills: tokio::sync::watch::Receiver<u64>,
    mut stalls: tokio::sync::watch::Receiver<u64>,
    born: u64,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let killed_at = *kills.borrow_and_update();
    stalls.borrow_and_update();
    let mut buf = vec![0u8; 16 * 1024];
    loop {
        if *kills.borrow() != killed_at {
            return;
        }
        if *stalls.borrow() != born {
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

/// Test hooks on `configs`, installed as the owner: a `Config` whose kind
/// is `slow-write-<secs>-…` sleeps that long in its insert, before the
/// write's commit fence records it; one whose kind is
/// `slow-commit-<secs>-…` sleeps at `COMMIT` (a deferred constraint
/// trigger), after its fence record, so its commit is in flight for that
/// long. Two sequences count the fence's inserts: `test_fence_reached` by a
/// write's own record (its transaction has `app.user_id`; sequences are not
/// rolled back, so a refused record counts too), `test_fence_taken` by a
/// caller taking the key (the system connection).
const SLOW_CONFIG_HOOKS: &str = r#"
CREATE SEQUENCE IF NOT EXISTS test_write_entered;
CREATE SEQUENCE IF NOT EXISTS test_fence_reached;
CREATE SEQUENCE IF NOT EXISTS test_fence_taken;
CREATE OR REPLACE FUNCTION test_slow_config_write() RETURNS trigger LANGUAGE plpgsql
  SECURITY DEFINER SET search_path = public, pg_temp AS $$
BEGIN
  IF NEW.kind LIKE 'slow-write-%' THEN
    PERFORM nextval('test_write_entered');
    PERFORM pg_sleep(split_part(NEW.kind, '-', 3)::float);
  END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS test_slow_config_write ON configs;
CREATE TRIGGER test_slow_config_write BEFORE INSERT ON configs
  FOR EACH ROW EXECUTE FUNCTION test_slow_config_write();
CREATE OR REPLACE FUNCTION test_slow_config_commit() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.kind LIKE 'slow-commit-%' THEN
    PERFORM pg_sleep(split_part(NEW.kind, '-', 3)::float);
  END IF;
  RETURN NULL;
END $$;
DROP TRIGGER IF EXISTS test_slow_config_commit ON configs;
CREATE CONSTRAINT TRIGGER test_slow_config_commit AFTER INSERT ON configs
  DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION test_slow_config_commit();
CREATE OR REPLACE FUNCTION test_fence_count() RETURNS trigger LANGUAGE plpgsql
  SECURITY DEFINER SET search_path = public, pg_temp AS $$
BEGIN
  IF coalesce(current_setting('app.user_id', true), '') <> '' THEN
    PERFORM nextval('test_fence_reached');
  ELSE
    PERFORM nextval('test_fence_taken');
  END IF;
  RETURN NULL;
END $$;
DROP TRIGGER IF EXISTS test_fence_count ON parton_write_fences;
CREATE TRIGGER test_fence_count AFTER INSERT ON parton_write_fences
  FOR EACH STATEMENT EXECUTE FUNCTION test_fence_count();
"#;

/// The fence's counters and the `Config` writes' fences, at one moment.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Fences {
    reached: i64,
    taken: i64,
    committed: i64,
    abandoned: i64,
}

async fn fences(db: &sea_orm::DatabaseConnection) -> Fences {
    let v = scalar(
        db,
        "SELECT jsonb_build_object(
            'reached', (SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM test_fence_reached),
            'taken', (SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM test_fence_taken),
            'committed', (SELECT count(*) FROM parton_write_fences
                           WHERE workflow_id LIKE 'parton-write-Config-%' AND state = 'committed'),
            'abandoned', (SELECT count(*) FROM parton_write_fences
                           WHERE workflow_id LIKE 'parton-write-Config-%' AND state = 'abandoned')) AS v",
    )
    .await;
    let n = |k: &str| v[k].as_i64().unwrap();
    Fences {
        reached: n("reached"),
        taken: n("taken"),
        committed: n("committed"),
        abandoned: n("abandoned"),
    }
}

/// How many `configs` rows have `kind`.
async fn stored(db: &sea_orm::DatabaseConnection, kind: &str) -> i64 {
    scalar(
        db,
        &format!("SELECT to_jsonb(count(*)) AS v FROM configs WHERE kind = '{kind}'"),
    )
    .await
    .as_i64()
    .unwrap()
}

/// Create a `Config` of `kind` as user 9 through `/graphql.api`: the
/// answer and how long it took.
async fn create_config(base: &str, kind: &str) -> (Value, Duration) {
    let t0 = std::time::Instant::now();
    let r = gql(
        base,
        Some(9),
        json!({"query": format!(
            "mutation {{ models {{ Config(create: [{{ kind: \"{kind}\", config: {{}} }}]) {{ kind }} }} }}"
        )}),
    )
    .await;
    (r, t0.elapsed())
}

/// How many `slow-write-*` inserts have entered their `BEFORE INSERT` trigger.
async fn write_entered(db: &sea_orm::DatabaseConnection) -> i64 {
    scalar(
        db,
        "SELECT to_jsonb(CASE WHEN is_called THEN last_value ELSE 0 END) AS v FROM test_write_entered",
    )
    .await
    .as_i64()
    .unwrap()
}

/// Wait (up to `within`) until `test_write_entered` advances past `before`.
async fn wait_write_entered(db: &sea_orm::DatabaseConnection, before: i64, within: Duration) {
    let until = std::time::Instant::now() + within;
    while write_entered(db).await <= before {
        assert!(
            std::time::Instant::now() < until,
            "the slow write never entered its insert trigger"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Wait (up to `within`) until a write's own fence record was reached more
/// than `before.reached` times: its activity got to its commit.
async fn wait_reached(
    db: &sea_orm::DatabaseConnection,
    before: Fences,
    within: Duration,
) -> Fences {
    let until = std::time::Instant::now() + within;
    loop {
        let now = fences(db).await;
        if now.reached > before.reached || std::time::Instant::now() > until {
            return now;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A claimed write whose call failed without a refusal is answered from its
/// fence, against a real activity: a worker process polls every queue
/// (connected straight to Temporal), and the API process's Temporal client
/// goes through a TCP proxy that can stall or drop it. Call timeout 10 s
/// (the activity's deadline 8 s, no commit past 5 s).
async fn failed_writes_are_answered_from_their_fence(env: &[String; 5]) {
    let timeout = Duration::from_secs(10);
    let (worker, report) = jam(env, QueueSet::All, Some(timeout)).load().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    worker.initialize().await.unwrap();
    worker.ready().await.unwrap();
    let db = SeaOrmSlice::from_loaf(&worker).unwrap();
    db.execute_unprepared(SLOW_CONFIG_HOOKS).await.unwrap();

    let upstream = env[3]
        .trim_start_matches("http://")
        .trim_start_matches("https://")
        .trim_end_matches('/')
        .to_string();
    let proxy = Arc::new(Proxy::start(upstream).await);
    // the API process gives up on an RPC within 2 s (the client's default
    // is 10 s, and the caller's wait would end first): a dropped
    // connection is a transport error, not a timeout
    let connection = parton_temporal::ConnectionOptions::new(
        parton_temporal::Url::parse(&format!("http://{}", proxy.address())).unwrap(),
    )
    .retry_options(
        parton_temporal::client::RetryOptions::builder()
            .max_elapsed_time(Some(Duration::from_secs(2)))
            .max_retries(4)
            .build(),
    )
    .build();
    let temporal = TemporalSlice::new(
        connection,
        parton_temporal::ClientOptions::new(env[4].clone()).build(),
    );
    let (api, report) = jam_with(env, temporal, QueueSet::None, Some(timeout))
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    api.initialize().await.unwrap();
    api.ready().await.unwrap();
    let addr = api.get::<AxumSlice>().unwrap().local_addr().unwrap();
    let base = format!("http://{addr}");

    let p = proxy.clone();
    let outcome = tokio::spawn(async move {
        let proxy = p;
        a_commit_in_flight_is_waited_for_and_answered_done(&base, &db, timeout).await;
        committed_then_the_caller_times_out_is_answered_done(&base, &db, &proxy, timeout).await;
        a_late_commit_is_refused_once_the_caller_took_the_key(&base, &db, timeout).await;
        a_connection_lost_before_the_commit_is_no_worker_and_refused(&base, &db, &proxy, timeout)
            .await;
        a_connection_lost_after_the_commit_is_done(&base, &db, &proxy, timeout).await;
        a_lost_start_is_answered_truthfully(&base, &db, &proxy).await;
    })
    .await;
    proxy.set(Mode::Forward);
    shutdown(&api).await;
    shutdown(&worker).await;
    if let Err(e) = outcome {
        std::panic::resume_unwind(e.into_panic());
    }
}

/// The commit is in flight (10 s at `COMMIT`, after its fence record) when
/// the call times out: the caller takes the fence, waits on the record's
/// row lock until the commit lands, and is answered done with its rows.
async fn a_commit_in_flight_is_waited_for_and_answered_done(
    base: &str,
    db: &sea_orm::DatabaseConnection,
    timeout: Duration,
) {
    let kind = "slow-commit-10-inflight";
    let before = fences(db).await;
    let (r, took) = create_config(base, kind).await;
    assert_eq!(
        r["data"]["models"]["Config"],
        json!([{ "kind": kind }]),
        "{r}"
    );
    // past the activity's deadline: the answer came from the fence
    assert!(took > timeout - Duration::from_secs(2), "{took:?}");
    let after = fences(db).await;
    assert_eq!(stored(db, kind).await, 1);
    assert_eq!(after.taken, before.taken + 1, "the caller took the fence");
    assert_eq!(
        after.committed,
        before.committed + 1,
        "{before:?} {after:?}"
    );
    assert_eq!(after.abandoned, before.abandoned, "{before:?} {after:?}");
}

/// The write commits (2 s at `COMMIT`), but the caller never hears it: the
/// proxy stalls its connection to Temporal (and refuses new ones) once the
/// write has reached its commit fence. Its wait runs out (or the transport
/// fails) and the fence answers done, with the rows.
async fn committed_then_the_caller_times_out_is_answered_done(
    base: &str,
    db: &sea_orm::DatabaseConnection,
    proxy: &Proxy,
    timeout: Duration,
) {
    let kind = "slow-commit-2-stalled";
    let before = fences(db).await;
    let call = tokio::spawn({
        let base = base.to_string();
        async move { create_config(&base, kind).await }
    });
    // Wait deterministically until the write recorded its fence and is inside
    // its 2 s deferred COMMIT sleep, so the workflow is guaranteed started and
    // the result long-poll is open before stalling the proxy.
    let committed = wait_reached(db, before, Duration::from_secs(10)).await;
    assert!(
        committed.reached > before.reached,
        "the write got to its commit"
    );
    proxy.set(Mode::Refuse);
    proxy.stall();
    let until = std::time::Instant::now() + Duration::from_secs(8);
    while stored(db, kind).await != 1 {
        assert!(
            std::time::Instant::now() < until,
            "committed while the caller waits"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let (r, took) = call.await.unwrap();
    proxy.set(Mode::Forward);
    proxy.kill();
    assert_eq!(
        r["data"]["models"]["Config"],
        json!([{ "kind": kind }]),
        "{r}"
    );
    let after = fences(db).await;
    eprintln!(
        "committed, then the caller lost it: answered done after {took:?} (timeout {timeout:?})"
    );
    assert_eq!(after.taken, before.taken + 1, "the caller took the fence");
    assert_eq!(
        after.committed,
        before.committed + 1,
        "{before:?} {after:?}"
    );
    assert_eq!(after.abandoned, before.abandoned, "{before:?} {after:?}");
    assert_eq!(stored(db, kind).await, 1);
}

/// The write is slow before its commit (12 s in its insert): the call times
/// out and the caller takes the key first, answered `NO_WORKER`. When the
/// write gets to its commit, its own record is refused by the engine's
/// fence (counted by `test_fence_reached`) and it rolls back: nothing
/// stored, the fence still abandoned.
async fn a_late_commit_is_refused_once_the_caller_took_the_key(
    base: &str,
    db: &sea_orm::DatabaseConnection,
    timeout: Duration,
) {
    let kind = "slow-write-12-late";
    let before = fences(db).await;
    let (r, took) = create_config(base, kind).await;
    assert_eq!(
        r["errors"][0]["message"],
        json!(parton_temporal::NO_WORKER),
        "{r}"
    );
    assert!(took < timeout + Duration::from_secs(8), "{took:?}");
    let taken = fences(db).await;
    assert_eq!(taken.taken, before.taken + 1, "the caller took the fence");
    assert_eq!(
        taken.abandoned,
        before.abandoned + 1,
        "{before:?} {taken:?}"
    );
    assert_eq!(
        taken.reached, before.reached,
        "the write had not got to its commit"
    );
    let after = wait_reached(db, before, Duration::from_secs(15)).await;
    assert_eq!(
        after.reached,
        before.reached + 1,
        "the late write got to its commit"
    );
    // its rollback
    tokio::time::sleep(Duration::from_secs(1)).await;
    let after = fences(db).await;
    assert_eq!(stored(db, kind).await, 0, "refused: nothing stored");
    assert_eq!(after.committed, before.committed, "{before:?} {after:?}");
    assert_eq!(
        after.abandoned,
        before.abandoned + 1,
        "{before:?} {after:?}"
    );
}

/// Drop the API process's connection to Temporal (and refuse new ones) once
/// `wait_ready` confirms the activity is at the intended point: its client
/// loses track of the workflow (a transport error while it waits, within the
/// 2 s retry). Returns the answer, how long it took, and the fences before.
async fn create_and_drop<F, Fut>(
    base: &str,
    db: &sea_orm::DatabaseConnection,
    proxy: &Proxy,
    kind: &'static str,
    wait_ready: F,
) -> (Value, Duration, Fences)
where
    F: FnOnce(Fences) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let before = fences(db).await;
    let call = tokio::spawn({
        let base = base.to_string();
        async move { create_config(&base, kind).await }
    });
    wait_ready(before).await;
    proxy.set(Mode::Refuse);
    proxy.kill();
    let (r, took) = call.await.unwrap();
    proxy.set(Mode::Forward);
    eprintln!("{kind}: answered {r} after {took:?}");
    (r, took, before)
}

/// The connection drops while the write is still in its insert (5 s): the
/// client loses track of the workflow well before the call timeout and
/// takes the key first, so the answer is `NO_WORKER`; when the write gets
/// to its commit, the engine's fence refuses its record and it rolls back:
/// nothing stored, then or later.
async fn a_connection_lost_before_the_commit_is_no_worker_and_refused(
    base: &str,
    db: &sea_orm::DatabaseConnection,
    proxy: &Proxy,
    timeout: Duration,
) {
    let kind = "slow-write-5-dropped";
    let entered_before = write_entered(db).await;
    let (r, took, before) = create_and_drop(base, db, proxy, kind, |_| async {
        wait_write_entered(db, entered_before, Duration::from_secs(10)).await;
    })
    .await;
    assert_eq!(
        r["errors"][0]["message"],
        json!(parton_temporal::NO_WORKER),
        "{r}"
    );
    // lost, not timed out: answered before the call timeout
    assert!(took < timeout, "{took:?}");
    let taken = fences(db).await;
    assert_eq!(taken.taken, before.taken + 1, "the caller took the fence");
    assert_eq!(
        taken.abandoned,
        before.abandoned + 1,
        "{before:?} {taken:?}"
    );
    assert_eq!(
        taken.reached, before.reached,
        "the write had not got to its commit"
    );
    let after = wait_reached(db, before, Duration::from_secs(10)).await;
    assert_eq!(
        after.reached,
        before.reached + 1,
        "the write got to its commit"
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    let after = fences(db).await;
    assert_eq!(stored(db, kind).await, 0, "refused: nothing stored");
    assert_eq!(after.committed, before.committed, "{before:?} {after:?}");
    assert_eq!(
        after.abandoned,
        before.abandoned + 1,
        "{before:?} {after:?}"
    );
}

/// The connection drops after the write's record and while its commit is
/// in flight (2 s): the client loses track of the workflow, takes the key
/// (waiting on the record if the commit is still running) and is answered
/// done, with the rows, before the call timeout.
async fn a_connection_lost_after_the_commit_is_done(
    base: &str,
    db: &sea_orm::DatabaseConnection,
    proxy: &Proxy,
    timeout: Duration,
) {
    let kind = "slow-commit-2-dropped";
    let (r, took, before) = create_and_drop(base, db, proxy, kind, |before| async move {
        let reached = wait_reached(db, before, Duration::from_secs(10)).await;
        assert!(reached.reached > before.reached, "never reached commit");
    })
    .await;
    assert_eq!(
        r["data"]["models"]["Config"],
        json!([{ "kind": kind }]),
        "{r}"
    );
    assert!(took < timeout, "lost, not timed out: {took:?}");
    let after = fences(db).await;
    assert_eq!(stored(db, kind).await, 1);
    assert_eq!(after.taken, before.taken + 1, "the caller took the fence");
    assert_eq!(
        after.committed,
        before.committed + 1,
        "{before:?} {after:?}"
    );
    assert_eq!(after.abandoned, before.abandoned, "{before:?} {after:?}");
}

/// The proxy refuses every connection before the call: the start never
/// reaches the server (a start error, `lost()`). The caller takes the key
/// and is answered `NO_WORKER`; nothing is ever stored.
async fn a_lost_start_is_answered_truthfully(
    base: &str,
    db: &sea_orm::DatabaseConnection,
    proxy: &Proxy,
) {
    let kind = "lost-start";
    let before = fences(db).await;
    proxy.set(Mode::Refuse);
    proxy.kill();
    let (r, took) = create_config(base, kind).await;
    proxy.set(Mode::Forward);
    eprintln!("lost start: answered {r} after {took:?}");
    assert_eq!(
        r["errors"][0]["message"],
        json!(parton_temporal::NO_WORKER),
        "{r}"
    );
    let after = fences(db).await;
    assert_eq!(after.taken, before.taken + 1, "the caller took the fence");
    assert_eq!(
        after.abandoned,
        before.abandoned + 1,
        "{before:?} {after:?}"
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(stored(db, kind).await, 0, "never stored");
    assert_eq!(fences(db).await.reached, before.reached, "never ran");
}

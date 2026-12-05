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
use parton_graphql::{graphql, ContextSlice, GraphqlOptions, ModelSchemaSlice};
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use parton_spicedb::{PartonAuthzSlice, Rel, SpiceDbRoles, SpiceDbSlice, Update};
use parton_temporal::TemporalSlice;
use parton_temporalize::TemporalizeSlice;
use parton_temporalize::{Op, Request as TzRequest, RequestInfo, TEMPORALIZE_REQUEST};
use parton_workflows::{WorkflowMutationsSlice, WorkflowsSlice, CORE_QUEUE};
use std::sync::Mutex;

/// One temporalize request a worker ran: the op, the workflow type, the
/// caller's role.
type Seen = (Op, Option<String>, Option<String>);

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
        ));
        Ok(req)
    }
}
use sandwich::{slice, Error, Jam, Loaf};
use sea_orm::ConnectionTrait;
use serde_json::{json, Value};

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

#[tokio::test(flavor = "multi_thread")]
async fn each_role_gets_its_schema_at_graphql_api() {
    let Some([url, endpoint, key, address, namespace]) = env() else {
        return;
    };
    let mut opts = ConnectOptions::new(url);
    opts.max_connections(4).sqlx_logging(false);
    let (loaf, report) = Jam::new("graphql-stack")
        .slice(SeaOrmSlice::new(opts))
        .slice(DataSlice::new().role_resolver(Arc::new(SpiceDbRoles::new().fully_consistent())))
        .slice(SpiceDbSlice::new(endpoint, key))
        .slice(PartonAuthzSlice)
        .slice(ModelSchemaSlice)
        .slice(TemporalizeSlice::new(
            b"0123456789abcdef0123456789abcdef".to_vec(),
        ))
        .slice(WorkflowsSlice)
        .slice(WorkflowMutationsSlice::new(["Config"]))
        .slice(Recorder::default())
        .slice(
            TemporalSlice::connect(&address, namespace)
                .unwrap()
                .worker(CORE_QUEUE)
                .worker(parton_temporalize::DEFAULT_QUEUE),
        )
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(ContextSlice)
        .slice(TestAuth)
        .slice(graphql(GraphqlOptions {
            admin_roles: vec!["admin".into()],
            csv: Some(Default::default()),
            ..Default::default()
        }))
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.initialize().await.unwrap();
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    for q in [
        "INSERT INTO roles (id, name, enabled) VALUES (1, 'admin', true), (2, 'reader', true)",
        "INSERT INTO sites (id, name, is_default, doc) VALUES (1, 'main', true, '{}')",
        "INSERT INTO site_roles (id, site_id, role_id, is_default, doc) VALUES (1, 1, 1, false, '{}'), (2, 1, 2, true, '{}')",
        "INSERT INTO users (id, user_name, disabled) VALUES (9, 'root', false)",
    ] {
        db.execute_unprepared(q).await.unwrap();
    }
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
        ])
        .await
        .unwrap();
    loaf.ready().await.unwrap();
    let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
    let base = format!("http://{addr}");

    let db2 = db.clone();
    let recorder = loaf.get::<Recorder>().unwrap();
    let outcome = tokio::spawn(async move {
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
            seen.iter().any(|(op, wf, role)| *op == Op::Mutate
                && wf.as_deref() == Some("mutateWorkflow")
                && role.as_deref() == Some("admin")),
            "{seen:?}"
        );
        assert!(
            seen.iter().any(|(op, wf, _)| *op == Op::Csv && wf.as_deref() == Some("csvWorkflow")),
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
            json!(1),
            "{users}"
        );
        let grant = gql(
            &base,
            Some(9),
            json!({"query": "mutation { grant(touch: [\"model:User#query@role:2#member\"]) }"}),
        )
        .await;
        assert!(grant["data"]["grant"].is_string(), "{grant}");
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
}

async fn shutdown(loaf: &Loaf) {
    loaf.shutdown().await.unwrap();
}

//! `@parton/ui`'s data layer against a real parton-rs server
//! (`test-support/spicedb-stack.sh -p parton-server --test ui_live`).
//!
//! Starts the `parton-server` slices on Postgres, SpiceDB and Temporal,
//! with parton-server's local login (`parton-auth-local` on memory
//! sessions: `POST /auth.api/login`) and a test login (`x-test-user: <id>`,
//! as the `parton-graphql` stack test does), imports a site whose items
//! carry a layout and sublayouts,
//! then runs `packages/ui`'s live tests (`vitest.live.config.ts`) with
//! `PARTON_URL` pointing at it. Skipped without the services, without
//! `node` on the `PATH` (the stack script mounts it with
//! `PARTON_DOCKER_EXTRA="-v $(command -v node):/usr/local/bin/node:ro"`),
//! or without `packages/ui/node_modules` (`pnpm install` there first).

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::Request;
use axum::middleware::Next;
use axum::Router;
use parton_auth_local::{set_password, AuthLocalSlice, Hasher};
use parton_axum::{AxumSlice, MemoryStore, HTTP_LAYERS};
use parton_core::UserRef;
use parton_data::{DataSlice, APP_ROLE};
use parton_gqljdt::GqljdtSlice;
use parton_graphql::{graphql, ContextSlice, GraphqlOptions, ModelSchemaSlice};
use parton_items::{import_site, ImportItem, ImportSet, ImportSite, ItemsSlice, MATERIALIZE};
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use parton_spicedb::{
    MaterializerSlice, PartonAuthzSlice, Rel, RlsPolicies, SpiceDbRoles, SpiceDbSlice, Update,
    MODEL_PERMISSIONS,
};
use parton_temporal::{QueueSet, TemporalSlice};
use parton_temporalize::TemporalizeSlice;
use parton_workflows::WorkflowsSlice;
use sandwich::{slice, Error, Jam};
use sea_orm::ConnectionTrait;
use serde_json::{json, Map, Value};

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
            eprintln!("skipped: needs DATABASE_URL (Postgres), SPICEDB_* and TEMPORAL_*");
            None
        }
    }
}

/// `packages/ui`, if its dependencies are installed and `node` runs.
fn ui_dir() -> Option<PathBuf> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../packages/ui");
    if !dir.join("node_modules/vitest").is_dir() {
        eprintln!("skipped: packages/ui/node_modules is missing (pnpm install there)");
        return None;
    }
    match std::process::Command::new("node").arg("--version").output() {
        Ok(o) if o.status.success() => Some(dir),
        _ => {
            eprintln!("skipped: no `node` on the PATH");
            None
        }
    }
}

/// Signs a request in as `x-test-user` (an outer layer, as a real login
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

/// `local`'s password (user 10, in the `admin` role on the site).
const LOCAL_PASSWORD: &str = "correct horse battery staple";

fn item(name: &str, values: Value, children: Vec<ImportItem>) -> ImportItem {
    ImportItem {
        name: name.into(),
        item_type: "folder".into(),
        template_path: None,
        values: values.as_object().cloned().unwrap_or_default(),
        private_values: Map::new(),
        children,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn ui_data_layer_against_parton_rs() {
    let Some([url, endpoint, key, address, namespace]) = env() else {
        return;
    };
    let Some(ui) = ui_dir() else {
        return;
    };
    let mut opts = ConnectOptions::new(url);
    opts.max_connections(4).sqlx_logging(false);
    let (loaf, report) = Jam::new("ui-live")
        // the startup checks judge a test run, not a production deployment
        .with_env("PARTON_ENV", "testing")
        .slice(SeaOrmSlice::new(opts))
        .slice(DataSlice::new().role_resolver(Arc::new(SpiceDbRoles::new().fully_consistent())))
        .slice(SpiceDbSlice::new(endpoint, key))
        .slice(PartonAuthzSlice)
        .slice(ModelSchemaSlice)
        .slice(
            MaterializerSlice::new()
                .materialize("item", &MATERIALIZE)
                .materialize("model", &MODEL_PERMISSIONS)
                .lease(Duration::from_secs(3)),
        )
        .slice(ItemsSlice::new().cache_ttl(Duration::ZERO))
        .slice(TemporalizeSlice::new(
            b"0123456789abcdef0123456789abcdef".to_vec(),
        ))
        .slice(WorkflowsSlice::new())
        .slice(
            TemporalSlice::connect(&address, namespace)
                .unwrap()
                // every queue the slices serve: parton.workflows, parton.core,
                // parton.<Model>, parton.functions
                .poll(QueueSet::All),
        )
        // as parton-server: sessions, and local login for the admin role
        .slice(AxumSlice::bind("127.0.0.1:0").sessions(MemoryStore::default()))
        .slice(AuthLocalSlice::new().admin_roles(["admin"]))
        .slice(ContextSlice::new())
        .slice(TestAuth)
        .slice(graphql(GraphqlOptions {
            admin_roles: vec!["admin".into()],
            csv: Some(Default::default()),
            ..Default::default()
        }))
        .slice(GqljdtSlice::new())
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.initialize().await.unwrap();
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    for q in [
        "INSERT INTO roles (id, name, enabled) VALUES (1, 'admin', true), (2, 'public', true)",
        "INSERT INTO sites (id, name, is_default, doc) VALUES (1, 'main', true, '{}')",
        "INSERT INTO site_roles (id, site_id, role_id, is_default, doc) VALUES (1, 1, 1, false, '{}'), (2, 1, 2, true, '{}')",
        "INSERT INTO users (id, user_name, first_name, disabled) VALUES (9, 'root', 'Root', false)",
        "INSERT INTO users (id, user_name, first_name, last_name, email, disabled) VALUES (10, 'local', 'Lo', 'Cal', 'local@example.test', false)",
    ] {
        db.execute_unprepared(q).await.unwrap();
    }
    // `local` signs in with a password (POST /auth.api/login)
    set_password(&db, &Hasher::default(), 10, LOCAL_PASSWORD)
        .await
        .unwrap();
    // every table the request role touches has policies (as parton-server)
    let mut policies = parton_items::policies(RlsPolicies::new(APP_ROLE));
    let registry = parton_data::models(&loaf)
        .await
        .unwrap()
        .registry()
        .unwrap();
    for m in registry.models.values() {
        policies = policies.model(&m.table, &m.name);
    }
    db.execute_unprepared(&policies.sql().unwrap())
        .await
        .unwrap();
    let authz = loaf.get::<SpiceDbSlice>().unwrap().authz().unwrap();
    let touch = |s: &str| Update::Touch(s.parse::<Rel>().unwrap());
    let mut grants = vec![
        touch("site_role:1#member@user:9"),
        touch("site_role:1#member@user:10"),
        touch("model:Site#query@role:2#member"),
    ];
    for model in registry.models.keys() {
        grants.push(touch(&format!("model:{model}#query@role:1#member")));
        grants.push(touch(&format!("model:{model}#mutate@role:1#member")));
    }
    authz.write(&grants).await.unwrap();
    loaf.ready().await.unwrap();

    // a site whose pages name their layout and sublayouts in their values
    let page = |name: &str, title: &str, extra: Value, children| {
        let mut v = json!({
            "displayName": title,
            "layout": {"path": "/layouts/main", "props": {"theme": "light"}},
            "sublayouts": [
                {"path": "/sublayouts/text", "placeholder": "main", "index": 1, "props": {"text": format!("{title} body")}},
                {"path": "/sublayouts/title", "placeholder": "main", "index": 0, "props": {}},
            ],
        });
        if let (Some(o), Some(e)) = (v.as_object_mut(), extra.as_object()) {
            o.extend(e.clone());
        }
        item(name, v, children)
    };
    let ids = import_site(
        &db,
        &authz,
        &ImportSite {
            site_id: 1,
            root: page(
                "root",
                "Home",
                json!({}),
                vec![
                    page(
                        "news",
                        "News",
                        json!({}),
                        vec![page("first", "First", json!({}), vec![])],
                    ),
                    page(
                        "shop",
                        "Shop",
                        json!({"dynamic": true, "layout": "/layouts/shop"}),
                        vec![],
                    ),
                    item(
                        "admin",
                        json!({"displayName": "Admin", "layout": "/layouts/main"}),
                        vec![],
                    ),
                ],
            ),
            roles: [(
                "admin".to_string(),
                vec![ImportSet {
                    r: true,
                    w: true,
                    p: true,
                    paths: vec!["/**".into()],
                }],
            )]
            .into_iter()
            .collect(),
        },
    )
    .await
    .unwrap();
    // everyone (anonymous included) reads /news (and /news/first through
    // it) and /shop; the root and /admin are the admin role's (a grant on
    // the root would reach every page under it)
    let public: Vec<Update> = ["/news", "/shop"]
        .iter()
        .map(|path| touch(&format!("item:{}#viewer@user:*", ids[*path])))
        .collect();
    authz.write(&public).await.unwrap();

    let base = format!(
        "http://{}",
        loaf.get::<AxumSlice>().unwrap().local_addr().unwrap()
    );
    // wait for the materializer: anonymous sees /news, the admin /admin
    let client = reqwest::Client::new();
    let page_of = |user: Option<&'static str>, uri: &'static str| {
        let mut r = client
            .post(format!("{base}/graphql.api"))
            .header("content-type", "application/json")
            .body(json!({"query": "query($u: String!) { getPage(uri: $u) }", "variables": {"u": uri}}).to_string());
        if let Some(u) = user {
            r = r.header("x-test-user", u);
        }
        async move { r.send().await.unwrap().json::<Value>().await.unwrap() }
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let anon = page_of(None, "/news").await;
        let admin = page_of(Some("9"), "/admin").await;
        if anon["data"]["getPage"]["name"] == "news" && admin["data"]["getPage"]["name"] == "admin"
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the grants never applied: {anon} {admin}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let mut cmd = tokio::process::Command::new("node");
    cmd.current_dir(&ui)
        .arg("node_modules/vitest/vitest.mjs")
        .arg("--run")
        .arg("--config")
        .arg("vitest.live.config.ts")
        .env("PARTON_URL", &base)
        .env("PARTON_ADMIN_USER", "9")
        .env("PARTON_LOCAL_USER", "local")
        .env("PARTON_LOCAL_PASSWORD", LOCAL_PASSWORD)
        .kill_on_drop(true);
    if let Ok(dir) = std::env::var("PARTON_UI_FIXTURES") {
        cmd.env("PARTON_UI_FIXTURES", dir);
    }
    let out = tokio::time::timeout(Duration::from_secs(180), cmd.output())
        .await
        .expect("the UI tests timed out")
        .expect("node did not start");
    println!("{}", String::from_utf8_lossy(&out.stdout));
    eprintln!("{}", String::from_utf8_lossy(&out.stderr));
    loaf.shutdown().await.unwrap();
    assert!(out.status.success(), "the UI's live tests failed");
}

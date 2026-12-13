//! `/file.api` against Postgres, SpiceDB and RustFS
//! (`test-support/spicedb-stack.sh -p parton-files --test stack`); skipped
//! without them.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::Request;
use axum::middleware::Next;
use axum::Router;
use parton_axum::{AxumSlice, HTTP_LAYERS};
use parton_core::UserRef;
use parton_data::DataSlice;
use parton_files::{FilesSlice, S3Config};
use parton_graphql::ContextSlice;
use parton_items::{import_site, ImportItem, ImportSet, ImportSite, ItemsSlice, MATERIALIZE};
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use parton_spicedb::{
    MaterializerSlice, PartonAuthzSlice, Rel, RlsPolicies, SpiceDbRoles, SpiceDbSlice, Update,
};
use sandwich::{slice, Error, Jam};
use sea_orm::ConnectionTrait;
use serde_json::{json, Value};

/// Signs a request in as `x-test-user`, outside the context layer.
struct TestAuth;

#[slice(name = "test-auth", depends(ContextSlice))]
impl TestAuth {
    #[on(HTTP_LAYERS)]
    async fn layer(self: Arc<Self>, app: Router) -> Result<Router, Error> {
        Ok(app.layer(axum::middleware::from_fn(
            |mut req: Request, next: Next| async move {
                if let Some(id) = req
                    .headers()
                    .get("x-test-user")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<i64>().ok())
                {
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

fn env_ok() -> bool {
    let get = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
    let ok = get("DATABASE_URL").is_some_and(|d| d.starts_with("postgres"))
        && get("SPICEDB_ENDPOINT").is_some()
        && get("S3_ENDPOINT").is_some();
    if !ok {
        eprintln!("skipped: needs DATABASE_URL (Postgres), SPICEDB_* and S3_*");
    }
    ok
}

fn folder(name: &str, children: Vec<ImportItem>) -> ImportItem {
    ImportItem {
        name: name.into(),
        item_type: "folder".into(),
        children,
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn files_follow_their_items() {
    if !env_ok() {
        return;
    }
    let mut opts = ConnectOptions::new(std::env::var("DATABASE_URL").unwrap());
    opts.max_connections(4).sqlx_logging(false);
    let (loaf, report) = Jam::new("files-stack")
        // the stack's RustFS is plain http on another container, which the
        // files slice refuses in production
        .with_env("PARTON_ENV", "testing")
        .slice(SeaOrmSlice::new(opts))
        .slice(DataSlice::new().role_resolver(Arc::new(SpiceDbRoles::new().fully_consistent())))
        .slice(SpiceDbSlice::from_env().unwrap())
        .slice(PartonAuthzSlice)
        .slice(
            MaterializerSlice::new()
                .materialize("item", &MATERIALIZE)
                .lease(Duration::from_secs(3)),
        )
        .slice(ItemsSlice::new())
        .slice(FilesSlice::new(S3Config::from_env().unwrap()))
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(ContextSlice::new())
        .slice(TestAuth)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.initialize().await.unwrap();
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    for q in [
        "INSERT INTO roles (id, name, enabled) VALUES (1, 'editor', true), (2, 'reader', true)",
        "INSERT INTO sites (id, name, is_default, doc) VALUES (1, 'main', true, '{}')",
        "INSERT INTO site_roles (id, site_id, role_id, is_default, doc) VALUES (1, 1, 1, false, '{}'), (2, 1, 2, true, '{}')",
        "INSERT INTO users (id, user_name, disabled) VALUES (7, 'reader', false), (9, 'editor', false)",
    ] {
        db.execute_unprepared(q).await.unwrap();
    }
    let policies = parton_files::policies(parton_items::policies(RlsPolicies::new("parton_app")));
    db.execute_unprepared(&policies.sql().unwrap())
        .await
        .unwrap();
    loaf.ready().await.unwrap();
    // every dependency's readiness check passes on the live stack: the
    // database, SpiceDB and the bucket
    let report = loaf.readiness().await;
    assert!(report.is_ok(), "{report}");
    for name in ["database", "spicedb", "bucket"] {
        assert!(
            report.checks.iter().any(|c| c.name == name && c.is_ok()),
            "{name}: {report}"
        );
    }
    let authz = loaf.get::<SpiceDbSlice>().unwrap().authz().unwrap();
    let mut roles = std::collections::BTreeMap::new();
    roles.insert(
        "reader".to_string(),
        vec![ImportSet {
            r: true,
            w: false,
            p: false,
            paths: vec!["/news/**".into()],
        }],
    );
    roles.insert(
        "editor".to_string(),
        vec![ImportSet {
            r: true,
            w: true,
            p: false,
            paths: vec!["/**".into()],
        }],
    );
    let ids = import_site(
        &db,
        &authz,
        &ImportSite {
            site_id: 1,
            root: folder(
                "root",
                vec![folder("news", vec![]), folder("private", vec![])],
            ),
            roles,
        },
    )
    .await
    .unwrap();
    authz
        .write(&[
            Update::Touch("site_role:1#member@user:9".parse::<Rel>().unwrap()),
            Update::Touch("site_role:2#member@user:7".parse::<Rel>().unwrap()),
        ])
        .await
        .unwrap();
    let base = format!(
        "http://{}",
        loaf.get::<AxumSlice>().unwrap().local_addr().unwrap()
    );

    let store = loaf.get::<FilesSlice>().unwrap().store().unwrap();
    let db = db.clone();
    let outcome = tokio::spawn(async move {
        let http = reqwest::Client::new();
        let upload = |user: i64, item: i32, body: &'static [u8], preflight: bool| {
            let http = http.clone();
            let base = base.clone();
            async move {
                let form = reqwest::multipart::Form::new()
                    .text("itemId", item.to_string())
                    .part(
                        "file",
                        reqwest::multipart::Part::bytes(body)
                            .file_name("note.txt")
                            .mime_str("text/plain")
                            .unwrap(),
                    );
                let mut r = http
                    .post(format!("{base}/file.api"))
                    .header("x-test-user", user.to_string())
                    .multipart(form);
                if preflight {
                    r = r.header("graphql-require-preflight", "1");
                }
                r.send().await.unwrap()
            }
        };
        let download = |user: Option<i64>, id: i64| {
            let http = http.clone();
            let base = base.clone();
            async move {
                let mut r = http.get(format!("{base}/file.api/{id}"));
                if let Some(u) = user {
                    r = r.header("x-test-user", u.to_string());
                }
                r.send().await.unwrap()
            }
        };
        let news = ids["/news"];
        let private = ids["/private"];
        // the editor's grant has to reach the materialized tables first
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let created: Value = loop {
            let r = upload(9, news, b"hello news", true).await;
            if r.status() == 201 {
                break r.json().await.unwrap();
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the editor could never upload: {}",
                r.status()
            );
            tokio::time::sleep(Duration::from_millis(300)).await;
        };
        let id = created["id"].as_i64().unwrap();
        assert_eq!(created["uri"], json!(format!("/file.api/{id}")));
        // no preflight header: refused before anything happens
        assert_eq!(upload(9, news, b"x", false).await.status(), 400);
        // a reader may not add files
        assert_eq!(upload(7, news, b"x", true).await.status(), 403);

        // the reader sees /news, so its file; anonymous sees nothing
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let r = download(Some(7), id).await;
            if r.status() == 200 {
                assert_eq!(r.headers()["content-type"], "text/plain");
                assert_eq!(&r.bytes().await.unwrap()[..], b"hello news");
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the reader never got the file: {}",
                r.status()
            );
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        assert_eq!(download(None, id).await.status(), 404);

        // a file under /private: the editor reads it, the reader gets 404
        let secret: Value = upload(9, private, b"secret", true)
            .await
            .json()
            .await
            .unwrap();
        let sid = secret["id"].as_i64().unwrap();
        assert_eq!(download(Some(9), sid).await.status(), 200);
        assert_eq!(download(Some(7), sid).await.status(), 404);
        assert_eq!(download(Some(7), 999_999).await.status(), 404);

        // removing: like adding, it takes `edit` on the item; a file the
        // caller cannot see is a 404
        let remove = |user: Option<i64>, id: i64| {
            let http = http.clone();
            let base = base.clone();
            async move {
                let mut r = http.delete(format!("{base}/file.api/{id}"));
                if let Some(u) = user {
                    r = r.header("x-test-user", u.to_string());
                }
                r.send().await.unwrap()
            }
        };
        assert_eq!(
            remove(Some(7), id).await.status(),
            403,
            "a reader may not remove"
        );
        assert_eq!(remove(None, id).await.status(), 404);
        assert_eq!(remove(Some(7), sid).await.status(), 404);
        assert_eq!(download(Some(7), id).await.status(), 200, "still there");
        let key = db
            .query_one_raw(sea_orm::Statement::from_sql_and_values(
                sea_orm::DbBackend::Postgres,
                "SELECT key FROM files WHERE id = $1",
                [(id as i32).into()],
            ))
            .await
            .unwrap()
            .unwrap()
            .try_get::<String>("", "key")
            .unwrap();
        assert_eq!(remove(Some(9), id).await.status(), 204);
        assert_eq!(download(Some(9), id).await.status(), 404);
        assert_eq!(remove(Some(9), id).await.status(), 404);
        // and the object went with the row
        assert!(store.get(&key).await.is_err(), "the object is gone");
    })
    .await;
    loaf.shutdown().await.unwrap();
    if let Err(e) = outcome {
        std::panic::resume_unwind(e.into_panic());
    }
}

use std::sync::Arc;

use axum::extract::Request;
use axum::middleware::Next;
use axum::Router;
use gqlize::ormize::describe;
use gqlize::{Models, SchemaOptions};
use parton_axum::{AxumSlice, HTTP_LAYERS};
use parton_core::{PartonContext, RoleRef};
use parton_gqlize::GqlizeSlice;
use parton_gqljdt::{jtd_min, GqljdtSlice};
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use sandwich::{slice, Error, Jam};

mod note {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "notes")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub text: String,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

#[test]
fn dates_are_timestamps() {
    let jtd = jtd_min("scalar GQLTDate\ntype Query { at: GQLTDate, n: Int }").unwrap();
    let text = jtd.to_string();
    assert!(
        text.contains("timestamp") || text.contains("\"tz\""),
        "{text}"
    );
}

/// Plays `parton-graphql`'s context layer: `x-role` is the caller's role id.
struct Ctx;

#[slice(name = "test-context")]
impl Ctx {
    #[on(HTTP_LAYERS)]
    async fn layer(self: Arc<Self>, app: Router) -> Result<Router, Error> {
        Ok(app.layer(axum::middleware::from_fn(
            |mut req: Request, next: Next| async move {
                if let Some(id) = req
                    .headers()
                    .get("x-role")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<i64>().ok())
                {
                    let mut ctx = PartonContext::anonymous();
                    ctx.role = Some(RoleRef {
                        id,
                        name: format!("r{id}"),
                    });
                    req.extensions_mut().insert(ctx);
                }
                next.run(req).await
            },
        )))
    }
}

#[tokio::test]
async fn each_role_gets_its_own_document() {
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).sqlx_logging(false);
    let gqlize = GqlizeSlice::new(Models::new().model(describe::<note::Entity>("Note")))
        .unwrap()
        .variants(|_| async {
            Ok(vec![
                (parton_core::role_hex(12), SchemaOptions::default()),
                (parton_core::role_hex(13), SchemaOptions::default()),
            ])
        });
    let (loaf, _) = Jam::new("gqljdt")
        .slice(SeaOrmSlice::new(opts))
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(gqlize)
        .slice(GqljdtSlice::new())
        .slice(Ctx)
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let base = format!(
        "http://{}",
        loaf.get::<AxumSlice>().unwrap().local_addr().unwrap()
    );
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let get = |path: &str, role: Option<i64>| {
        let mut r = client.get(format!("{base}{path}"));
        if let Some(id) = role {
            r = r.header("x-role", id.to_string());
        }
        r.send()
    };
    let to_own = get("/gqljdt.api", Some(12)).await.unwrap();
    assert_eq!(to_own.headers()["location"], "/gqljdt.api/3132");
    let anon = get("/gqljdt.api", None).await.unwrap();
    assert_eq!(anon.headers()["location"], "/");
    // another role's document redirects to the caller's own
    let other = get("/gqljdt.api/3133", Some(12)).await.unwrap();
    assert_eq!(other.headers()["location"], "/gqljdt.api/3132");
    let doc = get("/gqljdt.api/3132", Some(12)).await.unwrap();
    assert_eq!(doc.headers()["content-type"], "application/cbor");
    let bytes = doc.bytes().await.unwrap();
    let value: serde_json::Value = ciborium::from_reader(bytes.as_ref()).unwrap();
    assert!(value.to_string().contains("Note"), "{value}");
    loaf.shutdown().await.unwrap();
}

/// A permission that hides every model: what a role with no grants gets.
struct Nothing;

impl gqlize::ormize::permission::Permission for Nothing {
    fn model(&self, _: &str) -> bool {
        false
    }
}

#[tokio::test]
async fn documents_follow_schema_rebuilds() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).sqlx_logging(false);
    let hidden = Arc::new(AtomicBool::new(true));
    let h = hidden.clone();
    let gqlize = GqlizeSlice::new(Models::new().model(describe::<note::Entity>("Note")))
        .unwrap()
        .variants(move |_| {
            let hide = h.load(Ordering::SeqCst);
            async move {
                let mut o = SchemaOptions::default();
                if hide {
                    o.permission = Some(Arc::new(Nothing));
                }
                Ok(vec![(parton_core::role_hex(12), o)])
            }
        });
    let (loaf, _) = Jam::new("gqljdt-rebuild")
        .slice(SeaOrmSlice::new(opts))
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(gqlize)
        .slice(GqljdtSlice::new().json())
        .slice(Ctx)
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let base = format!(
        "http://{}",
        loaf.get::<AxumSlice>().unwrap().local_addr().unwrap()
    );
    let doc = || async {
        reqwest::Client::new()
            .get(format!("{base}/gqljdt.api/3132"))
            .header("x-role", "12")
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap()
    };
    assert!(!doc().await.contains("Note"));
    // graphql-jtd validates the SDL: the schema of a role that sees nothing
    // must still be a valid one
    for (key, sdl) in loaf.get::<GqlizeSlice>().unwrap().sdls() {
        jtd_min(&sdl).unwrap_or_else(|e| panic!("{key}: {e}\n{sdl}"));
    }
    // the role's permissions change: gqlize rebuilds, the document follows
    hidden.store(false, Ordering::SeqCst);
    loaf.get::<GqlizeSlice>()
        .unwrap()
        .rebuild_variants(loaf.clone())
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if doc().await.contains("Note") {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the document never followed"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    loaf.shutdown().await.unwrap();
}

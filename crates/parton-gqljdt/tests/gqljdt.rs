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

mod blob {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "blobs")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub data: Json,
        pub bytes: Vec<u8>,
        pub at: DateTimeUtc,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

/// Collects the message of every ERROR event (graphql-jtd logs one for each
/// scalar the resolver leaves unmapped).
#[derive(Clone, Default)]
struct Errors(Arc<std::sync::Mutex<Vec<String>>>);

impl Errors {
    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

struct Message<'a>(&'a mut String);

impl tracing::field::Visit for Message<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            *self.0 = format!("{value:?}");
        }
    }
}

impl tracing::Subscriber for Errors {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        if *event.metadata().level() == tracing::Level::ERROR {
            let mut msg = String::new();
            event.record(&mut Message(&mut msg));
            self.0
                .lock()
                .unwrap()
                .push(format!("{}: {msg}", event.metadata().target()));
        }
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// What the resolver mapped before gqlize's other scalars were mapped
/// explicitly: `GQLTDate` only, graphql-jtd falling back to `unknown` (and
/// logging an error) for the rest.
fn jtd_min_date_only(sdl: &str) -> serde_json::Value {
    let resolve = |_: &str,
                   ty: &graphql_jtd::apollo_compiler::schema::Type,
                   _: &graphql_jtd::CurrentObject<'_>| {
        (ty.inner_named_type().as_str() == "GQLTDate").then_some(graphql_jtd::JtdMinType::Timestamp)
    };
    let options = graphql_jtd::JtdMinOptions {
        custom_scalar_resolver: Some(Box::new(resolve)),
        ..Default::default()
    };
    serde_json::to_value(graphql_jtd::generate_jtd_min_from_sdl(sdl, &options).unwrap()).unwrap()
}

#[test]
fn gqlize_scalars_are_unknown_without_an_error() {
    let errors = Errors::default();
    let _guard = tracing::subscriber::set_default(errors.clone());
    let sdl = "scalar GQLTDate\nscalar GQLTJson\nscalar GQLTUpload\nscalar GQLTBigInt\nscalar IP\n\
               type Query { at: GQLTDate, json: GQLTJson, list: [GQLTJson!], file: GQLTUpload, \
               big: GQLTBigInt, ip: IP, n: Int }";
    let jtd = jtd_min(sdl).unwrap();
    assert_eq!(errors.take(), Vec::<String>::new());
    // the same document as before, when graphql-jtd fell back to unknown
    assert_eq!(jtd, jtd_min_date_only(sdl));
    // which the old resolver only reached by logging each one
    assert_eq!(errors.take().len(), 5, "the fallback is what logged");
    // a scalar gqlize does not serve is still graphql-jtd's to report
    jtd_min("scalar Other\ntype Query { o: Other }").unwrap();
    assert_eq!(errors.take().len(), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn served_documents_are_unchanged_and_log_no_error() {
    let errors = Errors::default();
    let _guard = tracing::subscriber::set_default(errors.clone());
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).sqlx_logging(false);
    let gqlize = GqlizeSlice::new(
        Models::new()
            .model(describe::<note::Entity>("Note"))
            .model(describe::<blob::Entity>("Blob")),
    )
    .unwrap()
    .variants(|_| async { Ok(vec![(parton_core::role_hex(12), SchemaOptions::default())]) });
    let (loaf, _) = Jam::new("gqljdt-scalars")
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
    let served = reqwest::Client::new()
        .get(format!("{base}/gqljdt.api/3132"))
        .header("x-role", "12")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let served: serde_json::Value = serde_json::from_str(&served).unwrap();
    let logged = errors.take();
    assert!(
        !logged.iter().any(|e| e.starts_with("graphql_jtd")),
        "{logged:?}"
    );
    let sdls = loaf.get::<GqlizeSlice>().unwrap().sdls();
    let (_, sdl) = sdls.iter().find(|(k, _)| k == "3132").unwrap();
    for scalar in ["GQLTJson", "GQLTUpload", "GQLTDate"] {
        assert!(sdl.contains(&format!("scalar {scalar}")), "{scalar}\n{sdl}");
    }
    assert_eq!(served, jtd_min_date_only(sdl));
    loaf.shutdown().await.unwrap();
}

use std::sync::Arc;

use gqlize::engine::Engine;
use gqlize::exec::{Executor, Request};
use gqlize::SchemaOptions;
use parton_core::{ContextRequest, PartonContext, UserRef};
use parton_data::{
    doc_hash, role, site, site_role, user, DataSlice, FieldHashSlice, RoleUpsertSlice,
};
use parton_sea_orm::{ConnectOptions, Db, SchemaMode, SeaOrmSlice, DB_READY};
use sandwich::{slice, Error, Jam, Loaf, ResultExt};
use sea_orm::{ActiveModelTrait, ColumnTrait, EntityTrait, QueryFilter, Set};
use serde_json::{json, Map, Value};

struct Seed;

#[slice(name = "seed", depends(RoleUpsertSlice))]
impl Seed {
    #[on(DB_READY)]
    async fn seed(self: Arc<Self>, db: Db, data: sandwich::Dep<DataSlice>) -> Result<(), Error> {
        let role = |name: &'static str| {
            let db = db.clone();
            async move {
                role::Entity::find()
                    .filter(role::Column::Name.eq(name))
                    .one(&*db)
                    .await
                    .handler_err()?
                    .ok_or_else(|| Error::msg(format!("no role {name}")))
            }
        };
        let (admin, public, member) = (
            role("admin").await?,
            role("public").await?,
            role("member").await?,
        );
        let main = site::ActiveModel {
            name: Set("main".into()),
            is_default: Set(true),
            doc: Set(json!({"hostnames": ["www.example"]})),
            ..Default::default()
        }
        .insert(&*db)
        .await
        .handler_err()?;
        let intranet = site::ActiveModel {
            name: Set("intranet".into()),
            is_default: Set(false),
            doc: Set(json!({"hostnames": ["Intranet.Example"]})),
            ..Default::default()
        }
        .insert(&*db)
        .await
        .handler_err()?;
        for (site_id, role_id, is_default) in [
            (main.id, public.id, true),
            (main.id, admin.id, false),
            (intranet.id, member.id, true),
        ] {
            site_role::ActiveModel {
                site_id: Set(site_id),
                role_id: Set(role_id),
                is_default: Set(is_default),
                doc: Set(json!({})),
                ..Default::default()
            }
            .insert(&*db)
            .await
            .handler_err()?;
        }
        for (name, role_id) in [("ann", member.id), ("bob", member.id), ("root", admin.id)] {
            user::ActiveModel {
                user_name: Set(name.into()),
                disabled: Set(false),
                role_id: Set(Some(role_id)),
                ..Default::default()
            }
            .insert(&*db)
            .await
            .handler_err()?;
        }
        data.invalidate();
        Ok(())
    }
}

async fn app() -> Loaf {
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).sqlx_logging(false);
    let (loaf, report) = Jam::new("data-test")
        .slice(SeaOrmSlice::new(opts))
        .slice(DataSlice::new())
        .slice(FieldHashSlice::new())
        .slice(
            RoleUpsertSlice::new()
                .role("admin")
                .role("public")
                .role("member"),
        )
        .slice(Seed)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    loaf
}

fn user_ref(id: i64, role_id: i64) -> UserRef {
    UserRef {
        id,
        user_name: format!("u{id}"),
        email: None,
        role_id: Some(role_id),
    }
}

async fn role_id(loaf: &Loaf, name: &str) -> i64 {
    parton_core::roles(loaf)
        .await
        .unwrap()
        .into_iter()
        .find(|r| r.name == name)
        .unwrap()
        .id
}

#[tokio::test]
async fn roles_come_from_the_database() {
    let loaf = app().await;
    let names: Vec<String> = parton_core::roles(&loaf)
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.name)
        .collect();
    assert_eq!(names, ["admin", "public", "member"]);
    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn anonymous_callers_get_the_default_site_and_its_default_role() {
    let loaf = app().await;
    let ctx = PartonContext::anonymous()
        .create(&loaf, ContextRequest::host("unknown.example"))
        .await
        .unwrap();
    assert_eq!(ctx.site.unwrap().name, "main");
    assert_eq!(ctx.role.unwrap().name, "public");
    assert!(ctx.site_role.unwrap().default);

    // the hostname picks the site (case-insensitively)
    let ctx = PartonContext::anonymous()
        .create(&loaf, ContextRequest::host("intranet.example"))
        .await
        .unwrap();
    assert_eq!(ctx.site.unwrap().name, "intranet");
    assert_eq!(ctx.role.unwrap().name, "member");
    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn users_get_their_own_role_and_explicit_roles_are_kept() {
    let loaf = app().await;
    let admin = role_id(&loaf, "admin").await;
    let public = role_id(&loaf, "public").await;
    let ctx = PartonContext::user(user_ref(3, admin))
        .create(&loaf, ContextRequest::host("www.example"))
        .await
        .unwrap();
    assert_eq!(ctx.role.as_ref().unwrap().name, "admin");
    assert_eq!(ctx.site_role.unwrap().role_id, admin);

    // an explicit role is not replaced by the user's
    let mut explicit = PartonContext::user(user_ref(3, admin));
    explicit.role = Some(
        parton_core::roles(&loaf)
            .await
            .unwrap()
            .into_iter()
            .find(|r| r.id == public)
            .unwrap(),
    );
    let ctx = explicit
        .create(&loaf, ContextRequest::host("www.example"))
        .await
        .unwrap();
    assert_eq!(ctx.role.unwrap().name, "public");

    // the system override is left alone
    let ctx = PartonContext::system()
        .create(&loaf, ContextRequest::host("www.example"))
        .await
        .unwrap();
    assert!(ctx.override_ && ctx.site.is_none());
    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_disabled_role_falls_back_to_the_site_default() {
    let loaf = app().await;
    let admin = role_id(&loaf, "admin").await;
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let r = role::Entity::find_by_id(admin as i32)
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    let mut am: role::ActiveModel = r.into();
    am.enabled = Set(false);
    am.update(&db).await.unwrap();
    loaf.get::<DataSlice>().unwrap().invalidate();

    let ctx = PartonContext::user(user_ref(3, admin))
        .create(&loaf, ContextRequest::host("www.example"))
        .await
        .unwrap();
    assert_eq!(ctx.role.unwrap().name, "public");
    loaf.shutdown().await.unwrap();
}

async fn upsert_into(path: &str, mode: SchemaMode, roles: &[&str]) -> Loaf {
    let mut opts = ConnectOptions::new(format!("sqlite://{path}?mode=rwc"));
    opts.max_connections(1).sqlx_logging(false);
    let upsert = roles.iter().fold(RoleUpsertSlice::new(), |u, r| u.role(*r));
    let (loaf, _) = Jam::new("upsert")
        .slice(SeaOrmSlice::new(opts).schema_mode(mode))
        .slice(DataSlice::new())
        .slice(upsert)
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    loaf
}

#[tokio::test]
async fn role_upsert_creates_missing_roles_once() {
    let path =
        std::env::temp_dir().join(format!("parton-data-upsert-{}.sqlite", std::process::id()));
    let path = path.to_str().unwrap().to_string();
    let _ = std::fs::remove_file(&path);

    let loaf = upsert_into(&path, SchemaMode::Apply, &["admin"]).await;
    let first = parton_core::roles(&loaf).await.unwrap();
    loaf.shutdown().await.unwrap();
    let loaf = upsert_into(&path, SchemaMode::None, &["admin", "public"]).await;
    let second = parton_core::roles(&loaf).await.unwrap();
    loaf.shutdown().await.unwrap();
    let _ = std::fs::remove_file(&path);

    assert_eq!(first.len(), 1);
    assert_eq!(second.len(), 2);
    assert_eq!(second[0].id, first[0].id, "an existing role is kept");
}

#[tokio::test]
async fn a_site_can_be_named_by_id() {
    let loaf = app().await;
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let intranet = site::Entity::find()
        .filter(site::Column::Name.eq("intranet"))
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    let ctx = PartonContext::anonymous()
        .create(
            &loaf,
            ContextRequest {
                hostname: Some("www.example".into()),
                site_id: Some(intranet.id.into()),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        ctx.site.unwrap().name,
        "intranet",
        "the id wins over the host"
    );
    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn field_hash_keeps_doc_hash_in_step_on_gqlize_writes() {
    let loaf = app().await;
    let registry = Arc::new(
        parton_data::models(&loaf)
            .await
            .unwrap()
            .registry()
            .unwrap(),
    );
    let options = parton_data::with_current_user(SchemaOptions::default());
    let schema = gqlize::try_build(&registry, &options).unwrap();
    // the executor runs the engine under the schema's own options
    let engine = Engine::new(registry, SeaOrmSlice::from_loaf(&loaf).unwrap());
    let ex = Executor::new(schema, Arc::new(engine));
    let doc = json!({"hostnames": ["new.example"]});
    let vars: Map<String, Value> = json!({"doc": doc}).as_object().cloned().unwrap();
    let created = ex
        .execute(
            Request::new("mutation($doc: GQLTJson!) { models { Site(create: [{ name: \"new\", isDefault: false, doc: $doc }]) { docHash } } }")
                .context(PartonContext::system().to_json())
                .variables(vars),
        )
        .await
        .to_json();
    assert_eq!(
        created["data"]["models"]["Site"][0]["docHash"],
        json!(doc_hash(&doc)),
        "{created}"
    );
    loaf.shutdown().await.unwrap();
}

/// A role that reads sites only.
struct SitesOnly;

impl gqlize::ormize::permission::Permission for SitesOnly {
    fn model(&self, m: &str) -> bool {
        m == "Site"
    }
    fn query(&self, m: &str) -> bool {
        m == "Site"
    }
    fn mutation(&self, _m: &str) -> bool {
        false
    }
    fn field(&self, m: &str, _f: &str) -> bool {
        m == "Site"
    }
    fn relationship(&self, m: &str, _r: &str, t: &str) -> bool {
        m == "Site" && t == "Site"
    }
    fn query_class_methods(&self, m: &str, _method: &str) -> bool {
        m == "Site"
    }
    fn mutation_class_methods(&self, _m: &str, _method: &str) -> bool {
        false
    }
}

#[tokio::test]
async fn get_current_user_answers_the_callers_own_user_for_any_role() {
    let loaf = app().await;
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let me = user::ActiveModel {
        user_name: Set("me".into()),
        first_name: Set(Some("Me".into())),
        email: Set(Some("me@example".into())),
        disabled: Set(false),
        ..Default::default()
    }
    .insert(&db)
    .await
    .unwrap();
    let registry = Arc::new(
        parton_data::models(&loaf)
            .await
            .unwrap()
            .registry()
            .unwrap(),
    );
    // a role that may not read users at all
    let options = parton_data::with_current_user(SchemaOptions {
        permission: Some(Arc::new(SitesOnly)),
        ..Default::default()
    });
    let schema = gqlize::try_build(&registry, &options).unwrap();
    let sdl = schema.sdl();
    assert!(sdl.contains("getCurrentUser: CurrentUser"), "{sdl}");
    // the User type itself is not reachable (nothing names it)
    assert!(!sdl.contains("\ntype User "), "{sdl}");
    let engine = Engine::new(registry, db);
    let ex = Executor::new(schema, Arc::new(engine));
    let q = "{ classMethods { User { getCurrentUser { id userName firstName lastName email disabled role { id name } } } } }";
    let run = |ctx: Value| {
        let ex = &ex;
        async move { ex.execute(Request::new(q).context(ctx)).await.to_json() }
    };
    let anon = run(PartonContext::anonymous().to_json()).await;
    assert_eq!(
        anon["data"]["classMethods"]["User"]["getCurrentUser"],
        Value::Null,
        "{anon}"
    );
    let ctx = PartonContext::user(UserRef {
        id: me.id.into(),
        user_name: "me".into(),
        email: None,
        role_id: None,
    })
    .create(&loaf, ContextRequest::host("www.example"))
    .await
    .unwrap();
    let role = ctx.role.clone().unwrap();
    let got = run(ctx.to_json()).await;
    assert_eq!(
        got["data"]["classMethods"]["User"]["getCurrentUser"],
        json!({
            "id": me.id, "userName": "me", "firstName": "Me", "lastName": null,
            "email": "me@example", "disabled": false,
            "role": {"id": role.id, "name": role.name},
        }),
        "{got}"
    );
    // no other part of User: no list, no fields beyond the id
    let list = ex
        .execute(
            Request::new("{ models { User { edges { node { id } } } } }").context(ctx.to_json()),
        )
        .await
        .to_json();
    assert!(list["errors"].is_array(), "{list}");
    let field = ex
        .execute(
            Request::new("{ node(id: \"x\") { ... on User { userName } } }").context(ctx.to_json()),
        )
        .await
        .to_json();
    assert!(field["errors"].is_array(), "{field}");
    loaf.shutdown().await.unwrap();
}

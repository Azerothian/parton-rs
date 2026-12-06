//! The engine in-process (no Temporal server): every call goes through
//! the same hook an activity does.

use std::sync::{Arc, Mutex};

use parton_core::{PartonContext, UserRef};
use parton_data::{role, site, site_role, user, DataSlice, RoleUpsertSlice};
use parton_sea_orm::{ConnectOptions, Db, SeaOrmSlice, DB_READY};
use parton_spicedb::{SpiceDbPermission, SpiceDbPermissions};
use parton_temporalize::{
    ErrorType, Op, Request, RequestInfo, TemporalizeSlice, TEMPORALIZE_REQUEST,
};
use sandwich::{slice, Error, Jam, Loaf, ResultExt};
use sea_orm::{ActiveModelTrait, ColumnTrait, EntityTrait, QueryFilter, Set};
use serde_json::{json, Value};

const KEY: &[u8] = b"0123456789abcdef0123456789abcdef";

struct Seed;

#[slice(name = "seed", depends(RoleUpsertSlice))]
impl Seed {
    #[on(DB_READY)]
    async fn seed(self: Arc<Self>, db: Db) -> Result<(), Error> {
        let role = |name: &'static str| {
            let db = db.clone();
            async move {
                role::Entity::find()
                    .filter(role::Column::Name.eq(name))
                    .one(&*db)
                    .await
                    .handler_err()?
                    .ok_or_else(|| Error::msg("no role"))
            }
        };
        let (admin, member) = (role("admin").await?, role("member").await?);
        let main = site::ActiveModel {
            name: Set("main".into()),
            is_default: Set(true),
            doc: Set(json!({"hostnames": ["www.example"]})),
            ..Default::default()
        }
        .insert(&*db)
        .await
        .handler_err()?;
        site_role::ActiveModel {
            site_id: Set(main.id),
            role_id: Set(member.id),
            is_default: Set(true),
            doc: Set(json!({})),
            ..Default::default()
        }
        .insert(&*db)
        .await
        .handler_err()?;
        for (name, role_id, disabled) in [
            ("ann", member.id, false),
            ("bob", member.id, false),
            ("root", admin.id, false),
            ("gone", member.id, true),
        ] {
            user::ActiveModel {
                user_name: Set(name.into()),
                disabled: Set(disabled),
                role_id: Set(Some(role_id)),
                ..Default::default()
            }
            .insert(&*db)
            .await
            .handler_err()?;
        }
        Ok(())
    }
}

/// Only the system deletes; records what it saw.
#[derive(Default)]
struct Guard {
    seen: Mutex<Vec<(Op, Option<String>)>>,
}

#[slice(name = "guard", depends(TemporalizeSlice))]
impl Guard {
    #[on(TEMPORALIZE_REQUEST)]
    async fn guard(
        self: Arc<Self>,
        info: Arc<RequestInfo>,
        req: Request,
    ) -> Result<Request, Error> {
        let role = info.context.role.as_ref().map(|r| r.name.clone());
        self.seen
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((info.op, role));
        if info.op == Op::Destroy && !info.context.override_ {
            return Err(Error::msg("only the system deletes"));
        }
        Ok(req)
    }
}

/// `admin` reads and writes users and sites; `member` reads sites only.
async fn app() -> Loaf {
    let perms = SpiceDbPermissions::new();
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).sqlx_logging(false);
    let (loaf, report) = Jam::new("temporalize-test")
        .slice(SeaOrmSlice::new(opts))
        .slice(DataSlice::new())
        .slice(RoleUpsertSlice::new().role("admin").role("member"))
        .slice(Seed)
        // SpiceDB's permission plugin, set directly (no SpiceDB here)
        .slice(TemporalizeSlice::new(KEY).permissions(perms.clone()))
        .slice(Guard::default())
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    for r in parton_core::roles(&loaf).await.unwrap() {
        let p = match r.name.as_str() {
            "admin" => SpiceDbPermission::from_models(["User", "Site"], ["User", "Site"]),
            _ => SpiceDbPermission::from_models(["Site"], Vec::<String>::new()),
        };
        perms.set(r.id, p);
    }
    loaf
}

async fn user_id(loaf: &Loaf, name: &str) -> i64 {
    let db = SeaOrmSlice::from_loaf(loaf).unwrap();
    user::Entity::find()
        .filter(user::Column::UserName.eq(name))
        .one(&db)
        .await
        .unwrap()
        .unwrap()
        .id
        .into()
}

fn signed(loaf: &Loaf, user: Option<i64>) -> Value {
    let ctx = match user {
        Some(id) => PartonContext::user(UserRef {
            id,
            user_name: String::new(),
            email: None,
            role_id: None,
        }),
        None => PartonContext::anonymous(),
    };
    loaf.get::<TemporalizeSlice>()
        .unwrap()
        .sign(&ctx, Some("www.example"))
}

async fn run(loaf: &Loaf, op: Op, req: Request) -> Result<Value, parton_temporalize::Failure> {
    let engine = loaf.get::<TemporalizeSlice>().unwrap().engine().unwrap();
    engine.run(op, &req).await
}

fn kind(r: Result<Value, parton_temporalize::Failure>) -> Option<ErrorType> {
    r.expect_err("expected a refusal").kind
}

#[tokio::test]
async fn a_signed_context_is_rebuilt_from_the_database() {
    let loaf = app().await;
    let ann = user_id(&loaf, "ann").await;
    let root = user_id(&loaf, "root").await;
    // ann (member) may not reach users at all; root (admin) counts them
    let mine = run(
        &loaf,
        Op::Count,
        Request::new("User", signed(&loaf, Some(ann))),
    )
    .await;
    assert_eq!(kind(mine), Some(ErrorType::UnknownModel));
    let all = run(
        &loaf,
        Op::Count,
        Request::new("User", signed(&loaf, Some(root))),
    )
    .await;
    assert_eq!(all.unwrap(), json!(4));

    // a role change takes effect on the next call: the role is looked up,
    // never carried
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let admin = role::Entity::find()
        .filter(role::Column::Name.eq("admin"))
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    let mut am: user::ActiveModel = user::Entity::find_by_id(ann as i32)
        .one(&db)
        .await
        .unwrap()
        .unwrap()
        .into();
    am.role_id = Set(Some(admin.id));
    am.update(&db).await.unwrap();
    let promoted = run(
        &loaf,
        Op::Count,
        Request::new("User", signed(&loaf, Some(ann))),
    )
    .await;
    assert_eq!(promoted.unwrap(), json!(4));
    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn unsigned_forged_expired_and_disabled_contexts_are_refused() {
    let loaf = app().await;
    let ann = user_id(&loaf, "ann").await;
    let root = user_id(&loaf, "root").await;
    let gone = user_id(&loaf, "gone").await;

    let unsigned =
        json!({"user": {"id": root}, "role": {"id": 1, "name": "admin"}, "override": true});
    assert_eq!(
        kind(run(&loaf, Op::Count, Request::new("User", unsigned)).await),
        Some(ErrorType::Forbidden)
    );
    // ann's signature, root's id
    let mut tampered = signed(&loaf, Some(ann));
    tampered["userId"] = json!(root);
    assert_eq!(
        kind(run(&loaf, Op::Count, Request::new("User", tampered)).await),
        Some(ErrorType::Forbidden)
    );
    // signed with another key
    let other = parton_temporalize::ContextSigner::new(b"another key".to_vec())
        .sign(&PartonContext::system(), None);
    assert_eq!(
        kind(run(&loaf, Op::Count, Request::new("User", other)).await),
        Some(ErrorType::Forbidden)
    );
    assert_eq!(
        kind(
            run(
                &loaf,
                Op::Count,
                Request::new("User", signed(&loaf, Some(gone)))
            )
            .await
        ),
        Some(ErrorType::Forbidden)
    );
    // expired: signed with the slice's key by a signer whose contexts last
    // no time at all; and one older than the verifier's max age
    let expired = parton_temporalize::ContextSigner::new(KEY.to_vec())
        .max_age(std::time::Duration::ZERO)
        .sign(&PartonContext::system(), None);
    assert_eq!(
        kind(run(&loaf, Op::Count, Request::new("User", expired.clone())).await),
        Some(ErrorType::Forbidden)
    );
    assert_eq!(
        loaf.get::<TemporalizeSlice>()
            .unwrap()
            .signer()
            .verify(&expired),
        Err(parton_temporalize::Untrusted::Expired)
    );
    let long_lived = parton_temporalize::ContextSigner::new(KEY.to_vec())
        .max_age(std::time::Duration::from_secs(10 * 365 * 24 * 3600))
        .sign(&PartonContext::system(), None);
    let strict =
        parton_temporalize::ContextSigner::new(KEY.to_vec()).max_age(std::time::Duration::ZERO);
    assert_eq!(
        strict.verify(&long_lived),
        Err(parton_temporalize::Untrusted::Expired)
    );
    // the expiry is signed: pushing it out breaks the signature
    let mut extended = expired.clone();
    extended["exp"] = json!(u64::MAX / 2);
    assert_eq!(
        loaf.get::<TemporalizeSlice>()
            .unwrap()
            .signer()
            .verify(&extended),
        Err(parton_temporalize::Untrusted::BadSignature)
    );
    // anonymous gets the site's default role (member): sites, not users
    let anon = run(&loaf, Op::Count, Request::new("User", signed(&loaf, None))).await;
    assert_eq!(kind(anon), Some(ErrorType::UnknownModel));
    let sites = run(&loaf, Op::Count, Request::new("Site", signed(&loaf, None))).await;
    assert_eq!(sites.unwrap(), json!(1));
    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn slices_validate_every_request() {
    let loaf = app().await;
    let root = user_id(&loaf, "root").await;
    let by_root =
        Request::new("User", signed(&loaf, Some(root))).where_(json!({"userName": {"eq": "gone"}}));
    let refused = run(&loaf, Op::Destroy, by_root.clone()).await.unwrap_err();
    assert_eq!(refused.kind, Some(ErrorType::Forbidden));
    assert!(
        refused.message == "only the system deletes",
        "the guard's own message, nothing around it: {refused:?}"
    );

    let system = loaf
        .get::<TemporalizeSlice>()
        .unwrap()
        .sign(&PartonContext::system(), None);
    let deleted = run(
        &loaf,
        Op::Destroy,
        Request {
            context: system,
            ..by_root
        },
    )
    .await
    .unwrap();
    assert_eq!(deleted.as_array().unwrap().len(), 1);

    let guard = loaf.get::<Guard>().unwrap();
    let seen = guard.seen.lock().unwrap().clone();
    assert_eq!(seen[0], (Op::Destroy, Some("admin".to_string())));
    assert_eq!(seen[1], (Op::Destroy, Some("system".to_string())));
    loaf.shutdown().await.unwrap();
}

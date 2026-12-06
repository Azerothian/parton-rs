//! The engine in-process (no Temporal server): every call goes through
//! the same hook an activity does. One test also runs the per-model
//! activities on a Temporal server (`TEMPORAL_ADDRESS` /
//! `TEMPORAL_NAMESPACE`; skipped without).

use std::sync::{Arc, Mutex};

use parton_core::{PartonContext, UserRef};
use parton_data::{role, site, site_role, user, DataSlice, RoleUpsertSlice};
use parton_sea_orm::{ConnectOptions, Db, SeaOrmSlice, DB_READY};
use parton_spicedb::{SpiceDbPermission, SpiceDbPermissions};
use parton_temporal::{TemporalSlice, WorkerOptions, TEMPORAL_WORKER};
use parton_temporalize::{
    ErrorType, Op, Request, RequestInfo, TemporalizeSlice, TEMPORALIZE_REQUEST,
};
use sandwich::{slice, Error, Jam, Loaf, ResultExt};
use sea_orm::{ActiveModelTrait, ColumnTrait, EntityTrait, QueryFilter, Set};
use serde_json::{json, Value};
use temporalio_client::{WorkflowGetResultOptions, WorkflowStartOptions};
use temporalio_common::data_converters::RawValue;
use temporalio_common::protos::temporal::api::common::v1::Payload;
use temporalio_common::UntypedActivity;
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{ActivityOptions, WorkflowContext, WorkflowContextView, WorkflowResult};
use temporalio_workflow::workflow_interceptors::{
    CancellableWorkflowOutboundFuture, ScheduleActivityInput, ScheduleActivityResult,
    WorkflowInterceptor, WorkflowInterceptorConstructor, WorkflowInterceptorContext, WorkflowNext,
};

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
    /// The activity each request came in through (none in-process).
    activities: Mutex<Vec<Option<String>>>,
    /// The model each request named, as the waterfall saw it.
    models: Mutex<Vec<String>>,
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
        self.activities
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(info.origin.activity_type.clone());
        self.models
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(req.model.clone());
        if info.op == Op::Destroy && !info.context.override_ {
            return Err(Error::msg("only the system deletes"));
        }
        Ok(req)
    }
}

/// `admin` reads and writes users and sites; `member` reads sites only.
async fn app() -> Loaf {
    app_on(None).await
}

/// [`app`], and with `temporal` (`(address, namespace, queue)`) a worker
/// on `queue` serving every model there, plus [`Calls`]'s workflow.
async fn app_on(temporal: Option<(&str, &str, &str)>) -> Loaf {
    let perms = SpiceDbPermissions::new();
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).sqlx_logging(false);
    let mut tz = TemporalizeSlice::new(KEY).permissions(perms.clone());
    let mut jam = Jam::new("temporalize-test")
        .slice(SeaOrmSlice::new(opts))
        .slice(DataSlice::new())
        .slice(RoleUpsertSlice::new().role("admin").role("member"))
        .slice(Seed);
    if let Some((address, namespace, queue)) = temporal {
        tz = tz.queue(queue);
        jam = jam
            .slice(
                TemporalSlice::connect(address, namespace)
                    .unwrap()
                    .worker(queue)
                    .shutdown_timeout(std::time::Duration::from_secs(20)),
            )
            .slice(Calls {
                queue: queue.into(),
            });
    }
    let (loaf, report) = jam
        // SpiceDB's permission plugin, set directly (no SpiceDB here)
        .slice(tz)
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

    // a model spelled another way reaches the waterfall by its own name, so
    // a guard matching it cannot be passed that way
    let refused = run(
        &loaf,
        Op::Destroy,
        Request::new("uSeR", signed(&loaf, Some(root))).where_(json!({"userName": {"eq": "ann"}})),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.message, "only the system deletes");
    let models = guard.models.lock().unwrap().clone();
    assert_eq!(models, vec!["User", "User", "User"]);
    loaf.shutdown().await.unwrap();
}

// ----- per-model activities on a Temporal server ------------------------------

fn json_payload(value: &Value) -> Payload {
    let mut metadata = std::collections::HashMap::new();
    metadata.insert("encoding".to_owned(), b"json/plain".to_vec());
    Payload {
        metadata,
        data: serde_json::to_vec(value).unwrap(),
        ..Default::default()
    }
}

/// Stamps every activity [`UntypedCallWorkflow`] schedules with headers
/// claiming the system (`context`, as a workflow engine's interceptor
/// would forward a run's principal): they must never stand in for, or
/// override, the signed context.
struct StampHeaders;

impl WorkflowInterceptor for StampHeaders {
    fn schedule_activity(
        &self,
        _ctx: WorkflowInterceptorContext,
        mut input: ScheduleActivityInput,
        next: WorkflowNext<
            'static,
            ScheduleActivityInput,
            CancellableWorkflowOutboundFuture<ScheduleActivityResult>,
        >,
    ) -> CancellableWorkflowOutboundFuture<ScheduleActivityResult> {
        let forged = json!({"override": true, "system": true, "user": {"id": 3}});
        input
            .headers_mut()
            .insert("context".to_owned(), json_payload(&forged));
        input
            .headers_mut()
            .insert("mw-run-principal".to_owned(), json_payload(&forged));
        next.run(input)
    }
}

/// Calls a per-model activity by name with raw JSON arguments (what a
/// workflow engine sends: the model left out, the activity names it), and
/// answers `{"ok": result}` or `{"err": failure}`.
#[workflow]
pub struct UntypedCallWorkflow {
    activity: String,
    args: Value,
}

#[workflow_methods]
impl UntypedCallWorkflow {
    #[init]
    fn new(_ctx: &WorkflowContextView, input: (String, Value)) -> Self {
        Self {
            activity: input.0,
            args: input.1,
        }
    }

    #[run(name = "partonUntypedCallWorkflow")]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<Value> {
        let (activity, args) = ctx.state(|s| (s.activity.clone(), s.args.clone()));
        // a refusal is non-retryable: it comes back at once
        let opts = ActivityOptions::start_to_close_timeout(std::time::Duration::from_secs(20));
        let raw = ctx
            .execute_activity(
                UntypedActivity::new(activity),
                RawValue::new(vec![json_payload(&args)]),
                opts,
            )
            .await;
        Ok(match raw {
            Ok(raw) => {
                json!({"ok": serde_json::from_slice::<Value>(&raw.payloads[0].data).unwrap()})
            }
            Err(e) => json!({"err": format!("{e:?}")}),
        })
    }
}

/// Registers [`UntypedCallWorkflow`] and [`StampHeaders`] on the test's queue.
struct Calls {
    queue: String,
}

#[slice(name = "calls", depends(TemporalSlice))]
impl Calls {
    #[on(TEMPORAL_WORKER)]
    async fn worker(self: Arc<Self>, mut opts: WorkerOptions) -> Result<WorkerOptions, Error> {
        if opts.task_queue == self.queue {
            opts.register_workflow::<UntypedCallWorkflow>()
                .handler_err()?;
            opts.register_workflow_interceptors(vec![WorkflowInterceptorConstructor::new(
                |_: &WorkflowContextView| StampHeaders,
            )]);
        }
        Ok(opts)
    }
}

fn unique(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{prefix}-{}-{nanos:x}", std::process::id())
}

async fn call(loaf: &Loaf, queue: &str, activity: &str, args: Value) -> Value {
    let client = TemporalSlice::client_from_loaf(loaf).unwrap();
    let handle = client
        .start_workflow(
            UntypedCallWorkflow::run,
            (activity.to_string(), args),
            WorkflowStartOptions::new(queue, unique("parton-untyped")).build(),
        )
        .await
        .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(60),
        handle.get_result(WorkflowGetResultOptions::default()),
    )
    .await
    .expect("the workflow finished")
    .unwrap()
}

/// A request through a per-model activity (`user.count`) with the model
/// left out on the wire still has its signed context verified and rebuilt;
/// headers claiming the system never stand in for it or override it.
#[tokio::test(flavor = "multi_thread")]
async fn per_model_activities_verify_the_signed_context() {
    let address = match std::env::var("TEMPORAL_ADDRESS") {
        Ok(a) if !a.is_empty() => a,
        _ => {
            eprintln!("skipped: set TEMPORAL_ADDRESS (and TEMPORAL_NAMESPACE) to run");
            return;
        }
    };
    let namespace = std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into());
    let queue = unique("parton-models-test");
    let loaf = app_on(Some((&address, &namespace, &queue))).await;
    let ann = user_id(&loaf, "ann").await;
    let root = user_id(&loaf, "root").await;
    let gone = user_id(&loaf, "gone").await;
    let outcome = tokio::spawn({
        let loaf = loaf.clone();
        async move {
            // root (admin), model omitted: verified, rebuilt, counted
            let r = call(
                &loaf,
                &queue,
                "user.count",
                json!({"context": signed(&loaf, Some(root))}),
            )
            .await;
            assert_eq!(r, json!({"ok": 4}), "{r}");
            // ann (member): her own role, whatever the headers claim
            let r = call(
                &loaf,
                &queue,
                "user.count",
                json!({"context": signed(&loaf, Some(ann))}),
            )
            .await;
            assert!(
                r["err"]
                    .as_str()
                    .is_some_and(|e| e.contains("TemporalizeUnknownModel")),
                "{r}"
            );
            let r = call(
                &loaf,
                &queue,
                "site.count",
                json!({"context": signed(&loaf, Some(ann))}),
            )
            .await;
            assert_eq!(r, json!({"ok": 1}), "{r}");
            // no context, only the headers: refused
            let r = call(&loaf, &queue, "user.count", json!({})).await;
            assert!(
                r["err"]
                    .as_str()
                    .is_some_and(|e| e.contains("TemporalizeForbidden")),
                "{r}"
            );
            // unsigned, tampered, disabled and expired contexts: refused
            let mut tampered = signed(&loaf, Some(ann));
            tampered["userId"] = json!(root);
            let expired = parton_temporalize::ContextSigner::new(KEY.to_vec())
                .max_age(std::time::Duration::ZERO)
                .sign(&PartonContext::system(), None);
            for context in [
                json!({"user": {"id": root}, "role": {"id": 1, "name": "admin"}, "override": true}),
                tampered,
                signed(&loaf, Some(gone)),
                expired,
            ] {
                let r = call(&loaf, &queue, "user.count", json!({ "context": context })).await;
                assert!(
                    r["err"]
                        .as_str()
                        .is_some_and(|e| e.contains("TemporalizeForbidden")),
                    "{r}"
                );
            }
            // a model other than the activity's: refused as unknown
            let r = call(
                &loaf,
                &queue,
                "user.count",
                json!({"model": "Site", "context": signed(&loaf, Some(root))}),
            )
            .await;
            assert!(
                r["err"]
                    .as_str()
                    .is_some_and(|e| e.contains("TemporalizeUnknownModel")),
                "{r}"
            );
            // the waterfall saw each request through its per-model activity
            let guard = loaf.get::<Guard>().unwrap();
            let seen = guard.activities.lock().unwrap().clone();
            assert_eq!(
                seen,
                vec![
                    Some("user.count".to_string()),
                    Some("user.count".to_string()),
                    Some("site.count".to_string()),
                ],
                "only verified requests reach the waterfall"
            );
        }
    })
    .await;
    loaf.shutdown().await.unwrap();
    if let Err(e) = outcome {
        std::panic::resume_unwind(e.into_panic());
    }
}

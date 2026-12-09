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
    handler, CallRecord, ErrorType, Function, Op, Request, RequestInfo, TemporalizeSlice,
    TEMPORALIZE_AFTER, TEMPORALIZE_FUNCTIONS, TEMPORALIZE_REQUEST,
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

/// Two named functions (`probe.whoami` reads, `probe.rename` renames a
/// row of a model as the caller) and every call's after-call record.
#[derive(Default)]
struct Probe {
    records: Mutex<Vec<CallRecord>>,
}

#[slice(name = "probe", depends(TemporalizeSlice))]
impl Probe {
    #[on(TEMPORALIZE_FUNCTIONS)]
    async fn functions(self: Arc<Self>, mut f: Vec<Function>) -> Result<Vec<Function>, Error> {
        f.push(Function::read(
            "probe.whoami",
            handler(|cx, _input| {
                Box::pin(async move {
                    Ok(json!({
                        "user": cx.context().pointer("/user/id").cloned(),
                        "role": cx.context().pointer("/role/name").cloned(),
                    }))
                })
            }),
        ));
        f.push(Function::write(
            "probe.rename",
            handler(|cx, input| {
                Box::pin(async move {
                    cx.run(
                        Op::Update,
                        Request::new(input["model"].as_str().unwrap_or(""), Value::Null)
                            .where_(json!({input["field"].as_str().unwrap_or(""): {"eq": input["from"]}}))
                            .input(json!({input["field"].as_str().unwrap_or(""): input["to"]})),
                    )
                    .await
                })
            }),
        ));
        Ok(f)
    }

    #[on(TEMPORALIZE_AFTER)]
    async fn after(self: Arc<Self>, r: Arc<CallRecord>) -> Result<(), Error> {
        self.records.lock().unwrap().push((*r).clone());
        Ok(())
    }
}

/// `admin` reads and writes users and sites and calls the probe's
/// functions; `member` reads sites only, and calls none.
async fn app() -> Loaf {
    app_on(None).await
}

/// [`app`], and with `temporal` (`(address, namespace, queue)`) a worker
/// on `queue` serving every model there, plus [`Calls`]'s workflow.
async fn app_on(temporal: Option<(&str, &str, &str)>) -> Loaf {
    build(temporal, None).await
}

/// [`app`] on the app clock `clock` (`Jam::context`).
async fn app_at(clock: parton_clock::Clock) -> Loaf {
    build(None, Some(clock)).await
}

async fn build(temporal: Option<(&str, &str, &str)>, clock: Option<parton_clock::Clock>) -> Loaf {
    let perms = SpiceDbPermissions::new();
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).sqlx_logging(false);
    let mut tz = TemporalizeSlice::new(KEY).permissions(perms.clone());
    let mut jam = Jam::new("temporalize-test")
        .slice(SeaOrmSlice::new(opts))
        .slice(DataSlice::new())
        .slice(RoleUpsertSlice::new().role("admin").role("member"))
        .slice(Seed);
    if let Some(clock) = clock {
        jam = jam.context(clock);
    }
    if let Some((address, namespace, queue)) = temporal {
        tz = tz.queue(queue);
        jam = jam
            .slice(
                TemporalSlice::connect(address, namespace)
                    .unwrap()
                    // the workflows and every model's activities on the one queue
                    .workflow_queue(queue)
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
        .slice(Probe::default())
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    for r in parton_core::roles(&loaf).await.unwrap() {
        let p = match r.name.as_str() {
            "admin" => SpiceDbPermission::from_models(["User", "Site"], ["User", "Site"])
                .call(["probe.whoami", "probe.rename"]),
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

/// The slice signs and verifies on the app's clock: a context works up to
/// one second before its `exp` and is refused from it on, with no sleeping.
#[tokio::test]
async fn a_context_expires_on_the_app_clock() {
    let fake = parton_clock::FakeClock::frozen_now();
    let loaf = app_at(fake.clock()).await;
    let root = user_id(&loaf, "root").await;
    let ctx = signed(&loaf, Some(root));
    let exp = ctx["exp"].as_u64().unwrap();
    assert_eq!(exp, fake.clock().unix_secs() + 24 * 3600);

    fake.travel(std::time::Duration::from_secs(24 * 3600 - 1));
    assert_eq!(
        run(&loaf, Op::Count, Request::new("User", ctx.clone()))
            .await
            .unwrap(),
        json!(4)
    );
    fake.travel(std::time::Duration::from_secs(1));
    assert_eq!(fake.clock().unix_secs(), exp);
    assert_eq!(
        kind(run(&loaf, Op::Count, Request::new("User", ctx.clone())).await),
        Some(ErrorType::Forbidden)
    );
    assert_eq!(
        loaf.get::<TemporalizeSlice>()
            .unwrap()
            .signer()
            .verify(&ctx),
        Err(parton_temporalize::Untrusted::Expired)
    );
    // a context signed now is good again
    assert!(run(
        &loaf,
        Op::Count,
        Request::new("User", signed(&loaf, Some(root)))
    )
    .await
    .is_ok());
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

/// Named functions through Temporal: granted to `admin` only; a caller
/// without the grant is refused exactly as for an unknown function; the
/// function runs as its caller; every call (refused ones too) reaches
/// `TEMPORALIZE_AFTER` with the acting user only when parton verified it.
#[tokio::test(flavor = "multi_thread")]
async fn functions_are_granted_run_as_the_caller_and_audited() {
    use parton_temporalize::temporalize::temporal::TemporalizeClient;

    let address = match std::env::var("TEMPORAL_ADDRESS") {
        Ok(a) if !a.is_empty() => a,
        _ => {
            eprintln!("skipped: set TEMPORAL_ADDRESS (and TEMPORAL_NAMESPACE) to run");
            return;
        }
    };
    let namespace = std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into());
    let queue = unique("parton-functions-test");
    let loaf = app_on(Some((&address, &namespace, &queue))).await;
    let ann = user_id(&loaf, "ann").await;
    let root = user_id(&loaf, "root").await;
    let outcome = tokio::spawn({
        let loaf = loaf.clone();
        async move {
            let tz = loaf.get::<TemporalizeSlice>().unwrap();
            let caller = |id: i64| json!({"user": {"id": id}, "site": {"id": 1}});
            let call = |who: Value, name: &'static str, input: Value| {
                let (loaf, tz) = (loaf.clone(), tz.clone());
                async move {
                    tokio::time::timeout(
                        std::time::Duration::from_secs(30),
                        tz.call_function(&loaf, &who, name, input, None),
                    )
                    .await
                    .expect("the call finished")
                }
            };
            // root (admin, granted): runs as root
            let me = call(caller(root), "probe.whoami", Value::Null)
                .await
                .unwrap();
            assert_eq!(me, json!({"user": root, "role": "admin"}));
            let renamed = call(
                caller(root),
                "probe.rename",
                json!({"model": "User", "field": "userName", "from": "bob", "to": "robert"}),
            )
            .await
            .unwrap();
            assert_eq!(renamed[0]["userName"], "robert", "{renamed}");
            // under the caller's gates: no role writes a system model
            let gated = call(
                caller(root),
                "probe.rename",
                json!({"model": "Site", "field": "name", "from": "main", "to": "x"}),
            )
            .await
            .unwrap_err();
            assert_eq!(gated.kind, Some(ErrorType::Forbidden), "{gated:?}");
            // ann (member, no grant): refused as if it did not exist
            let refused = call(caller(ann), "probe.whoami", Value::Null)
                .await
                .unwrap_err();
            // the worker's wording for a function it does not have
            assert_eq!(refused.kind, Some(ErrorType::UnknownMethod), "{refused:?}");
            assert_eq!(
                refused.message,
                "temporalize: unknown or not permitted function 'probe.whoami'"
            );
            // (one the client's map does not know is refused before Temporal)
            let unknown = call(caller(root), "probe.nothing", Value::Null)
                .await
                .unwrap_err();
            assert_eq!(unknown.kind, Some(ErrorType::UnknownMethod), "{unknown:?}");
            // a tampered context: refused, and audited without a user
            let mut tampered = signed(&loaf, Some(ann));
            tampered["userId"] = json!(root);
            let client = TemporalSlice::client_from_loaf(&loaf).unwrap();
            let tc = TemporalizeClient::new(client, tz.engine().unwrap().queue_map().clone());
            let forged = tc.run(
                Op::Function,
                Request::function("probe.whoami", tampered),
                None,
            );
            let forged = tokio::time::timeout(std::time::Duration::from_secs(30), forged)
                .await
                .unwrap()
                .unwrap_err();
            assert_eq!(forged.kind, Some(ErrorType::Forbidden), "{forged:?}");

            let probe = loaf.get::<Probe>().unwrap();
            let records = probe.records.lock().unwrap().clone();
            let of = |f: &str| -> Vec<&CallRecord> {
                records
                    .iter()
                    .filter(|r| r.function.as_deref() == Some(f))
                    .collect()
            };
            let whoami = of("probe.whoami");
            assert_eq!(whoami.len(), 3, "{whoami:?}");
            // granted: the verified caller and the result
            assert_eq!(whoami[0].user_id, Some(root));
            assert!(whoami[0].context.is_some() && whoami[0].outcome.is_ok());
            // refused for want of a grant: still the verified caller
            assert_eq!(whoami[1].user_id, Some(ann));
            assert!(whoami[1].refused());
            // refused as untrusted: no user named
            assert_eq!(whoami[2].user_id, None);
            assert!(whoami[2].context.is_none() && whoami[2].refused());
            let rename = of("probe.rename");
            assert_eq!(rename.len(), 2);
            assert!(rename[0].mutating && rename[0].outcome.is_ok());
            assert_eq!(rename[0].user_id, Some(root));
            assert!(rename[1].refused());
        }
    })
    .await;
    loaf.shutdown().await.unwrap();
    if let Err(e) = outcome {
        std::panic::resume_unwind(e.into_panic());
    }
}

/// Records a history of every generic workflow temporalize registers (and
/// `functionWorkflow`) for `tests/replay.rs`. Runs only with
/// `TEMPORAL_ADDRESS` and `PARTON_RECORD_HISTORIES` set; outcomes don't
/// matter (a refused call's history replays too), only that each ran.
#[tokio::test(flavor = "multi_thread")]
async fn records_every_generic_workflow() {
    use parton_temporalize::temporalize::temporal::TemporalizeClient;

    // recording needs an explicit namespace of the run's own (never
    // `default`): record_from_env refuses without one
    let (Ok(address), Ok(namespace), Ok(_)) = (
        std::env::var("TEMPORAL_ADDRESS"),
        std::env::var("TEMPORAL_NAMESPACE"),
        std::env::var(parton_temporal::replay::RECORD_ENV),
    ) else {
        eprintln!("skipped: set TEMPORAL_ADDRESS, TEMPORAL_NAMESPACE and PARTON_RECORD_HISTORIES to record");
        return;
    };
    let queue = unique("parton-record-test");
    let loaf = app_on(Some((&address, &namespace, &queue))).await;
    let root = user_id(&loaf, "root").await;
    let outcome = tokio::spawn({
        let loaf = loaf.clone();
        async move {
            let tz = loaf.get::<TemporalizeSlice>().unwrap();
            let client = TemporalSlice::client_from_loaf(&loaf).unwrap();
            // one attempt per activity, and an execution timeout: every
            // call closes, whatever its outcome
            let tc =
                TemporalizeClient::new(client.clone(), tz.engine().unwrap().queue_map().clone())
                    .call_timeout(std::time::Duration::from_secs(20));
            let once = parton_temporalize::temporalize::names::ActivityConfig {
                retry: Some(parton_temporalize::temporalize::names::RetryConfig {
                    maximum_attempts: Some(1),
                    ..Default::default()
                }),
                ..parton_temporalize::temporalize::names::ActivityConfig::start_to_close(
                    std::time::Duration::from_secs(10),
                )
            };
            let ctx = signed(&loaf, Some(root));
            let user = |op: &str| {
                Request::new("User", ctx.clone()).where_(json!({"userName": {"eq": op}}))
            };
            let calls = [
                (
                    "create",
                    Op::Create,
                    Request::new("User", ctx.clone())
                        .input(json!({"userName": "rec", "email": "rec@example.com"})),
                ),
                ("find-all", Op::FindAll, user("root")),
                ("find-one", Op::FindOne, user("root")),
                (
                    "find-by-pk",
                    Op::FindByPk,
                    Request::new("User", ctx.clone()).id(json!(root)),
                ),
                ("count", Op::Count, Request::new("User", ctx.clone())),
                (
                    "update",
                    Op::Update,
                    user("rec").input(json!({"userName": "rec2"})),
                ),
                ("destroy", Op::Destroy, user("rec2")),
                ("select", Op::Select, user("root")),
                (
                    "class-method",
                    Op::ClassMethod,
                    Request::new("User", ctx.clone()).method("getCurrentUser", None),
                ),
                (
                    "instance-method",
                    Op::InstanceMethod,
                    Request::new("User", ctx.clone())
                        .id(json!(root))
                        .method("nothing", None),
                ),
                ("mutate", Op::Mutate, Request::new("User", ctx.clone())),
                ("csv", Op::Csv, Request::new("User", ctx.clone())),
                (
                    "function",
                    Op::Function,
                    Request::function("probe.whoami", ctx.clone()),
                ),
            ];
            for (case, op, req) in calls {
                let r = tokio::time::timeout(
                    std::time::Duration::from_secs(30),
                    tc.run(
                        op,
                        req.activity_options(once.clone()),
                        Some(format!("rec-{case}")),
                    ),
                )
                .await
                .expect("the call finished");
                eprintln!("{case}: {r:?}");
            }
            let written = parton_temporal::replay::record_from_env(&client, &[&queue])
                .await
                .unwrap();
            eprintln!("recorded {} histories", written.len());
        }
    })
    .await;
    loaf.shutdown().await.unwrap();
    if let Err(e) = outcome {
        std::panic::resume_unwind(e.into_panic());
    }
}

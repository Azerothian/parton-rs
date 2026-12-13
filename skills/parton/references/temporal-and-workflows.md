# Temporal, Temporalize & Workflows

## Queue Topology

parton separates workflow orchestration from activity execution so processes can scale independently:

| Queue | Constant / Helper | What runs on it |
| --- | --- | --- |
| `parton.workflows` | `parton_temporal::workflow_queue(&loaf)` | **All** parton workflows (temporalize generic workflows, `functionWorkflow`, `parton-workflows`, `sendEmail`, and your app's workflows) |
| `parton.<Model>` | `parton_temporalize::model_queue("Model")` | Per-model temporalize activities (`<model-service>.<op>`, e.g. `user.count`, `note.mutate`) |
| `parton.functions` | `parton_temporalize::FUNCTION_QUEUE` | Named temporalize functions (unless a `Function` specifies its own queue) |
| `parton.core` | `parton_workflows::CORE_QUEUE` | Core system activities (`grant`, `assignRole`, `provisionUser`, `syncStructure`, `setPassword`) |
| `parton.email` | `parton_email::EMAIL_QUEUE` | Email rendering & SMTP delivery activities |

- **Splitting workers across processes**: `TemporalSlice::from_env()?` reads `TemporalConfig` from the jam at `LOAD` (preserving Temporal SDK TLS / API key config without downgrading TLS) and applies `PARTON_TEMPORAL_QUEUES` automatically (unset / `*` polls **every** queue registered via `TEMPORAL_QUEUES` + `parton.workflows`; pass `.poll(QueueSet::Listed)` to poll only explicitly listed queues; `none` = API-only process; `parton.workflows,parton.User` = matching queues, `!pattern` excludes). For slices not built with `from_env()`, call `.poll_from_env()?` or `.poll_from_config(&cfg)`.
- **Bounded request calls**: Any workflow an HTTP request waits for should start with `parton_temporal::bounded_start` (bounded by `PARTON_TEMPORAL_CALL_TIMEOUT`, default 30s) so an unpolled queue fails with `NO_WORKER` instead of hanging or executing later. Declare waited-on queues in `TEMPORAL_AWAITED`.
- **Single-thread worker pool**: Workers share one Temporal client connection and `PARTON_TEMPORAL_WORKER_THREADS` blocking threads (default 1).
- **SDK runtime options**: `.runtime_options_with(|| RuntimeOptions::builder()...build())` (a closure, so a failed start retries with the same options; `.runtime_options(opts)` is single-use and never falls back to defaults). A failed start shows in `status()` as each worker's `WorkerState::Stopped { error }`.
- **Readiness for `/readyz`**: the slice declares `temporal.readiness()` as the sandwich readiness check `temporal` (parton-healthz's `/readyz` runs it; `.readiness_check(false)` leaves it out); `is_ready()` / `status()` / `subscribe_status()` read the same state. `.lazy_connect(ConnectRetry::default())` connects in the background (start doesn't fail while Temporal is down) and turns the `HealthCheck` (DescribeNamespace every 5 s, 15 s window) on by default (`.no_health_check()` to opt out). `.track_polls(window)` adds poll activity from the SDK's poll metrics; with custom runtime options put `temporal.poll_meter(Some(meter))` in their `TelemetryOptions`.
- **Raw connection**: `TemporalConnection` handler parameter / `TemporalSlice::connection_from_loaf` for `temporalio_client::Connection`.

## Signed Contexts (`TemporalizeSlice` & `parton-clock`)

Use `TemporalizeSlice::from_env()` to read `PARTON_SIGNING_KEY` from `AppConfig` at `LOAD` (empty/whitespace keys fail load in every environment; keys < 32 bytes or with leading/trailing whitespace are refused in production). Never pass an unsigned user or role JSON into Temporal workflow inputs:

```rust
let temporalize = loaf.get::<TemporalizeSlice>().ok_or_else(|| Error::msg("no temporalize"))?;

// For an HTTP caller (signs user_id, site_id, iat, exp on the slice's Clock — never the role)
let signed_caller = temporalize.sign(&ctx, None);

// For system-only workflows (e.g. GrantWorkflow, AssignRoleWorkflow, background jobs)
let signed_system = temporalize.sign(&PartonContext::system(), None);
```

On the worker, `parton-temporalize` automatically:
1. Verifies the HMAC signature and expiry against the slice's `Clock` (default 24h; set via `.clock(..)` or `Jam::context(clock)` for deterministic `FakeClock` tests); never reads Temporal headers for context.
2. Reloads the user from Postgres (missing or disabled -> refused generically as `TemporalizeForbidden`).
3. Rebuilds site, role, and site role via `CONTEXT_CREATE`.
4. Runs `TEMPORALIZE_REQUEST` hooks so slices can inspect, rewrite, or refuse the call.

## Named Transactional Functions (`TEMPORALIZE_FUNCTIONS`)

Use a named function when you need multi-step transactional domain logic executed as the caller under Postgres RLS and gated by SpiceDB:

```rust
use parton_temporalize::{handler, Function, Op, Request, TEMPORALIZE_FUNCTIONS};
use serde_json::{json, Value};

#[slice(name = "notes-fn", depends(TemporalizeSlice))]
impl NotesFunctionsSlice {
    #[on(TEMPORALIZE_FUNCTIONS)]
    async fn functions(self: Arc<Self>, mut fns: Vec<Function>) -> Result<Vec<Function>, Error> {
        fns.push(Function::write(
            "notes.archive",
            handler(move |cx, input| {
                Box::pin(async move {
                    cx.run(
                        Op::Update,
                        Request::new("Note", Value::Null)
                            .where_(json!({ "id": { "eq": input["id"] } }))
                            .input(json!({ "archived": true })),
                    )
                    .await
                })
            }),
        ));
        Ok(fns)
    }
}
```

- Grant access in `authz.yaml` under `roles.<role>.functions: [notes.archive]`. (Unauthorized callers receive the same error as an unknown function; the system can call any function.)
- Call from a request handler with `temporalize.call_function(&loaf, &ctx.to_json(), "notes.archive", input, None).await` (or `call_function_as` with a deterministic workflow ID).

### Named Functions as the App's Only Writes

A pattern for apps whose writes must be audited, gated per role and answered truthfully:

- **Every app write is a `Function::write`**, one transaction as the caller (`parton_app` under RLS, the caller's `app.user_id`, so the event log names them). GraphQL fields (`GRAPHQL_OPTIONS` extensions, class methods) only validate input shape and call the function; no write logic in resolvers. Who may call which is `roles.<role>.functions` in `authz.yaml`, never a role name in code. CLI/seed/migration writes run the same code as the system.
- **Truthful timeouts (commit fence)**: a caller that timed out (`ErrorType::Unavailable`) or lost its workflow (`ClientError::lost()`) must not say "failed" for work that then commits. temporalize runs the engine's commit fence in every writing call's transaction (functions included), and parton's `parton_temporalize::fence` records calls whose workflow id starts with `WRITE_FENCE_PREFIX`: start the call with `call_function_as(.., Some(format!("{WRITE_FENCE_PREFIX}{uuid}")))`, and on any failure that is not `refused()` call `fence::take(&loaf, &id, caller_user_id)`: `Fenced::Committed(v)` → answer done with `v`; `Fenced::Abandoned` → "nothing was saved" (true: no late commit can succeed once the key is taken); `Fenced::Unknown` → "outcome unknown, check before retrying", never "nothing was saved". Only `Function::write` is fenced (a read commits nothing); the id is unique per call; `Committed` is answered only to the user the call ran as (`take`'s `caller`). parton-temporalize's `fence_ddl` stack test (`a_fenced_function_write_is_answered_from_its_fence`) proves the three answers. Don't keep a fence table of your own for this.
- **External writes last**: a write to another system (e.g. SpiceDB relationships that no row owns, a payment API) is the function's very last step, after everything that can refuse. Just before it, record the call's fence early with `fence::record_now(cx, &result).await?`, so a caller that gives up from then waits for the commit instead of taking the key. Then record "writing" for the call (keyed by the workflow id, committed on its own, under an advisory lock of the call's, refused when `fence::abandoned(&owner_conn, id)` says the caller has given up). The caller's outcome check takes the key (`fence::take`), then reads that record under the same lock. A call that failed but has that record is answered "outcome unknown" (logged as an error). Never undo the external write: a compensating undo can revert a grant someone else made in between. Its failure returns `Err` so the call rolls back.
- **Audit with `TEMPORALIZE_AFTER`**: record every call of your functions (`CallRecord::function`, `user_id` as parton verified it, `system`, `outcome`, `refused()`, `origin.workflow_id`) into an owner-only table; the hook runs for refused calls too and never fails the call.
- Keep tests that call every function as every role and compare the gate with `authz.yaml`, refused self-promotion, and the timeout cases (done, nothing saved, outcome unknown), including a worker killed before and after its commit.

## Request Guard & After-Call Audit Hooks

```rust
use parton_temporalize::{CallRecord, Op, Request, RequestInfo, TEMPORALIZE_AFTER, TEMPORALIZE_REQUEST};

#[on(TEMPORALIZE_REQUEST)]
async fn guard(self: Arc<Self>, info: Arc<RequestInfo>, req: Request) -> Result<Request, Error> {
    if info.op == Op::Destroy && !info.context.override_ {
        return Err(Error::msg("only the system deletes"));
    }
    Ok(req)
}

#[on(TEMPORALIZE_AFTER)]
async fn audit(self: Arc<Self>, record: Arc<CallRecord>) -> Result<(), Error> {
    // Runs after commit/rollback (and for refused calls). Errors are logged, never fail the call.
    tracing::info!(model = %record.model, op = ?record.op, user = ?record.user_id, "temporalize call");
    Ok(())
}
```

- **Validate a stored value where it is written, twice with the same rules**: e.g. a JSON `Config` row an admin edits. A database trigger (`BEFORE INSERT OR UPDATE`, raising on a bad value) catches every writer (plain SQL, migrations, other slices); a `TEMPORALIZE_REQUEST` guard (claimed models arrive as `Op::Mutate` with `req.model == "Config"`) refuses GraphQL writes before they run, with a readable message. Keep both in one module with one rule list and change them together; readers still fall back to defaults per field for a bad value already stored.

## Workflow-Backed Model Writes (`WorkflowMutationsSlice`)

To route all writes (and CSV uploads) of selected models through Temporal's `mutateWorkflow` / `csvWorkflow` automatically (from GraphQL or any ormize writer):

```rust
Jam::new("app")
    .slice(WorkflowMutationsSlice::new(["Site", "SiteRole", "User", "Role", "Config", "Order"]))
```

Temporalize itself executes writes with `ScopeCx::direct`, so activities never re-dispatch into an infinite workflow loop.

## Custom Temporal Workflows & Activities

Crates using `#[workflow]` / `#[activities]` must declare `temporalio-macros`, `temporalio-workflow`, `temporalio-common`, and `futures` as direct dependencies in `Cargo.toml`.

Keep deterministic `#[workflow]` definitions in `src/workflows/` (one file per workflow) and side-effecting `#[activities]` implementations in `src/activities/` (one file per activity group/queue). Register workflows on the workflow queue and activities on your own activity queue (which you also add to `TEMPORAL_QUEUES`):

```rust
use std::sync::Arc;
use std::time::Duration;
use parton_sea_orm::SeaOrmSlice;
use parton_temporal::{
    workflow_queue, TemporalSlice, WorkerOptions, TEMPORAL_QUEUES, TEMPORAL_WORKER,
};
use sandwich::{slice, Error, Loaf, ResultExt};
use serde::{Deserialize, Serialize};
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::activities::{ActivityContext, ActivityError};
use temporalio_sdk::{ActivityOptions, WorkflowContext, WorkflowContextView, WorkflowResult};

pub const BILLING_QUEUE: &str = "app.billing";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InvoiceInput {
    pub invoice_id: i64,
}

#[workflow]
pub struct SendInvoiceWorkflow {
    input: InvoiceInput,
}

#[workflow_methods]
impl SendInvoiceWorkflow {
    #[init]
    fn new(_ctx: &WorkflowContextView, input: InvoiceInput) -> Self {
        Self { input }
    }

    #[run]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        let input = ctx.state(|s| s.input.clone());
        let mut opts = ActivityOptions::start_to_close_timeout(Duration::from_secs(30));
        opts.task_queue = Some(BILLING_QUEUE.into());
        ctx.execute_activity(BillingActivities::deliver, input, opts).await?;
        Ok(())
    }
}

pub struct BillingActivities {
    loaf: Loaf,
}

#[activities]
impl BillingActivities {
    #[activity]
    pub async fn deliver(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: InvoiceInput,
    ) -> Result<(), ActivityError> {
        let _db = SeaOrmSlice::from_loaf(&self.loaf)?;
        // Perform side effect...
        Ok(())
    }
}

pub struct BillingSlice;

#[slice(name = "billing", depends(TemporalSlice))]
impl BillingSlice {
    #[on(TEMPORAL_QUEUES)]
    async fn queues(self: Arc<Self>, mut q: Vec<String>) -> Result<Vec<String>, Error> {
        q.push(BILLING_QUEUE.into());
        Ok(q)
    }

    #[on(TEMPORAL_WORKER)]
    async fn worker(
        self: Arc<Self>,
        loaf: Loaf,
        mut opts: WorkerOptions,
    ) -> Result<WorkerOptions, Error> {
        if opts.task_queue == workflow_queue(&loaf) {
            register_workflows(&mut opts).handler_err()?;
        }
        if opts.task_queue == BILLING_QUEUE {
            opts.register_activities(BillingActivities { loaf });
        }
        Ok(opts)
    }
}

/// Shared by both `TEMPORAL_WORKER` and `tests/replay.rs` so replay tests never drift.
pub fn register_workflows<R: parton_temporal::WorkflowRegistry>(
    r: &mut R,
) -> Result<(), temporalio_sdk::WorkflowRegistrationError> {
    r.workflow::<SendInvoiceWorkflow>()?; // chain `.workflow::<Other>()?` for more
    Ok(())
}
```

### Workflows Started by Name From Another Crate

When the app library starts a workflow that a separate worker crate implements (the library never depends on the worker crate or its heavy deps; the server binary composes both):

- **Write the contract down in both crates** (and the app's docs): workflow type (e.g. `processDocument`), its queue (`parton_temporal::WORKFLOW_QUEUE`, `parton.workflows`), its activities' queue (e.g. `app.imaging`), the workflow id format (e.g. `document-<id>`, with its `WorkflowIdConflictPolicy` / `WorkflowIdReusePolicy`), and the input JSON (a `#[serde(rename_all = "camelCase")]` struct defined on both sides). Change it in both at once.
- The starting crate exports these as constants plus a `workflow_id(..)` helper and starts with an untyped workflow by type name; the worker crate exports `register_workflows` and a slice that adds its activity queue to `TEMPORAL_QUEUES`.
- **Every process that polls `parton.workflows` registers every workflow type** that can be started there (otherwise a task lands on a worker that cannot run it): the server binary loads the worker crate's workflow registration even when its activities run in another process, and a worker-only process can poll just its activity queue (`PARTON_TEMPORAL_QUEUES=app.imaging`).
- Replay histories live with the crate that owns `register_workflows`.

## Workflow Replay Testing (`WorkflowRegistry` & `tests/replay.rs`)

Workflows already running in Temporal must survive a deploy without non-determinism errors:

1. **Always register workflows through a shared generic `register_workflows<R: WorkflowRegistry>`** called from both your `TEMPORAL_WORKER` handler and your replay test (never call `opts.register_workflow::<W>()` directly inside the handler, which would bypass the drift check).
2. **Add an offline replay test (`tests/replay.rs`)** using `parton-temporal` with `features = ["replay"]` as a dev-dependency:
   ```rust
   #[test] // a plain test: the replayer runs its own runtime
   fn histories_replay() {
       let n = parton_temporal::replay::Replay::new(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/histories"))
           .register(my_slice::register_workflows)
           .run()
           .unwrap_or_else(|e| panic!("{e}"));
       assert!(n > 0);
   }
   ```
   `run` also fails when a registered workflow has no history or a history's workflow is not registered; for a registration you don't own, pin it with `.expect_types_of(&worker_options)`.
3. **Commit a history JSON (`tests/histories/<workflow>.json`)** whenever you add a workflow. Record histories during a live Temporal test run with `PARTON_RECORD_HISTORIES=<dir>` (requires an explicit `TEMPORAL_NAMESPACE`; records only the test's own task queues).
4. **Never re-record histories to silence a failing replay**: use `ctx.patched("change-id")` or introduce a new workflow type (`SendInvoiceV2Workflow`) while keeping the old workflow registered until all in-flight runs complete. Only re-record for a deliberate, incompatible break.

## Cron Jobs (`TEMPORAL_SCHEDULES`)

parton maps cron jobs to Temporal Schedules with overlap policy **Skip**:

```rust
use parton_temporal::{workflow_queue, ScheduleSpec, TEMPORAL_SCHEDULES};

#[on(TEMPORAL_SCHEDULES)]
async fn schedules(
    self: Arc<Self>,
    loaf: Loaf,
    mut specs: Vec<ScheduleSpec>,
) -> Result<Vec<ScheduleSpec>, Error> {
    let wf_queue = workflow_queue(&loaf);
    specs.push(ScheduleSpec::new(
        "nightly-billing",
        "0 2 * * *",
        "SendInvoiceWorkflow",
        &wf_queue,
    ));
    // IMPORTANT: To turn off or retire a schedule, keep returning it disabled or removed.
    // Simply omitting it leaves the existing schedule running on Temporal!
    specs.push(ScheduleSpec::removed("legacy-cleanup"));
    Ok(specs)
}
```

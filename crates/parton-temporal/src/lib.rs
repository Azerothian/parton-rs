//! # parton-temporal
//!
//! A [sandwich](https://github.com/Azerothian/sandwich-rs) slice that owns a
//! [Temporal](https://docs.temporal.io/develop/rust) client and runs Temporal
//! workers.
//!
//! - **`INITIALIZE`** connects the client, so an unreachable server fails
//!   `loaf.start()`. A transient failure (connection refused or reset, a
//!   broken pipe, DNS, `UNAVAILABLE`) is retried with backoff for up to the
//!   **connect timeout** ([`TemporalSlice::connect_timeout`],
//!   `PARTON_TEMPORAL_CONNECT_TIMEOUT`, default [`DEFAULT_CONNECT_TIMEOUT`]);
//!   after it, or on a permanent error (a bad address or credentials, a TLS
//!   or certificate failure), start fails with the last error. Then it emits [`TEMPORAL_CONNECTED`].
//! - **`READY`** runs the [`TEMPORAL_SCHEDULES`] waterfall and creates or
//!   updates each [`ScheduleSpec`] it returns (see [Cron](#cron)). Then, at
//!   the end of `READY` (after every slice's own `READY`), it builds one
//!   worker per task queue it polls (see [Queues](#queues)): for each queue
//!   it runs the [`TEMPORAL_WORKER`] waterfall, where slices register their
//!   workflows and activities on the [`WorkerOptions`], starts the workers
//!   and emits [`TEMPORAL_WORKERS_STARTED`]. While the [`TEMPORAL_HOLD`]
//!   waterfall gives reasons (a security startup DDL deferred with
//!   `PARTON_DDL_ALLOW_STALE`), the workers are not started: `READY`
//!   returns, and they start once nothing holds them; if they then fail to
//!   start, the process shuts down and **exits with code 1** (a start
//!   failure fails the start; a process that polls nothing must not stay
//!   up). The metrics endpoint (with `parton-metrics`) has
//!   `parton_temporal_workers_running`: the task queues polled now.
//! - **`SHUTDOWN`**: the workers stop polling and finish in-flight tasks (up
//!   to [`TemporalSlice::shutdown_timeout`]) **before any slice's `SHUTDOWN`
//!   handler runs**, so activities can still use the slices they depend on.
//!   Then the client is dropped.
//!
//! Slices and HTTP handlers reach the client with a [`TemporalClient`]
//! handler parameter (`Inject<TemporalClient>` with `parton-axum`), or with
//! [`TemporalSlice::client_from_loaf`].
//!
//! ## Activities that use other slices
//!
//! Activities are registered by instance, so give the instance what it
//! needs, for example the `Loaf` from the registering handler:
//!
//! ```ignore
//! pub struct OrderActivities { loaf: Loaf }
//!
//! #[activities]
//! impl OrderActivities {
//!     #[activity]
//!     pub async fn charge(self: Arc<Self>, _ctx: ActivityContext, order: Order)
//!         -> Result<(), ActivityError>
//!     {
//!         let db = SeaOrmSlice::from_loaf(&self.loaf).map_err(anyhow::Error::from)?;
//!         // ...
//!     }
//! }
//!
//! #[slice(name = "orders", depends(TemporalSlice))]
//! impl Orders {
//!     #[on(TEMPORAL_WORKER)]
//!     async fn worker(self: Arc<Self>, loaf: Loaf, mut opts: WorkerOptions)
//!         -> Result<WorkerOptions, Error>
//!     {
//!         if opts.task_queue == "orders" {
//!             opts.register_workflow::<OrderWorkflow>().handler_err()?;
//!             opts.register_activities(OrderActivities { loaf });
//!         }
//!         Ok(opts)
//!     }
//! }
//! ```
//!
//! ## Queues
//!
//! parton runs every workflow on **one workflow queue**
//! ([`TemporalSlice::workflow_queue`], default [`WORKFLOW_QUEUE`],
//! `parton.workflows`) and their activities on **activity queues** of their
//! own (each model's, the functions', `parton.core`, `parton.email`, ...).
//! A slice registers its workflows on the workflow queue's worker
//! (`opts.task_queue == workflow_queue(&loaf)`) and its activities on its
//! activity queue's worker, and schedules each activity on that queue
//! (`ActivityOptions::task_queue`). A worker polls only the task types it
//! has registrations for.
//!
//! The queues a process polls:
//!
//! - every queue given to [`TemporalSlice::worker`];
//! - with a [`QueueSet`] other than [`QueueSet::Listed`]
//!   ([`TemporalSlice::poll`], [`QueueSet::from_env`]), also the workflow
//!   queue and every queue a slice adds in the [`TEMPORAL_QUEUES`]
//!   waterfall, kept when the set matches them. [`QueueSet::All`] polls them
//!   all; `PARTON_TEMPORAL_QUEUES=parton.workflows,parton.User` only those,
//!   so a deployment can split its workers over processes. Work for a queue
//!   no process polls waits on the server until one does.
//!
//! `PARTON_TEMPORAL_QUEUES=none` ([`QueueSet::None`]) polls nothing: an
//! **API-only** process, whose requests' calls are run by workers in other
//! processes.
//!
//! On `READY` the slice warns about a set that cannot be what was meant: a
//! pattern that matches no queue, a process that polls no queue at all, and
//! a process that polls none of the queues its requests wait on (the
//! [`TEMPORAL_AWAITED`] waterfall: the workflow queue and the queues of the
//! functions and workflows a request starts and waits for) unless it is
//! API-only. Such a request does not hang: it waits at most the **call
//! timeout** ([`TemporalSlice::call_timeout`], `PARTON_TEMPORAL_CALL_TIMEOUT`,
//! default [`DEFAULT_CALL_TIMEOUT`]) for a worker, then fails with
//! [`NO_WORKER`], and the work never runs later (the workflow's execution
//! timeout: [`bounded_start`]).
//!
//! A contributed queue no slice registers anything on is skipped. Every
//! worker shares the slice's one client connection, and the workers share
//! [`TemporalSlice::worker_threads`] blocking threads (default one: the
//! workflows are light, and activities run as tokio tasks on the runtime).
//!
//! ## Cron
//!
//! The TS cron module ran jobs in-process and held a lock so a run never
//! overlapped the previous one. Here a cron job is a Temporal
//! [schedule](https://docs.temporal.io/schedule) that starts a workflow:
//! slices return [`ScheduleSpec`]s from [`TEMPORAL_SCHEDULES`], and `READY`
//! creates each schedule, or, when its id exists, updates its cron
//! expression, action and overlap policy (a pause set by an operator is
//! kept). The overlap policy is **skip**: a run due while the previous one
//! is still running is skipped, on every replica, without a lock.
//!
//! A schedule a slice simply stops returning stays on the server (and keeps
//! running). To turn one off, keep returning it, disabled:
//! `ScheduleSpec::new(..).enabled(false)`, or [`ScheduleSpec::removed`]
//! with only its id. `READY` deletes a disabled schedule if it exists (and
//! does nothing if it does not), so the config switch takes effect on the
//! next start of any replica.
//!
//! ```ignore
//! #[on(TEMPORAL_SCHEDULES)]
//! async fn schedules(self: Arc<Self>, mut s: Vec<ScheduleSpec>) -> Result<Vec<ScheduleSpec>, Error> {
//!     s.push(ScheduleSpec::new("nightly-report", "0 2 * * *", "ReportWorkflow", "reports"));
//!     // off in this deployment: deleted if an earlier start created it
//!     s.push(ScheduleSpec::new("sweep", "*/5 * * * *", "SweepWorkflow", "jobs").enabled(false));
//!     // retired for good
//!     s.push(ScheduleSpec::removed("old-report"));
//!     Ok(s)
//! }
//! ```
//!
//! ## Runtime
//!
//! Temporal workflows are `!Send` (the SDK runs them on a `LocalSet`), so
//! the workers run on tokio blocking threads ([`TemporalSlice::worker_threads`],
//! the queues dealt out among them) that drive them with the current
//! runtime's handle. Use a **multi-thread** tokio runtime.

use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::time::Instant;

use sandwich::{events, slice, Error, Event, FromCall, Loaf, ResultExt, Signal};
use temporalio_client::schedules::{
    CreateScheduleOptions, ScheduleAction, ScheduleError, ScheduleOverlapPolicy,
};
use temporalio_client::RpcOptions;
use temporalio_common::{HasWorkflowDefinition, WorkflowDefinition};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

pub use temporalio_client::{
    self as client, Client, ClientOptions, Connection, ConnectionOptions, Url,
};
pub use temporalio_sdk::{self as sdk, Runtime, Worker, WorkerOptions};

/// The slice name.
pub const NAME: &str = "temporal";

/// The queue every parton workflow runs on by default
/// ([`TemporalSlice::workflow_queue`]).
pub const WORKFLOW_QUEUE: &str = "parton.workflows";

/// The environment variable [`QueueSet::from_env`] reads.
pub const QUEUES_ENV: &str = "PARTON_TEMPORAL_QUEUES";

/// The environment variable [`TemporalSlice::poll_from_env`] reads for the
/// number of worker threads.
pub const WORKER_THREADS_ENV: &str = "PARTON_TEMPORAL_WORKER_THREADS";

/// The environment variable [`TemporalSlice::poll_from_env`] reads for the
/// call timeout ([`parse_duration`]: `30`, `30s`, `500ms`, `2m`).
pub const CALL_TIMEOUT_ENV: &str = "PARTON_TEMPORAL_CALL_TIMEOUT";

/// The environment variable `INITIALIZE` reads for the connect timeout
/// ([`parse_duration`]) when [`TemporalSlice::connect_timeout`] was not set.
pub const CONNECT_TIMEOUT_ENV: &str = "PARTON_TEMPORAL_CONNECT_TIMEOUT";

/// How long `INITIALIZE` keeps retrying a transient connection failure, by
/// default ([`TemporalSlice::connect_timeout`]).
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a request waits for a workflow or function it starts, by
/// default ([`TemporalSlice::call_timeout`]).
pub const DEFAULT_CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// What a request is told when no worker ran its workflow in time. It
/// claims nothing about what was written: a workflow's earlier activities
/// may have finished before its timeout.
pub const NO_WORKER: &str = "no worker was available to finish the call in time; try again";

/// What a request is told when its call timed out and whether it committed
/// could not be confirmed in time (a write's fence,
/// `parton_temporalize::fence`).
pub const OUTCOME_UNKNOWN: &str =
    "the call took too long to confirm, so it may or may not have been saved; check before trying again";

/// A duration in config: whole seconds (`30`), or a number with `ms`, `s`
/// or `m` (`500ms`, `30s`, `2m`). Zero is refused.
pub fn parse_duration(s: &str) -> Result<Duration, Error> {
    let t = s.trim();
    let bad = || {
        Error::msg(format!(
            "not a duration (`30`, `30s`, `500ms`, `2m`): `{s}`"
        ))
    };
    let (n, unit) = match t.find(|c: char| !c.is_ascii_digit()) {
        Some(i) => (&t[..i], t[i..].trim()),
        None => (t, "s"),
    };
    let n: u64 = n.parse().map_err(|_| bad())?;
    let d = match unit {
        "ms" => Duration::from_millis(n),
        "s" => Duration::from_secs(n),
        "m" => Duration::from_secs(n * 60),
        _ => return Err(bad()),
    };
    if d.is_zero() {
        return Err(bad());
    }
    Ok(d)
}

/// The call timeout of the jam's [`TemporalSlice`] ([`DEFAULT_CALL_TIMEOUT`]
/// without one).
pub fn call_timeout(loaf: &Loaf) -> Duration {
    loaf.get::<TemporalSlice>()
        .map(|t| t.call_timeout_value())
        .unwrap_or(DEFAULT_CALL_TIMEOUT)
}

/// `opts` with the execution timeout `timeout`: a workflow a request starts
/// and waits for is closed by the server at `timeout` whether or not a
/// worker took it, so it never runs after the request gave up. Its
/// [`client::errors::WorkflowGetResultError::TimedOut`] is
/// [`timed_out`]'s.
pub fn bounded_start(
    mut opts: client::WorkflowStartOptions,
    timeout: Duration,
) -> client::WorkflowStartOptions {
    opts.execution_timeout = Some(timeout);
    opts
}

/// Whether a result error is the execution timeout of [`bounded_start`]
/// (or an activity of it that no worker took in time): answer [`NO_WORKER`].
pub fn timed_out(e: &client::errors::WorkflowGetResultError) -> bool {
    use client::errors::WorkflowGetResultError as E;
    match e {
        E::TimedOut => true,
        E::Failed(f) => {
            let mut next = Some(&**f);
            while let Some(f) = next {
                if matches!(f, temporalio_common::error::IncomingError::Timeout(_)) {
                    return true;
                }
                next = f.cause();
            }
            false
        }
        _ => false,
    }
}

/// Waterfall on `READY`: add the task queues a request of your slice starts
/// work on and waits for (the workflow queue, a function's queue, an
/// activity queue of a workflow it waits on). A process that polls none of
/// them is warned about, unless it is API-only ([`QueueSet::None`]).
pub const TEMPORAL_AWAITED: Event<Vec<String>> = Event::new("temporal:awaited");

/// Waterfall on `READY`, before the workers start: add the task queues your
/// slice registers workflows or activities on (its activity queues; the
/// workflow queue is added for you). A [`QueueSet`] picks which of them
/// this process polls.
pub const TEMPORAL_QUEUES: Event<Vec<String>> = Event::new("temporal:queues");

/// Waterfall, before the workers start (at the end of `READY`): add why
/// this process must not poll yet. While the list is not empty the workers
/// wait (checked every second) and start once it is: `parton-sea-orm`
/// holds them while a security startup DDL is deferred
/// (`PARTON_DDL_ALLOW_STALE`), so a process never runs activities against
/// an older version of it.
pub const TEMPORAL_HOLD: Event<Vec<String>> = Event::new("temporal:hold");

/// `parton-metrics`' registry signal, by name (this crate does not depend
/// on it): `parton_temporal_workers_running`.
const METRICS_REGISTRY: Signal<prometheus::Registry> = Signal::new("metrics:registry");

/// Which task queues a process polls (see [Queues](crate#queues)).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum QueueSet {
    /// Only the queues given to [`TemporalSlice::worker`] (the default).
    #[default]
    Listed,
    /// Those, the workflow queue and every queue the slices add.
    All,
    /// Of all those, the ones these patterns match: a name, a prefix ending
    /// in `*` (`parton.*`), or `*`; a pattern starting with `!` leaves the
    /// queues it matches out (`*,!snp.imaging`). Only exclusions: every
    /// queue but those.
    Only(Vec<String>),
    /// None at all, said explicitly (`none`): an API-only process. Its
    /// requests' calls wait for workers in other processes (up to the call
    /// timeout); it is not warned about polling none of them.
    None,
}

impl QueueSet {
    /// From [`QUEUES_ENV`] (`PARTON_TEMPORAL_QUEUES`): unset, empty, `all`
    /// or `*`: [`QueueSet::All`]; `listed`: [`QueueSet::Listed`]; `none`:
    /// [`QueueSet::None`]; else a comma-separated list of patterns
    /// ([`QueueSet::Only`]).
    pub fn from_env() -> Self {
        Self::parse(std::env::var(QUEUES_ENV).ok().as_deref().unwrap_or(""))
    }

    /// See [`QueueSet::from_env`].
    pub fn parse(s: &str) -> Self {
        let s = s.trim();
        match s {
            "" | "all" | "*" => QueueSet::All,
            "listed" => QueueSet::Listed,
            "none" => QueueSet::None,
            _ => QueueSet::Only(
                s.split(',')
                    .map(str::trim)
                    .filter(|p| !p.is_empty())
                    .map(str::to_string)
                    .collect(),
            ),
        }
    }

    /// Whether the slices' queues and the workflow queue are candidates.
    pub fn contributed(&self) -> bool {
        !matches!(self, QueueSet::Listed | QueueSet::None)
    }

    /// Whether `queue` is polled (of the candidates).
    pub fn matches(&self, queue: &str) -> bool {
        let m = |p: &str| pattern_matches(p, queue);
        match self {
            QueueSet::None => false,
            QueueSet::Listed | QueueSet::All => true,
            QueueSet::Only(patterns) => {
                let (out, inc): (Vec<&String>, Vec<&String>) =
                    patterns.iter().partition(|p| p.starts_with('!'));
                let included = inc.is_empty() || inc.iter().any(|p| m(p));
                included && !out.iter().any(|p| m(&p[1..]))
            }
        }
    }
}

fn pattern_matches(p: &str, queue: &str) -> bool {
    match p.strip_suffix('*') {
        Some(prefix) => queue.starts_with(prefix),
        None => p == queue,
    }
}

/// What `READY` warns about (see [Queues](crate#queues)): each pattern of
/// `set` that matches none of `candidates` (every queue the process could
/// poll), a process that polls no queue (`started`, the queues whose
/// workers run), and one that polls none of `awaited` (the queues its
/// requests wait on), unless `set` is [`QueueSet::None`].
pub fn queue_warnings(
    set: &QueueSet,
    candidates: &[String],
    started: &[String],
    awaited: &[String],
) -> Vec<String> {
    let mut out = Vec::new();
    if let QueueSet::Only(patterns) = set {
        for p in patterns {
            let bare = p.strip_prefix('!').unwrap_or(p);
            if !candidates.iter().any(|q| pattern_matches(bare, q)) {
                out.push(format!(
                    "{QUEUES_ENV}: `{p}` matches no queue (the queues: {})",
                    candidates.join(", ")
                ));
            }
        }
    }
    if matches!(set, QueueSet::None) {
        return out;
    }
    if started.is_empty() {
        out.push(format!(
            "this process polls no task queue: work it starts waits for workers elsewhere \
             (set {QUEUES_ENV}=none for an API-only process)"
        ));
    }
    let awaited: Vec<&String> =
        awaited
            .iter()
            .filter(|q| !q.is_empty())
            .fold(Vec::new(), |mut v, q| {
                if !v.contains(&q) {
                    v.push(q);
                }
                v
            });
    if !awaited.is_empty() && !awaited.iter().any(|q| started.contains(q)) {
        let names: Vec<&str> = awaited.iter().map(|q| q.as_str()).collect();
        out.push(format!(
            "this process polls none of the queues its requests wait on ({}): those requests \
             fail after the call timeout ({CALL_TIMEOUT_ENV}) unless another process polls them \
             (set {QUEUES_ENV}=none for an API-only process)",
            names.join(", ")
        ));
    }
    out
}

/// The workflow queue of the jam's [`TemporalSlice`] ([`WORKFLOW_QUEUE`]
/// without one).
pub fn workflow_queue(loaf: &Loaf) -> String {
    loaf.get::<TemporalSlice>()
        .map(|t| t.workflow_queue_name().to_string())
        .unwrap_or_else(|| WORKFLOW_QUEUE.to_string())
}

/// Emitted once the client is connected, still inside `INITIALIZE`.
pub const TEMPORAL_CONNECTED: Signal = Signal::new("temporal:connected");

/// Waterfall, once per task queue: register workflows and activities on the
/// options (`opts.register_workflow::<W>()`, `opts.register_activities(..)`)
/// and return them. Check `opts.task_queue` to pick the queue you serve.
pub const TEMPORAL_WORKER: Event<WorkerOptions> = Event::new("temporal:worker");

/// Emitted once every worker is running, with their task queues.
pub const TEMPORAL_WORKERS_STARTED: Signal<Vec<String>> = Signal::new("temporal:workers-started");

/// Waterfall on `READY`, after the workers start: add the schedules (cron
/// jobs) your slice needs and return the list. Each is created or updated;
/// a disabled one ([`ScheduleSpec::enabled`], [`ScheduleSpec::removed`]) is
/// deleted.
pub const TEMPORAL_SCHEDULES: Event<Vec<ScheduleSpec>> = Event::new("temporal:schedules");

/// A cron job: start `workflow_type` on `task_queue` with `input` at every
/// time `cron` matches (UTC). Overlapping runs are skipped.
#[derive(Debug, Clone, PartialEq)]
pub struct ScheduleSpec {
    /// The schedule id, unique in the namespace (also the prefix of each
    /// run's workflow id).
    pub id: String,
    /// A cron expression (`"*/5 * * * *"`, `"0 2 * * MON-FRI"`, `"@hourly"`).
    pub cron: String,
    /// The workflow type name.
    pub workflow_type: String,
    /// The task queue the workflow runs on.
    pub task_queue: String,
    /// The workflow's argument; `Null` starts it with no argument.
    pub input: serde_json::Value,
    /// `false`: the schedule must not run: [`apply_schedules`] deletes it
    /// if it exists. Default `true`.
    pub enabled: bool,
}

/// A workflow known only by its name, taking and returning JSON.
struct JsonWorkflow(String);

impl WorkflowDefinition for JsonWorkflow {
    type Input = serde_json::Value;
    type Output = serde_json::Value;
    fn name(&self) -> &str {
        &self.0
    }
}

impl HasWorkflowDefinition for JsonWorkflow {
    type Run = Self;
}

impl ScheduleSpec {
    /// A schedule with no input.
    pub fn new(
        id: impl Into<String>,
        cron: impl Into<String>,
        workflow_type: impl Into<String>,
        task_queue: impl Into<String>,
    ) -> Self {
        ScheduleSpec {
            id: id.into(),
            cron: cron.into(),
            workflow_type: workflow_type.into(),
            task_queue: task_queue.into(),
            input: serde_json::Value::Null,
            enabled: true,
        }
    }

    /// A schedule that must not exist any more (only its id matters):
    /// deleted on start if it does.
    pub fn removed(id: impl Into<String>) -> Self {
        ScheduleSpec {
            id: id.into(),
            cron: String::new(),
            workflow_type: String::new(),
            task_queue: String::new(),
            input: serde_json::Value::Null,
            enabled: false,
        }
    }

    /// Whether the schedule runs (default `true`). A disabled schedule is
    /// deleted on start if it exists, so turning one off in config stops it.
    pub fn enabled(mut self, on: bool) -> Self {
        self.enabled = on;
        self
    }

    /// Start the workflow with `input`.
    pub fn input(mut self, input: serde_json::Value) -> Self {
        self.input = input;
        self
    }

    /// An error if a field is empty (the server checks the cron syntax). A
    /// disabled schedule needs only its id.
    pub fn validate(&self) -> Result<(), Error> {
        if !self.enabled {
            if self.id.trim().is_empty() {
                return Err(Error::msg("temporal schedule ``: `id` is empty"));
            }
            return Ok(());
        }
        for (field, v) in [
            ("id", &self.id),
            ("cron", &self.cron),
            ("workflow_type", &self.workflow_type),
            ("task_queue", &self.task_queue),
        ] {
            if v.trim().is_empty() {
                return Err(Error::msg(format!(
                    "temporal schedule `{}`: `{field}` is empty",
                    self.id
                )));
            }
        }
        Ok(())
    }

    /// When it triggers: the cron expression.
    pub fn trigger(&self) -> client::schedules::ScheduleSpec {
        let mut spec = client::schedules::ScheduleSpec::default();
        spec.cron_strings = vec![self.cron.clone()];
        spec
    }

    /// What it does: start the workflow, with the input when not `Null`.
    pub fn action(&self) -> ScheduleAction {
        if self.input.is_null() {
            ScheduleAction::StartWorkflow {
                workflow_type: self.workflow_type.clone(),
                task_queue: self.task_queue.clone(),
                workflow_id: self.id.clone(),
                input: None,
            }
        } else {
            ScheduleAction::start_workflow(
                JsonWorkflow(self.workflow_type.clone()),
                self.input.clone(),
                self.task_queue.clone(),
                self.id.clone(),
            )
        }
    }

    /// The options [`apply_schedules`] creates the schedule with: the
    /// trigger, the action, overlap policy skip.
    pub fn create_options(&self) -> Result<CreateScheduleOptions, Error> {
        self.validate()?;
        Ok(CreateScheduleOptions::builder()
            .action(self.action())
            .spec(self.trigger())
            .overlap_policy(ScheduleOverlapPolicy::Skip)
            .build())
    }
}

/// Create each enabled schedule, or update it if its id exists; delete each
/// disabled one that exists. Every schedule is tried; the first error is
/// returned. Duplicate ids are an error, and nothing is applied then.
pub async fn apply_schedules(client: &Client, specs: &[ScheduleSpec]) -> Result<(), Error> {
    check_schedules(specs)?;
    let mut first_err = None;
    for s in specs {
        if let Err(e) = apply_schedule(client, s).await {
            tracing::error!(schedule = %s.id, error = %e, "temporal: could not apply the schedule");
            first_err.get_or_insert(e);
        }
    }
    first_err.map_or(Ok(()), Err)
}

/// Every spec valid, no id twice.
fn check_schedules(specs: &[ScheduleSpec]) -> Result<(), Error> {
    for (i, s) in specs.iter().enumerate() {
        s.validate()?;
        if specs[..i].iter().any(|o| o.id == s.id) {
            return Err(Error::msg(format!(
                "temporal schedule `{}` is given twice",
                s.id
            )));
        }
    }
    Ok(())
}

async fn apply_schedule(client: &Client, s: &ScheduleSpec) -> Result<(), Error> {
    if !s.enabled {
        return match client
            .get_schedule_handle(s.id.as_str())
            .delete(client::schedules::DeleteScheduleOptions::default())
            .await
        {
            Ok(()) => {
                tracing::info!(schedule = %s.id, "temporal: disabled schedule deleted");
                Ok(())
            }
            Err(ScheduleError::Rpc(status)) if status.code() == client::tonic::Code::NotFound => {
                tracing::debug!(schedule = %s.id, "temporal: disabled schedule is not there");
                Ok(())
            }
            Err(e) => Err(Error::msg(format!("temporal schedule `{}`: {e}", s.id))),
        };
    }
    match client
        .create_schedule(s.id.as_str(), s.create_options()?)
        .await
    {
        Ok(_) => {
            tracing::info!(schedule = %s.id, cron = %s.cron, "temporal: schedule created");
            Ok(())
        }
        Err(ScheduleError::Rpc(status)) if status.code() == client::tonic::Code::AlreadyExists => {
            let (trigger, action) = (s.trigger(), s.action());
            client
                .get_schedule_handle(s.id.as_str())
                .update(
                    move |u| {
                        u.set_spec(trigger)
                            .set_action(action)
                            .set_overlap_policy(ScheduleOverlapPolicy::Skip);
                    },
                    RpcOptions::default(),
                )
                .await
                .map_err(|e| Error::msg(format!("temporal schedule `{}`: {e}", s.id)))?;
            tracing::info!(schedule = %s.id, cron = %s.cron, "temporal: schedule updated");
            Ok(())
        }
        Err(e) => Err(Error::msg(format!("temporal schedule `{}`: {e}", s.id))),
    }
}

/// How long `SHUTDOWN` waits for each worker's in-flight tasks by default.
pub const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

type WorkerResult = Result<(), String>;

struct RunningWorker {
    task_queue: String,
    stop: oneshot::Sender<()>,
    result: oneshot::Receiver<WorkerResult>,
    done: Arc<AtomicBool>,
}

/// The slice. Build it with [`TemporalSlice::connect`],
/// [`TemporalSlice::from_env`] or [`TemporalSlice::new`], add task queues
/// with [`TemporalSlice::worker`], and add it to the `Jam`. Without task
/// queues it is a client only.
pub struct TemporalSlice {
    connection: ConnectionOptions,
    client_options: ClientOptions,
    task_queues: Vec<String>,
    workflow_queue: String,
    poll: QueueSet,
    worker_threads: usize,
    shutdown_timeout: Duration,
    call_timeout: Duration,
    connect_timeout: Option<Duration>,
    client: Mutex<Option<Client>>,
    runtime: Mutex<Option<Arc<Runtime>>>,
    workers: Mutex<Vec<RunningWorker>>,
    threads: Mutex<Vec<JoinHandle<()>>>,
    drain_registered: AtomicBool,
    /// `SHUTDOWN` began: a held start of the workers gives up.
    stopping: AtomicBool,
}

#[slice(
    name = NAME,
    allow(
        TEMPORAL_CONNECTED,
        TEMPORAL_WORKER,
        TEMPORAL_WORKERS_STARTED,
        TEMPORAL_SCHEDULES,
        TEMPORAL_QUEUES,
        TEMPORAL_AWAITED,
        TEMPORAL_HOLD
    )
)]
impl TemporalSlice {
    /// A slice with explicit connection and client options.
    pub fn new(connection: ConnectionOptions, client_options: ClientOptions) -> Self {
        TemporalSlice {
            connection,
            client_options,
            task_queues: Vec::new(),
            workflow_queue: WORKFLOW_QUEUE.into(),
            poll: QueueSet::Listed,
            worker_threads: 1,
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
            call_timeout: DEFAULT_CALL_TIMEOUT,
            connect_timeout: None,
            client: Mutex::new(None),
            runtime: Mutex::new(None),
            workers: Mutex::new(Vec::new()),
            threads: Mutex::new(Vec::new()),
            drain_registered: AtomicBool::new(false),
            stopping: AtomicBool::new(false),
        }
    }

    /// Connect to `address` (`"localhost:7233"` or `"http://localhost:7233"`)
    /// and use `namespace`. Fails only if the address isn't a valid URL; the
    /// connection itself is made during `INITIALIZE`.
    pub fn connect(address: &str, namespace: impl Into<String>) -> Result<Self, Error> {
        let url = if address.contains("://") {
            Url::from_str(address)
        } else {
            Url::from_str(&format!("http://{address}"))
        }
        .handler_err()?;
        Ok(Self::new(
            ConnectionOptions::new(url).build(),
            ClientOptions::new(namespace.into()).build(),
        ))
    }

    /// Load the connection from the standard Temporal environment variables
    /// (`TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE`, `TEMPORAL_API_KEY`,
    /// `TEMPORAL_TLS_*`, `TEMPORAL_PROFILE`) and the default `temporal.toml`
    /// profile, like the Temporal CLI does. Without either, it connects to
    /// `localhost:7233` and the `default` namespace.
    pub fn from_env() -> Result<Self, Error> {
        // ConfigError isn't Send + Sync, so keep its message only
        let (connection, client_options) = ClientOptions::load_from_config(Default::default())
            .map_err(|e| Error::msg(format!("temporal config: {e}")))?;
        Ok(Self::new(connection, client_options))
    }

    /// Run a worker on `task_queue`. Call it once per queue.
    pub fn worker(mut self, task_queue: impl Into<String>) -> Self {
        let q = task_queue.into();
        if !self.task_queues.contains(&q) {
            self.task_queues.push(q);
        }
        self
    }

    /// The queue every parton workflow runs on (default [`WORKFLOW_QUEUE`]).
    pub fn workflow_queue(mut self, queue: impl Into<String>) -> Self {
        self.workflow_queue = queue.into();
        self
    }

    /// The workflow queue (see [`TemporalSlice::workflow_queue`]).
    pub fn workflow_queue_name(&self) -> &str {
        &self.workflow_queue
    }

    /// Which queues this process polls besides the listed ones (default
    /// [`QueueSet::Listed`]: only those). See [Queues](crate#queues).
    pub fn poll(mut self, set: QueueSet) -> Self {
        self.poll = set;
        self
    }

    /// How long a request waits for a workflow or function it starts
    /// (default [`DEFAULT_CALL_TIMEOUT`]): the workflow's execution timeout
    /// ([`bounded_start`]); past it the request fails with [`NO_WORKER`] and
    /// the work never runs.
    pub fn call_timeout(mut self, timeout: Duration) -> Self {
        self.call_timeout = timeout;
        self
    }

    /// How long `INITIALIZE` keeps retrying a transient connection failure
    /// (connection refused or reset, a broken pipe, DNS, `UNAVAILABLE`;
    /// never a TLS or certificate failure) before start fails. Unset: [`CONNECT_TIMEOUT_ENV`]
    /// (`PARTON_TEMPORAL_CONNECT_TIMEOUT`) when set, else
    /// [`DEFAULT_CONNECT_TIMEOUT`].
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    /// The connect timeout `INITIALIZE` uses (see
    /// [`TemporalSlice::connect_timeout`]); an unparsable
    /// `PARTON_TEMPORAL_CONNECT_TIMEOUT` is an error.
    pub fn connect_timeout_value(&self) -> Result<Duration, Error> {
        if let Some(t) = self.connect_timeout {
            return Ok(t);
        }
        match std::env::var(CONNECT_TIMEOUT_ENV) {
            Ok(t) if !t.trim().is_empty() => {
                parse_duration(&t).map_err(|e| Error::msg(format!("{CONNECT_TIMEOUT_ENV}: {e}")))
            }
            _ => Ok(DEFAULT_CONNECT_TIMEOUT),
        }
    }

    /// The call timeout (see [`TemporalSlice::call_timeout`]).
    pub fn call_timeout_value(&self) -> Duration {
        self.call_timeout
    }

    /// [`QueueSet::from_env`], the worker thread count from
    /// [`WORKER_THREADS_ENV`] (`PARTON_TEMPORAL_WORKER_THREADS`) and the
    /// call timeout from [`CALL_TIMEOUT_ENV`] (`PARTON_TEMPORAL_CALL_TIMEOUT`)
    /// when set.
    pub fn poll_from_env(mut self) -> Result<Self, Error> {
        self.poll = QueueSet::from_env();
        if let Ok(t) = std::env::var(CALL_TIMEOUT_ENV) {
            if !t.trim().is_empty() {
                self.call_timeout = parse_duration(&t)
                    .map_err(|e| Error::msg(format!("{CALL_TIMEOUT_ENV}: {e}")))?;
            }
        }
        if let Ok(n) = std::env::var(WORKER_THREADS_ENV) {
            let n: usize = n.trim().parse().map_err(|_| {
                Error::msg(format!(
                    "{WORKER_THREADS_ENV}: a number of threads, not `{n}`"
                ))
            })?;
            self = self.worker_threads(n);
        }
        Ok(self)
    }

    /// The queue set (see [`TemporalSlice::poll`]).
    pub fn queue_set(&self) -> &QueueSet {
        &self.poll
    }

    /// How many blocking threads the workers share (default 1, at least 1):
    /// the queues are dealt out among them in turn.
    pub fn worker_threads(mut self, n: usize) -> Self {
        self.worker_threads = n.max(1);
        self
    }

    /// How long `SHUTDOWN` waits for each worker's in-flight tasks (default
    /// [`DEFAULT_SHUTDOWN_TIMEOUT`]). A worker that takes longer is left to
    /// finish in the background, and a warning is logged.
    pub fn shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = timeout;
        self
    }

    /// The task queues this slice runs workers for.
    pub fn task_queues(&self) -> &[String] {
        &self.task_queues
    }

    /// The client (cheap to clone). `Error::NotReady` before `INITIALIZE`
    /// has connected and after `SHUTDOWN`.
    pub fn client(&self) -> Result<Client, Error> {
        lock(&self.client)
            .clone()
            .ok_or_else(|| Error::NotReady("the temporal client".into()))
    }

    /// Shorthand for `loaf.get::<TemporalSlice>()?.client()`.
    pub fn client_from_loaf(loaf: &Loaf) -> Result<Client, Error> {
        loaf.get::<TemporalSlice>()
            .ok_or_else(|| Error::missing(NAME))?
            .client()
    }

    /// The task queues whose workers are running now. A worker that stopped
    /// on its own (for example, its namespace doesn't exist) is not listed;
    /// its error is logged.
    pub fn running_workers(&self) -> Vec<String> {
        lock(&self.workers)
            .iter()
            .filter(|w| !w.done.load(Ordering::SeqCst))
            .map(|w| w.task_queue.clone())
            .collect()
    }

    /// How many worker threads are running now.
    pub fn running_threads(&self) -> usize {
        lock(&self.threads)
            .iter()
            .filter(|t| !t.is_finished())
            .count()
    }

    /// Stop every worker: stop polling, wait for in-flight tasks up to the
    /// shutdown timeout. Idempotent. `SHUTDOWN` calls it for you. Returns
    /// the first worker error, after stopping all of them.
    pub async fn stop_workers(&self) -> Result<(), Error> {
        let workers = std::mem::take(&mut *lock(&self.workers));
        let threads = std::mem::take(&mut *lock(&self.threads));
        // every worker stops polling at once, then each is waited for
        let mut waiting = Vec::new();
        for w in workers {
            let _ = w.stop.send(());
            waiting.push((w.task_queue, w.result));
        }
        let deadline = Instant::now() + self.shutdown_timeout;
        let mut first_err = None;
        for (task_queue, result) in waiting {
            let left = deadline.saturating_duration_since(Instant::now());
            let result = match tokio::time::timeout(left, result).await {
                Ok(Ok(Ok(()))) => Ok(()),
                Ok(Ok(Err(e))) => Err(format!("temporal worker `{task_queue}` failed: {e}")),
                Ok(Err(_)) => Err(format!("temporal worker `{task_queue}` panicked")),
                Err(_elapsed) => {
                    tracing::warn!(
                        %task_queue,
                        timeout = ?self.shutdown_timeout,
                        "temporal: worker did not stop in time; leaving it to finish"
                    );
                    Ok(())
                }
            };
            if let Err(e) = result {
                tracing::error!("{e}");
                first_err.get_or_insert(Error::msg(e));
            }
        }
        for t in threads {
            let left = deadline.saturating_duration_since(Instant::now());
            let _ = tokio::time::timeout(left, t).await;
        }
        first_err.map_or(Ok(()), Err)
    }

    /// `parton_temporal_workers_running`: the task queues whose workers
    /// poll now (0 while held).
    #[on(METRICS_REGISTRY)]
    async fn metrics(self: Arc<Self>, registry: Arc<prometheus::Registry>) -> Result<(), Error> {
        let gauge = prometheus::IntGauge::new(
            "parton_temporal_workers_running",
            "Temporal task queues this process polls now (0 while its workers are held)",
        )
        .handler_err()?;
        registry
            .register(Box::new(WorkersCollector {
                slice: Arc::downgrade(&self),
                gauge,
            }))
            .handler_err()
    }

    #[on(events::INITIALIZE)]
    async fn initialize(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let connection =
            connect_with_retry(&self.connection, self.connect_timeout_value()?).await?;
        let client = Client::new(connection, self.client_options.clone()).handler_err()?;
        *lock(&self.client) = Some(client);
        self.stopping.store(false, Ordering::SeqCst);

        // Stop the workers before every other SHUTDOWN handler: slice
        // handlers run in reverse dependency order, which would shut down
        // the slices our activities use while the workers still poll.
        if !self.drain_registered.swap(true, Ordering::SeqCst) {
            let me = Arc::downgrade(&self);
            loaf.unshift_signal(events::SHUTDOWN, "temporal:drain", move |_cx| {
                let me = me.upgrade();
                async move {
                    match me {
                        Some(me) => {
                            me.stopping.store(true, Ordering::SeqCst);
                            me.stop_workers().await
                        }
                        None => Ok(()),
                    }
                }
            })?;
            // the workers start last in `READY`, after every slice's own
            // `READY` (whose startup DDL may be deferred: `TEMPORAL_HOLD`)
            let me = Arc::downgrade(&self);
            loaf.push_signal(events::READY, "temporal:workers", move |cx| {
                let me = me.upgrade();
                async move {
                    match me {
                        Some(me) => me.start_workers_unless_held(cx.loaf).await,
                        None => Ok(()),
                    }
                }
            })?;
        }
        loaf.emit(TEMPORAL_CONNECTED, ()).await
    }

    /// The schedules (the workers start at the end of `READY`:
    /// [`TEMPORAL_HOLD`]).
    #[on(events::READY)]
    async fn ready(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let schedules = loaf.execute(TEMPORAL_SCHEDULES, Vec::new(), ()).await?;
        if schedules.is_empty() {
            return Ok(());
        }
        apply_schedules(&self.client()?, &schedules).await
    }

    /// The queues to poll: the listed ones, then (with a queue set) the
    /// workflow queue and the slices' queues it matches; each once.
    pub async fn queues_to_poll(&self, loaf: &Loaf) -> Result<Vec<String>, Error> {
        Ok(self.queue_candidates(loaf).await?.1)
    }

    /// Every queue the process could poll (the listed ones, the workflow
    /// queue and the slices' when the set takes them), and of those the
    /// ones to poll.
    async fn queue_candidates(&self, loaf: &Loaf) -> Result<(Vec<String>, Vec<String>), Error> {
        let mut candidates: Vec<String> = self.task_queues.clone();
        if !matches!(self.poll, QueueSet::Listed) {
            candidates.push(self.workflow_queue.clone());
            candidates.extend(loaf.execute(TEMPORAL_QUEUES, Vec::new(), ()).await?);
        }
        candidates.retain(|q| !q.is_empty());
        let mut seen = Vec::new();
        candidates.retain(|q| {
            let new = !seen.contains(q);
            seen.push(q.clone());
            new
        });
        let mut queues: Vec<String> = Vec::new();
        let push = |q: String, queues: &mut Vec<String>| {
            if !q.is_empty() && !queues.contains(&q) {
                queues.push(q);
            }
        };
        for q in &self.task_queues {
            if self.poll.matches(q) {
                push(q.clone(), &mut queues);
            }
        }
        if self.poll.contributed() {
            for q in &candidates {
                if self.poll.matches(q) {
                    push(q.clone(), &mut queues);
                }
            }
        }
        Ok((candidates, queues))
    }

    /// Logs [`queue_warnings`] for the queues started.
    async fn warn_about_queues(
        &self,
        loaf: &Loaf,
        candidates: &[String],
        started: &[String],
    ) -> Result<(), Error> {
        let mut awaited = vec![self.workflow_queue.clone()];
        awaited.extend(loaf.execute(TEMPORAL_AWAITED, Vec::new(), ()).await?);
        let warnings = queue_warnings(&self.poll, candidates, started, &awaited);
        for w in &warnings {
            tracing::warn!(queues = ?self.poll, "temporal: {w}");
        }
        if matches!(self.poll, QueueSet::None) {
            tracing::info!(
                call_timeout = ?self.call_timeout,
                "temporal: API-only ({QUEUES_ENV}=none): polls no queue; requests wait for workers in other processes"
            );
        }
        Ok(())
    }

    /// Start the workers now, or, while [`TEMPORAL_HOLD`] gives reasons
    /// (and the process polls a queue), once it gives none (checked every
    /// second, in the background; given up at `SHUTDOWN`). Held workers
    /// that then fail to start stop the process (exit code 1, after
    /// `SHUTDOWN`), as a start failure would have. A stop already asked
    /// for (a signal: `SHUTDOWN` began) is a clean stop, which a failure
    /// meanwhile does not turn into exit code 1: the orchestrator is
    /// replacing the process anyway, and its own shutdown ends it.
    async fn start_workers_unless_held(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let held = loaf.execute(TEMPORAL_HOLD, Vec::new(), ()).await?;
        if held.is_empty() || self.queues_to_poll(&loaf).await?.is_empty() {
            return self.start_workers(&loaf).await;
        }
        tracing::error!(why = ?held, "temporal: workers held: not polling until this clears");
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if self.stopping.load(Ordering::SeqCst) {
                    return;
                }
                match loaf.execute(TEMPORAL_HOLD, Vec::new(), ()).await {
                    Ok(why) if why.is_empty() => break,
                    Ok(_) => {}
                    Err(e) => tracing::warn!(error = %e, "temporal: the hold check failed"),
                }
            }
            tracing::info!("temporal: no longer held; starting the workers");
            if let Err(e) = self.start_workers(&loaf).await {
                // as when they fail at the start (which fails it): a process
                // that polls nothing must not look healthy, so it stops
                // (exit code 1) and the orchestrator replaces it
                tracing::error!(error = %e, "temporal: starting the held workers failed; stopping the process (exit code 1)");
                if !self.stopping.load(Ordering::SeqCst) {
                    let wait = self.shutdown_timeout + Duration::from_secs(5);
                    if tokio::time::timeout(wait, loaf.shutdown()).await.is_err() {
                        tracing::error!("temporal: the shutdown took longer than {wait:?}");
                    }
                    std::process::exit(1);
                }
            }
            // stopped while starting: stop them again
            if self.stopping.load(Ordering::SeqCst) {
                let _ = self.stop_workers().await;
            }
        });
        Ok(())
    }

    async fn start_workers(&self, loaf: &Loaf) -> Result<(), Error> {
        let (candidates, queues) = self.queue_candidates(loaf).await?;
        if queues.is_empty() {
            return self.warn_about_queues(loaf, &candidates, &[]).await;
        }
        let client = self.client()?;
        let runtime = self.runtime()?;
        let mut options = Vec::new();
        for q in &queues {
            let opts = loaf
                .execute(TEMPORAL_WORKER, WorkerOptions::new(q.as_str()).build(), ())
                .await?;
            // a listed queue must have something on it; a slice's queue with
            // nothing registered here (its slice serves it elsewhere) is left
            let required = self.task_queues.contains(q);
            options.push((opts, required));
        }
        // the queues dealt out among the threads in turn
        let n = self.worker_threads.min(options.len()).max(1);
        let mut groups: Vec<Vec<(WorkerOptions, bool)>> = (0..n).map(|_| Vec::new()).collect();
        for (i, o) in options.into_iter().enumerate() {
            groups[i % n].push(o);
        }
        let mut started = Vec::new();
        for group in groups {
            let (thread, workers) = spawn_workers(runtime.clone(), client.clone(), group).await?;
            started.extend(workers.iter().map(|w| w.task_queue.clone()));
            lock(&self.workers).extend(workers);
            if let Some(t) = thread {
                lock(&self.threads).push(t);
            }
        }
        tracing::info!(task_queues = ?started, threads = n, "temporal: workers running");
        self.warn_about_queues(loaf, &candidates, &started).await?;
        loaf.emit(TEMPORAL_WORKERS_STARTED, started).await
    }

    /// Also stops the workers, in case the drain handler was removed.
    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>) -> Result<(), Error> {
        self.stopping.store(true, Ordering::SeqCst);
        let result = self.stop_workers().await;
        lock(&self.client).take();
        result
    }

    /// One SDK runtime per slice, created on first use on the current
    /// tokio runtime.
    fn runtime(&self) -> Result<Arc<Runtime>, Error> {
        let mut rt = lock(&self.runtime);
        if let Some(rt) = &*rt {
            return Ok(rt.clone());
        }
        let created = Arc::new(Runtime::from_current_tokio(Default::default()).handler_err()?);
        *rt = Some(created.clone());
        Ok(created)
    }
}

/// Whether a connection failure may pass by itself (the server starting,
/// restarting, or a connection dropped on the way) and is worth retrying:
/// no TCP connection (refused, reset, dropped mid-handshake, DNS),
/// `UNAVAILABLE`, or a status whose cause is the transport (`Unknown:
/// transport error` with a broken pipe). A TLS failure anywhere in the
/// chain ([`tls_failure`]: a certificate refused, a failed handshake), a
/// bad address, bad credentials or any other answer are final.
fn transient(e: &client::errors::ClientConnectError) -> bool {
    use client::errors::ClientConnectError as E;
    use client::tonic::Code;
    match e {
        E::TonicTransportError(t) => !tls_failure(t),
        E::DnsResolutionError { .. } => true,
        E::SystemInfoCallError(status) if tls_failure(status) => false,
        E::SystemInfoCallError(status) => match status.code() {
            Code::Unavailable | Code::DeadlineExceeded | Code::Aborted => true,
            Code::Unknown | Code::Cancelled | Code::Internal => {
                std::error::Error::source(status).is_some()
                    || status.message().contains("transport error")
            }
            _ => false,
        },
        _ => false,
    }
}

/// Whether `e`, or anything in its source chain, is a TLS failure: a
/// certificate refused (unknown issuer, wrong name, expired), a handshake
/// that failed on garbage (TLS spoken to a server without it: rustls'
/// `InvalidData`), or TLS asked of a client built without it. That is the
/// configuration's, never transient. A connection dropped or refused, even
/// mid-handshake (an EOF, a reset), is not: it is the server's state.
/// Only each error's own `Display` is read (an outer `Debug` repeats the
/// whole chain).
pub(crate) fn tls_failure(e: &(dyn std::error::Error + 'static)) -> bool {
    use std::io::ErrorKind as K;
    let mut next = Some(e);
    while let Some(e) = next {
        if let Some(io) = e.downcast_ref::<std::io::Error>() {
            match io.kind() {
                K::InvalidData => return true,
                K::ConnectionReset
                | K::ConnectionAborted
                | K::ConnectionRefused
                | K::BrokenPipe
                | K::UnexpectedEof => return false,
                _ => {}
            }
        }
        let text = e.to_string().to_ascii_lowercase();
        if ["certificate", "x509", "rustls", "tls"]
            .iter()
            .any(|m| text.contains(m))
        {
            return true;
        }
        next = e.source();
    }
    false
}

/// [`Connection::connect`], retrying a [`transient`] failure with backoff
/// (100 ms doubling to 2 s) until `timeout` has passed since the first
/// attempt; each attempt is cut off at the deadline too.
async fn connect_with_retry(
    options: &ConnectionOptions,
    timeout: Duration,
) -> Result<Connection, Error> {
    let target = options.target.to_string();
    let deadline = Instant::now() + timeout;
    let mut backoff = Duration::from_millis(100);
    let mut attempts = 0u32;
    loop {
        attempts += 1;
        let left = deadline.saturating_duration_since(Instant::now());
        let last = match tokio::time::timeout(left, Connection::connect(options.clone())).await {
            Ok(Ok(c)) => {
                if attempts > 1 {
                    tracing::info!(%target, attempts, "temporal: connected after retrying");
                }
                return Ok(c);
            }
            Ok(Err(e)) if !transient(&e) => {
                return Err(Error::msg(format!(
                    "temporal: cannot connect to {target}: {e}"
                )));
            }
            Ok(Err(e)) => e.to_string(),
            Err(_) => "the attempt timed out".to_string(),
        };
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(Error::msg(format!(
                "temporal: cannot connect to {target}: still failing after {timeout:?} \
                 ({attempts} attempts; {CONNECT_TIMEOUT_ENV} sets how long to retry): {last}"
            )));
        }
        tracing::warn!(%target, attempt = attempts, retry_in = ?backoff.min(left), error = %last,
            "temporal: connecting failed; retrying");
        tokio::time::sleep(backoff.min(left)).await;
        backoff = (backoff * 2).min(Duration::from_secs(2));
    }
}

/// The SDK's refusal of a worker with nothing registered.
const NOTHING_REGISTERED: &str = "At least one workflow or activity must be registered";

/// Start the workers of `group` on one blocking thread and wait until each
/// is created. A creation error (bad options, or nothing registered on a
/// required queue) fails the caller, and the workers already created there
/// are stopped; a queue with nothing registered that is not required is
/// skipped. Later errors end that worker.
async fn spawn_workers(
    runtime: Arc<Runtime>,
    client: Client,
    group: Vec<(WorkerOptions, bool)>,
) -> Result<(Option<JoinHandle<()>>, Vec<RunningWorker>), Error> {
    type Created = Result<bool, String>;
    let mut handles = Vec::new();
    let mut parts = Vec::new();
    for (opts, required) in group {
        let (created_tx, created_rx) = oneshot::channel::<Created>();
        let (stop, stopped) = oneshot::channel::<()>();
        let (result_tx, result) = oneshot::channel::<WorkerResult>();
        let done = Arc::new(AtomicBool::new(false));
        handles.push((
            opts.task_queue.clone(),
            stop,
            result,
            done.clone(),
            created_rx,
        ));
        parts.push((opts, required, created_tx, stopped, result_tx, done));
    }
    let handle = tokio::runtime::Handle::current();
    let thread = tokio::task::spawn_blocking(move || {
        handle.block_on(async move {
            let mut running = Vec::new();
            for (opts, required, created_tx, stopped, result_tx, done) in parts {
                let q = opts.task_queue.clone();
                match Worker::new(&runtime, client.clone(), opts) {
                    Ok(w) => {
                        let _ = created_tx.send(Ok(true));
                        running.push((q, w, stopped, result_tx, done));
                    }
                    Err(e) if !required && e.to_string().contains(NOTHING_REGISTERED) => {
                        tracing::debug!(task_queue = %q, "temporal: nothing registered on the queue here; not polled");
                        let _ = created_tx.send(Ok(false));
                        done.store(true, Ordering::SeqCst);
                        let _ = result_tx.send(Ok(()));
                    }
                    Err(e) => {
                        let _ = created_tx.send(Err(e.to_string()));
                        done.store(true, Ordering::SeqCst);
                        let _ = result_tx.send(Err(e.to_string()));
                    }
                }
            }
            let runs = running.into_iter().map(|(q, w, stopped, result_tx, done)| async move {
                let result = w
                    .run_until(async {
                        let _ = stopped.await;
                    })
                    .await
                    .map_err(|e| e.to_string());
                if let Err(e) = &result {
                    tracing::error!(task_queue = %q, error = %e, "temporal: worker stopped with an error");
                }
                done.store(true, Ordering::SeqCst);
                let _ = result_tx.send(result);
            });
            futures::future::join_all(runs).await;
        })
    });
    let mut workers = Vec::new();
    let mut failed = None;
    for (task_queue, stop, result, done, created_rx) in handles {
        match created_rx.await {
            Ok(Ok(true)) => workers.push(RunningWorker {
                task_queue,
                stop,
                result,
                done,
            }),
            Ok(Ok(false)) => {}
            Ok(Err(e)) => {
                failed.get_or_insert_with(|| {
                    format!("could not create the temporal worker for `{task_queue}`: {e}")
                });
            }
            Err(_) => {
                failed.get_or_insert_with(|| {
                    format!("the temporal worker thread for `{task_queue}` ended before starting")
                });
            }
        }
    }
    if let Some(e) = failed {
        for w in workers {
            let _ = w.stop.send(());
            let _ = w.result.await;
        }
        let _ = thread.await;
        return Err(Error::msg(e));
    }
    if workers.is_empty() {
        let _ = thread.await;
        return Ok((None, workers));
    }
    Ok((Some(thread), workers))
}

/// `parton_temporal_workers_running`, read at each scrape.
struct WorkersCollector {
    slice: std::sync::Weak<TemporalSlice>,
    gauge: prometheus::IntGauge,
}

impl prometheus::core::Collector for WorkersCollector {
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        self.gauge.desc()
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        let n = self
            .slice
            .upgrade()
            .map_or(0, |s| s.running_workers().len());
        self.gauge.set(i64::try_from(n).unwrap_or(i64::MAX));
        self.gauge.collect()
    }
}

/// A handler parameter holding the client:
/// `async fn h(self: Arc<Self>, temporal: TemporalClient) -> Result<(), Error>`.
/// With `parton-axum`, HTTP handlers take `Inject<TemporalClient>`.
///
/// If there is no client (before `INITIALIZE`, after `SHUTDOWN`, or no
/// `TemporalSlice` in the jam), the call fails and the handler doesn't run.
#[derive(Clone, Debug)]
pub struct TemporalClient(Client);

impl TemporalClient {
    pub fn into_inner(self) -> Client {
        self.0
    }
}

impl std::ops::Deref for TemporalClient {
    type Target = Client;
    fn deref(&self) -> &Client {
        &self.0
    }
}

impl<A: Send + Sync + 'static> FromCall<A> for TemporalClient {
    fn from_call(loaf: &Loaf, _args: &Arc<A>) -> Result<Self, Error> {
        TemporalSlice::client_from_loaf(loaf).map(TemporalClient)
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transient_connect_failures_are_retried_and_others_are_not() {
        use client::errors::ClientConnectError as E;
        use client::tonic::{Code, Status};
        let sys = |code, msg: &str| E::SystemInfoCallError(Status::new(code, msg));
        assert!(transient(&sys(Code::Unavailable, "connection refused")));
        assert!(transient(&sys(Code::Unknown, "transport error")));
        assert!(transient(&sys(Code::DeadlineExceeded, "")));
        assert!(!transient(&sys(Code::Unknown, "something the server said")));
        assert!(!transient(&sys(Code::PermissionDenied, "bad api key")));
        assert!(!transient(&sys(Code::Unauthenticated, "")));
        assert!(!transient(&sys(Code::InvalidArgument, "")));
        // a status caused by a TLS failure is final; one caused by a
        // dropped connection is not
        let caused =
            |inner: std::io::Error| E::SystemInfoCallError(Status::from_error(Box::new(inner)));
        assert!(!transient(&caused(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid peer certificate: UnknownIssuer"
        ))));
        assert!(transient(&caused(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "connection reset by peer"
        ))));
    }

    /// An error with a message and a source, as layered transports build.
    #[derive(Debug)]
    struct Layer(
        &'static str,
        Option<Box<dyn std::error::Error + Send + Sync>>,
    );

    impl std::fmt::Display for Layer {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.0)
        }
    }

    impl std::error::Error for Layer {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            self.1.as_deref().map(|e| e as _)
        }
    }

    #[test]
    fn tls_failures_are_told_from_dropped_connections() {
        use std::io::{Error as Io, ErrorKind as K};
        let wrap = |inner: Io| {
            Layer(
                "transport error",
                Some(Box::new(Layer(
                    "client error (Connect)",
                    Some(Box::new(inner)),
                ))),
            )
        };
        // certificates and handshakes: the configuration's
        assert!(tls_failure(&wrap(Io::new(
            K::InvalidData,
            "invalid peer certificate: UnknownIssuer"
        ))));
        assert!(tls_failure(&wrap(Io::new(
            K::InvalidData,
            "received corrupt message of type InvalidContentType"
        ))));
        assert!(tls_failure(&wrap(Io::other(
            "invalid peer certificate: NotValidForName"
        ))));
        assert!(tls_failure(&Layer(
            "Connecting to HTTPS without TLS enabled",
            None
        )));
        // dropped or refused, even mid-handshake: the server's state
        assert!(!tls_failure(&wrap(Io::new(
            K::UnexpectedEof,
            "tls handshake eof"
        ))));
        assert!(!tls_failure(&wrap(Io::new(
            K::ConnectionReset,
            "connection reset by peer"
        ))));
        assert!(!tls_failure(&wrap(Io::new(
            K::ConnectionRefused,
            "Connection refused"
        ))));
        assert!(!tls_failure(&Layer(
            "dns error: failed to lookup address",
            None
        )));
    }

    #[test]
    fn an_explicit_connect_timeout_wins() {
        let s = TemporalSlice::connect("localhost:7233", "default")
            .unwrap()
            .connect_timeout(Duration::from_secs(5));
        assert_eq!(s.connect_timeout_value().unwrap(), Duration::from_secs(5));
    }

    #[test]
    fn a_queue_set_picks_queues_by_name_prefix_and_exclusion() {
        assert_eq!(QueueSet::parse(""), QueueSet::All);
        assert_eq!(QueueSet::parse(" all "), QueueSet::All);
        assert_eq!(QueueSet::parse("listed"), QueueSet::Listed);
        assert!(!QueueSet::Listed.contributed());
        let only = QueueSet::parse("parton.workflows, parton.User");
        assert!(only.matches("parton.workflows"));
        assert!(only.matches("parton.User"));
        assert!(!only.matches("parton.Users"));
        assert!(!only.matches("parton.core"));
        let prefix = QueueSet::parse("parton.*,!parton.email");
        assert!(prefix.matches("parton.core"));
        assert!(!prefix.matches("parton.email"));
        assert!(!prefix.matches("snp.imaging"));
        let but = QueueSet::parse("!snp.imaging");
        assert!(but.matches("parton.workflows"));
        assert!(!but.matches("snp.imaging"));
        assert!(QueueSet::parse("*").matches("anything"));
    }

    fn qs(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn none_polls_nothing_and_says_so() {
        assert_eq!(QueueSet::parse(" none "), QueueSet::None);
        assert!(!QueueSet::None.contributed());
        assert!(!QueueSet::None.matches("parton.workflows"));
    }

    #[test]
    fn a_pattern_matching_no_queue_is_warned_about() {
        let candidates = qs(&[
            "parton.workflows",
            "parton.functions",
            "parton.User",
            "snp.imaging",
        ]);
        let set = QueueSet::parse("parton.workflow,parton.U*,!snp.imagin,!snp.imaging");
        let w = queue_warnings(
            &set,
            &candidates,
            &qs(&["parton.User"]),
            &qs(&["parton.User"]),
        );
        assert_eq!(w.len(), 2, "{w:#?}");
        assert!(
            w[0].starts_with("PARTON_TEMPORAL_QUEUES: `parton.workflow` matches no queue"),
            "{}",
            w[0]
        );
        assert!(
            w[0].contains("parton.workflows, parton.functions"),
            "{}",
            w[0]
        );
        assert!(
            w[1].starts_with("PARTON_TEMPORAL_QUEUES: `!snp.imagin` matches no queue"),
            "{}",
            w[1]
        );
        // every pattern matches: nothing to say
        let ok = QueueSet::parse("parton.*,!snp.imaging");
        assert!(queue_warnings(
            &ok,
            &candidates,
            &qs(&["parton.workflows"]),
            &qs(&["parton.workflows"])
        )
        .is_empty());
    }

    #[test]
    fn a_process_polling_none_of_the_queues_its_requests_wait_on_is_warned_about() {
        let candidates = qs(&["parton.workflows", "parton.functions", "snp.imaging"]);
        let awaited = qs(&["parton.workflows", "parton.functions", "parton.workflows"]);
        // a set that matches nothing: no queue at all, none awaited
        let w = queue_warnings(&QueueSet::parse("nothing.here"), &candidates, &[], &awaited);
        assert_eq!(w.len(), 3, "{w:#?}");
        assert!(
            w[1].starts_with("this process polls no task queue"),
            "{}",
            w[1]
        );
        assert!(
            w[2].starts_with("this process polls none of the queues its requests wait on (parton.workflows, parton.functions)"),
            "{}",
            w[2]
        );
        assert!(w[2].contains("PARTON_TEMPORAL_CALL_TIMEOUT"), "{}", w[2]);
        assert!(w[2].contains("PARTON_TEMPORAL_QUEUES=none"), "{}", w[2]);
        // polling only the imaging queue: none of the awaited ones
        let w = queue_warnings(
            &QueueSet::parse("snp.imaging"),
            &candidates,
            &qs(&["snp.imaging"]),
            &awaited,
        );
        assert_eq!(w.len(), 1, "{w:#?}");
        assert!(
            w[0].starts_with("this process polls none of the queues"),
            "{}",
            w[0]
        );
        // one of them is enough (the rest may be another process's)
        let w = queue_warnings(
            &QueueSet::All,
            &candidates,
            &qs(&["parton.workflows"]),
            &awaited,
        );
        assert!(w.is_empty(), "{w:#?}");
        // API-only, said explicitly: no warning
        assert!(queue_warnings(&QueueSet::None, &candidates, &[], &awaited).is_empty());
        // a client-only process whose requests wait on nothing: only that it polls nothing
        let w = queue_warnings(&QueueSet::Listed, &[], &[], &[]);
        assert_eq!(w.len(), 1, "{w:#?}");
    }

    #[test]
    fn durations_in_config() {
        assert_eq!(parse_duration("30").unwrap(), Duration::from_secs(30));
        assert_eq!(parse_duration(" 45s ").unwrap(), Duration::from_secs(45));
        assert_eq!(parse_duration("500ms").unwrap(), Duration::from_millis(500));
        assert_eq!(parse_duration("2m").unwrap(), Duration::from_secs(120));
        for bad in ["", "0", "-1", "1h", "s", "1.5s"] {
            assert!(parse_duration(bad).is_err(), "{bad}");
        }
        let o = bounded_start(
            client::WorkflowStartOptions::new("q", "id").build(),
            Duration::from_secs(7),
        );
        assert_eq!(o.execution_timeout, Some(Duration::from_secs(7)));
        assert!(timed_out(&client::errors::WorkflowGetResultError::TimedOut));
    }

    #[test]
    fn schedules_are_checked_before_any_is_applied() {
        let a = ScheduleSpec::new("a", "* * * * *", "W", "q");
        let b = ScheduleSpec::new("b", "@hourly", "W", "q");
        assert!(check_schedules(&[a.clone(), b.clone()]).is_ok());
        assert!(check_schedules(&[a.clone(), b, a.clone()]).is_err());
        let mut empty = a;
        empty.task_queue = " ".into();
        assert!(check_schedules(&[empty]).is_err());
    }
}

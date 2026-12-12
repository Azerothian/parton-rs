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
//!   or certificate failure), start fails with the last error. Then it emits
//!   [`TEMPORAL_CONNECTED`]. With [`TemporalSlice::lazy_connect`] it doesn't
//!   wait: it connects in the background instead, retrying with back-off
//!   (see below).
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
//! [`TemporalSlice::client_from_loaf`]. Code that builds on the lower-level
//! [`Connection`] (raw gRPC services, its own namespaced clients) takes a
//! [`TemporalConnection`] instead, or calls
//! [`TemporalSlice::connection_from_loaf`]; it is the client's connection.
//!
//! ## Connecting in the background
//!
//! [`TemporalSlice::lazy_connect`] keeps `loaf.start()` from failing when
//! Temporal is down for a moment (a rolling restart, a pod that starts before
//! the server). `INITIALIZE` returns at once and a background task connects,
//! retrying with exponential back-off ([`ConnectRetry`]) until it connects or
//! the loaf shuts down. When it connects it emits [`TEMPORAL_CONNECTED`], and
//! the workers start once both that and `READY` have happened. Until then
//! [`TemporalSlice::client`] / [`TemporalClient`] are `Error::NotReady`.
//! Errors after `start()` returned (a failing `TEMPORAL_CONNECTED` handler, a
//! worker that can't be built) are logged, since there is no caller to return
//! them to.
//!
//! ## Readiness
//!
//! [`TemporalSlice::status`] (or a [`watch`] receiver from
//! [`TemporalSlice::subscribe_status`]) says whether the client is connected,
//! when Temporal last answered, and what each task queue's worker is doing
//! ([`WorkerState`]). [`TemporalSlice::readiness`] turns it into an answer
//! for `/readyz`: connected, every worker polling, with
//! [`TemporalSlice::health_check`] (on by default with
//! [`TemporalSlice::lazy_connect`]) a call to the frontend that succeeded
//! within the window, and with [`TemporalSlice::track_polls`] the workers'
//! polls active within theirs (read from the SDK's poll metrics through
//! [`TemporalSlice::poll_meter`]: the SDK keeps its last successful poll time
//! to itself). The reasons never contain the address or credentials.
//!
//! The slice declares it as a sandwich readiness check, `temporal`
//! ([`READINESS_CHECK`]), so `parton-healthz`'s `/readyz` (or any
//! `loaf.readiness()`) runs it with the other slices' checks; never as a
//! liveness check, so Temporal down takes the process out of rotation but
//! never restarts it. [`TemporalSlice::readiness_check`]`(false)` leaves it
//! out (for an app that reports it its own way).
//!
//! ```ignore
//! // a parton-axum route; the router's state is the Loaf
//! async fn readyz(State(loaf): State<Loaf>) -> (StatusCode, String) {
//!     let temporal = loaf.get::<TemporalSlice>().expect("in the jam");
//!     match temporal.readiness() {
//!         Ok(()) => (StatusCode::OK, "ok".into()),
//!         Err(why) => (StatusCode::SERVICE_UNAVAILABLE, why),
//!     }
//! }
//! ```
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
//! The queue settings (`PARTON_TEMPORAL_QUEUES`, `_CALL_TIMEOUT`,
//! `_WORKER_THREADS`) are part of the [`TemporalConfig`] section: checked
//! whenever the jam loads (a bad value fails the slice, even if the app
//! never asks for them), but applied only by
//! [`TemporalSlice::poll_from_env`] (the process environment) or
//! [`TemporalSlice::poll_from_config`].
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
//!
//! The workers share one SDK [`Runtime`], made on the current tokio runtime
//! when the first worker starts. Give it [`RuntimeOptions`] with
//! [`TemporalSlice::runtime_options`], for example to feed the SDK's worker
//! metrics to your own meter:
//!
//! ```ignore
//! let options = RuntimeOptions::builder()
//!     .telemetry_options(TelemetryOptions::builder().metrics(meter).build())
//!     .build()
//!     .map_err(Error::msg)?;
//! TemporalSlice::from_env()?.worker("orders").runtime_options(options)
//! ```
//!
//! [`TemporalSlice::runtime_options_with`] takes a closure instead, so a
//! failed attempt can be retried with the same options.

use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use sandwich::config::{Env, FromEnv};
use sandwich::{events, slice, Error, Event, FromCall, Loaf, ResultExt, Section, Signal};
use temporalio_client::schedules::{
    CreateScheduleOptions, ScheduleAction, ScheduleError, ScheduleOverlapPolicy,
};
use temporalio_client::RpcOptions;
use temporalio_common::{HasWorkflowDefinition, WorkflowDefinition};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;

use temporalio_client::tonic::Code;
pub use temporalio_client::{
    self as client, Client, ClientOptions, Connection, ConnectionOptions, Url,
};
use temporalio_common::protos::temporal::api::workflowservice::v1::DescribeNamespaceRequest;
pub use temporalio_common::telemetry::TelemetryOptions;
pub use temporalio_sdk::runtime::RuntimeOptions;
pub use temporalio_sdk::{self as sdk, Runtime, Worker, WorkerOptions};

mod config;
mod polls;
pub use config::{
    PositiveDuration, TemporalConfig, ADDRESS_ALIAS, ADDRESS_ENV, NAMESPACE_ALIAS, NAMESPACE_ENV,
};
pub use polls::{PollMeter, PollTracker};

#[cfg(feature = "replay")]
pub mod replay;

/// Where workflows are registered: a worker's [`WorkerOptions`] or a
/// replayer's options. A slice registers its workflows through one function
/// generic over this, called by its [`TEMPORAL_WORKER`] handler and by its
/// replay test (`replay` feature), so the two can't drift apart.
pub trait WorkflowRegistry {
    /// Register the workflow `W`.
    fn workflow<W>(&mut self) -> Result<&mut Self, sdk::WorkflowRegistrationError>
    where
        W: sdk::workflows::WorkflowImplementation,
        <W::Run as WorkflowDefinition>::Input: Send;
}

impl WorkflowRegistry for WorkerOptions {
    fn workflow<W>(&mut self) -> Result<&mut Self, sdk::WorkflowRegistrationError>
    where
        W: sdk::workflows::WorkflowImplementation,
        <W::Run as WorkflowDefinition>::Input: Send,
    {
        self.register_workflow::<W>()
    }
}

impl WorkflowRegistry for sdk::workflow_replayer::WorkflowReplayerOptions {
    fn workflow<W>(&mut self) -> Result<&mut Self, sdk::WorkflowRegistrationError>
    where
        W: sdk::workflows::WorkflowImplementation,
        <W::Run as WorkflowDefinition>::Input: Send,
    {
        self.register_workflow::<W>()
    }
}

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

/// A duration in config: whole seconds (`30`), or a number with `ms`, `s`,
/// `m`, `h` or `d` (`500ms`, `30s`, `2m`). Zero is refused.
pub fn parse_duration(s: &str) -> Result<Duration, Error> {
    use sandwich::config::EnvValue;
    PositiveDuration::parse_env(s)
        .map(PositiveDuration::get)
        .map_err(|e| Error::msg(format!("{e}: `{s}`")))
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
        Self::parse(&Env::process().get(QUEUES_ENV).unwrap_or_default())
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
        match self {
            QueueSet::None => false,
            QueueSet::Listed | QueueSet::All => true,
            QueueSet::Only(patterns) => {
                let mut has_inc = false;
                let mut matched_inc = false;
                for p in patterns {
                    if let Some(neg) = p.strip_prefix('!') {
                        if pattern_matches(neg, queue) {
                            return false;
                        }
                    } else {
                        has_inc = true;
                        if !matched_inc && pattern_matches(p, queue) {
                            matched_inc = true;
                        }
                    }
                }
                !has_inc || matched_inc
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
    let results = futures::future::join_all(specs.iter().map(|s| async move {
        let res = apply_schedule(client, s).await;
        if let Err(ref e) = res {
            tracing::error!(schedule = %s.id, error = %e, "temporal: could not apply the schedule");
        }
        res
    }))
    .await;
    let mut first_err = None;
    for res in results {
        if let Err(e) = res {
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

/// How [`TemporalSlice::lazy_connect`] retries: wait `initial_delay` after
/// the first failed attempt, doubling each time up to `max_delay`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConnectRetry {
    pub initial_delay: Duration,
    pub max_delay: Duration,
}

impl Default for ConnectRetry {
    /// 500 ms, doubling up to 10 s.
    fn default() -> Self {
        ConnectRetry {
            initial_delay: Duration::from_millis(500),
            max_delay: Duration::from_secs(10),
        }
    }
}

impl ConnectRetry {
    /// The delays between attempts.
    pub fn delays(self) -> impl Iterator<Item = Duration> {
        let max = self.max_delay.max(self.initial_delay);
        std::iter::successors(Some(self.initial_delay), move |d| {
            Some(d.saturating_mul(2).min(max))
        })
    }
}

/// A periodic call to the Temporal frontend (`DescribeNamespace` for the
/// client's namespace), for [`TemporalSlice::readiness`]. The defaults
/// (every 5 s, 3 s timeout, 15 s window) match a typical `/readyz`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HealthCheck {
    /// How often to call.
    pub interval: Duration,
    /// How long one call may take.
    pub timeout: Duration,
    /// Not ready when no call succeeded for this long.
    pub window: Duration,
}

impl Default for HealthCheck {
    fn default() -> Self {
        HealthCheck {
            interval: Duration::from_secs(5),
            timeout: Duration::from_secs(3),
            window: Duration::from_secs(15),
        }
    }
}

/// What a task queue's worker is doing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkerState {
    /// Waiting to start: not connected yet, `READY` hasn't run, or the
    /// worker is being built.
    Starting,
    /// The worker is built and its polling loop is running.
    Polling,
    /// The worker stopped: shut down (`error: None`) or failed.
    Stopped { error: Option<String> },
}

/// A snapshot of the slice's connection and workers. See
/// [`TemporalSlice::status`].
#[derive(Clone, Debug, Default)]
pub struct TemporalStatus {
    /// The client is connected (it may still fail calls; see `last_contact`).
    pub connected: bool,
    /// When a call to the frontend last succeeded: the connect, or a
    /// [`HealthCheck`] call.
    pub last_contact: Option<Instant>,
    /// Why the last connect attempt or health check failed, if it did. No
    /// address or credentials in it.
    pub last_error: Option<String>,
    /// Each task queue's worker.
    pub workers: BTreeMap<String, WorkerState>,
}

impl TemporalStatus {
    /// `Ok` when connected, every worker is polling, and (if `window` is
    /// given) the frontend answered within `window`. Otherwise the first
    /// reason it isn't.
    pub fn ready(&self, window: Option<Duration>) -> Result<(), String> {
        if !self.connected {
            return Err(match &self.last_error {
                Some(e) => format!("not connected to Temporal: {e}"),
                None => "not connected to Temporal".into(),
            });
        }
        if let Some(window) = window {
            match self.last_contact {
                Some(t) if t.elapsed() <= window => {}
                _ => {
                    return Err(match &self.last_error {
                        Some(e) => {
                            format!("Temporal has not answered for {window:?}: {e}")
                        }
                        None => format!("Temporal has not answered for {window:?}"),
                    })
                }
            }
        }
        for (q, state) in &self.workers {
            match state {
                WorkerState::Polling => {}
                WorkerState::Starting => return Err(format!("worker `{q}` is not polling yet")),
                WorkerState::Stopped { error: None } => {
                    return Err(format!("worker `{q}` stopped"))
                }
                WorkerState::Stopped { error: Some(e) } => {
                    return Err(format!("worker `{q}` failed: {e}"))
                }
            }
        }
        Ok(())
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

/// What [`TemporalSlice::from_env`] read from the jam at `LOAD`.
#[derive(Debug, Clone)]
struct Resolved {
    target: Option<Url>,
    namespace: Option<String>,
    poll: QueueSet,
    call_timeout: Duration,
    worker_threads: usize,
}

/// `host:port` (as `http://host:port`) or a URL.
fn parse_address(address: &str) -> Result<Url, Error> {
    if address.contains("://") {
        Url::from_str(address)
    } else {
        Url::from_str(&format!("http://{address}"))
    }
    .handler_err()
}

/// The jam's `address` over the Temporal SDK's `sdk` connection, never
/// downgrading it: an explicit scheme (`http://`, `https://`) is used as
/// given; a bare `host:port` takes `https` when the SDK's config has TLS or
/// an API key (tonic only does TLS for `https` URLs), else the SDK
/// target's own scheme.
fn jam_target(sdk: &ConnectionOptions, address: &str) -> Result<Url, Error> {
    if address.contains("://") {
        return parse_address(address);
    }
    let scheme = if sdk.tls_options.is_some() || sdk.api_key.is_some() {
        "https"
    } else {
        sdk.target.scheme()
    };
    Url::from_str(&format!("{scheme}://{address}")).handler_err()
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
    /// [`TemporalSlice::from_env`]: apply the jam's [`TemporalConfig`] at
    /// `LOAD` (into `resolved`).
    from_jam: bool,
    /// Which of `poll`, `call_timeout`, `worker_threads` the builder set
    /// (they win over the jam's).
    set_by_builder: [bool; 3],
    resolved: std::sync::OnceLock<Resolved>,
    lazy: Option<ConnectRetry>,
    /// `None`: the default (on with `lazy_connect`, else off).
    health_check: Option<Option<HealthCheck>>,
    /// [`TemporalSlice::track_polls`]'s window.
    poll_window: Option<Duration>,
    polls: PollTracker,
    status: Arc<watch::Sender<TemporalStatus>>,
    checker: Mutex<Option<JoinHandle<()>>>,
    runtime_options: RuntimeSource,
    client: RwLock<Option<Client>>,
    runtime: Mutex<Option<Arc<Runtime>>>,
    workers: Mutex<Vec<RunningWorker>>,
    threads: Mutex<Vec<JoinHandle<()>>>,
    drain_registered: AtomicBool,
    /// `READY` has run since the last `INITIALIZE`.
    ready_reached: AtomicBool,
    /// The workers were started since the last `INITIALIZE`.
    workers_started: AtomicBool,
    /// A `TEMPORAL_HOLD` retry task is waiting to start the workers.
    hold_waiting: AtomicBool,
    /// `true` once stopping; tells the background connector and hold loop to give up.
    stopping: watch::Sender<bool>,
    /// Serialises starting and stopping the workers.
    start_lock: tokio::sync::Mutex<()>,
    /// The background connector of [`TemporalSlice::lazy_connect`].
    connector: Mutex<Option<JoinHandle<()>>>,
    /// Declare [`TemporalSlice::readiness`] as a readiness check.
    readiness_check: bool,
}

/// The name of the slice's readiness check ([`TemporalSlice::readiness`]).
pub const READINESS_CHECK: &str = "temporal";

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
    ),
    sections(TemporalConfig)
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
            from_jam: false,
            set_by_builder: [false; 3],
            resolved: std::sync::OnceLock::new(),
            lazy: None,
            health_check: None,
            poll_window: None,
            polls: PollTracker::default(),
            status: Arc::new(watch::channel(TemporalStatus::default()).0),
            checker: Mutex::new(None),
            runtime_options: RuntimeSource::Default,
            client: RwLock::new(None),
            runtime: Mutex::new(None),
            workers: Mutex::new(Vec::new()),
            threads: Mutex::new(Vec::new()),
            drain_registered: AtomicBool::new(false),
            ready_reached: AtomicBool::new(false),
            workers_started: AtomicBool::new(false),
            hold_waiting: AtomicBool::new(false),
            stopping: watch::channel(false).0,
            start_lock: tokio::sync::Mutex::new(()),
            connector: Mutex::new(None),
            readiness_check: true,
        }
    }

    /// Whether the slice declares [`TemporalSlice::readiness`] as the
    /// sandwich readiness check `temporal` (default on; see the crate
    /// docs).
    pub fn readiness_check(mut self, on: bool) -> Self {
        self.readiness_check = on;
        self
    }

    /// The readiness check: [`TemporalSlice::readiness`].
    #[register]
    fn checks(self: &Arc<Self>, r: &mut sandwich::Registrar<Self>) {
        if self.readiness_check {
            r.readiness_sync(READINESS_CHECK, |me| me.readiness());
        }
    }

    /// Connect to `address` (`"localhost:7233"` or `"http://localhost:7233"`)
    /// and use `namespace`. Fails only if the address isn't a valid URL; the
    /// connection itself is made during `INITIALIZE`.
    pub fn connect(address: &str, namespace: impl Into<String>) -> Result<Self, Error> {
        let url = parse_address(address)?;
        Ok(Self::new(
            ConnectionOptions::new(url).build(),
            ClientOptions::new(namespace.into()).build(),
        ))
    }

    /// Load the connection from the standard Temporal environment variables
    /// (`TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE`, `TEMPORAL_API_KEY`,
    /// `TEMPORAL_TLS_*`, `TEMPORAL_PROFILE`, read from the process by the
    /// Temporal SDK) and the default `temporal.toml` profile, like the
    /// Temporal CLI does; without either, `localhost:7233` and the `default`
    /// namespace.
    ///
    /// Then, at `LOAD`, the jam's [`TemporalConfig`] (the process, a `.env`
    /// file, `Jam::with_env`): `PARTON_TEMPORAL_ADDRESS` /
    /// `PARTON_TEMPORAL_NAMESPACE` (or the old `TEMPORAL_*` names) replace
    /// the SDK's when set, and the queue settings apply as
    /// [`TemporalSlice::poll_from_config`] (every queue when
    /// `PARTON_TEMPORAL_QUEUES` is unset), except those set with
    /// [`TemporalSlice::poll`], [`TemporalSlice::call_timeout`] or
    /// [`TemporalSlice::worker_threads`], which win. A bad address fails the
    /// load naming the variable. The jam's address never downgrades the
    /// SDK's TLS: a bare `host:port` is `https` when the SDK's config has
    /// TLS or an API key; only an explicit `http://` is plaintext.
    pub fn from_env() -> Result<Self, Error> {
        // ConfigError isn't Send + Sync, so keep its message only
        let (connection, client_options) = ClientOptions::load_from_config(Default::default())
            .map_err(|e| Error::msg(format!("temporal config: {e}")))?;
        let mut slice = Self::new(connection, client_options);
        slice.from_jam = true;
        Ok(slice)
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
        self.set_by_builder[0] = true;
        self
    }

    /// How long a request waits for a workflow or function it starts
    /// (default [`DEFAULT_CALL_TIMEOUT`]): the workflow's execution timeout
    /// ([`bounded_start`]); past it the request fails with [`NO_WORKER`] and
    /// the work never runs.
    pub fn call_timeout(mut self, timeout: Duration) -> Self {
        self.call_timeout = timeout;
        self.set_by_builder[1] = true;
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
    /// [`TemporalSlice::connect_timeout`]), with
    /// `PARTON_TEMPORAL_CONNECT_TIMEOUT` read from the process environment
    /// (`INITIALIZE` reads the jam's [`TemporalConfig`]); an unparsable value
    /// is an error.
    pub fn connect_timeout_value(&self) -> Result<Duration, Error> {
        if let Some(t) = self.connect_timeout {
            return Ok(t);
        }
        let config = TemporalConfig::from_env(&Env::process()).map_err(Error::Section)?;
        Ok(self.connect_timeout_from(&config))
    }

    /// The connect timeout `INITIALIZE` uses with the jam's `config`: the
    /// builder's ([`TemporalSlice::connect_timeout`]), else `config`'s, else
    /// [`DEFAULT_CONNECT_TIMEOUT`].
    pub fn connect_timeout_from(&self, config: &TemporalConfig) -> Duration {
        self.connect_timeout
            .or(config.connect_timeout.map(PositiveDuration::get))
            .unwrap_or(DEFAULT_CONNECT_TIMEOUT)
    }

    /// The call timeout (see [`TemporalSlice::call_timeout`]).
    pub fn call_timeout_value(&self) -> Duration {
        self.resolved
            .get()
            .map_or(self.call_timeout, |r| r.call_timeout)
    }

    /// [`QueueSet::from_env`], the worker thread count from
    /// [`WORKER_THREADS_ENV`] (`PARTON_TEMPORAL_WORKER_THREADS`) and the
    /// call timeout from [`CALL_TIMEOUT_ENV`] (`PARTON_TEMPORAL_CALL_TIMEOUT`)
    /// when set: [`TemporalSlice::poll_from_config`] with the process
    /// environment's [`TemporalConfig`]. A bad value is an error.
    pub fn poll_from_env(self) -> Result<Self, Error> {
        let config = TemporalConfig::from_env(&Env::process()).map_err(Error::Section)?;
        Ok(self.poll_from_config(&config))
    }

    /// The queues to poll from `config` ([`QueueSet::All`] when unset), and
    /// its call timeout and worker thread count when set.
    pub fn poll_from_config(mut self, config: &TemporalConfig) -> Self {
        self.poll = config.queues.clone().unwrap_or(QueueSet::All);
        if let Some(t) = config.call_timeout {
            self.call_timeout = t.get();
        }
        if let Some(n) = config.worker_threads {
            self = self.worker_threads(n);
        }
        self
    }

    /// The queue set (see [`TemporalSlice::poll`]).
    pub fn queue_set(&self) -> &QueueSet {
        self.resolved.get().map_or(&self.poll, |r| &r.poll)
    }

    /// The server and namespace `INITIALIZE` connects to (with
    /// [`TemporalSlice::from_env`], the jam's once loaded).
    pub fn endpoint(&self) -> (Url, String) {
        let r = self.resolved.get();
        (
            r.and_then(|r| r.target.clone())
                .unwrap_or_else(|| self.connection.target.clone()),
            r.and_then(|r| r.namespace.clone())
                .unwrap_or_else(|| self.client_options.namespace.clone()),
        )
    }

    /// The worker thread count (see [`TemporalSlice::worker_threads`]).
    pub fn worker_thread_count(&self) -> usize {
        self.threads()
    }

    fn threads(&self) -> usize {
        self.resolved
            .get()
            .map_or(self.worker_threads, |r| r.worker_threads)
    }

    /// How many blocking threads the workers share (default 1, at least 1):
    /// the queues are dealt out among them in turn.
    pub fn worker_threads(mut self, n: usize) -> Self {
        self.worker_threads = n.max(1);
        self.set_by_builder[2] = true;
        self
    }

    /// How long `SHUTDOWN` waits for each worker's in-flight tasks (default
    /// [`DEFAULT_SHUTDOWN_TIMEOUT`]). A worker that takes longer is left to
    /// finish in the background, and a warning is logged.
    pub fn shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = timeout;
        self
    }

    /// Don't fail `INITIALIZE` when Temporal is unreachable: connect in the
    /// background, retrying with `retry`'s back-off until connected or shut
    /// down, and start the workers once connected. Until then the client is
    /// `Error::NotReady`. See the crate docs.
    pub fn lazy_connect(mut self, retry: ConnectRetry) -> Self {
        self.lazy = Some(retry);
        self
    }

    /// Call the Temporal frontend periodically while connected, and count
    /// it in [`TemporalSlice::readiness`]: not ready when no call succeeded
    /// within `check.window`. By default it is on with
    /// [`TemporalSlice::lazy_connect`] (with [`HealthCheck::default`]: a
    /// slice that tolerates Temporal being down should also notice when it
    /// goes down later) and off otherwise.
    pub fn health_check(mut self, check: HealthCheck) -> Self {
        self.health_check = Some(Some(check));
        self
    }

    /// No health check, even with [`TemporalSlice::lazy_connect`].
    pub fn no_health_check(mut self) -> Self {
        self.health_check = Some(None);
        self
    }

    /// The health check in effect (see [`TemporalSlice::health_check`]).
    pub fn health_check_value(&self) -> Option<HealthCheck> {
        match self.health_check {
            Some(explicit) => explicit,
            None if self.lazy.is_some() => Some(HealthCheck::default()),
            None => None,
        }
    }

    /// Count the workers' polls in [`TemporalSlice::readiness`]: not ready
    /// while workers run but no poll is in flight and none finished within
    /// `window` (every task slot busy counts as active). The slice reads the
    /// polls from the SDK's metrics (the SDK keeps its last successful poll
    /// time to itself), so the runtime's meter must be the slice's
    /// [`TemporalSlice::poll_meter`]: it is without
    /// [`TemporalSlice::runtime_options`]; with them, put
    /// `poll_meter(Some(your_meter))` in their `TelemetryOptions`, or
    /// readiness says it isn't.
    pub fn track_polls(mut self, window: Duration) -> Self {
        self.poll_window = Some(window);
        self
    }

    /// A meter for the SDK runtime's `TelemetryOptions::metrics` that passes
    /// everything to `inner` (none: discards it) and feeds
    /// [`TemporalSlice::poll_tracker`].
    pub fn poll_meter(
        &self,
        inner: Option<Arc<dyn temporalio_common::telemetry::metrics::CoreMeter>>,
    ) -> Arc<dyn temporalio_common::telemetry::metrics::CoreMeter> {
        Arc::new(PollMeter::new(inner, self.polls.clone()))
    }

    /// The workers' polls as the SDK's metrics report them (fed by
    /// [`TemporalSlice::poll_meter`]).
    pub fn poll_tracker(&self) -> PollTracker {
        self.polls.clone()
    }

    /// The connection and workers now.
    pub fn status(&self) -> TemporalStatus {
        self.status.borrow().clone()
    }

    /// A receiver that sees every change to [`TemporalSlice::status`].
    pub fn subscribe_status(&self) -> watch::Receiver<TemporalStatus> {
        self.status.subscribe()
    }

    /// `Ok` when connected, every worker is polling, (with
    /// [`TemporalSlice::health_check`]) the frontend answered within the
    /// window, and (with [`TemporalSlice::track_polls`]) the workers' polls
    /// were active within theirs; otherwise why not, for `/readyz`.
    pub fn readiness(&self) -> Result<(), String> {
        let any_polling = {
            let status = self.status.borrow();
            status.ready(self.health_check_value().map(|c| c.window))?;
            status
                .workers
                .values()
                .any(|w| matches!(w, WorkerState::Polling))
        };
        match self.poll_window {
            Some(window) if any_polling => self.polls.active_within(window),
            _ => Ok(()),
        }
    }

    /// `readiness().is_ok()`.
    pub fn is_ready(&self) -> bool {
        self.readiness().is_ok()
    }

    /// Options for the SDK [`Runtime`] the workers share, for example
    /// [`TelemetryOptions`] with your metrics meter. The default is
    /// `RuntimeOptions::default()`. The runtime is made once, when the first
    /// worker starts, and kept across restarts.
    ///
    /// `RuntimeOptions` can be used only once, so if making the runtime
    /// fails, a later start (after a restart) fails too, saying so; it never
    /// falls back to the defaults. Prefer
    /// [`TemporalSlice::runtime_options_with`], which builds them for each
    /// attempt.
    ///
    /// The client's own request metrics are set on the [`ConnectionOptions`]
    /// (`metrics_meter`) given to [`TemporalSlice::new`].
    pub fn runtime_options(mut self, options: RuntimeOptions) -> Self {
        self.runtime_options = RuntimeSource::Once(Mutex::new(Some(options)));
        self
    }

    /// Like [`TemporalSlice::runtime_options`], but `build` makes the
    /// options for each attempt to make the runtime, so a failed attempt
    /// can be retried with the same options. An `Err` (for example from
    /// `RuntimeOptions::builder().build()`) fails the workers' start, and
    /// shows in [`TemporalSlice::status`] as each worker's
    /// [`WorkerState::Stopped`] error.
    pub fn runtime_options_with<F>(mut self, build: F) -> Self
    where
        F: Fn() -> Result<RuntimeOptions, String> + Send + Sync + 'static,
    {
        self.runtime_options = RuntimeSource::Builder(Box::new(build));
        self
    }

    /// The task queues this slice runs workers for.
    pub fn task_queues(&self) -> &[String] {
        &self.task_queues
    }

    /// The client (cheap to clone). `Error::NotReady` before it has
    /// connected (in `INITIALIZE`, or later with
    /// [`TemporalSlice::lazy_connect`]) and after `SHUTDOWN`.
    pub fn client(&self) -> Result<Client, Error> {
        self.client
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| Error::NotReady("the temporal client (not connected)".into()))
    }

    /// Shorthand for `loaf.get::<TemporalSlice>()?.client()`.
    pub fn client_from_loaf(loaf: &Loaf) -> Result<Client, Error> {
        loaf.get::<TemporalSlice>()
            .ok_or_else(|| Error::missing(NAME))?
            .client()
    }

    /// The connection the client uses (cheap to clone; clones share the
    /// channel). Same lifetime as [`TemporalSlice::client`]: `Error::NotReady`
    /// before `INITIALIZE` has connected and after `SHUTDOWN`.
    pub fn connection(&self) -> Result<Connection, Error> {
        self.client
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|c| c.connection().clone())
            .ok_or_else(|| Error::NotReady("the temporal connection (not connected)".into()))
    }

    /// Shorthand for `loaf.get::<TemporalSlice>()?.connection()`.
    pub fn connection_from_loaf(loaf: &Loaf) -> Result<Connection, Error> {
        loaf.get::<TemporalSlice>()
            .ok_or_else(|| Error::missing(NAME))?
            .connection()
    }

    /// The task queues whose workers are running now. A worker that stopped
    /// on its own (for example, its namespace doesn't exist) is not listed;
    /// its error is logged.
    pub fn running_workers(&self) -> Vec<String> {
        lock(&self.workers)
            .iter()
            .filter(|w| !w.done.load(Ordering::Acquire))
            .map(|w| w.task_queue.clone())
            .collect()
    }

    fn running_worker_count(&self) -> usize {
        lock(&self.workers)
            .iter()
            .filter(|w| !w.done.load(Ordering::Acquire))
            .count()
    }

    /// How many worker threads are running now.
    pub fn running_threads(&self) -> usize {
        lock(&self.threads)
            .iter()
            .filter(|t| !t.is_finished())
            .count()
    }

    /// Stop every worker: stop polling, wait for in-flight tasks up to the
    /// shutdown timeout. Also stops a background connect, and no workers
    /// start after it until the next `INITIALIZE`. Idempotent. `SHUTDOWN`
    /// calls it for you. Returns the first worker error, after stopping all
    /// of them.
    pub async fn stop_workers(&self) -> Result<(), Error> {
        self.stopping.send_replace(true);
        let connector = lock(&self.connector).take();
        if let Some(mut connector) = connector {
            // it stops at once while connecting; give a TEMPORAL_CONNECTED
            // handler or a worker start in progress the shutdown timeout
            if tokio::time::timeout(self.shutdown_timeout, &mut connector)
                .await
                .is_err()
            {
                tracing::warn!("temporal: the background connect did not stop in time");
                connector.abort();
            }
        }
        let _starting = self.start_lock.lock().await;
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
            let error = result.as_ref().err().cloned();
            set_worker(&self.status, &task_queue, WorkerState::Stopped { error });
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

    /// [`TemporalSlice::from_env`]: the jam's address, namespace and queue
    /// settings.
    #[on(events::LOAD)]
    async fn load(self: Arc<Self>, config: Section<TemporalConfig>) -> Result<(), Error> {
        if !self.from_jam {
            return Ok(());
        }
        let target = match config.address.as_deref() {
            Some(a) => Some(jam_target(&self.connection, a).map_err(|_| {
                Error::Section(sandwich::SectionError::variable(
                    TemporalConfig::NAME,
                    ADDRESS_ENV,
                    "is not a valid address (`host:port` or a URL)",
                ))
            })?),
            None => None,
        };
        let [poll, call, threads] = self.set_by_builder;
        let resolved = Resolved {
            target,
            namespace: config.namespace.clone(),
            poll: match (&config.queues, poll) {
                (Some(q), false) => q.clone(),
                (None, false) => QueueSet::All,
                (_, true) => self.poll.clone(),
            },
            call_timeout: match config.call_timeout {
                Some(t) if !call => t.get(),
                _ => self.call_timeout,
            },
            worker_threads: match config.worker_threads {
                Some(n) if !threads => n.max(1),
                _ => self.worker_threads,
            },
        };
        // a second LOAD of the same slice keeps the first
        let _ = self.resolved.set(resolved);
        Ok(())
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

    fn effective_options(&self) -> (ConnectionOptions, ClientOptions) {
        let mut options = self.connection.clone();
        let mut client_options = self.client_options.clone();
        if let Some(r) = self.resolved.get() {
            if let Some(t) = &r.target {
                options.target = t.clone();
            }
            if let Some(ns) = &r.namespace {
                client_options.namespace = ns.clone();
            }
        }
        (options, client_options)
    }

    #[on(events::INITIALIZE)]
    async fn initialize(
        self: Arc<Self>,
        loaf: Loaf,
        config: Section<TemporalConfig>,
    ) -> Result<(), Error> {
        self.stopping.send_replace(false);
        self.ready_reached.store(false, Ordering::SeqCst);
        self.workers_started.store(false, Ordering::SeqCst);
        self.hold_waiting.store(false, Ordering::SeqCst);
        self.status.send_replace(TemporalStatus {
            workers: self
                .task_queues
                .iter()
                .filter(|q| self.queue_set().matches(q))
                .map(|q| (q.clone(), WorkerState::Starting))
                .collect(),
            ..TemporalStatus::default()
        });
        self.register_drain(&loaf)?;
        let (options, client_options) = self.effective_options();
        match self.lazy {
            None => {
                let connection =
                    match connect_with_retry(&options, self.connect_timeout_from(&config)).await {
                        Ok(c) => c,
                        Err(e) => {
                            self.status
                                .send_modify(|s| s.last_error = Some(CONNECT_FAILED.into()));
                            return Err(e);
                        }
                    };
                let client = Client::new(connection, client_options).handler_err()?;
                self.set_connected(client);
                loaf.emit(TEMPORAL_CONNECTED, ()).await
            }
            Some(retry) => {
                let task = tokio::spawn(self.clone().connect_in_background(loaf, retry));
                if let Some(old) = lock(&self.connector).replace(task) {
                    old.abort();
                }
                Ok(())
            }
        }
    }

    fn register_drain(self: &Arc<Self>, loaf: &Loaf) -> Result<(), Error> {
        // Stop the workers before every other SHUTDOWN handler: slice
        // handlers run in reverse dependency order, which would shut down
        // the slices our activities use while the workers still poll.
        if !self.drain_registered.swap(true, Ordering::SeqCst) {
            let me = Arc::downgrade(self);
            loaf.unshift_signal(events::SHUTDOWN, "temporal:drain", move |_cx| {
                let me = me.upgrade();
                async move {
                    match me {
                        Some(me) => me.stop_workers().await,
                        None => Ok(()),
                    }
                }
            })?;
            // the workers start last in `READY`, after every slice's own
            // `READY` (whose startup DDL may be deferred: `TEMPORAL_HOLD`)
            let me = Arc::downgrade(self);
            loaf.push_signal(events::READY, "temporal:workers", move |cx| {
                let me = me.upgrade();
                async move {
                    match me {
                        Some(me) => {
                            me.ready_reached.store(true, Ordering::SeqCst);
                            me.start_workers_unless_held(cx.loaf).await
                        }
                        None => Ok(()),
                    }
                }
            })?;
        }
        Ok(())
    }

    /// Connect, retrying until connected or stopping; then emit
    /// `TEMPORAL_CONNECTED` and start the workers if `READY` has run.
    async fn connect_in_background(self: Arc<Self>, loaf: Loaf, retry: ConnectRetry) {
        let mut stopping = self.stopping.subscribe();
        let mut delays = retry.delays();
        let (options, client_options) = self.effective_options();
        let connection = loop {
            let attempt = tokio::select! {
                c = Connection::connect(options.clone()) => c,
                _ = stopping.wait_for(|s| *s) => return,
            };
            match attempt {
                Ok(c) => break c,
                Err(e) => {
                    self.status
                        .send_modify(|s| s.last_error = Some(CONNECT_FAILED.into()));
                    let delay = delays.next().unwrap_or(retry.max_delay);
                    tracing::warn!(
                        error = %e,
                        retry_in_ms = delay.as_millis() as u64,
                        "temporal: could not connect; retrying"
                    );
                    tokio::select! {
                        _ = tokio::time::sleep(delay) => {}
                        _ = stopping.wait_for(|s| *s) => return,
                    }
                }
            }
        };
        let client = match Client::new(connection, client_options) {
            Ok(c) => c,
            Err(e) => {
                tracing::error!(error = %e, "temporal: could not make the client; not retrying");
                return;
            }
        };
        self.set_connected(client);
        tracing::info!("temporal: connected");
        if let Err(e) = loaf.emit(TEMPORAL_CONNECTED, ()).await {
            tracing::error!(error = %e, "temporal: a TEMPORAL_CONNECTED handler failed");
        }
        if self.ready_reached.load(Ordering::SeqCst) {
            if let Err(e) = self.apply_ready_schedules(&loaf).await {
                tracing::error!(error = %e, "temporal: could not apply schedules");
            }
            if let Err(e) = self.clone().start_workers_unless_held(loaf).await {
                tracing::error!(error = %e, "temporal: could not start the workers");
            }
        }
    }

    /// Keep the client, record the contact, and start the health check.
    fn set_connected(&self, client: Client) {
        let connection = client.connection().clone();
        let namespace = temporalio_client::NamespacedClient::namespace(&client);
        *self.client.write().unwrap_or_else(|e| e.into_inner()) = Some(client);
        self.status.send_modify(|s| {
            s.connected = true;
            s.last_contact = Some(Instant::now());
            s.last_error = None;
        });
        if let Some(check) = self.health_check_value() {
            let task = tokio::spawn(run_health_check(
                connection,
                namespace,
                check,
                self.status.clone(),
            ));
            if let Some(old) = lock(&self.checker).replace(task) {
                old.abort();
            }
        }
    }

    /// The schedules (the workers start at the end of `READY`:
    /// [`TEMPORAL_HOLD`]).
    #[on(events::READY)]
    async fn ready(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        self.apply_ready_schedules(&loaf).await
    }

    async fn apply_ready_schedules(&self, loaf: &Loaf) -> Result<(), Error> {
        let schedules = loaf.execute(TEMPORAL_SCHEDULES, Vec::new(), ()).await?;
        if schedules.is_empty() {
            return Ok(());
        }
        let client = match self.client() {
            Ok(c) => c,
            Err(_) if self.lazy.is_some() => return Ok(()),
            Err(e) => return Err(e),
        };
        apply_schedules(&client, &schedules).await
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
        if !matches!(*self.queue_set(), QueueSet::Listed) {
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
            if self.queue_set().matches(q) {
                push(q.clone(), &mut queues);
            }
        }
        if self.queue_set().contributed() {
            for q in &candidates {
                if self.queue_set().matches(q) {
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
        let warnings = queue_warnings(self.queue_set(), candidates, started, &awaited);
        for w in &warnings {
            tracing::warn!(queues = ?self.queue_set(), "temporal: {w}");
        }
        if matches!(*self.queue_set(), QueueSet::None) {
            tracing::info!(
                call_timeout = ?self.call_timeout_value(),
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
        if self.client().is_err() && self.lazy.is_some() {
            return Ok(());
        }
        let held = loaf.execute(TEMPORAL_HOLD, Vec::new(), ()).await?;
        if held.is_empty() || self.queues_to_poll(&loaf).await?.is_empty() {
            return self.start_workers_once(&loaf).await;
        }
        if self.hold_waiting.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        tracing::error!(why = ?held, "temporal: workers held: not polling until this clears");
        tokio::spawn(async move {
            let mut stopping = self.stopping.subscribe();
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                    _ = stopping.wait_for(|s| *s) => return,
                }
                if *self.stopping.borrow() {
                    return;
                }
                match loaf.execute(TEMPORAL_HOLD, Vec::new(), ()).await {
                    Ok(why) if why.is_empty() => break,
                    Ok(_) => {}
                    Err(e) => tracing::warn!(error = %e, "temporal: the hold check failed"),
                }
            }
            tracing::info!("temporal: no longer held; starting the workers");
            if let Err(e) = self.start_workers_once(&loaf).await {
                // as when they fail at the start (which fails it): a process
                // that polls nothing must not look healthy, so it stops
                // (exit code 1) and the orchestrator replaces it
                tracing::error!(error = %e, "temporal: starting the held workers failed; stopping the process (exit code 1)");
                if !*self.stopping.borrow() {
                    let wait = self.shutdown_timeout + Duration::from_secs(5);
                    if tokio::time::timeout(wait, loaf.shutdown()).await.is_err() {
                        tracing::error!("temporal: the shutdown took longer than {wait:?}");
                    }
                    std::process::exit(1);
                }
            }
            // stopped while starting: stop them again
            if *self.stopping.borrow() {
                let _ = self.stop_workers().await;
            }
        });
        Ok(())
    }

    /// Start the workers if `READY` has run, the client is connected, and
    /// they haven't started yet (and we aren't stopping).
    async fn start_workers_once(&self, loaf: &Loaf) -> Result<(), Error> {
        let outcome = {
            let _starting = self.start_lock.lock().await;
            match self.start_workers_locked(loaf).await {
                Ok(o) => o,
                Err(e) => {
                    // the workers that never started say why, for status()
                    let why = e.to_string();
                    self.status.send_modify(|s| {
                        for state in s.workers.values_mut() {
                            if *state == WorkerState::Starting {
                                *state = WorkerState::Stopped {
                                    error: Some(why.clone()),
                                };
                            }
                        }
                    });
                    return Err(e);
                }
            }
        };
        let Some((candidates, started, threads)) = outcome else {
            return Ok(());
        };
        if started.is_empty() && candidates.is_empty() {
            return self.warn_about_queues(loaf, &candidates, &[]).await;
        }
        tracing::info!(task_queues = ?started, threads, "temporal: workers running");
        self.warn_about_queues(loaf, &candidates, &started).await?;
        loaf.emit(TEMPORAL_WORKERS_STARTED, started).await
    }

    /// The body of [`Self::start_workers_once`], under `start_lock`. `None`
    /// when there is nothing to start now.
    async fn start_workers_locked(
        &self,
        loaf: &Loaf,
    ) -> Result<Option<(Vec<String>, Vec<String>, usize)>, Error> {
        if *self.stopping.borrow()
            || !self.ready_reached.load(Ordering::SeqCst)
            || self.workers_started.load(Ordering::SeqCst)
        {
            return Ok(None);
        }
        let (candidates, queues) = self.queue_candidates(loaf).await?;
        if queues.is_empty() {
            self.workers_started.store(true, Ordering::SeqCst);
            self.warn_about_queues(loaf, &candidates, &[]).await?;
            return Ok(None);
        }
        let client = match self.client() {
            Ok(c) => c,
            // lazy and not connected yet: the connector starts them
            Err(_) if self.lazy.is_some() => return Ok(None),
            Err(e) => return Err(e),
        };
        self.workers_started.store(true, Ordering::SeqCst);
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
        let n = self.threads().min(options.len()).max(1);
        let mut groups: Vec<Vec<(WorkerOptions, bool)>> = (0..n).map(|_| Vec::new()).collect();
        for (i, o) in options.into_iter().enumerate() {
            groups[i % n].push(o);
        }
        let mut started = Vec::new();
        for group in groups {
            let (thread, workers) =
                spawn_workers(runtime.clone(), client.clone(), group, self.status.clone()).await?;
            started.extend(workers.iter().map(|w| w.task_queue.clone()));
            lock(&self.workers).extend(workers);
            if let Some(t) = thread {
                lock(&self.threads).push(t);
            }
        }
        Ok(Some((candidates, started, n)))
    }

    /// Also stops the workers, in case the drain handler was removed.
    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>) -> Result<(), Error> {
        self.stopping.send_replace(true);
        let result = self.stop_workers().await;
        self.client
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(checker) = lock(&self.checker).take() {
            checker.abort();
        }
        self.status.send_modify(|s| s.connected = false);
        result
    }

    /// One SDK runtime per slice, created on first use on the current
    /// tokio runtime.
    fn runtime(&self) -> Result<Arc<Runtime>, Error> {
        let mut rt = lock(&self.runtime);
        if let Some(rt) = &*rt {
            return Ok(rt.clone());
        }
        let options = match &self.runtime_options {
            // poll tracking with the default options: the slice's meter
            RuntimeSource::Default if self.poll_window.is_some() => RuntimeOptions::builder()
                .telemetry_options(
                    TelemetryOptions::builder()
                        .metrics(self.poll_meter(None))
                        .build(),
                )
                .build(),
            RuntimeSource::Default => Ok(RuntimeOptions::default()),
            RuntimeSource::Once(once) => lock(once).take().ok_or_else(|| {
                "the RuntimeOptions were used by an earlier attempt that failed; \
                 use runtime_options_with to retry with the same options"
                    .to_string()
            }),
            RuntimeSource::Builder(build) => build(),
        }
        .map_err(|e| Error::msg(format!("the temporal runtime's options: {e}")))?;
        let created = Arc::new(
            Runtime::from_current_tokio(options)
                .map_err(|e| Error::msg(format!("could not make the temporal runtime: {e}")))?,
        );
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
    status: Arc<watch::Sender<TemporalStatus>>,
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
                        set_worker(&status, &q, WorkerState::Polling);
                        let _ = created_tx.send(Ok(true));
                        running.push((q, w, stopped, result_tx, done));
                    }
                    Err(e) if !required && e.to_string().contains(NOTHING_REGISTERED) => {
                        tracing::debug!(task_queue = %q, "temporal: nothing registered on the queue here; not polled");
                        status.send_modify(|s| {
                            s.workers.remove(&q);
                        });
                        let _ = created_tx.send(Ok(false));
                        done.store(true, Ordering::SeqCst);
                        let _ = result_tx.send(Ok(()));
                    }
                    Err(e) => {
                        let msg = e.to_string();
                        set_worker(
                            &status,
                            &q,
                            WorkerState::Stopped {
                                error: Some(msg.clone()),
                            },
                        );
                        let _ = created_tx.send(Err(msg.clone()));
                        done.store(true, Ordering::SeqCst);
                        let _ = result_tx.send(Err(msg));
                    }
                }
            }
            let runs = running.into_iter().map(|(q, w, stopped, result_tx, done)| {
                let status = status.clone();
                async move {
                    let result = w
                        .run_until(async {
                            let _ = stopped.await;
                        })
                        .await
                        .map_err(|e| e.to_string());
                    if let Err(e) = &result {
                        tracing::error!(task_queue = %q, error = %e, "temporal: worker stopped with an error");
                    }
                    let error = result.as_ref().err().cloned();
                    set_worker(&status, &q, WorkerState::Stopped { error });
                    done.store(true, Ordering::SeqCst);
                    let _ = result_tx.send(result);
                }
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
        let n = self.slice.upgrade().map_or(0, |s| s.running_worker_count());
        self.gauge.set(i64::try_from(n).unwrap_or(i64::MAX));
        self.gauge.collect()
    }
}

/// Where the SDK runtime's options come from.
enum RuntimeSource {
    Default,
    /// [`TemporalSlice::runtime_options`]: taken by the first attempt.
    Once(Mutex<Option<RuntimeOptions>>),
    /// [`TemporalSlice::runtime_options_with`].
    Builder(Box<dyn Fn() -> Result<RuntimeOptions, String> + Send + Sync>),
}

const CONNECT_FAILED: &str = "cannot connect to the Temporal frontend";

fn set_worker(status: &watch::Sender<TemporalStatus>, task_queue: &str, state: WorkerState) {
    status.send_modify(|s| {
        s.workers.insert(task_queue.to_string(), state);
    });
}

/// Call `DescribeNamespace` every `check.interval` and record the result.
async fn run_health_check(
    connection: Connection,
    namespace: String,
    check: HealthCheck,
    status: Arc<watch::Sender<TemporalStatus>>,
) {
    let mut tick = tokio::time::interval(check.interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let mut svc = connection.workflow_service();
        let req = DescribeNamespaceRequest {
            namespace: namespace.clone(),
            ..Default::default()
        };
        let call = svc.describe_namespace(temporalio_client::tonic::Request::new(req));
        let outcome = match tokio::time::timeout(check.timeout, call).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(status)) => {
                tracing::warn!(code = ?status.code(), message = %status.message(), "temporal: health check failed");
                Err(describe_code(status.code()))
            }
            Err(_) => {
                tracing::warn!("temporal: health check timed out");
                Err(format!("call timed out after {:?}", check.timeout))
            }
        };
        status.send_modify(|s| match outcome {
            Ok(()) => {
                s.last_contact = Some(Instant::now());
                s.last_error = None;
            }
            Err(e) => s.last_error = Some(e),
        });
    }
}

/// A reason with no address or credential in it.
fn describe_code(code: Code) -> String {
    match code {
        Code::Unavailable => "Temporal frontend unavailable".into(),
        Code::NotFound => "namespace not found".into(),
        Code::PermissionDenied | Code::Unauthenticated => "not allowed by Temporal".into(),
        Code::DeadlineExceeded => "call timed out".into(),
        other => format!("Temporal call failed ({other:?})"),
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

/// A handler parameter holding the client's [`Connection`]:
/// `async fn h(self: Arc<Self>, temporal: TemporalConnection) -> Result<(), Error>`.
/// With `parton-axum`, HTTP handlers take `Inject<TemporalConnection>`.
///
/// Like [`TemporalClient`], the call fails (and the handler doesn't run) when
/// there is no connection.
#[derive(Clone, Debug)]
pub struct TemporalConnection(Connection);

impl TemporalConnection {
    pub fn into_inner(self) -> Connection {
        self.0
    }
}

impl std::ops::Deref for TemporalConnection {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        &self.0
    }
}

impl<A: Send + Sync + 'static> FromCall<A> for TemporalConnection {
    fn from_call(loaf: &Loaf, _args: &Arc<A>) -> Result<Self, Error> {
        TemporalSlice::connection_from_loaf(loaf).map(TemporalConnection)
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_jams_address_never_downgrades_the_sdks_tls() {
        let sdk = |url: &str| ConnectionOptions::new(Url::from_str(url).unwrap());
        // the SDK's config has an API key (Temporal Cloud): https
        let cloud = sdk("https://ns.acct.tmprl.cloud:7233")
            .api_key("key".to_string())
            .build();
        let t = jam_target(&cloud, "ns.acct.tmprl.cloud:7233").unwrap();
        assert_eq!(t.as_str(), "https://ns.acct.tmprl.cloud:7233/");
        // mTLS: https
        let mtls = sdk("https://t.example:7233")
            .tls_options(client::TlsOptions::default())
            .build();
        assert_eq!(
            jam_target(&mtls, "t.example:7233").unwrap().scheme(),
            "https"
        );
        // no TLS: the SDK's own scheme
        let plain = sdk("http://localhost:7233").build();
        assert_eq!(
            jam_target(&plain, "temporal:7233").unwrap().scheme(),
            "http"
        );
        // an explicit scheme is used as given, and only then
        assert_eq!(
            jam_target(&cloud, "http://temporal:7233").unwrap().scheme(),
            "http"
        );
        assert_eq!(
            jam_target(&plain, "https://temporal:7233")
                .unwrap()
                .scheme(),
            "https"
        );
    }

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
        assert_eq!(parse_duration("1h").unwrap(), Duration::from_secs(3600));
        for bad in ["", "0", "0ms", "-1", "1w", "s", "1.5s"] {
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

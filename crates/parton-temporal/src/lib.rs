//! # parton-temporal
//!
//! A [sandwich](https://github.com/Azerothian/sandwich-rs) slice that owns a
//! [Temporal](https://docs.temporal.io/develop/rust) client and runs Temporal
//! workers.
//!
//! - **`INITIALIZE`** connects the client, so an unreachable server fails
//!   `loaf.start()`. Then it emits [`TEMPORAL_CONNECTED`].
//! - **`READY`** builds one worker per task queue given to
//!   [`TemporalSlice::worker`]. For each queue it runs the
//!   [`TEMPORAL_WORKER`] waterfall, where slices register their workflows and
//!   activities on the [`WorkerOptions`]. Then it starts the workers and
//!   emits [`TEMPORAL_WORKERS_STARTED`]. Last, it runs the
//!   [`TEMPORAL_SCHEDULES`] waterfall and creates or updates each
//!   [`ScheduleSpec`] it returns (see [Cron](#cron)).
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
//! each worker runs on a tokio blocking thread that drives it with the
//! current runtime's handle. Use a **multi-thread** tokio runtime.

use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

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
    task: JoinHandle<WorkerResult>,
}

/// The slice. Build it with [`TemporalSlice::connect`],
/// [`TemporalSlice::from_env`] or [`TemporalSlice::new`], add task queues
/// with [`TemporalSlice::worker`], and add it to the `Jam`. Without task
/// queues it is a client only.
pub struct TemporalSlice {
    connection: ConnectionOptions,
    client_options: ClientOptions,
    task_queues: Vec<String>,
    shutdown_timeout: Duration,
    client: Mutex<Option<Client>>,
    runtime: Mutex<Option<Arc<Runtime>>>,
    workers: Mutex<Vec<RunningWorker>>,
    drain_registered: AtomicBool,
}

#[slice(
    name = NAME,
    allow(
        TEMPORAL_CONNECTED,
        TEMPORAL_WORKER,
        TEMPORAL_WORKERS_STARTED,
        TEMPORAL_SCHEDULES
    )
)]
impl TemporalSlice {
    /// A slice with explicit connection and client options.
    pub fn new(connection: ConnectionOptions, client_options: ClientOptions) -> Self {
        TemporalSlice {
            connection,
            client_options,
            task_queues: Vec::new(),
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
            client: Mutex::new(None),
            runtime: Mutex::new(None),
            workers: Mutex::new(Vec::new()),
            drain_registered: AtomicBool::new(false),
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
            .filter(|w| !w.task.is_finished())
            .map(|w| w.task_queue.clone())
            .collect()
    }

    /// Stop every worker: stop polling, wait for in-flight tasks up to the
    /// shutdown timeout. Idempotent. `SHUTDOWN` calls it for you. Returns
    /// the first worker error, after stopping all of them.
    pub async fn stop_workers(&self) -> Result<(), Error> {
        let workers = std::mem::take(&mut *lock(&self.workers));
        let mut first_err = None;
        for RunningWorker {
            task_queue,
            stop,
            mut task,
        } in workers
        {
            let _ = stop.send(());
            let result = match tokio::time::timeout(self.shutdown_timeout, &mut task).await {
                Ok(Ok(Ok(()))) => Ok(()),
                Ok(Ok(Err(e))) => Err(format!("temporal worker `{task_queue}` failed: {e}")),
                Ok(Err(join)) => Err(format!("temporal worker `{task_queue}` panicked: {join}")),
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
        first_err.map_or(Ok(()), Err)
    }

    #[on(events::INITIALIZE)]
    async fn initialize(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let connection = Connection::connect(self.connection.clone())
            .await
            .handler_err()?;
        let client = Client::new(connection, self.client_options.clone()).handler_err()?;
        *lock(&self.client) = Some(client);

        // Stop the workers before every other SHUTDOWN handler: slice
        // handlers run in reverse dependency order, which would shut down
        // the slices our activities use while the workers still poll.
        if !self.drain_registered.swap(true, Ordering::SeqCst) {
            let me = Arc::downgrade(&self);
            loaf.unshift_signal(events::SHUTDOWN, "temporal:drain", move |_cx| {
                let me = me.upgrade();
                async move {
                    match me {
                        Some(me) => me.stop_workers().await,
                        None => Ok(()),
                    }
                }
            })?;
        }
        loaf.emit(TEMPORAL_CONNECTED, ()).await
    }

    #[on(events::READY)]
    async fn ready(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        self.start_workers(&loaf).await?;
        let schedules = loaf.execute(TEMPORAL_SCHEDULES, Vec::new(), ()).await?;
        if schedules.is_empty() {
            return Ok(());
        }
        apply_schedules(&self.client()?, &schedules).await
    }

    async fn start_workers(&self, loaf: &Loaf) -> Result<(), Error> {
        if self.task_queues.is_empty() {
            return Ok(());
        }
        let client = self.client()?;
        let runtime = self.runtime()?;
        let mut started = Vec::new();
        for q in &self.task_queues {
            let opts = loaf
                .execute(TEMPORAL_WORKER, WorkerOptions::new(q.as_str()).build(), ())
                .await?;
            let worker = spawn_worker(runtime.clone(), client.clone(), opts).await?;
            lock(&self.workers).push(worker);
            started.push(q.clone());
        }
        tracing::info!(task_queues = ?started, "temporal: workers running");
        loaf.emit(TEMPORAL_WORKERS_STARTED, started).await
    }

    /// Also stops the workers, in case the drain handler was removed.
    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>) -> Result<(), Error> {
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

/// Start a worker on a blocking thread and wait until it is created. A
/// creation error (bad options) fails the caller; later errors end the
/// worker's task.
async fn spawn_worker(
    runtime: Arc<Runtime>,
    client: Client,
    opts: WorkerOptions,
) -> Result<RunningWorker, Error> {
    let task_queue = opts.task_queue.clone();
    let (created_tx, created_rx) = oneshot::channel::<WorkerResult>();
    let (stop, stopped) = oneshot::channel::<()>();
    let handle = tokio::runtime::Handle::current();
    let q = task_queue.clone();
    let task = tokio::task::spawn_blocking(move || {
        handle.block_on(async move {
            let worker = match Worker::new(&runtime, client, opts) {
                Ok(w) => {
                    let _ = created_tx.send(Ok(()));
                    w
                }
                Err(e) => {
                    let _ = created_tx.send(Err(e.to_string()));
                    return Err(e.to_string());
                }
            };
            let result = worker
                .run_until(async {
                    let _ = stopped.await;
                })
                .await
                .map_err(|e| e.to_string());
            if let Err(e) = &result {
                tracing::error!(task_queue = %q, error = %e, "temporal: worker stopped with an error");
            }
            result
        })
    });
    match created_rx.await {
        Ok(Ok(())) => Ok(RunningWorker {
            task_queue,
            stop,
            task,
        }),
        Ok(Err(e)) => Err(Error::msg(format!(
            "could not create the temporal worker for `{task_queue}`: {e}"
        ))),
        Err(_) => Err(Error::msg(format!(
            "the temporal worker thread for `{task_queue}` ended before starting"
        ))),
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

//! # parton-temporal
//!
//! A [sandwich](https://github.com/Azerothian/sandwich-rs) slice that owns a
//! [Temporal](https://docs.temporal.io/develop/rust) client and runs Temporal
//! workers.
//!
//! - **`INITIALIZE`** connects the client, so an unreachable server fails
//!   `loaf.start()`. Then it emits [`TEMPORAL_CONNECTED`]. With
//!   [`TemporalSlice::lazy_connect`] it doesn't wait: it connects in the
//!   background instead, retrying with back-off (see below).
//! - **`READY`** builds one worker per task queue given to
//!   [`TemporalSlice::worker`]. For each queue it runs the
//!   [`TEMPORAL_WORKER`] waterfall, where slices register their workflows and
//!   activities on the [`WorkerOptions`]. Then it starts the workers and
//!   emits [`TEMPORAL_WORKERS_STARTED`].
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
//! for `/readyz`: connected, every worker polling, and, with
//! [`TemporalSlice::health_check`], a call to the frontend that succeeded
//! within the window. The reasons never contain the address or credentials.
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
//! ## Runtime
//!
//! Temporal workflows are `!Send` (the SDK runs them on a `LocalSet`), so
//! each worker runs on a tokio blocking thread that drives it with the
//! current runtime's handle. Use a **multi-thread** tokio runtime.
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

use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sandwich::{events, slice, Error, Event, FromCall, Loaf, ResultExt, Signal};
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
    lazy: Option<ConnectRetry>,
    health_check: Option<HealthCheck>,
    status: Arc<watch::Sender<TemporalStatus>>,
    checker: Mutex<Option<JoinHandle<()>>>,
    /// Taken when the runtime is made (`RuntimeOptions` isn't `Clone`).
    runtime_options: Mutex<Option<RuntimeOptions>>,
    client: Mutex<Option<Client>>,
    runtime: Mutex<Option<Arc<Runtime>>>,
    workers: Mutex<Vec<RunningWorker>>,
    drain_registered: AtomicBool,
    /// `READY` has run since the last `INITIALIZE`.
    ready_reached: AtomicBool,
    /// The workers were started since the last `INITIALIZE`.
    workers_started: AtomicBool,
    /// `true` once stopping; tells the background connector to give up.
    stopping: watch::Sender<bool>,
    /// Serialises starting and stopping the workers.
    start_lock: tokio::sync::Mutex<()>,
    /// The background connector of [`TemporalSlice::lazy_connect`].
    connector: Mutex<Option<JoinHandle<()>>>,
}

#[slice(name = NAME, allow(TEMPORAL_CONNECTED, TEMPORAL_WORKER, TEMPORAL_WORKERS_STARTED))]
impl TemporalSlice {
    /// A slice with explicit connection and client options.
    pub fn new(connection: ConnectionOptions, client_options: ClientOptions) -> Self {
        TemporalSlice {
            connection,
            client_options,
            task_queues: Vec::new(),
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
            lazy: None,
            health_check: None,
            status: Arc::new(watch::channel(TemporalStatus::default()).0),
            checker: Mutex::new(None),
            runtime_options: Mutex::new(None),
            client: Mutex::new(None),
            runtime: Mutex::new(None),
            workers: Mutex::new(Vec::new()),
            drain_registered: AtomicBool::new(false),
            ready_reached: AtomicBool::new(false),
            workers_started: AtomicBool::new(false),
            stopping: watch::channel(false).0,
            start_lock: tokio::sync::Mutex::new(()),
            connector: Mutex::new(None),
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
    /// within `check.window`. Off by default.
    pub fn health_check(mut self, check: HealthCheck) -> Self {
        self.health_check = Some(check);
        self
    }

    /// The connection and workers now.
    pub fn status(&self) -> TemporalStatus {
        self.status.borrow().clone()
    }

    /// A receiver that sees every change to [`TemporalSlice::status`].
    pub fn subscribe_status(&self) -> watch::Receiver<TemporalStatus> {
        self.status.subscribe()
    }

    /// `Ok` when connected, every worker is polling, and (with
    /// [`TemporalSlice::health_check`]) the frontend answered within the
    /// window; otherwise why not, for `/readyz`.
    pub fn readiness(&self) -> Result<(), String> {
        self.status
            .borrow()
            .ready(self.health_check.map(|c| c.window))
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
    /// The client's own request metrics are set on the [`ConnectionOptions`]
    /// (`metrics_meter`) given to [`TemporalSlice::new`].
    pub fn runtime_options(self, options: RuntimeOptions) -> Self {
        *lock(&self.runtime_options) = Some(options);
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
        lock(&self.client)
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
        lock(&self.client)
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
            .filter(|w| !w.task.is_finished())
            .map(|w| w.task_queue.clone())
            .collect()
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
            let error = result.as_ref().err().cloned();
            set_worker(&self.status, &task_queue, WorkerState::Stopped { error });
            if let Err(e) = result {
                tracing::error!("{e}");
                first_err.get_or_insert(Error::msg(e));
            }
        }
        first_err.map_or(Ok(()), Err)
    }

    #[on(events::INITIALIZE)]
    async fn initialize(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        self.stopping.send_replace(false);
        self.ready_reached.store(false, Ordering::SeqCst);
        self.workers_started.store(false, Ordering::SeqCst);
        self.status.send_replace(TemporalStatus {
            workers: self
                .task_queues
                .iter()
                .map(|q| (q.clone(), WorkerState::Starting))
                .collect(),
            ..TemporalStatus::default()
        });
        self.register_drain(&loaf)?;
        match self.lazy {
            None => {
                let connection = match Connection::connect(self.connection.clone()).await {
                    Ok(c) => c,
                    Err(e) => {
                        self.status
                            .send_modify(|s| s.last_error = Some(CONNECT_FAILED.into()));
                        return Err(e).handler_err();
                    }
                };
                let client = Client::new(connection, self.client_options.clone()).handler_err()?;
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
        }
        Ok(())
    }

    /// Connect, retrying until connected or stopping; then emit
    /// `TEMPORAL_CONNECTED` and start the workers if `READY` has run.
    async fn connect_in_background(self: Arc<Self>, loaf: Loaf, retry: ConnectRetry) {
        let mut stopping = self.stopping.subscribe();
        let mut delays = retry.delays();
        let connection = loop {
            let attempt = tokio::select! {
                c = Connection::connect(self.connection.clone()) => c,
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
        let client = match Client::new(connection, self.client_options.clone()) {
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
        if let Err(e) = self.start_workers_once(&loaf).await {
            tracing::error!(error = %e, "temporal: could not start the workers");
        }
    }

    /// Keep the client, record the contact, and start the health check.
    fn set_connected(&self, client: Client) {
        let connection = client.connection().clone();
        let namespace = temporalio_client::NamespacedClient::namespace(&client);
        *lock(&self.client) = Some(client);
        self.status.send_modify(|s| {
            s.connected = true;
            s.last_contact = Some(Instant::now());
            s.last_error = None;
        });
        if let Some(check) = self.health_check {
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

    #[on(events::READY)]
    async fn ready(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        self.ready_reached.store(true, Ordering::SeqCst);
        self.start_workers_once(&loaf).await
    }

    /// Start the workers if `READY` has run, the client is connected, and
    /// they haven't started yet (and we aren't stopping).
    async fn start_workers_once(&self, loaf: &Loaf) -> Result<(), Error> {
        if self.task_queues.is_empty() {
            return Ok(());
        }
        let started = {
            let _starting = self.start_lock.lock().await;
            match self.start_workers_locked(loaf).await? {
                Some(started) => started,
                None => return Ok(()),
            }
        };
        tracing::info!(task_queues = ?started, "temporal: workers running");
        loaf.emit(TEMPORAL_WORKERS_STARTED, started).await
    }

    /// The body of [`Self::start_workers_once`], under `start_lock`. `None`
    /// when there is nothing to start now.
    async fn start_workers_locked(&self, loaf: &Loaf) -> Result<Option<Vec<String>>, Error> {
        if *self.stopping.borrow()
            || !self.ready_reached.load(Ordering::SeqCst)
            || self.workers_started.load(Ordering::SeqCst)
        {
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
        let mut started = Vec::new();
        for q in &self.task_queues {
            let opts = loaf
                .execute(TEMPORAL_WORKER, WorkerOptions::new(q.as_str()).build(), ())
                .await?;
            let worker =
                spawn_worker(runtime.clone(), client.clone(), opts, self.status.clone()).await?;
            lock(&self.workers).push(worker);
            started.push(q.clone());
        }
        Ok(Some(started))
    }

    /// Also stops the workers, in case the drain handler was removed.
    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>) -> Result<(), Error> {
        let result = self.stop_workers().await;
        lock(&self.client).take();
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
        let options = lock(&self.runtime_options).take().unwrap_or_default();
        let created = Arc::new(Runtime::from_current_tokio(options).handler_err()?);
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
    status: Arc<watch::Sender<TemporalStatus>>,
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
                    set_worker(&status, &q, WorkerState::Polling);
                    let _ = created_tx.send(Ok(()));
                    w
                }
                Err(e) => {
                    let error = Some(e.to_string());
                    set_worker(&status, &q, WorkerState::Stopped { error });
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
            let error = result.as_ref().err().cloned();
            set_worker(&status, &q, WorkerState::Stopped { error });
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

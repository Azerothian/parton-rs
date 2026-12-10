//! `TemporalSlice` tests.
//!
//! The tests that need a Temporal server read `TEMPORAL_ADDRESS` and
//! `TEMPORAL_NAMESPACE` and are skipped (with a note) when the address is
//! unset. The namespace must exist. For example:
//!
//! ```text
//! temporal server start-dev &
//! TEMPORAL_ADDRESS=localhost:7233 TEMPORAL_NAMESPACE=default cargo test -p parton-temporal
//! ```

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use parton_temporal::{
    ConnectRetry, HealthCheck, RuntimeOptions, TelemetryOptions, TemporalClient,
    TemporalConnection, TemporalSlice, TemporalStatus, WorkerOptions, WorkerState,
    TEMPORAL_CONNECTED, TEMPORAL_WORKER, TEMPORAL_WORKERS_STARTED,
};
use sandwich::{events, slice, Dep, Error, Jam, LoadError, Loaf, ResultExt};
use temporalio_client::{NamespacedClient, WorkflowGetResultOptions, WorkflowStartOptions};
use temporalio_common::telemetry::metrics::{
    CoreMeter, Counter, Gauge, GaugeF64, Histogram, HistogramDuration, HistogramF64,
    MetricAttributes, MetricParameters, NewAttributes, NoOpCoreMeter, UpDownCounter,
};
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::activities::{ActivityContext, ActivityError};
use temporalio_sdk::{ActivityOptions, WorkflowContext, WorkflowContextView, WorkflowResult};
use tokio::sync::Notify;

// ----- a workflow and activities ------------------------------------------------

#[workflow]
pub struct GreetWorkflow {
    name: String,
}

#[workflow_methods]
impl GreetWorkflow {
    #[init]
    fn new(_ctx: &WorkflowContextView, name: String) -> Self {
        Self { name }
    }

    #[run]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<String> {
        let name = ctx.state(|s| s.name.clone());
        let greeting = ctx
            .execute_activity(
                GreetActivities::greet,
                name,
                ActivityOptions::start_to_close_timeout(Duration::from_secs(20)),
            )
            .await?;
        Ok(greeting)
    }
}

/// Activities reach other slices through the `Loaf` they were built with.
pub struct GreetActivities {
    loaf: Loaf,
}

#[activities]
impl GreetActivities {
    #[activity]
    pub async fn greet(
        self: Arc<Self>,
        _ctx: ActivityContext,
        name: String,
    ) -> Result<String, ActivityError> {
        let greeter = self
            .loaf
            .get::<Greeter>()
            .ok_or_else(|| Error::missing("greeter"))?;
        greeter.started.notify_one();
        if name == "slow" {
            tokio::time::sleep(Duration::from_millis(1500)).await;
        }
        if greeter.shut_down.load(Ordering::SeqCst) {
            return Err(Error::msg("greeter already shut down").into());
        }
        greeter.finished.store(true, Ordering::SeqCst);
        Ok(format!("{}, {name}!", greeter.greeting))
    }
}

// ----- slices -------------------------------------------------------------------

/// Registers the workflow and activities on its queue, and records the
/// lifecycle.
struct Greeter {
    queue: String,
    greeting: String,
    started: Notify,
    finished: AtomicBool,
    shut_down: AtomicBool,
    events: Mutex<Vec<String>>,
    workers_at_shutdown: Mutex<Option<Vec<String>>>,
}

impl Greeter {
    fn new(queue: &str) -> Self {
        Greeter {
            queue: queue.into(),
            greeting: "Hello".into(),
            started: Notify::new(),
            finished: AtomicBool::new(false),
            shut_down: AtomicBool::new(false),
            events: Mutex::new(Vec::new()),
            workers_at_shutdown: Mutex::new(None),
        }
    }
}

#[slice(name = "greeter", depends(TemporalSlice))]
impl Greeter {
    /// A handler can take the client, the raw connection, or both.
    #[on(TEMPORAL_CONNECTED)]
    async fn connected(
        self: Arc<Self>,
        client: TemporalClient,
        connection: TemporalConnection,
    ) -> Result<(), Error> {
        let ns = client.namespace();
        self.events.lock().unwrap().push(format!("connected:{ns}"));
        // a namespaced client of our own, built on the slice's connection
        let own_ns = format!("{}-own", self.queue);
        let own = temporalio_client::Client::new(
            connection.into_inner(),
            temporalio_client::ClientOptions::new(own_ns.clone()).build(),
        )
        .handler_err()?;
        assert_eq!(own.namespace(), own_ns);
        self.events.lock().unwrap().push("connection".into());
        Ok(())
    }

    #[on(TEMPORAL_WORKER)]
    async fn worker(
        self: Arc<Self>,
        loaf: Loaf,
        mut opts: WorkerOptions,
    ) -> Result<WorkerOptions, Error> {
        if opts.task_queue == self.queue {
            opts.register_workflow::<GreetWorkflow>().handler_err()?;
            opts.register_activities(GreetActivities { loaf });
        }
        Ok(opts)
    }

    #[on(TEMPORAL_WORKERS_STARTED)]
    async fn started(self: Arc<Self>, queues: Arc<Vec<String>>) -> Result<(), Error> {
        self.events
            .lock()
            .unwrap()
            .push(format!("workers:{}", queues.join(",")));
        Ok(())
    }

    /// Runs after the drain, which is at the front of SHUTDOWN.
    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>, temporal: Dep<TemporalSlice>) -> Result<(), Error> {
        *self.workers_at_shutdown.lock().unwrap() = Some(temporal.running_workers());
        self.shut_down.store(true, Ordering::SeqCst);
        Ok(())
    }
}

// ----- helpers ------------------------------------------------------------------

/// `(address, namespace)` from the environment, or `None` to skip.
fn server() -> Option<(String, String)> {
    match std::env::var("TEMPORAL_ADDRESS") {
        Ok(a) if !a.is_empty() => Some((
            a,
            std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into()),
        )),
        _ => {
            eprintln!("skipped: set TEMPORAL_ADDRESS (and TEMPORAL_NAMESPACE) to run");
            None
        }
    }
}

fn unique(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{prefix}-{nanos:x}")
}

async fn start(address: &str, namespace: &str, queue: &str) -> (Loaf, Arc<Greeter>) {
    let greeter = Arc::new(Greeter::new(queue));
    let (loaf, report) = Jam::new("t")
        .slice_arc(greeter.clone())
        .slice(
            TemporalSlice::connect(address, namespace)
                .unwrap()
                .worker(queue)
                .shutdown_timeout(Duration::from_secs(20)),
        )
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    (loaf, greeter)
}

// ----- tests with a server ----------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn runs_a_workflow_whose_activity_uses_a_slice() {
    let Some((address, namespace)) = server() else {
        return;
    };
    let queue = unique("parton-greet");
    let (loaf, greeter) = start(&address, &namespace, &queue).await;
    assert_eq!(
        *greeter.events.lock().unwrap(),
        [
            format!("connected:{namespace}"),
            "connection".to_string(),
            format!("workers:{queue}")
        ]
    );
    let temporal = loaf.get::<TemporalSlice>().unwrap();
    assert_eq!(temporal.running_workers(), std::slice::from_ref(&queue));

    let client = TemporalSlice::client_from_loaf(&loaf).unwrap();
    let handle = client
        .start_workflow(
            GreetWorkflow::run,
            "Ziggy".to_string(),
            WorkflowStartOptions::new(queue.as_str(), unique("wf").as_str()).build(),
        )
        .await
        .unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        handle.get_result(WorkflowGetResultOptions::default()),
    )
    .await
    .expect("workflow finished in time")
    .unwrap();
    assert_eq!(result, "Hello, Ziggy!");

    loaf.shutdown().await.unwrap();
    assert!(temporal.running_workers().is_empty());
    assert!(matches!(temporal.client(), Err(Error::NotReady(_))));
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_finishes_activities_before_dependents_shut_down() {
    let Some((address, namespace)) = server() else {
        return;
    };
    let queue = unique("parton-drain");
    let (loaf, greeter) = start(&address, &namespace, &queue).await;
    let client = TemporalSlice::client_from_loaf(&loaf).unwrap();
    client
        .start_workflow(
            GreetWorkflow::run,
            "slow".to_string(),
            WorkflowStartOptions::new(queue.as_str(), unique("wf").as_str()).build(),
        )
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(30), greeter.started.notified())
        .await
        .expect("the activity started");
    loaf.shutdown().await.unwrap();

    assert!(
        greeter.finished.load(Ordering::SeqCst),
        "the in-flight activity finished while the greeter was still up"
    );
    assert_eq!(
        *greeter.workers_at_shutdown.lock().unwrap(),
        Some(vec![]),
        "workers stopped before the greeter's SHUTDOWN"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn restart_after_shutdown_reconnects_and_runs_workers_again() {
    let Some((address, namespace)) = server() else {
        return;
    };
    let queue = unique("parton-restart");
    let (loaf, _greeter) = start(&address, &namespace, &queue).await;
    loaf.shutdown().await.unwrap();
    loaf.start().await.unwrap();
    let temporal = loaf.get::<TemporalSlice>().unwrap();
    assert_eq!(temporal.running_workers(), std::slice::from_ref(&queue));
    loaf.shutdown().await.unwrap();
    // the drain handler was registered once: drain + temporal + greeter
    assert_eq!(loaf.handler_count(events::SHUTDOWN), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn client_only_without_task_queues() {
    let Some((address, namespace)) = server() else {
        return;
    };
    let (loaf, _) = Jam::new("t")
        .slice(TemporalSlice::connect(&address, &namespace).unwrap())
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let temporal = loaf.get::<TemporalSlice>().unwrap();
    assert!(temporal.running_workers().is_empty());
    assert_eq!(temporal.client().unwrap().namespace(), namespace);

    // the connection is the client's, and answers raw gRPC calls
    let connection = TemporalSlice::connection_from_loaf(&loaf).unwrap();
    let info = connection
        .workflow_service()
        .get_system_info(temporalio_client::tonic::Request::new(Default::default()))
        .await
        .unwrap();
    assert!(info.into_inner().capabilities.is_some());

    loaf.shutdown().await.unwrap();
    assert!(matches!(temporal.connection(), Err(Error::NotReady(_))));
}

// ----- tests without a server -----------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn unreachable_server_fails_start() {
    // nothing listens on port 1
    let (loaf, _) = Jam::new("t")
        .slice(
            TemporalSlice::connect("127.0.0.1:1", "default")
                .unwrap()
                .worker("q"),
        )
        .load()
        .await
        .unwrap();
    let e = loaf.start().await.unwrap_err();
    assert!(
        matches!(&e, Error::Handler { slice, event, .. } if slice == "temporal" && *event == "loaf:init"),
        "{e}"
    );
    let temporal = loaf.get::<TemporalSlice>().unwrap();
    assert!(matches!(temporal.client(), Err(Error::NotReady(_))));
    assert!(temporal.running_workers().is_empty());
}

#[tokio::test]
async fn missing_temporal_fails_dependents_without_panicking() {
    let (_loaf, report) = Jam::new("t").slice(Greeter::new("q")).load().await.unwrap();
    assert!(report.loaded.is_empty());
    assert!(matches!(
        report.failure("greeter"),
        Some(LoadError::MissingDependency { dependency, .. }) if dependency.ends_with("TemporalSlice")
    ));
}

#[test]
fn connect_accepts_addresses_with_or_without_a_scheme() {
    assert!(TemporalSlice::connect("localhost:7233", "default").is_ok());
    assert!(TemporalSlice::connect("https://ns.acct.tmprl.cloud:7233", "ns.acct").is_ok());
    assert!(TemporalSlice::connect("http://[bad", "default").is_err());
    let s = TemporalSlice::connect("localhost:7233", "default")
        .unwrap()
        .worker("a")
        .worker("b")
        .worker("a");
    assert_eq!(s.task_queues(), ["a", "b"]);
}

#[tokio::test]
async fn client_parameter_is_not_ready_before_start() {
    let (loaf, _) = Jam::new("t")
        .slice(TemporalSlice::connect("localhost:7233", "default").unwrap())
        .load()
        .await
        .unwrap();
    assert!(matches!(
        TemporalSlice::client_from_loaf(&loaf),
        Err(Error::NotReady(_))
    ));
    assert!(matches!(
        TemporalSlice::connection_from_loaf(&loaf),
        Err(Error::NotReady(_))
    ));
    // so a handler taking a TemporalConnection doesn't run
    assert!(matches!(
        <TemporalConnection as sandwich::FromCall<()>>::from_call(&loaf, &Arc::new(())),
        Err(Error::NotReady(_))
    ));
}

// ----- runtime options ------------------------------------------------------------

/// A meter that records the names of the instruments the SDK makes, and
/// otherwise discards everything.
#[derive(Debug, Default)]
struct RecordingMeter {
    names: Mutex<Vec<String>>,
}

impl RecordingMeter {
    fn saw(&self, p: &MetricParameters) {
        self.names.lock().unwrap().push(p.name.to_string());
    }
}

impl CoreMeter for RecordingMeter {
    fn new_attributes(&self, attribs: NewAttributes) -> MetricAttributes {
        NoOpCoreMeter.new_attributes(attribs)
    }
    fn extend_attributes(
        &self,
        existing: MetricAttributes,
        attribs: NewAttributes,
    ) -> MetricAttributes {
        NoOpCoreMeter.extend_attributes(existing, attribs)
    }
    fn counter(&self, p: MetricParameters) -> Counter {
        self.saw(&p);
        NoOpCoreMeter.counter(p)
    }
    fn histogram(&self, p: MetricParameters) -> Histogram {
        self.saw(&p);
        NoOpCoreMeter.histogram(p)
    }
    fn histogram_f64(&self, p: MetricParameters) -> HistogramF64 {
        self.saw(&p);
        NoOpCoreMeter.histogram_f64(p)
    }
    fn histogram_duration(&self, p: MetricParameters) -> HistogramDuration {
        self.saw(&p);
        NoOpCoreMeter.histogram_duration(p)
    }
    fn gauge(&self, p: MetricParameters) -> Gauge {
        self.saw(&p);
        NoOpCoreMeter.gauge(p)
    }
    fn gauge_f64(&self, p: MetricParameters) -> GaugeF64 {
        self.saw(&p);
        NoOpCoreMeter.gauge_f64(p)
    }
    fn up_down_counter(&self, p: MetricParameters) -> UpDownCounter {
        self.saw(&p);
        NoOpCoreMeter.up_down_counter(p)
    }
}

fn runtime_options_with(meter: Arc<RecordingMeter>) -> RuntimeOptions {
    RuntimeOptions::builder()
        .telemetry_options(
            TelemetryOptions::builder()
                .metrics(meter as Arc<dyn CoreMeter>)
                .build(),
        )
        .build()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn runtime_options_feed_worker_metrics_to_the_apps_meter() {
    let Some((address, namespace)) = server() else {
        return;
    };
    let meter = Arc::new(RecordingMeter::default());
    let queue = unique("parton-metrics");
    let (loaf, _) = Jam::new("t")
        .slice(Greeter::new(&queue))
        .slice(
            TemporalSlice::connect(&address, &namespace)
                .unwrap()
                .worker(&queue)
                .runtime_options(runtime_options_with(meter.clone())),
        )
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let names = meter.names.lock().unwrap().clone();
    assert!(
        names.iter().any(|n| n.contains("poll")),
        "the worker's poll metrics went to our meter: {names:?}"
    );
    loaf.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn runtime_options_are_validated_and_unused_without_workers() {
    // the SDK validates on build; the slice takes only valid options
    assert!(RuntimeOptions::builder()
        .heartbeat_interval(Some(Duration::from_secs(600)))
        .build()
        .is_err());
    // a client-only slice never makes a runtime, so its options are unused
    let meter = Arc::new(RecordingMeter::default());
    let (loaf, _) = Jam::new("t")
        .slice(
            TemporalSlice::connect("localhost:7233", "default")
                .unwrap()
                .runtime_options(runtime_options_with(meter.clone())),
        )
        .load()
        .await
        .unwrap();
    assert!(loaf.get::<TemporalSlice>().is_some());
    assert!(meter.names.lock().unwrap().is_empty());
}

// ----- lazy connect ---------------------------------------------------------------

/// A TCP proxy to `target` on a port picked now but only listened on once
/// [`LateProxy::open`] is called: until then connections are refused, as if
/// Temporal were down.
struct LateProxy {
    addr: std::net::SocketAddr,
    target: String,
}

impl LateProxy {
    async fn reserve(target: &str) -> LateProxy {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        drop(l);
        LateProxy {
            addr,
            target: target.trim_start_matches("http://").to_string(),
        }
    }

    async fn open(&self) -> tokio::task::JoinHandle<()> {
        let listener = tokio::net::TcpListener::bind(self.addr).await.unwrap();
        let target = self.target.clone();
        tokio::spawn(async move {
            while let Ok((mut inbound, _)) = listener.accept().await {
                let target = target.clone();
                tokio::spawn(async move {
                    if let Ok(mut outbound) = tokio::net::TcpStream::connect(target).await {
                        let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                    }
                });
            }
        })
    }
}

async fn eventually(what: &str, mut f: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while !f() {
        assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn quick_retry() -> ConnectRetry {
    ConnectRetry {
        initial_delay: Duration::from_millis(50),
        max_delay: Duration::from_millis(200),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn lazy_connect_starts_while_temporal_is_down_and_shuts_down_cleanly() {
    // nothing listens on port 1
    let queue = "q".to_string();
    let greeter = Arc::new(Greeter::new(&queue));
    let (loaf, _) = Jam::new("t")
        .slice_arc(greeter.clone())
        .slice(
            TemporalSlice::connect("127.0.0.1:1", "default")
                .unwrap()
                .worker(&queue)
                .lazy_connect(quick_retry()),
        )
        .load()
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), loaf.start())
        .await
        .expect("start doesn't wait for Temporal")
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await; // a few attempts
    let temporal = loaf.get::<TemporalSlice>().unwrap();
    let e = temporal.client().unwrap_err();
    assert!(matches!(e, Error::NotReady(_)), "{e}");
    assert!(e.to_string().contains("not connected"), "{e}");
    assert!(matches!(
        TemporalSlice::connection_from_loaf(&loaf),
        Err(Error::NotReady(_))
    ));
    assert!(temporal.running_workers().is_empty());
    assert!(
        greeter.events.lock().unwrap().is_empty(),
        "not connected yet"
    );
    tokio::time::timeout(Duration::from_secs(5), loaf.shutdown())
        .await
        .expect("shutdown stops the background connect")
        .unwrap();
    assert!(temporal.running_workers().is_empty());
}

#[test]
fn connect_retry_backs_off_exponentially_up_to_the_max() {
    let delays: Vec<_> = ConnectRetry::default().delays().take(7).collect();
    let ms: Vec<_> = delays.iter().map(|d| d.as_millis()).collect();
    assert_eq!(ms, [500, 1000, 2000, 4000, 8000, 10000, 10000]);
    // a max below the initial delay doesn't shrink it
    let r = ConnectRetry {
        initial_delay: Duration::from_secs(3),
        max_delay: Duration::from_secs(1),
    };
    assert!(r.delays().take(3).all(|d| d == Duration::from_secs(3)));
}

#[tokio::test(flavor = "multi_thread")]
async fn lazy_connect_connects_once_temporal_comes_up_then_starts_workers() {
    let Some((address, namespace)) = server() else {
        return;
    };
    let proxy = LateProxy::reserve(&address).await;
    let queue = unique("parton-lazy");
    let greeter = Arc::new(Greeter::new(&queue));
    let (loaf, _) = Jam::new("t")
        .slice_arc(greeter.clone())
        .slice(
            TemporalSlice::connect(&proxy.addr.to_string(), &namespace)
                .unwrap()
                .worker(&queue)
                .lazy_connect(quick_retry())
                .shutdown_timeout(Duration::from_secs(20)),
        )
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let temporal = loaf.get::<TemporalSlice>().unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(matches!(temporal.client(), Err(Error::NotReady(_))));
    assert!(temporal.running_workers().is_empty());

    // Temporal comes up
    let proxy_task = proxy.open().await;
    eventually("the workers started", || {
        temporal.running_workers() == std::slice::from_ref(&queue)
    })
    .await;
    eventually("TEMPORAL_WORKERS_STARTED ran", || {
        greeter.events.lock().unwrap().len() == 3
    })
    .await;
    assert_eq!(
        *greeter.events.lock().unwrap(),
        [
            format!("connected:{namespace}"),
            "connection".to_string(),
            format!("workers:{queue}")
        ]
    );

    let client = temporal.client().unwrap();
    let handle = client
        .start_workflow(
            GreetWorkflow::run,
            "Lazy".to_string(),
            WorkflowStartOptions::new(queue.as_str(), unique("wf").as_str()).build(),
        )
        .await
        .unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        handle.get_result(WorkflowGetResultOptions::default()),
    )
    .await
    .expect("workflow finished in time")
    .unwrap();
    assert_eq!(result, "Hello, Lazy!");

    loaf.shutdown().await.unwrap();
    assert!(temporal.running_workers().is_empty());
    assert_eq!(*greeter.workers_at_shutdown.lock().unwrap(), Some(vec![]));
    proxy_task.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn lazy_connect_with_temporal_up_behaves_like_connect() {
    let Some((address, namespace)) = server() else {
        return;
    };
    let queue = unique("parton-lazy-up");
    let (loaf, _) = Jam::new("t")
        .slice(Greeter::new(&queue))
        .slice(
            TemporalSlice::connect(&address, &namespace)
                .unwrap()
                .worker(&queue)
                .lazy_connect(ConnectRetry::default()),
        )
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let temporal = loaf.get::<TemporalSlice>().unwrap();
    eventually("the workers started", || {
        temporal.running_workers() == std::slice::from_ref(&queue)
    })
    .await;
    // restart: connects again in the background, workers start again
    loaf.shutdown().await.unwrap();
    assert!(temporal.running_workers().is_empty());
    loaf.start().await.unwrap();
    eventually("the workers started again", || {
        temporal.running_workers() == std::slice::from_ref(&queue)
    })
    .await;
    loaf.shutdown().await.unwrap();
}

// ----- readiness ------------------------------------------------------------------

#[test]
fn status_ready_explains_why_not() {
    let polling = || BTreeMap::from([("q".to_string(), WorkerState::Polling)]);
    let mut s = TemporalStatus::default();
    assert_eq!(s.ready(None).unwrap_err(), "not connected to Temporal");
    s.last_error = Some("cannot connect to the Temporal frontend".into());
    assert_eq!(
        s.ready(None).unwrap_err(),
        "not connected to Temporal: cannot connect to the Temporal frontend"
    );

    let s = TemporalStatus {
        connected: true,
        last_contact: Some(Instant::now()),
        last_error: None,
        workers: polling(),
    };
    assert_eq!(s.ready(None), Ok(()));
    assert_eq!(s.ready(Some(Duration::from_secs(15))), Ok(()));

    // stale contact only matters with a window
    let stale = TemporalStatus {
        last_contact: Some(Instant::now() - Duration::from_secs(20)),
        last_error: Some("namespace not found".into()),
        ..s.clone()
    };
    assert_eq!(stale.ready(None), Ok(()));
    assert_eq!(
        stale.ready(Some(Duration::from_secs(15))).unwrap_err(),
        "Temporal has not answered for 15s: namespace not found"
    );

    for (state, why) in [
        (WorkerState::Starting, "worker `q` is not polling yet"),
        (WorkerState::Stopped { error: None }, "worker `q` stopped"),
        (
            WorkerState::Stopped {
                error: Some("boom".into()),
            },
            "worker `q` failed: boom",
        ),
    ] {
        let s = TemporalStatus {
            workers: BTreeMap::from([("q".to_string(), state)]),
            ..s.clone()
        };
        assert_eq!(s.ready(None).unwrap_err(), why);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn status_while_temporal_is_down() {
    // eager: the failed connect is recorded
    let (loaf, _) = Jam::new("t")
        .slice(
            TemporalSlice::connect("127.0.0.1:1", "default")
                .unwrap()
                .worker("q"),
        )
        .load()
        .await
        .unwrap();
    let temporal = loaf.get::<TemporalSlice>().unwrap();
    assert!(!temporal.is_ready(), "not ready before start");
    loaf.start().await.unwrap_err();
    let s = temporal.status();
    assert!(!s.connected);
    assert_eq!(
        s.last_error.as_deref(),
        Some("cannot connect to the Temporal frontend")
    );

    // lazy: not ready, workers waiting, and no address in the reason
    let (loaf, _) = Jam::new("t")
        .slice(
            TemporalSlice::connect("127.0.0.1:1", "default")
                .unwrap()
                .worker("q")
                .lazy_connect(quick_retry())
                .health_check(HealthCheck::default()),
        )
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let temporal = loaf.get::<TemporalSlice>().unwrap();
    let mut rx = temporal.subscribe_status();
    tokio::time::timeout(
        Duration::from_secs(5),
        rx.wait_for(|s| s.last_error.is_some()),
    )
    .await
    .expect("a failed attempt is recorded")
    .unwrap();
    let s = temporal.status();
    assert!(!s.connected);
    assert_eq!(
        s.workers,
        BTreeMap::from([("q".to_string(), WorkerState::Starting)])
    );
    let why = temporal.readiness().unwrap_err();
    assert!(why.starts_with("not connected to Temporal"), "{why}");
    assert!(!why.contains("127.0.0.1"), "{why}");
    loaf.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn status_reports_polling_workers_and_recent_contact() {
    let Some((address, namespace)) = server() else {
        return;
    };
    let queue = unique("parton-ready");
    let check = HealthCheck {
        interval: Duration::from_millis(100),
        timeout: Duration::from_secs(3),
        window: Duration::from_secs(5),
    };
    let (loaf, _) = Jam::new("t")
        .slice(Greeter::new(&queue))
        .slice(
            TemporalSlice::connect(&address, &namespace)
                .unwrap()
                .worker(&queue)
                .health_check(check),
        )
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let temporal = loaf.get::<TemporalSlice>().unwrap();
    assert_eq!(temporal.readiness(), Ok(()));
    let s = temporal.status();
    assert!(s.connected);
    assert_eq!(
        s.workers,
        BTreeMap::from([(queue.clone(), WorkerState::Polling)])
    );

    // the health check keeps the contact fresh
    let first = s.last_contact.unwrap();
    let mut rx = temporal.subscribe_status();
    tokio::time::timeout(
        Duration::from_secs(10),
        rx.wait_for(|s| s.last_contact.is_some_and(|t| t > first)),
    )
    .await
    .expect("a health check succeeded")
    .unwrap();
    assert!(temporal.status().last_error.is_none());

    loaf.shutdown().await.unwrap();
    let s = temporal.status();
    assert!(!s.connected);
    assert_eq!(
        s.workers,
        BTreeMap::from([(queue.clone(), WorkerState::Stopped { error: None })])
    );
    assert!(!temporal.is_ready());
}

#[tokio::test(flavor = "multi_thread")]
async fn health_check_reports_a_missing_namespace() {
    let Some((address, _)) = server() else {
        return;
    };
    // connecting doesn't look at the namespace; the health check does
    let check = HealthCheck {
        interval: Duration::from_millis(100),
        timeout: Duration::from_secs(3),
        window: Duration::from_millis(300),
    };
    let (loaf, _) = Jam::new("t")
        .slice(
            TemporalSlice::connect(&address, unique("parton-missing"))
                .unwrap()
                .health_check(check),
        )
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let temporal = loaf.get::<TemporalSlice>().unwrap();
    let mut rx = temporal.subscribe_status();
    tokio::time::timeout(
        Duration::from_secs(10),
        rx.wait_for(|s| s.last_error.is_some()),
    )
    .await
    .expect("the check failed")
    .unwrap();
    assert_eq!(
        temporal.status().last_error.as_deref(),
        Some("namespace not found")
    );
    eventually("the window passed", || !temporal.is_ready()).await;
    assert_eq!(
        temporal.readiness().unwrap_err(),
        "Temporal has not answered for 300ms: namespace not found"
    );
    loaf.shutdown().await.unwrap();
}

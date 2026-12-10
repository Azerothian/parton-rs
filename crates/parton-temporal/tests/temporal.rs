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

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use parton_temporal::{
    RuntimeOptions, TelemetryOptions, TemporalClient, TemporalConnection, TemporalSlice,
    WorkerOptions, TEMPORAL_CONNECTED, TEMPORAL_WORKER, TEMPORAL_WORKERS_STARTED,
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

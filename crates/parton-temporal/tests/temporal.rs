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
    ConnectRetry, HealthCheck, QueueSet, RuntimeOptions, ScheduleSpec, TelemetryOptions,
    TemporalClient, TemporalConnection, TemporalSlice, TemporalStatus, WorkerOptions, WorkerState,
    TEMPORAL_CONNECTED, TEMPORAL_HOLD, TEMPORAL_QUEUES, TEMPORAL_SCHEDULES, TEMPORAL_WORKER,
    TEMPORAL_WORKERS_STARTED,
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
            tokio::time::sleep(Duration::from_millis(400)).await;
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

/// Holds the workers while its flag is set, as `parton-sea-orm` does while
/// a security startup DDL is deferred (`PARTON_DDL_ALLOW_STALE`).
struct Hold {
    held: AtomicBool,
    checks: std::sync::atomic::AtomicUsize,
    checked: Notify,
}

#[slice(name = "hold", depends(TemporalSlice))]
impl Hold {
    #[on(TEMPORAL_HOLD)]
    async fn hold(self: Arc<Self>, mut why: Vec<String>) -> Result<Vec<String>, Error> {
        if self.held.load(Ordering::SeqCst) {
            why.push("held by the test".into());
        }
        self.checks.fetch_add(1, Ordering::SeqCst);
        self.checked.notify_waiters();
        Ok(why)
    }
}

/// A process whose start is held (a security startup DDL deferred) starts
/// but does not poll: no worker runs until nothing holds it, then the
/// workers start and run work.
#[tokio::test(flavor = "multi_thread")]
async fn held_workers_start_only_once_nothing_holds_them() {
    let Some((address, namespace)) = server() else {
        return;
    };
    let queue = unique("parton-held");
    let greeter = Arc::new(Greeter::new(&queue));
    let hold = Arc::new(Hold {
        held: AtomicBool::new(true),
        checks: std::sync::atomic::AtomicUsize::new(0),
        checked: Notify::new(),
    });
    let (loaf, report) = Jam::new("t")
        .slice_arc(greeter.clone())
        .slice_arc(hold.clone())
        .slice(
            TemporalSlice::connect(&address, &namespace)
                .unwrap()
                .worker(&queue)
                .shutdown_timeout(Duration::from_secs(20)),
        )
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    let temporal = loaf.get::<TemporalSlice>().unwrap();
    // Wait for at least two hold checks (initial + background poll) instead of
    // a blind 2.5 s sleep.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while hold.checks.load(Ordering::SeqCst) < 2 {
        assert!(
            std::time::Instant::now() < deadline,
            "hold check never repeated"
        );
        let _ = tokio::time::timeout(Duration::from_millis(500), hold.checked.notified()).await;
    }
    assert!(temporal.running_workers().is_empty(), "polling while held");
    assert!(
        !greeter
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|e| e.starts_with("workers:")),
        "{:?}",
        greeter.events.lock().unwrap()
    );

    hold.held.store(false, Ordering::SeqCst);
    let t = std::time::Instant::now();
    while temporal.running_workers().is_empty() {
        assert!(t.elapsed() < Duration::from_secs(15), "never started");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(temporal.running_workers(), std::slice::from_ref(&queue));
    let client = TemporalSlice::client_from_loaf(&loaf).unwrap();
    let handle = client
        .start_workflow(
            GreetWorkflow::run,
            "Held".to_string(),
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
    assert_eq!(result, "Hello, Held!");
    loaf.shutdown().await.unwrap();
    assert!(temporal.running_workers().is_empty());
}

/// Fails every worker registration (a slice whose worker cannot be built).
struct Broken;

#[slice(name = "broken", depends(TemporalSlice))]
impl Broken {
    #[on(TEMPORAL_WORKER)]
    async fn worker(self: Arc<Self>, _opts: WorkerOptions) -> Result<WorkerOptions, Error> {
        Err(Error::msg("the test's worker cannot be built"))
    }
}

/// Set in the child process of
/// `held_workers_that_fail_to_start_exit_the_process`.
const CHILD_ENV: &str = "PARTON_TEMPORAL_TEST_EXIT_CHILD";

/// Held workers that then fail to start stop the process with exit code 1,
/// as a start that failed to start them would have (a process that polls
/// nothing must not stay up looking healthy). The process is a child: this
/// test binary run again for this test alone.
#[tokio::test(flavor = "multi_thread")]
async fn held_workers_that_fail_to_start_exit_the_process() {
    let Some((address, namespace)) = server() else {
        return;
    };
    if std::env::var(CHILD_ENV).is_ok() {
        let queue = unique("parton-held-broken");
        let hold = Arc::new(Hold {
            held: AtomicBool::new(true),
            checks: std::sync::atomic::AtomicUsize::new(0),
            checked: Notify::new(),
        });
        let (loaf, report) = Jam::new("t")
            .slice_arc(hold.clone())
            .slice(Broken)
            .slice(
                TemporalSlice::connect(&address, &namespace)
                    .unwrap()
                    .worker(&queue)
                    .shutdown_timeout(Duration::from_secs(5)),
            )
            .load()
            .await
            .unwrap();
        assert!(report.failures.is_empty(), "{:?}", report.failures);
        // held: the start succeeds, the workers wait
        loaf.start().await.unwrap();
        println!("child: started, workers held");
        hold.held.store(false, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(60)).await;
        panic!("the process did not exit");
    }
    let exe = std::env::current_exe().unwrap();
    let out = tokio::task::spawn_blocking(move || {
        std::process::Command::new(exe)
            .args([
                "--exact",
                "held_workers_that_fail_to_start_exit_the_process",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CHILD_ENV, "1")
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("child: started, workers held"), "{out:?}");
    assert_eq!(out.status.code(), Some(1), "{out:?}");
}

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

/// A TCP proxy to `upstream` on a port of its own: refuses connections for
/// `closed` (nothing listens), then accepts and drops the first `drop`
/// connections at once (closed before a byte is read), then
/// forwards. Returns its address.
async fn flaky_proxy(upstream: String, closed: Duration, drop: usize) -> String {
    let probe = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = probe.local_addr().unwrap();
    std::mem::drop(probe);
    tokio::spawn(async move {
        tokio::time::sleep(closed).await;
        let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
        let mut dropped = 0;
        loop {
            let Ok((mut inbound, _)) = listener.accept().await else {
                return;
            };
            if dropped < drop {
                dropped += 1;
                std::mem::drop(inbound);
                continue;
            }
            let upstream = upstream.clone();
            tokio::spawn(async move {
                if let Ok(mut out) = tokio::net::TcpStream::connect(&upstream).await {
                    let _ = tokio::io::copy_bidirectional(&mut inbound, &mut out).await;
                }
            });
        }
    });
    addr.to_string()
}

#[tokio::test(flavor = "multi_thread")]
async fn start_retries_a_server_that_refuses_then_drops_connections() {
    let Some((address, namespace)) = server() else {
        return;
    };
    let upstream = address
        .split_once("://")
        .map_or(address.as_str(), |(_, a)| a)
        .trim_end_matches('/')
        .to_string();
    // refused for 300 ms, then the first three connections dropped
    let proxy = flaky_proxy(upstream, Duration::from_millis(300), 3).await;
    let queue = unique("parton-flaky");
    let greeter = Arc::new(Greeter::new(&queue));
    let (loaf, report) = Jam::new("t")
        .slice_arc(greeter.clone())
        .slice(
            TemporalSlice::connect(&proxy, &namespace)
                .unwrap()
                .connect_timeout(Duration::from_secs(30))
                .worker(&queue)
                .shutdown_timeout(Duration::from_secs(20)),
        )
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let t0 = std::time::Instant::now();
    loaf.start().await.unwrap();
    assert!(
        t0.elapsed() >= Duration::from_millis(200),
        "{:?}",
        t0.elapsed()
    );

    // the connection works: a workflow runs through the proxy
    let client = TemporalSlice::client_from_loaf(&loaf).unwrap();
    let handle = client
        .start_workflow(
            GreetWorkflow::run,
            "Flaky".to_string(),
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
    assert_eq!(result, "Hello, Flaky!");
    loaf.shutdown().await.unwrap();
}

// ----- tests without a server -----------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn unreachable_server_fails_start() {
    // nothing listens on port 1: refused on every attempt, retried for the
    // connect timeout, then a clear error
    let temporal = Arc::new(
        TemporalSlice::connect("127.0.0.1:1", "default")
            .unwrap()
            .connect_timeout(Duration::from_millis(400))
            .worker("q"),
    );
    let t0 = std::time::Instant::now();
    let e = sandwich::testing::start_fails(Jam::new("t").slice_arc(temporal.clone())).await;
    let took = t0.elapsed();
    assert!(
        matches!(&e, Error::Handler { slice, event, .. } if slice == "temporal" && *event == "loaf:init"),
        "{e}"
    );
    assert!(
        took >= Duration::from_millis(300) && took < Duration::from_secs(10),
        "{took:?}"
    );
    let msg = format!("{e:?}");
    assert!(
        msg.contains("cannot connect to http://127.0.0.1:1/")
            && msg.contains("still failing after 400ms")
            && msg.contains("PARTON_TEMPORAL_CONNECT_TIMEOUT"),
        "{msg}"
    );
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
    let unused = LateProxy::reserve("127.0.0.1:0").await.addr.to_string();
    let queue = "q".to_string();
    let greeter = Arc::new(Greeter::new(&queue));
    let (loaf, _) = Jam::new("t")
        .slice_arc(greeter.clone())
        .slice(
            TemporalSlice::connect(&unused, "default")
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
    let unused = LateProxy::reserve("127.0.0.1:0").await.addr.to_string();
    // eager: the failed connect is recorded
    let (loaf, _) = Jam::new("t")
        .slice(
            TemporalSlice::connect(&unused, "default")
                .unwrap()
                .connect_timeout(Duration::from_millis(50))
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
            TemporalSlice::connect(&unused, "default")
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
    // the same answer as the slice's readiness check: the app started, but
    // is not ready; Temporal is never a liveness check
    let report = loaf.readiness().await;
    assert!(!report.is_ok(), "{report}");
    let check = report
        .checks
        .iter()
        .find(|c| c.name == parton_temporal::READINESS_CHECK)
        .expect("the temporal readiness check");
    assert!(
        check
            .result
            .as_ref()
            .unwrap_err()
            .starts_with("not connected to Temporal"),
        "{report}"
    );
    assert!(loaf.liveness().await.is_ok());
    loaf.shutdown().await.unwrap();
}

/// The readiness check is declared by default, and left out with
/// `readiness_check(false)`.
#[tokio::test]
async fn the_readiness_check_is_declared_unless_turned_off() {
    use sandwich::Probe;
    let (loaf, _) = Jam::new("t")
        .slice(TemporalSlice::connect("127.0.0.1:1", "default").unwrap())
        .load()
        .await
        .unwrap();
    assert_eq!(loaf.check_names(Probe::Readiness), ["temporal"]);
    assert!(loaf.check_names(Probe::Liveness).is_empty());
    let (loaf, _) = Jam::new("t")
        .slice(
            TemporalSlice::connect("127.0.0.1:1", "default")
                .unwrap()
                .readiness_check(false),
        )
        .load()
        .await
        .unwrap();
    assert!(loaf.check_names(Probe::Readiness).is_empty());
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
    let report = loaf.readiness().await;
    assert!(report.is_ok(), "{report}");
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

// ----- schedules ------------------------------------------------------------------

#[test]
fn a_schedule_spec_builds_create_options() {
    use parton_temporal::client::schedules::{ScheduleAction, ScheduleOverlapPolicy};

    let s = ScheduleSpec::new("nightly", "0 2 * * *", "ReportWorkflow", "reports")
        .input(serde_json::json!({"days": 1}));
    let o = s.create_options().unwrap();
    assert_eq!(o.spec.cron_strings, ["0 2 * * *"]);
    assert!(o.spec.calendars.is_empty() && o.spec.intervals.is_empty());
    assert_eq!(o.overlap_policy, ScheduleOverlapPolicy::Skip);
    assert!(!o.paused && !o.trigger_immediately);
    match o.action {
        ScheduleAction::StartWorkflow {
            workflow_type,
            task_queue,
            workflow_id,
            input,
        } => {
            assert_eq!(workflow_type, "ReportWorkflow");
            assert_eq!(task_queue, "reports");
            assert_eq!(workflow_id, "nightly");
            assert!(input.is_some());
        }
        other => panic!("unexpected action {other:?}"),
    }

    // no input: the workflow starts with no argument
    let o = ScheduleSpec::new("n", "@hourly", "W", "q")
        .create_options()
        .unwrap();
    assert!(matches!(
        o.action,
        ScheduleAction::StartWorkflow { input: None, .. }
    ));

    // a disabled schedule needs only its id
    assert!(ScheduleSpec::removed("old").validate().is_ok());
    assert!(ScheduleSpec::new("n", "", "", "")
        .enabled(false)
        .validate()
        .is_ok());
    assert!(ScheduleSpec::removed("").validate().is_err());

    for bad in [
        ScheduleSpec::new("", "@hourly", "W", "q"),
        ScheduleSpec::new("n", "", "W", "q"),
        ScheduleSpec::new("n", "@hourly", "", "q"),
        ScheduleSpec::new("n", "@hourly", "W", ""),
    ] {
        assert!(bad.create_options().is_err(), "{bad:?}");
    }
}

/// Returns one schedule; the task queue and input change between starts,
/// and it can be turned off.
struct Cron {
    id: String,
    queue: Mutex<String>,
    enabled: Mutex<bool>,
}

#[slice(name = "cron", depends(TemporalSlice))]
impl Cron {
    #[on(TEMPORAL_SCHEDULES)]
    async fn schedules(
        self: Arc<Self>,
        mut s: Vec<ScheduleSpec>,
    ) -> Result<Vec<ScheduleSpec>, Error> {
        let queue = self.queue.lock().unwrap().clone();
        s.push(
            ScheduleSpec::new(&self.id, "0 3 * * *", "GreetWorkflow", &queue)
                .input(serde_json::json!(queue))
                .enabled(*self.enabled.lock().unwrap()),
        );
        Ok(s)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn schedules_are_created_then_updated_on_restart() {
    use parton_temporal::client::schedules::{DeleteScheduleOptions, ScheduleDescriptionAction};
    use parton_temporal::client::RpcOptions;

    let Some((address, namespace)) = server() else {
        return;
    };
    let id = unique("parton-cron");
    let cron = Arc::new(Cron {
        id: id.clone(),
        queue: Mutex::new("queue-a".into()),
        enabled: Mutex::new(true),
    });
    let (loaf, report) = Jam::new("t")
        .slice(TemporalSlice::connect(&address, &namespace).unwrap())
        .slice_arc(cron.clone())
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();

    let client = TemporalSlice::client_from_loaf(&loaf).unwrap();
    let handle = client.get_schedule_handle(id.as_str());
    let check = |queue: &'static str| {
        let handle = handle.clone();
        async move {
            let d = handle.describe(RpcOptions::default()).await.unwrap();
            let policies = d.raw().schedule.as_ref().unwrap().policies.as_ref();
            assert_eq!(policies.map(|p| p.overlap_policy), Some(1), "skip");
            let ScheduleDescriptionAction::StartWorkflow(a) = d.action() else {
                panic!("not a start-workflow action");
            };
            assert_eq!(a.workflow_type(), "GreetWorkflow");
            assert_eq!(a.task_queue(), queue);
            assert_eq!(a.workflow_id(), handle.schedule_id());
            let input: serde_json::Value = a.args().await.unwrap().expect("an input");
            assert_eq!(input, serde_json::json!(queue));
        }
    };
    check("queue-a").await;

    // a restart with a changed spec updates the existing schedule
    loaf.shutdown().await.unwrap();
    *cron.queue.lock().unwrap() = "queue-b".into();
    loaf.start().await.unwrap();
    check("queue-b").await;

    // turned off in config: the next start deletes it, and a start after
    // that (nothing to delete) is fine too
    loaf.shutdown().await.unwrap();
    *cron.enabled.lock().unwrap() = false;
    loaf.start().await.unwrap();
    let gone = handle.describe(RpcOptions::default()).await;
    assert!(gone.is_err(), "the disabled schedule is deleted");
    loaf.shutdown().await.unwrap();
    loaf.start().await.unwrap();
    assert!(handle.describe(RpcOptions::default()).await.is_err());

    // back on: created again
    loaf.shutdown().await.unwrap();
    *cron.enabled.lock().unwrap() = true;
    loaf.start().await.unwrap();
    check("queue-b").await;

    handle
        .delete(DeleteScheduleOptions::default())
        .await
        .unwrap();
    loaf.shutdown().await.unwrap();
}

// ----- a workflow queue and activity queues -------------------------------------

/// A workflow on the workflow queue whose activity runs on another queue.
#[workflow]
pub struct SplitWorkflow {
    input: (String, String),
}

#[workflow_methods]
impl SplitWorkflow {
    #[init]
    fn new(_ctx: &WorkflowContextView, input: (String, String)) -> Self {
        Self { input }
    }

    #[run]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<String> {
        let (queue, name) = ctx.state(|s| s.input.clone());
        let mut o = ActivityOptions::start_to_close_timeout(Duration::from_secs(20));
        o.task_queue = Some(queue);
        Ok(ctx.execute_activity(EchoActivities::echo, name, o).await?)
    }
}

pub struct EchoActivities;

#[activities]
impl EchoActivities {
    #[activity]
    pub async fn echo(
        self: Arc<Self>,
        _ctx: ActivityContext,
        name: String,
    ) -> Result<String, ActivityError> {
        Ok(format!("echo {name}"))
    }
}

/// Serves `SplitWorkflow` on the workflow queue and its activity on its
/// activity queues (adding them to `TEMPORAL_QUEUES`), as parton's slices
/// do.
struct Split {
    activity_queues: Vec<String>,
}

#[slice(name = "split", depends(TemporalSlice))]
impl Split {
    #[on(TEMPORAL_QUEUES)]
    async fn queues(self: Arc<Self>, mut q: Vec<String>) -> Result<Vec<String>, Error> {
        q.extend(self.activity_queues.iter().cloned());
        Ok(q)
    }

    #[on(TEMPORAL_WORKER)]
    async fn worker(
        self: Arc<Self>,
        loaf: Loaf,
        mut opts: WorkerOptions,
    ) -> Result<WorkerOptions, Error> {
        if opts.task_queue == parton_temporal::workflow_queue(&loaf) {
            opts.register_workflow::<SplitWorkflow>().handler_err()?;
        }
        if self.activity_queues.contains(&opts.task_queue) {
            opts.register_activities(EchoActivities);
        }
        Ok(opts)
    }
}

async fn split_process(
    address: &str,
    namespace: &str,
    wf: &str,
    activity_queues: Vec<String>,
    poll: QueueSet,
) -> Loaf {
    let (loaf, report) = Jam::new("t")
        .slice(Split { activity_queues })
        .slice(
            TemporalSlice::connect(address, namespace)
                .unwrap()
                .workflow_queue(wf)
                .poll(poll)
                .shutdown_timeout(Duration::from_secs(20)),
        )
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    loaf
}

/// A process that polls a subset of the queues polls only those: a
/// workflow it runs waits for its activity until a process polling the
/// activity's queue starts, which then runs it there.
#[tokio::test(flavor = "multi_thread")]
async fn a_process_polls_only_its_subset_of_queues() {
    let Some((address, namespace)) = server() else {
        return;
    };
    let wf = unique("parton-wf");
    let act = format!("{wf}.echo");
    // the workflow queue only
    let a = split_process(
        &address,
        &namespace,
        &wf,
        vec![act.clone()],
        QueueSet::Only(vec![wf.clone()]),
    )
    .await;
    let ta = a.get::<TemporalSlice>().unwrap();
    assert_eq!(ta.running_workers(), std::slice::from_ref(&wf));
    let client = TemporalSlice::client_from_loaf(&a).unwrap();
    let id = unique("split");
    let handle = client
        .start_workflow(
            SplitWorkflow::run,
            (act.clone(), "x".to_string()),
            WorkflowStartOptions::new(wf.as_str(), id.as_str()).build(),
        )
        .await
        .unwrap();
    // no one polls the activity's queue: the workflow waits
    assert!(
        tokio::time::timeout(
            Duration::from_secs(1),
            handle.get_result(WorkflowGetResultOptions::default())
        )
        .await
        .is_err(),
        "the activity ran without a worker for its queue"
    );
    // a process for the activity's queue only (`PARTON_TEMPORAL_QUEUES` form)
    let b = split_process(
        &address,
        &namespace,
        &wf,
        vec![act.clone()],
        QueueSet::parse(&format!("{wf}.*")),
    )
    .await;
    let tb = b.get::<TemporalSlice>().unwrap();
    assert_eq!(tb.running_workers(), std::slice::from_ref(&act));
    let out = tokio::time::timeout(
        Duration::from_secs(30),
        handle.get_result(WorkflowGetResultOptions::default()),
    )
    .await
    .expect("the workflow finished once its activity's queue was polled")
    .unwrap();
    assert_eq!(out, "echo x");
    b.shutdown().await.unwrap();
    a.shutdown().await.unwrap();
}

// ----- runtime retries, poll tracking, the default health check ---------------------

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_runtime_build_shows_in_status_and_is_retried_with_the_same_builder() {
    let Some((address, namespace)) = server() else {
        return;
    };
    let queue = unique("parton-rt-retry");
    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let a = attempts.clone();
    let (loaf, _) = Jam::new("t")
        .slice(Greeter::new(&queue))
        .slice(
            TemporalSlice::connect(&address, &namespace)
                .unwrap()
                .worker(&queue)
                .runtime_options_with(move || {
                    // the first attempt fails (an invalid heartbeat interval),
                    // the next ones build valid options
                    let interval = if a.fetch_add(1, Ordering::SeqCst) == 0 {
                        Duration::from_secs(600)
                    } else {
                        Duration::from_secs(30)
                    };
                    RuntimeOptions::builder()
                        .heartbeat_interval(Some(interval))
                        .build()
                }),
        )
        .load()
        .await
        .unwrap();
    let e = loaf.start().await.unwrap_err();
    assert!(e.to_string().contains("runtime's options"), "{e}");
    let temporal = loaf.get::<TemporalSlice>().unwrap();
    let Some(WorkerState::Stopped { error: Some(why) }) =
        temporal.status().workers.get(&queue).cloned()
    else {
        panic!("{:?}", temporal.status());
    };
    assert!(why.contains("heartbeat_interval"), "{why}");
    assert!(temporal
        .readiness()
        .unwrap_err()
        .contains("heartbeat_interval"));

    // a restart builds the options again; no silent fallback to the defaults
    loaf.shutdown().await.unwrap();
    loaf.start().await.unwrap();
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(
        temporal.status().workers.get(&queue),
        Some(&WorkerState::Polling)
    );
    loaf.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn track_polls_counts_the_workers_polls_in_readiness() {
    let Some((address, namespace)) = server() else {
        return;
    };
    let queue = unique("parton-polls");
    let (loaf, _) = Jam::new("t")
        .slice(Greeter::new(&queue))
        .slice(
            TemporalSlice::connect(&address, &namespace)
                .unwrap()
                .worker(&queue)
                .track_polls(Duration::from_secs(60)),
        )
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let temporal = loaf.get::<TemporalSlice>().unwrap();
    let polls = temporal.poll_tracker();
    assert!(
        polls.is_wired(),
        "the default runtime uses the slice's poll meter"
    );
    eventually("a poll is in flight", || polls.polls_in_flight() > 0).await;
    assert_eq!(temporal.readiness(), Ok(()));

    // a poll finishes when a task arrives
    let client = temporal.client().unwrap();
    let handle = client
        .start_workflow(
            GreetWorkflow::run,
            "Polly".to_string(),
            WorkflowStartOptions::new(queue.as_str(), unique("wf").as_str()).build(),
        )
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(30),
        handle.get_result(WorkflowGetResultOptions::default()),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(polls.polls_finished() > 0);
    assert!(polls.last_poll().is_some());
    loaf.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn track_polls_with_custom_runtime_options_needs_the_poll_meter() {
    let Some((address, namespace)) = server() else {
        return;
    };
    // options without the slice's meter: readiness says so
    let queue = unique("parton-polls-unwired");
    let meter = Arc::new(RecordingMeter::default());
    let (loaf, _) = Jam::new("t")
        .slice(Greeter::new(&queue))
        .slice(
            TemporalSlice::connect(&address, &namespace)
                .unwrap()
                .worker(&queue)
                .track_polls(Duration::from_secs(60))
                .runtime_options(runtime_options_with(meter.clone())),
        )
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let temporal = loaf.get::<TemporalSlice>().unwrap();
    let why = temporal.readiness().unwrap_err();
    assert!(why.contains("poll_meter"), "{why}");
    loaf.shutdown().await.unwrap();

    // with poll_meter wrapping the app's meter: both see the metrics
    let queue = unique("parton-polls-wired");
    let meter = Arc::new(RecordingMeter::default());
    let slice = TemporalSlice::connect(&address, &namespace)
        .unwrap()
        .worker(&queue)
        .track_polls(Duration::from_secs(60));
    let poll_meter = slice.poll_meter(Some(meter.clone() as Arc<dyn CoreMeter>));
    let slice = slice.runtime_options_with(move || {
        RuntimeOptions::builder()
            .telemetry_options(
                TelemetryOptions::builder()
                    .metrics(poll_meter.clone())
                    .build(),
            )
            .build()
    });
    let (loaf, _) = Jam::new("t")
        .slice(Greeter::new(&queue))
        .slice(slice)
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let temporal = loaf.get::<TemporalSlice>().unwrap();
    let polls = temporal.poll_tracker();
    eventually("a poll is in flight", || polls.polls_in_flight() > 0).await;
    assert_eq!(temporal.readiness(), Ok(()));
    assert!(meter
        .names
        .lock()
        .unwrap()
        .iter()
        .any(|n| n.contains("poll")));
    loaf.shutdown().await.unwrap();
}

#[test]
fn the_health_check_is_on_by_default_with_lazy_connect() {
    let s = || TemporalSlice::connect("localhost:7233", "default").unwrap();
    assert_eq!(s().health_check_value(), None);
    assert_eq!(
        s().lazy_connect(ConnectRetry::default())
            .health_check_value(),
        Some(HealthCheck::default())
    );
    assert_eq!(
        s().lazy_connect(ConnectRetry::default())
            .no_health_check()
            .health_check_value(),
        None
    );
    let custom = HealthCheck {
        window: Duration::from_secs(60),
        ..HealthCheck::default()
    };
    assert_eq!(
        s().health_check(custom)
            .lazy_connect(ConnectRetry::default())
            .health_check_value(),
        Some(custom)
    );
    assert_eq!(s().health_check(custom).health_check_value(), Some(custom));
}

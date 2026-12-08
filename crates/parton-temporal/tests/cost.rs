//! What many queues cost one process: its own test binary (so no other
//! test's clients or threads are counted). Needs `TEMPORAL_ADDRESS` /
//! `TEMPORAL_NAMESPACE`; skipped without them.

use std::sync::Arc;
use std::time::Duration;

use parton_temporal::{QueueSet, TemporalSlice, WorkerOptions, TEMPORAL_QUEUES, TEMPORAL_WORKER};
use sandwich::{slice, Error, Jam, Loaf, ResultExt};
use temporalio_client::{WorkflowGetResultOptions, WorkflowStartOptions};
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::activities::{ActivityContext, ActivityError};
use temporalio_sdk::{ActivityOptions, WorkflowContext, WorkflowContextView, WorkflowResult};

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

fn unique(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{prefix}-{nanos:x}")
}

fn threads() -> Option<usize> {
    std::fs::read_to_string("/proc/self/status")
        .ok()?
        .lines()
        .find_map(|l| l.strip_prefix("Threads:").map(|n| n.trim().parse().ok()))?
}

/// The cost of many queues: one client connection and one worker thread
/// for any number of workers (here a workflow queue and 20 activity
/// queues, as a parton app with ~15 models and its functions has).
#[tokio::test(flavor = "multi_thread")]
async fn many_queues_share_one_thread_and_one_connection() {
    let Ok(address) = std::env::var("TEMPORAL_ADDRESS") else {
        eprintln!("skipped: set TEMPORAL_ADDRESS (and TEMPORAL_NAMESPACE) to run");
        return;
    };
    let namespace = std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into());
    let wf = unique("parton-many");
    let queues: Vec<String> = (0..20).map(|i| format!("{wf}.q{i}")).collect();
    let before = threads();
    let (loaf, report) = Jam::new("t")
        .slice(Split {
            activity_queues: queues.clone(),
        })
        .slice(
            TemporalSlice::connect(&address, &namespace)
                .unwrap()
                .workflow_queue(&wf)
                .poll(QueueSet::All)
                // `COST_WORKER_THREADS=21`: a thread per worker, to compare
                .worker_threads(
                    std::env::var("COST_WORKER_THREADS")
                        .ok()
                        .and_then(|n| n.parse().ok())
                        .unwrap_or(1),
                ),
        )
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    let t = loaf.get::<TemporalSlice>().unwrap();
    assert_eq!(t.running_workers().len(), 21);
    let per_worker = std::env::var("COST_WORKER_THREADS").is_ok();
    if !per_worker {
        assert_eq!(t.running_threads(), 1);
    }
    let after = threads();
    let connections = temporal_connections(&address);
    eprintln!(
        "cost: 21 workers: worker threads {}, OS threads {before:?} -> {after:?}, connections to Temporal {connections:?}",
        t.running_threads()
    );
    if let Some(n) = connections {
        assert_eq!(n, 1, "one client connection for every worker");
    }
    // they work: one workflow through each of three activity queues
    let client = TemporalSlice::client_from_loaf(&loaf).unwrap();
    for q in &queues[..3] {
        let h = client
            .start_workflow(
                SplitWorkflow::run,
                (q.clone(), q.clone()),
                WorkflowStartOptions::new(wf.as_str(), unique("many").as_str()).build(),
            )
            .await
            .unwrap();
        let out = tokio::time::timeout(
            Duration::from_secs(30),
            h.get_result(WorkflowGetResultOptions::default()),
        )
        .await
        .expect("finished")
        .unwrap();
        assert_eq!(out, format!("echo {q}"));
    }
    loaf.shutdown().await.unwrap();
    assert!(t.running_workers().is_empty());
}

/// This process's TCP connections to `address`'s port (Linux; `None`
/// elsewhere): its sockets (`/proc/self/fd`) found in `/proc/net/tcp*`.
fn temporal_connections(address: &str) -> Option<usize> {
    let port: u16 = address.rsplit(':').next()?.parse().ok()?;
    let mut inodes = std::collections::HashSet::new();
    for e in std::fs::read_dir("/proc/self/fd").ok()?.flatten() {
        if let Ok(l) = std::fs::read_link(e.path()) {
            if let Some(i) = l
                .to_str()
                .and_then(|s| s.strip_prefix("socket:["))
                .and_then(|s| s.strip_suffix(']'))
            {
                inodes.insert(i.to_string());
            }
        }
    }
    let mut n = 0;
    for f in ["/proc/net/tcp", "/proc/net/tcp6"] {
        let Ok(text) = std::fs::read_to_string(f) else {
            continue;
        };
        for line in text.lines().skip(1) {
            let cols: Vec<&str> = line.split_whitespace().collect();
            if cols.len() < 10 {
                continue;
            }
            let remote_port = cols[2]
                .rsplit(':')
                .next()
                .and_then(|p| u16::from_str_radix(p, 16).ok());
            // 01: established
            if remote_port == Some(port) && cols[3] == "01" && inodes.contains(cols[9]) {
                n += 1;
            }
        }
    }
    Some(n)
}

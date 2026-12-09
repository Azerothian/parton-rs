//! The replay helper (`replay` feature): committed histories replay
//! offline, and a workflow that changed its commands fails the replay.
//!
//! `tests/histories/steps-two-activities.json` was recorded by
//! `records_the_steps_history`, which runs only with `TEMPORAL_ADDRESS`
//! (and `TEMPORAL_NAMESPACE`) and `PARTON_RECORD_HISTORIES` set.

use std::sync::Arc;
use std::time::Duration;

use parton_temporal::replay::{record_from_env, Replay};
use parton_temporal::{TemporalSlice, WorkerOptions, WorkflowRegistry, TEMPORAL_WORKER};
use sandwich::{slice, Error, Jam, ResultExt};
use temporalio_client::{WorkflowGetResultOptions, WorkflowStartOptions};
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::activities::{ActivityContext, ActivityError};
use temporalio_sdk::{ActivityOptions, WorkflowContext, WorkflowContextView, WorkflowResult};

const HISTORIES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/histories");

fn opts() -> ActivityOptions {
    ActivityOptions::start_to_close_timeout(Duration::from_secs(20))
}

/// `steps`: activity `one`, then activity `two`.
#[workflow]
pub struct StepsWorkflow {
    name: String,
}

#[workflow_methods]
impl StepsWorkflow {
    #[init]
    fn new(_ctx: &WorkflowContextView, name: String) -> Self {
        Self { name }
    }

    #[run(name = "steps")]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<String> {
        let name = ctx.state(|s| s.name.clone());
        let a = ctx
            .execute_activity(Steps::one, name.clone(), opts())
            .await?;
        let b = ctx.execute_activity(Steps::two, name, opts()).await?;
        Ok(format!("{a} {b}"))
    }
}

/// The same `steps`, deployed with its activities swapped: runs in flight
/// can't continue on it.
#[workflow]
pub struct StepsReordered {
    name: String,
}

#[workflow_methods]
impl StepsReordered {
    #[init]
    fn new(_ctx: &WorkflowContextView, name: String) -> Self {
        Self { name }
    }

    #[run(name = "steps")]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<String> {
        let name = ctx.state(|s| s.name.clone());
        let b = ctx
            .execute_activity(Steps::two, name.clone(), opts())
            .await?;
        let a = ctx.execute_activity(Steps::one, name, opts()).await?;
        Ok(format!("{a} {b}"))
    }
}

/// Another workflow, never recorded.
#[workflow]
#[derive(Default)]
pub struct OtherWorkflow;

#[workflow_methods]
impl OtherWorkflow {
    #[run(name = "other")]
    pub async fn run(_ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        Ok(())
    }
}

pub struct Steps;

#[activities]
impl Steps {
    #[activity]
    pub async fn one(
        self: Arc<Self>,
        _ctx: ActivityContext,
        name: String,
    ) -> Result<String, ActivityError> {
        Ok(format!("one:{name}"))
    }

    #[activity]
    pub async fn two(
        self: Arc<Self>,
        _ctx: ActivityContext,
        name: String,
    ) -> Result<String, ActivityError> {
        Ok(format!("two:{name}"))
    }
}

fn register_steps<R: WorkflowRegistry>(
    r: &mut R,
) -> Result<(), temporalio_sdk::WorkflowRegistrationError> {
    r.workflow::<StepsWorkflow>()?;
    Ok(())
}

// ----- offline ------------------------------------------------------------------

#[test]
fn committed_histories_replay() {
    let n = Replay::new(HISTORIES)
        .register(register_steps)
        .run()
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(n, 1);
}

#[test]
fn reordered_activities_fail_the_replay() {
    let e = Replay::new(HISTORIES)
        .register(|r| r.workflow::<StepsReordered>().map(|_| ()))
        .run()
        .unwrap_err();
    assert_eq!(e.0.len(), 1, "{e}");
    assert!(e.0[0].starts_with("steps-two-activities.json: "), "{e}");
    assert!(e.0[0].contains("nondeterministic"), "{e}");
}

#[test]
fn a_registered_workflow_without_a_history_fails() {
    let e = Replay::new(HISTORIES)
        .register(|r| {
            register_steps(r)?;
            r.workflow::<OtherWorkflow>()?;
            Ok(())
        })
        .run()
        .unwrap_err();
    assert_eq!(e.0.len(), 1, "{e}");
    assert!(e.0[0].starts_with("`other` has no history"), "{e}");
}

#[test]
fn a_history_of_an_unregistered_workflow_fails() {
    let e = Replay::new(HISTORIES)
        .register(|r| r.workflow::<OtherWorkflow>().map(|_| ()))
        .run()
        .unwrap_err();
    assert!(
        e.0.iter()
            .any(|p| p == "steps-two-activities.json: workflow `steps` is not registered"),
        "{e}"
    );
}

#[test]
fn the_replayer_must_register_what_the_slice_registers() {
    let mut worker = WorkerOptions::new("q").build();
    register_steps(&mut worker).unwrap();
    worker.workflow::<OtherWorkflow>().unwrap();
    let e = Replay::new(HISTORIES)
        .register(register_steps)
        .expect_types_of(&worker)
        .run()
        .unwrap_err();
    assert_eq!(
        e.0,
        ["`other` is registered by the slice but not on the replayer"],
        "{e}"
    );
}

#[test]
fn recording_refuses_without_an_explicit_namespace() {
    use parton_temporal::replay::recording_dir;
    let dir = || Some("/tmp/h".to_string());
    // not recording: nothing to check
    assert_eq!(recording_dir(None, None, "default"), Ok(None));
    assert_eq!(
        recording_dir(Some(String::new()), None, "default"),
        Ok(None)
    );
    // recording without TEMPORAL_NAMESPACE (the client fell back to
    // `default`), or with an empty one: refused
    let e = recording_dir(dir(), None, "default").unwrap_err();
    assert!(e.0[0].contains("explicit TEMPORAL_NAMESPACE"), "{e}");
    assert!(recording_dir(dir(), Some(String::new()), "default").is_err());
    // a namespace other than the client's: refused
    let e = recording_dir(dir(), Some("run-1".into()), "default").unwrap_err();
    assert!(e.0[0].contains("is not the client's namespace"), "{e}");
    assert_eq!(
        recording_dir(dir(), Some("run-1".into()), "run-1"),
        Ok(Some("/tmp/h".into()))
    );
}

#[test]
fn recording_lists_only_the_tests_own_task_queues() {
    use parton_temporal::replay::record_query;
    assert!(record_query(&[]).is_err());
    assert!(record_query(&[""]).is_err());
    assert!(record_query(&["q' OR TaskQueue != '"]).is_err());
    assert_eq!(
        record_query(&["a", "b"]).unwrap(),
        "ExecutionStatus != 'Running' AND (TaskQueue = 'a' OR TaskQueue = 'b')"
    );
}

// ----- recording (server) --------------------------------------------------------

struct Stepper {
    queue: String,
}

#[slice(name = "stepper", depends(TemporalSlice))]
impl Stepper {
    #[on(TEMPORAL_WORKER)]
    async fn worker(self: Arc<Self>, mut opts: WorkerOptions) -> Result<WorkerOptions, Error> {
        if opts.task_queue == self.queue {
            register_steps(&mut opts).handler_err()?;
            opts.register_activities(Steps);
        }
        Ok(opts)
    }
}

/// Runs `steps` on a server and writes its history with
/// [`record_from_env`]; rename the file to `steps-two-activities.json`.
#[tokio::test(flavor = "multi_thread")]
async fn records_the_steps_history() {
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
    let queue = "parton-replay-steps".to_string();
    let (loaf, report) = Jam::new("t")
        .slice(Stepper {
            queue: queue.clone(),
        })
        .slice(
            TemporalSlice::connect(&address, &namespace)
                .unwrap()
                .worker(&queue),
        )
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    let client = TemporalSlice::client_from_loaf(&loaf).unwrap();
    let handle = client
        .start_workflow(
            StepsWorkflow::run,
            "ziggy".to_string(),
            WorkflowStartOptions::new(queue.as_str(), "steps-two-activities").build(),
        )
        .await
        .unwrap();
    let out = tokio::time::timeout(
        Duration::from_secs(30),
        handle.get_result(WorkflowGetResultOptions::default()),
    )
    .await
    .expect("workflow finished in time")
    .unwrap();
    assert_eq!(out, "one:ziggy two:ziggy");
    let written = record_from_env(&client, &[&queue]).await.unwrap();
    eprintln!("recorded {written:?}");
    loaf.shutdown().await.unwrap();
}

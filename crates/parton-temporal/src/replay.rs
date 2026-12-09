//! Replay (determinism) tests: prove a deploy doesn't break workflows
//! already running.
//!
//! A workflow's code must replay every history it wrote. A change that
//! schedules a different command at the same point (another activity, a
//! reordered call, a new timer) breaks every run in flight on the next
//! deploy. Each crate that registers workflows commits one history per
//! workflow and main branch (`tests/histories/<workflow>-<case>.json`) and
//! replays them offline in a plain `cargo test`, no server needed:
//!
//! ```ignore
//! #[test]
//! fn histories_replay() {
//!     parton_temporal::replay::Replay::new(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/histories"))
//!         .register(|r| my_crate::register_workflows(r))
//!         .run()
//!         .unwrap();
//! }
//! ```
//!
//! [`Replay::run`] fails when a history does not replay (non-determinism or
//! a workflow task failure), when a registered workflow has no history, and
//! when a history's workflow is not registered. Register through the same
//! function the slice's [`crate::TEMPORAL_WORKER`] handler uses (generic
//! over [`crate::WorkflowRegistry`]), or, for a registration you don't
//! own, list the types and pin them to it with [`Replay::expect_types_of`].
//!
//! Histories are recorded from a live server with
//! `PARTON_RECORD_HISTORIES=<dir>` (see [`record_from_env`]); regenerate
//! them only for a deliberate, incompatible change.

use std::collections::BTreeSet;
use std::fmt;
use std::path::{Path, PathBuf};

use futures::StreamExt;
use temporalio_client::{
    Client, NamespacedClient, UntypedWorkflow, WorkflowFetchHistoryOptions, WorkflowHistory,
    WorkflowListOptions,
};
use temporalio_common::protos::temporal::api::history::v1::{history_event::Attributes, History};
use temporalio_sdk::workflow_replayer::{WorkflowReplayer, WorkflowReplayerOptions};
use temporalio_sdk::{WorkerOptions, WorkflowDefinitions, WorkflowRegistrationError};

/// The env var naming the directory [`record_from_env`] writes histories to.
pub const RECORD_ENV: &str = "PARTON_RECORD_HISTORIES";

/// Why a replay check failed. Its message lists every problem.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayError(pub Vec<String>);

impl fmt::Display for ReplayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "replay failed:")?;
        for p in &self.0 {
            write!(f, "\n  - {p}")?;
        }
        Ok(())
    }
}

impl std::error::Error for ReplayError {}

fn err(msg: impl Into<String>) -> ReplayError {
    ReplayError(vec![msg.into()])
}

/// The workflow type names in a set of definitions.
pub fn workflow_types(defs: &WorkflowDefinitions) -> BTreeSet<String> {
    defs.workflow_definitions()
        .map(|d| d.workflow_type.clone())
        .collect()
}

/// Replays the committed histories in one directory against the workflows
/// registered on it. Run it from a plain `#[test]` (not inside a Tokio
/// runtime): it drives the `!Send` replay worker on a runtime of its own.
pub struct Replay {
    dir: PathBuf,
    opts: WorkflowReplayerOptions,
    registration: Result<(), String>,
    expected: Option<BTreeSet<String>>,
}

impl Replay {
    /// Histories are every `*.json` file in `dir`.
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            opts: WorkflowReplayerOptions::new().build(),
            registration: Ok(()),
            expected: None,
        }
    }

    /// Register workflows on the replayer, the way the slice registers them
    /// on its worker.
    pub fn register(
        mut self,
        f: impl FnOnce(&mut WorkflowReplayerOptions) -> Result<(), WorkflowRegistrationError>,
    ) -> Self {
        if self.registration.is_ok() {
            self.registration = f(&mut self.opts).map_err(|e| format!("registration: {e}"));
        }
        self
    }

    /// Require the replayer's workflows to be exactly those registered on
    /// `worker` (the slice's own registration): a workflow added to the
    /// slice and not to the replay test fails it.
    pub fn expect_types_of(mut self, worker: &WorkerOptions) -> Self {
        self.expected = Some(workflow_types(&worker.workflows()));
        self
    }

    /// Replay every history; `Ok` with the number replayed.
    pub fn run(self) -> Result<usize, ReplayError> {
        self.registration.clone().map_err(err)?;
        let registered = workflow_types(&self.opts.workflows());
        let mut problems = Vec::new();
        if let Some(expected) = &self.expected {
            for t in expected.difference(&registered) {
                problems.push(format!(
                    "`{t}` is registered by the slice but not on the replayer"
                ));
            }
            for t in registered.difference(expected) {
                problems.push(format!(
                    "`{t}` is registered on the replayer but not by the slice"
                ));
            }
        }

        let files = history_files(&self.dir)?;
        let mut histories = Vec::with_capacity(files.len());
        let mut covered = BTreeSet::new();
        for path in &files {
            let name = path
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .to_string();
            let bytes = std::fs::read(path).map_err(|e| err(format!("{name}: {e}")))?;
            let history: History = match serde_json::from_slice(&bytes) {
                Ok(h) => h,
                Err(e) => {
                    problems.push(format!("{name}: not a history: {e}"));
                    continue;
                }
            };
            let Some(wf_type) = workflow_type(&history) else {
                problems.push(format!(
                    "{name}: does not start with WorkflowExecutionStarted"
                ));
                continue;
            };
            if !registered.contains(&wf_type) {
                problems.push(format!("{name}: workflow `{wf_type}` is not registered"));
                continue;
            }
            covered.insert(wf_type);
            histories.push((name, WorkflowHistory::from(history)));
        }
        for t in registered.difference(&covered) {
            problems.push(format!(
                "`{t}` has no history in {} (record one with {RECORD_ENV})",
                self.dir.display()
            ));
        }
        if !problems.is_empty() {
            return Err(ReplayError(problems));
        }

        let replayer = WorkflowReplayer::new(self.opts).map_err(|e| err(e.to_string()))?;
        let (names, histories): (Vec<_>, Vec<_>) = histories.into_iter().unzip();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| err(format!("runtime: {e}")))?;
        let local = tokio::task::LocalSet::new();
        let results = rt
            .block_on(local.run_until(replayer.replay_workflows(histories)))
            .map_err(|e| err(e.to_string()))?;
        for (name, result) in names.iter().zip(&results) {
            if let Some(failure) = &result.replay_failure {
                problems.push(format!("{name}: {failure}"));
            }
        }
        if !problems.is_empty() {
            return Err(ReplayError(problems));
        }
        Ok(results.len())
    }
}

fn history_files(dir: &Path) -> Result<Vec<PathBuf>, ReplayError> {
    let rd = std::fs::read_dir(dir).map_err(|e| err(format!("{}: {e}", dir.display())))?;
    let mut files: Vec<PathBuf> = rd
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "json"))
        .collect();
    files.sort();
    Ok(files)
}

fn workflow_type(history: &History) -> Option<String> {
    match history.events.first()?.attributes.as_ref()? {
        Attributes::WorkflowExecutionStartedEventAttributes(a) => {
            a.workflow_type.as_ref().map(|t| t.name.clone())
        }
        _ => None,
    }
}

/// With `PARTON_RECORD_HISTORIES=<dir>` set, write the history of every
/// closed workflow that ran on one of `task_queues` to
/// `<dir>/<workflowType>-<workflowId>.json`; without it, do nothing. Call
/// it at the end of a stack test, with the test's own workflow queue(s),
/// then pick and rename the cases worth keeping (`<workflow>-<case>.json`).
///
/// Refused (an error, nothing written) unless `TEMPORAL_NAMESPACE` names
/// the client's namespace explicitly (a namespace of the test run's own,
/// never a fallback such as `default` on a shared server), and without a
/// task queue: other projects' histories must never land in
/// `tests/histories`.
pub async fn record_from_env(
    client: &Client,
    task_queues: &[&str],
) -> Result<Vec<PathBuf>, ReplayError> {
    let Some(dir) = recording_dir(
        std::env::var(RECORD_ENV).ok(),
        std::env::var("TEMPORAL_NAMESPACE").ok(),
        client.namespace().as_str(),
    )?
    else {
        return Ok(Vec::new());
    };
    record(client, &dir, task_queues).await
}

/// [`record_from_env`]'s checks: `Ok(None)` when not recording
/// (`record` unset or empty); the directory when `namespace` (the
/// `TEMPORAL_NAMESPACE` value) is set and is the client's
/// `client_namespace`; otherwise refused.
pub fn recording_dir(
    record: Option<String>,
    namespace: Option<String>,
    client_namespace: &str,
) -> Result<Option<PathBuf>, ReplayError> {
    let Some(dir) = record.filter(|d| !d.is_empty()) else {
        return Ok(None);
    };
    match namespace.filter(|n| !n.is_empty()) {
        None => Err(err(format!(
            "{RECORD_ENV} needs an explicit TEMPORAL_NAMESPACE (a namespace of the run's own)"
        ))),
        Some(ns) if ns != client_namespace => Err(err(format!(
            "{RECORD_ENV}: TEMPORAL_NAMESPACE `{ns}` is not the client's namespace `{client_namespace}`"
        ))),
        Some(_) => Ok(Some(PathBuf::from(dir))),
    }
}

/// The visibility query for the closed workflows on `task_queues`; refused
/// without a queue, or with one that could break out of the quotes.
pub fn record_query(task_queues: &[&str]) -> Result<String, ReplayError> {
    if task_queues.is_empty() {
        return Err(err("recording needs the test's task queue(s)"));
    }
    let mut ors = Vec::new();
    for q in task_queues {
        if q.is_empty() || q.contains(['\'', '"', '\\']) {
            return Err(err(format!("not a recordable task queue: `{q}`")));
        }
        ors.push(format!("TaskQueue = '{q}'"));
    }
    Ok(format!(
        "ExecutionStatus != 'Running' AND ({})",
        ors.join(" OR ")
    ))
}

/// [`record_from_env`] into `dir`, without the environment checks.
pub async fn record(
    client: &Client,
    dir: &Path,
    task_queues: &[&str],
) -> Result<Vec<PathBuf>, ReplayError> {
    let query = record_query(task_queues)?;
    std::fs::create_dir_all(dir).map_err(|e| err(format!("{}: {e}", dir.display())))?;
    // visibility lags the close; list until the count holds still
    let mut closed = Vec::new();
    for _ in 0..10 {
        let mut stream = client.list_workflows(query.as_str(), WorkflowListOptions::default());
        let mut now = Vec::new();
        while let Some(wf) = stream.next().await {
            let wf = wf.map_err(|e| err(format!("list workflows: {e}")))?;
            now.push((wf.workflow_type().to_string(), wf.id().to_string()));
        }
        let settled = !now.is_empty() && now.len() == closed.len();
        closed = now;
        if settled {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
    let mut written = Vec::new();
    for (wf_type, id) in closed {
        let handle = client.get_workflow_handle::<UntypedWorkflow>(id.clone());
        let json = handle
            .fetch_history(WorkflowFetchHistoryOptions::default())
            .to_json()
            .await
            .map_err(|e| err(format!("history of {id}: {e}")))?;
        let safe: String = id
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let path = dir.join(format!("{wf_type}-{safe}.json"));
        std::fs::write(&path, json).map_err(|e| err(format!("{}: {e}", path.display())))?;
        written.push(path);
    }
    Ok(written)
}

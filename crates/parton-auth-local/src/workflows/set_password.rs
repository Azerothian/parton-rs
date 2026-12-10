use std::time::Duration;

use sandwich::{Error, ResultExt};
use temporalio_client::{Client, WorkflowGetResultOptions, WorkflowStartOptions};
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{ActivityOptions, WorkflowContext, WorkflowContextView, WorkflowResult};

use crate::activities::{AuthLocalActivities, SetPasswordInput};

fn step(queue: &Option<String>) -> ActivityOptions {
    let mut o = ActivityOptions::start_to_close_timeout(Duration::from_secs(30));
    o.task_queue = queue.clone();
    o
}

/// Register auth-local's workflow (`setPassword`): on the workflow queue's
/// worker, and on the replayer of the replay test (`tests/replay.rs`), so
/// both see the same set.
pub fn register_workflows<R: parton_temporal::WorkflowRegistry>(
    r: &mut R,
) -> Result<(), temporalio_sdk::WorkflowRegistrationError> {
    r.workflow::<SetPasswordWorkflow>()?;
    Ok(())
}

/// Set a user's password (system-only).
#[workflow]
pub struct SetPasswordWorkflow {
    input: SetPasswordInput,
}

#[workflow_methods]
impl SetPasswordWorkflow {
    #[init]
    fn new(_ctx: &WorkflowContextView, input: SetPasswordInput) -> Self {
        Self { input }
    }

    #[run(name = "setPasswordWorkflow")]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        let input = ctx.state(|s| s.input.clone());
        let q = input.activity_queue.clone();
        ctx.execute_activity(
            AuthLocalActivities::authorize,
            input.context.clone(),
            step(&q),
        )
        .await?;
        ctx.execute_activity(AuthLocalActivities::set_password, input, step(&q))
            .await?;
        Ok(())
    }
}

/// Run [`SetPasswordWorkflow`] on `queue` (the workflow queue; its
/// activities on the input's `activity_queue`) and wait for it.
pub async fn run_set_password(
    client: &Client,
    queue: &str,
    input: SetPasswordInput,
    timeout: Duration,
) -> Result<(), Error> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    let id = format!("parton-set-password-{}-{nanos:x}", input.user_id);
    let run = async {
        let h = client
            .start_workflow(
                SetPasswordWorkflow::run,
                input,
                parton_temporal::bounded_start(
                    WorkflowStartOptions::new(queue, id).build(),
                    timeout,
                ),
            )
            .await
            .handler_err()?;
        h.get_result(WorkflowGetResultOptions::default())
            .await
            .map_err(|e| {
                if parton_temporal::timed_out(&e) {
                    Error::msg(parton_temporal::NO_WORKER)
                } else {
                    Error::handler(e)
                }
            })
    };
    // the server closes the workflow at the timeout; the wait is capped too
    // (a server that does not answer)
    tokio::time::timeout(timeout + Duration::from_secs(5), run)
        .await
        .unwrap_or_else(|_| Err(Error::msg(parton_temporal::NO_WORKER)))
}

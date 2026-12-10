use std::time::Duration;

use temporalio_common::RetryPolicy;
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{ActivityOptions, WorkflowContext, WorkflowContextView, WorkflowResult};

use super::step;
use crate::activities::{EmailActivities, FailInput, SendInput};

/// Send one email: wait for its schedule, send with retries, or mark it
/// failed.
#[workflow]
pub struct SendEmailWorkflow {
    input: SendInput,
}

#[workflow_methods]
impl SendEmailWorkflow {
    #[init]
    fn new(_ctx: &WorkflowContextView, input: SendInput) -> Self {
        Self { input }
    }

    #[run(name = "sendEmail")]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<String> {
        let input = ctx.state(|s| s.input.clone());
        if let (Some(at), Some(now)) = (input.schedule_ms, ctx.workflow_time()) {
            let now_ms = now
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or_default();
            if at > now_ms {
                ctx.timer(Duration::from_millis((at - now_ms) as u64)).await;
            }
        }
        let opts = ActivityOptions::with_start_to_close_timeout(Duration::from_secs(120))
            .retry_policy(
                RetryPolicy::builder()
                    .initial_interval(Duration::from_secs(10))
                    .backoff_coefficient(2.0)
                    .maximum_interval(Duration::from_secs(600))
                    .maximum_attempts(input.max_attempts.max(1))
                    .build(),
            )
            .maybe_task_queue(input.activity_queue.clone())
            .build();
        match ctx
            .execute_activity(EmailActivities::send, input.email_id, opts)
            .await
        {
            Ok(outcome) => Ok(outcome),
            Err(e) => {
                let reason = format!("{e}");
                ctx.execute_activity(
                    EmailActivities::mark_failed,
                    FailInput {
                        email_id: input.email_id,
                        reason,
                    },
                    step(&input.activity_queue),
                )
                .await?;
                Ok("failed".into())
            }
        }
    }
}

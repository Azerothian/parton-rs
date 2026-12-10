use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{WorkflowContext, WorkflowContextView, WorkflowResult};

use super::step;
use crate::activities::{EmailActivities, SweepInput};

/// Start the workflow of every email left unsent.
#[workflow]
pub struct SweepEmailsWorkflow {
    input: SweepInput,
}

#[workflow_methods]
impl SweepEmailsWorkflow {
    #[init]
    fn new(_ctx: &WorkflowContextView, input: SweepInput) -> Self {
        Self { input }
    }

    #[run(name = "sweepEmails")]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<usize> {
        let input = ctx.state(|s| s.input.clone());
        let q = input.activity_queue.clone();
        let n = ctx
            .execute_activity(EmailActivities::sweep, input, step(&q))
            .await?;
        Ok(n)
    }
}

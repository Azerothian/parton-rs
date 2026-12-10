//! `GreetWorkflow`.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{ActivityOptions, WorkflowContext, WorkflowContextView, WorkflowResult};

use crate::activities::GreetActivities;

/// The activity's input. One struct, so fields can be added later without
/// changing the activity's signature.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GreetInput {
    pub name: String,
    pub workflow_id: String,
}

#[workflow]
pub struct GreetWorkflow {
    input: GreetInput,
}

#[workflow_methods]
impl GreetWorkflow {
    #[init]
    fn new(_ctx: &WorkflowContextView, input: GreetInput) -> Self {
        Self { input }
    }

    #[run]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<String> {
        let input = ctx.state(|s| s.input.clone());
        let message = ctx
            .execute_activity(
                GreetActivities::store_greeting,
                input,
                ActivityOptions::start_to_close_timeout(Duration::from_secs(10)),
            )
            .await?;
        Ok(message)
    }
}

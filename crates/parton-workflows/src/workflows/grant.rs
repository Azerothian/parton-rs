//! `grantWorkflow`: touch / delete SpiceDB relationships (provisional rows,
//! then SpiceDB).

use serde::{Deserialize, Serialize};
use serde_json::Value;
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{WorkflowContext, WorkflowContextView, WorkflowResult};

use super::step;
use crate::activities::CoreActivities;
use crate::Changes;

/// [`GrantWorkflow`]'s input.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrantInput {
    /// A signed system context.
    pub context: Value,
    pub changes: Changes,
    /// The queue the workflow runs its activities on ([`crate::Workflows`]
    /// sets it); absent: the workflow's own queue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_queue: Option<String>,
}

/// Touch / delete relationships: provisional rows, then SpiceDB.
#[workflow]
pub struct GrantWorkflow {
    input: GrantInput,
}

#[workflow_methods]
impl GrantWorkflow {
    #[init]
    fn new(_ctx: &WorkflowContextView, input: GrantInput) -> Self {
        Self { input }
    }

    #[run(name = "grantWorkflow")]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<String> {
        let input = ctx.state(|s| s.input.clone());
        let q = input.activity_queue.clone();
        ctx.execute_activity(CoreActivities::authorize, input.context, step(&q))
            .await?;
        ctx.execute_activity(CoreActivities::provisional, input.changes.clone(), step(&q))
            .await?;
        let token = ctx
            .execute_activity(CoreActivities::spicedb_write, input.changes, step(&q))
            .await?;
        Ok(token)
    }
}

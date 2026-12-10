//! `assignRoleWorkflow`: assign one role per user per site.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{WorkflowContext, WorkflowContextView, WorkflowResult};

use super::step;
use crate::activities::CoreActivities;

/// [`AssignRoleWorkflow`]'s input.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssignRoleInput {
    pub context: Value,
    pub user_id: i64,
    pub site_id: i64,
    /// `None`: no role on the site (its default applies).
    pub role_id: Option<i64>,
    /// The queue the workflow runs its activities on ([`crate::Workflows`]
    /// sets it); absent: the workflow's own queue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_queue: Option<String>,
}

/// One role per user per site.
#[workflow]
pub struct AssignRoleWorkflow {
    input: AssignRoleInput,
}

#[workflow_methods]
impl AssignRoleWorkflow {
    #[init]
    fn new(_ctx: &WorkflowContextView, input: AssignRoleInput) -> Self {
        Self { input }
    }

    #[run(name = "assignRoleWorkflow")]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<String> {
        let input = ctx.state(|s| s.input.clone());
        let q = input.activity_queue.clone();
        ctx.execute_activity(CoreActivities::authorize, input.context.clone(), step(&q))
            .await?;
        let changes = ctx
            .execute_activity(CoreActivities::plan_role, input, step(&q))
            .await?;
        ctx.execute_activity(CoreActivities::provisional, changes.clone(), step(&q))
            .await?;
        let token = ctx
            .execute_activity(CoreActivities::spicedb_write, changes, step(&q))
            .await?;
        Ok(token)
    }
}

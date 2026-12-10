//! `syncStructureWorkflow`: copy a row's structural relationship to SpiceDB.

use parton_spicedb::StructureSpec;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{WorkflowContext, WorkflowContextView, WorkflowResult};

use super::step;
use crate::activities::CoreActivities;

/// [`SyncStructureWorkflow`]'s input.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncInput {
    pub context: Value,
    pub spec: StructureSpec,
    /// The row's id.
    pub id: i64,
    /// The queue the workflow runs its activities on ([`crate::Workflows`]
    /// sets it); absent: the workflow's own queue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_queue: Option<String>,
}

/// Copy a row's structural relationship to SpiceDB.
#[workflow]
pub struct SyncStructureWorkflow {
    input: SyncInput,
}

#[workflow_methods]
impl SyncStructureWorkflow {
    #[init]
    fn new(_ctx: &WorkflowContextView, input: SyncInput) -> Self {
        Self { input }
    }

    #[run(name = "syncStructureWorkflow")]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<usize> {
        let input = ctx.state(|s| s.input.clone());
        let q = input.activity_queue.clone();
        ctx.execute_activity(CoreActivities::authorize, input.context.clone(), step(&q))
            .await?;
        let n = ctx
            .execute_activity(CoreActivities::sync_structure, input, step(&q))
            .await?;
        Ok(n)
    }
}

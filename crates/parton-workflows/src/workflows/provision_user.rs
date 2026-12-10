//! `provisionUserWorkflow`: create or update a user from an OIDC login.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{WorkflowContext, WorkflowContextView, WorkflowResult};

use super::step;
use crate::activities::CoreActivities;
use crate::EmailLinking;

/// [`ProvisionUserWorkflow`]'s input.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProvisionInput {
    pub context: Value,
    pub subject: String,
    pub user_name: String,
    pub email: Option<String>,
    pub first_name: Option<String>,
    pub last_name: Option<String>,
    /// The queue the workflow runs its activities on ([`crate::Workflows`]
    /// sets it); absent: the workflow's own queue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_queue: Option<String>,
    /// The provider asserted the email verified (`email_verified: true`).
    #[serde(default)]
    pub email_verified: bool,
    /// Link a new subject to an existing user by verified email (see
    /// [`EmailLinking`]); absent: never.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link: Option<EmailLinking>,
}

/// Create or update a user from an OIDC login.
#[workflow]
pub struct ProvisionUserWorkflow {
    input: ProvisionInput,
}

#[workflow_methods]
impl ProvisionUserWorkflow {
    #[init]
    fn new(_ctx: &WorkflowContextView, input: ProvisionInput) -> Self {
        Self { input }
    }

    #[run(name = "provisionUserWorkflow")]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<i64> {
        let input = ctx.state(|s| s.input.clone());
        let q = input.activity_queue.clone();
        ctx.execute_activity(CoreActivities::authorize, input.context.clone(), step(&q))
            .await?;
        let id = ctx
            .execute_activity(CoreActivities::provision_user, input, step(&q))
            .await?;
        Ok(id)
    }
}

//! Core Temporal workflows.

use std::time::Duration;

use temporalio_sdk::ActivityOptions;

pub mod assign_role;
pub mod grant;
pub mod provision_user;
pub mod sync_structure;

pub use assign_role::{AssignRoleInput, AssignRoleWorkflow};
pub use grant::{GrantInput, GrantWorkflow};
pub use provision_user::{ProvisionInput, ProvisionUserWorkflow};
pub use sync_structure::{SyncInput, SyncStructureWorkflow};

const STEP: Duration = Duration::from_secs(30);

/// One step's options: on `queue` (the input's activity queue), else the
/// workflow's own.
pub(crate) fn step(queue: &Option<String>) -> ActivityOptions {
    let mut o = ActivityOptions::start_to_close_timeout(STEP);
    o.task_queue = queue.clone();
    o
}

/// Register the core workflows (grant, assignRole, provisioning,
/// syncStructure): on the workflow queue's worker, and on the replayer of
/// the replay test (`tests/replay.rs`), so both see the same set.
pub fn register_workflows<R: parton_temporal::WorkflowRegistry>(
    r: &mut R,
) -> Result<(), temporalio_sdk::WorkflowRegistrationError> {
    r.workflow::<GrantWorkflow>()?
        .workflow::<AssignRoleWorkflow>()?
        .workflow::<ProvisionUserWorkflow>()?
        .workflow::<SyncStructureWorkflow>()?;
    Ok(())
}

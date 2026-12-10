use std::time::Duration;

use temporalio_sdk::ActivityOptions;

pub mod send_email;
pub mod sweep_emails;

pub use send_email::SendEmailWorkflow;
pub use sweep_emails::SweepEmailsWorkflow;

pub(crate) fn step(queue: &Option<String>) -> ActivityOptions {
    let mut o = ActivityOptions::start_to_close_timeout(Duration::from_secs(60));
    o.task_queue = queue.clone();
    o
}

/// Register the email workflows (`sendEmail`, `sweepEmails`): on the
/// workflow queue's worker, and on the replayer of the replay test
/// (`tests/replay.rs`), so both see the same set.
pub fn register_workflows<R: parton_temporal::WorkflowRegistry>(
    r: &mut R,
) -> Result<(), temporalio_sdk::WorkflowRegistrationError> {
    r.workflow::<SendEmailWorkflow>()?
        .workflow::<SweepEmailsWorkflow>()?;
    Ok(())
}

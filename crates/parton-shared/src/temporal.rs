//! Shared Temporal activity failure constructors.

use temporalio_common::error::ApplicationFailure;
use temporalio_sdk::activities::ActivityError;

/// A permanent / caller error that Temporal must not retry.
pub fn permanent(kind: &str, message: impl Into<String>) -> ActivityError {
    ActivityError::from(
        ApplicationFailure::builder(anyhow::anyhow!(message.into()))
            .type_name(kind.to_owned())
            .non_retryable(true)
            .build(),
    )
}

/// A transient error that Temporal should retry per the activity's policy.
pub fn transient(err: impl std::fmt::Display) -> ActivityError {
    ActivityError::from(ApplicationFailure::builder(anyhow::anyhow!(err.to_string())).build())
}

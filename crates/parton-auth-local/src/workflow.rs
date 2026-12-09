//! `setPasswordWorkflow`: an admin's (or the system's) password change, as a
//! system-only core mutation. The workflow carries the new password's
//! argon2id hash, never the password.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use parton_sea_orm::SeaOrmSlice;
use parton_temporalize::TemporalizeSlice;
use sandwich::{Error, Loaf, ResultExt};
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, TransactionTrait};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use temporalio_client::{Client, WorkflowGetResultOptions, WorkflowStartOptions};
use temporalio_common::error::ApplicationFailure;
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::activities::{ActivityContext, ActivityError};
use temporalio_sdk::{ActivityOptions, WorkflowContext, WorkflowContextView, WorkflowResult};

use crate::entities::password_reset;
use crate::hash::{scheme, Scheme};

/// [`SetPasswordWorkflow`]'s input.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetPasswordInput {
    /// A context signed for the system (`TemporalizeSlice::sign`).
    pub context: Value,
    pub user_id: i64,
    /// The new password's argon2id PHC string.
    pub hash: String,
    /// The queue the activities run on; absent: the workflow's own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_queue: Option<String>,
}

fn caller(kind: &str, message: impl Into<String>) -> ActivityError {
    ActivityError::from(
        ApplicationFailure::builder(anyhow::anyhow!(message.into()))
            .type_name(kind.to_owned())
            .non_retryable(true)
            .build(),
    )
}

fn transient(e: impl std::fmt::Display) -> ActivityError {
    ActivityError::from(ApplicationFailure::builder(anyhow::anyhow!(e.to_string())).build())
}

/// The activities of [`SetPasswordWorkflow`].
pub struct AuthLocalActivities {
    loaf: Loaf,
}

impl AuthLocalActivities {
    pub fn new(loaf: Loaf) -> Self {
        AuthLocalActivities { loaf }
    }
}

#[activities]
impl AuthLocalActivities {
    /// Refuse anything but a context signed for the system (as
    /// `parton.authorize`).
    #[activity(name = "parton.authLocal.authorize")]
    pub async fn authorize(
        self: Arc<Self>,
        _ctx: ActivityContext,
        context: Value,
    ) -> Result<(), ActivityError> {
        let slice = self
            .loaf
            .get::<TemporalizeSlice>()
            .ok_or_else(|| transient("the temporalize slice is not loaded"))?;
        match slice.signer().verify(&context) {
            Ok(c) if c.system => Ok(()),
            Ok(_) => Err(caller("Parton.Forbidden", "core mutations are system-only")),
            Err(e) => {
                tracing::warn!(reason = %e, "auth-local: refused an untrusted context");
                Err(caller(
                    "Parton.Forbidden",
                    "the caller's context is not trusted",
                ))
            }
        }
    }

    /// Store the hash as the user's password, and drop the user's pending
    /// resets.
    #[activity(name = "parton.authLocal.setPassword")]
    pub async fn set_password(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: SetPasswordInput,
    ) -> Result<(), ActivityError> {
        if scheme(&input.hash) != Some(Scheme::Argon2id) {
            return Err(caller("Parton.Validation", "not an argon2id hash"));
        }
        let user_id =
            i32::try_from(input.user_id).map_err(|_| caller("Parton.Validation", "bad user id"))?;
        let db = SeaOrmSlice::from_loaf(&self.loaf).map_err(transient)?;
        let found = parton_data::user::Entity::find_by_id(user_id)
            .one(&db)
            .await
            .map_err(transient)?;
        if found.is_none() {
            return Err(caller("Parton.Validation", "no such user"));
        }
        let txn = db.begin().await.map_err(transient)?;
        crate::store_hash(&txn, user_id, &input.hash)
            .await
            .map_err(transient)?;
        password_reset::Entity::delete_many()
            .filter(password_reset::Column::UserId.eq(user_id))
            .filter(password_reset::Column::UsedAt.is_null())
            .exec(&txn)
            .await
            .map_err(transient)?;
        txn.commit().await.map_err(transient)?;
        tracing::info!(user = user_id, at = %Utc::now(), "auth-local: password set");
        Ok(())
    }
}

fn step(queue: &Option<String>) -> ActivityOptions {
    let mut o = ActivityOptions::start_to_close_timeout(Duration::from_secs(30));
    o.task_queue = queue.clone();
    o
}

/// Register auth-local's workflow (`setPassword`): on the workflow queue's
/// worker, and on the replayer of the replay test (`tests/replay.rs`), so
/// both see the same set.
pub fn register_workflows<R: parton_temporal::WorkflowRegistry>(
    r: &mut R,
) -> Result<(), temporalio_sdk::WorkflowRegistrationError> {
    r.workflow::<SetPasswordWorkflow>()?;
    Ok(())
}

/// Set a user's password (system-only).
#[workflow]
pub struct SetPasswordWorkflow {
    input: SetPasswordInput,
}

#[workflow_methods]
impl SetPasswordWorkflow {
    #[init]
    fn new(_ctx: &WorkflowContextView, input: SetPasswordInput) -> Self {
        Self { input }
    }

    #[run(name = "setPasswordWorkflow")]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        let input = ctx.state(|s| s.input.clone());
        let q = input.activity_queue.clone();
        ctx.execute_activity(
            AuthLocalActivities::authorize,
            input.context.clone(),
            step(&q),
        )
        .await?;
        ctx.execute_activity(AuthLocalActivities::set_password, input, step(&q))
            .await?;
        Ok(())
    }
}

/// Run [`SetPasswordWorkflow`] on `queue` (the workflow queue; its
/// activities on the input's `activity_queue`) and wait for it.
pub async fn run_set_password(
    client: &Client,
    queue: &str,
    input: SetPasswordInput,
    timeout: std::time::Duration,
) -> Result<(), Error> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    let id = format!("parton-set-password-{}-{nanos:x}", input.user_id);
    let run = async {
        let h = client
            .start_workflow(
                SetPasswordWorkflow::run,
                input,
                parton_temporal::bounded_start(
                    WorkflowStartOptions::new(queue, id).build(),
                    timeout,
                ),
            )
            .await
            .handler_err()?;
        h.get_result(WorkflowGetResultOptions::default())
            .await
            .map_err(|e| {
                if parton_temporal::timed_out(&e) {
                    Error::msg(parton_temporal::NO_WORKER)
                } else {
                    Error::handler(e)
                }
            })
    };
    // the server closes the workflow at the timeout; the wait is capped too
    // (a server that does not answer)
    tokio::time::timeout(timeout + std::time::Duration::from_secs(5), run)
        .await
        .unwrap_or_else(|_| Err(Error::msg(parton_temporal::NO_WORKER)))
}

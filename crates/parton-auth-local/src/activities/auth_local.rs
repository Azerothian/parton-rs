//! Activities for [`crate::workflows::SetPasswordWorkflow`].

use std::sync::Arc;

use chrono::Utc;
use parton_sea_orm::SeaOrmSlice;
use parton_temporalize::TemporalizeSlice;
use sandwich::Loaf;
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, TransactionTrait};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use temporalio_common::error::ApplicationFailure;
use temporalio_macros::activities;
use temporalio_sdk::activities::{ActivityContext, ActivityError};

use crate::entities::password_reset;
use crate::hash::{scheme, Scheme};

/// [`crate::workflows::SetPasswordWorkflow`]'s input.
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

/// The activities of [`crate::workflows::SetPasswordWorkflow`].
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

//! Temporal activities for [`crate::workflows::SendEmailWorkflow`] and
//! [`crate::workflows::SweepEmailsWorkflow`].

use std::sync::Arc;

use chrono::Utc;
use parton_sea_orm::SeaOrmSlice;
use sandwich::Loaf;
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect};
use serde::{Deserialize, Serialize};
use temporalio_macros::activities;
use temporalio_sdk::activities::{ActivityContext, ActivityError};

use crate::entities::email;
use crate::{deliver, fail, DeliveryError, DEFAULT_ATTEMPTS};

/// [`crate::workflows::SendEmailWorkflow`]'s input.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SendInput {
    pub email_id: i64,
    /// Unix milliseconds: wait until then.
    #[serde(default)]
    pub schedule_ms: Option<i64>,
    #[serde(default = "default_attempts")]
    pub max_attempts: u32,
    /// The queue the activities run on; absent: the workflow's own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_queue: Option<String>,
}

fn default_attempts() -> u32 {
    DEFAULT_ATTEMPTS
}

/// [`EmailActivities::mark_failed`]'s input.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FailInput {
    pub email_id: i64,
    pub reason: String,
}

/// The sweep's input: the queue its activity runs on (absent: the
/// workflow's own).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SweepInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_queue: Option<String>,
}

fn permanent(kind: &str, message: impl Into<String>) -> ActivityError {
    parton_shared::temporal::permanent(kind, message)
}

fn transient(e: impl std::fmt::Display) -> ActivityError {
    parton_shared::temporal::transient(e)
}

/// The activity's failure for `e`: permanent ones are not retried.
fn activity_error(e: DeliveryError) -> ActivityError {
    match e.kind {
        Some(kind) if e.permanent => permanent(kind, e.message),
        _ => transient(e.message),
    }
}

/// The email activities.
pub struct EmailActivities {
    loaf: Loaf,
}

impl EmailActivities {
    pub fn new(loaf: Loaf) -> Self {
        EmailActivities { loaf }
    }

    fn db(&self) -> Result<sea_orm::DatabaseConnection, ActivityError> {
        SeaOrmSlice::from_loaf(&self.loaf).map_err(transient)
    }
}

#[activities]
impl EmailActivities {
    /// Render and send one email, then mark it sent. Returns `sent`, or
    /// `skipped` for an email already sent or failed.
    #[activity(name = "parton.email.send")]
    pub async fn send(
        self: Arc<Self>,
        _ctx: ActivityContext,
        email_id: i64,
    ) -> Result<String, ActivityError> {
        deliver(&self.loaf, email_id)
            .await
            .map(|d| d.as_str().to_string())
            .map_err(activity_error)
    }

    /// Mark an email failed (and drop its secret data).
    #[activity(name = "parton.email.markFailed")]
    pub async fn mark_failed(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: FailInput,
    ) -> Result<(), ActivityError> {
        fail(&self.loaf, input.email_id, input.reason)
            .await
            .map_err(activity_error)
    }

    /// Start the workflow of every email neither sent nor failed that was
    /// queued over a minute ago. Returns how many were started (or already
    /// running).
    #[activity(name = "parton.email.sweep")]
    pub async fn sweep(
        self: Arc<Self>,
        _ctx: ActivityContext,
        _input: SweepInput,
    ) -> Result<usize, ActivityError> {
        let db = self.db()?;
        let before = Utc::now() - chrono::Duration::minutes(1);
        let rows: Vec<(i32, Option<chrono::DateTime<Utc>>)> = email::Entity::find()
            .select_only()
            .column(email::Column::Id)
            .column(email::Column::Schedule)
            .filter(email::Column::Sent.eq(false))
            .filter(email::Column::Failed.eq(false))
            .filter(email::Column::CreatedAt.lt(before))
            .order_by_asc(email::Column::Id)
            .limit(500)
            .into_tuple()
            .all(&db)
            .await
            .map_err(transient)?;
        if rows.is_empty() {
            return Ok(0);
        }
        let client = parton_temporal::TemporalSlice::client_from_loaf(&self.loaf)
            .map_err(|_| transient("Temporal is not available"))?;
        let (wf_queue, queue, attempts) = crate::workflow_params(&self.loaf);
        use futures::stream::{self, StreamExt};
        let results: Vec<(i32, Result<bool, sandwich::Error>)> = stream::iter(rows)
            .map(|(id, schedule)| {
                let client = &client;
                let wf_queue = wf_queue.as_str();
                let queue = queue.as_str();
                async move {
                    let res = crate::start_with_params(
                        client,
                        wf_queue,
                        queue,
                        attempts,
                        id.into(),
                        schedule.map(|s| s.timestamp_millis()),
                    )
                    .await;
                    (id, res)
                }
            })
            .buffer_unordered(16)
            .collect()
            .await;
        let mut n = 0;
        for (id, res) in results {
            match res {
                Ok(true) => n += 1,
                Ok(false) => return Err(transient("Temporal is not available")),
                Err(e) => tracing::warn!(email = id, error = %e, "email: sweep could not start it"),
            }
        }
        Ok(n)
    }
}

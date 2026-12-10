//! REST endpoints for `/greetings`.

use std::time::Duration;

use axum::http::StatusCode;
use axum::routing::get;
use axum::{Json, Router};
use parton_axum::{HttpError, Inject};
use parton_sea_orm::Db;
use parton_temporal::TemporalClient;
use sandwich::{Loaf, ResultExt};
use sea_orm::{EntityTrait, QueryOrder};
use serde::{Deserialize, Serialize};
use temporalio_client::{WorkflowGetResultOptions, WorkflowStartOptions};

use crate::entities::greeting;
use crate::workflows::{GreetInput, GreetWorkflow};
use crate::TASK_QUEUE;

/// How long `POST /greetings` waits for the workflow.
const RESULT_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Deserialize)]
pub struct NewGreeting {
    pub name: String,
}

#[derive(Serialize)]
pub struct Created {
    pub workflow_id: String,
    pub message: String,
}

pub fn router(r: Router<Loaf>) -> Router<Loaf> {
    r.route("/greetings", get(list).post(create))
}

async fn create(
    Inject(temporal): Inject<TemporalClient>,
    Json(new): Json<NewGreeting>,
) -> Result<(StatusCode, Json<Created>), HttpError> {
    let name = new.name.trim().to_string();
    if name.is_empty() {
        return Err(HttpError::bad_request("name must not be empty"));
    }
    let workflow_id = format!("greet-{}", unique_suffix());
    let handle = temporal
        .start_workflow(
            GreetWorkflow::run,
            GreetInput {
                name,
                workflow_id: workflow_id.clone(),
            },
            WorkflowStartOptions::new(TASK_QUEUE, workflow_id.as_str()).build(),
        )
        .await
        .handler_err()?;
    let message = tokio::time::timeout(
        RESULT_TIMEOUT,
        handle.get_result(WorkflowGetResultOptions::default()),
    )
    .await
    .map_err(|_| {
        HttpError::new(
            StatusCode::GATEWAY_TIMEOUT,
            format!("workflow {workflow_id} is still running"),
        )
    })?
    .handler_err()?;
    Ok((
        StatusCode::CREATED,
        Json(Created {
            workflow_id,
            message,
        }),
    ))
}

async fn list(Inject(db): Inject<Db>) -> Result<Json<Vec<greeting::Model>>, HttpError> {
    let all = greeting::Entity::find()
        .order_by_asc(greeting::Column::Id)
        .all(&*db)
        .await
        .handler_err()?;
    Ok(Json(all))
}

fn unique_suffix() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    format!("{nanos:x}")
}

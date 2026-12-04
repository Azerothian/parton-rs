//! One slice that uses all three parton slices:
//!
//! - `POST /greetings` with `{"name": ".."}` starts [`GreetWorkflow`] on
//!   Temporal (through `Inject<TemporalClient>`) and waits for its result.
//! - The workflow runs the [`GreetActivities::store_greeting`] activity,
//!   which writes the greeting to the database through `parton-sea-orm`.
//! - `GET /greetings` lists what the activities stored.
//!
//! On shutdown the HTTP server drains first, then the Temporal workers
//! finish their activities, then the slices shut down and the database
//! closes last.

use std::sync::Arc;
use std::time::Duration;

use axum::http::StatusCode;
use axum::routing::get;
use axum::{Json, Router};
use parton_axum::{AxumSlice, HttpError, Inject, HTTP_ROUTES};
use parton_sea_orm::{Db, SeaOrmSlice, DB_SCHEMA};
use parton_temporal::{TemporalClient, TemporalSlice, WorkerOptions, TEMPORAL_WORKER};
use sandwich::{slice, Error, Loaf, ResultExt};
use sea_orm::{ActiveModelTrait, EntityTrait, QueryOrder, SchemaBuilder, Set};
use serde::{Deserialize, Serialize};
use temporalio_client::{WorkflowGetResultOptions, WorkflowStartOptions};
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::activities::{ActivityContext, ActivityError};
use temporalio_sdk::{ActivityOptions, WorkflowContext, WorkflowContextView, WorkflowResult};

pub mod greeting {
    //! The `greeting` table: one row per completed workflow.

    use sea_orm::entity::prelude::*;
    use serde::Serialize;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel, Serialize)]
    #[sea_orm(table_name = "greeting")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub name: String,
        pub message: String,
        pub workflow_id: String,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

/// The task queue the greetings worker polls.
pub const TASK_QUEUE: &str = "greetings";

/// How long `POST /greetings` waits for the workflow.
const RESULT_TIMEOUT: Duration = Duration::from_secs(30);

// ----- Temporal ---------------------------------------------------------------------

/// The activity's input. One struct, so fields can be added later without
/// changing the activity's signature.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GreetInput {
    pub name: String,
    pub workflow_id: String,
}

#[workflow]
pub struct GreetWorkflow {
    input: GreetInput,
}

#[workflow_methods]
impl GreetWorkflow {
    #[init]
    fn new(_ctx: &WorkflowContextView, input: GreetInput) -> Self {
        Self { input }
    }

    #[run]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<String> {
        let input = ctx.state(|s| s.input.clone());
        let message = ctx
            .execute_activity(
                GreetActivities::store_greeting,
                input,
                ActivityOptions::start_to_close_timeout(Duration::from_secs(10)),
            )
            .await?;
        Ok(message)
    }
}

/// Activities get the `Loaf` from the slice that registers them, and reach
/// the database through it.
pub struct GreetActivities {
    loaf: Loaf,
}

#[activities]
impl GreetActivities {
    #[activity]
    pub async fn store_greeting(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: GreetInput,
    ) -> Result<String, ActivityError> {
        let db = SeaOrmSlice::from_loaf(&self.loaf)?;
        let message = format!("Hello, {}!", input.name);
        greeting::ActiveModel {
            name: Set(input.name),
            message: Set(message.clone()),
            workflow_id: Set(input.workflow_id),
            ..Default::default()
        }
        .insert(&db)
        .await?;
        Ok(message)
    }
}

// ----- the slice --------------------------------------------------------------------

pub struct GreetingsSlice;

#[slice(name = "greetings", depends(SeaOrmSlice, AxumSlice, TemporalSlice))]
impl GreetingsSlice {
    #[on(DB_SCHEMA)]
    async fn schema(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
        Ok(b.register(greeting::Entity))
    }

    #[on(TEMPORAL_WORKER)]
    async fn worker(
        self: Arc<Self>,
        loaf: Loaf,
        mut opts: WorkerOptions,
    ) -> Result<WorkerOptions, Error> {
        if opts.task_queue == TASK_QUEUE {
            opts.register_workflow::<GreetWorkflow>().handler_err()?;
            opts.register_activities(GreetActivities { loaf });
        }
        Ok(opts)
    }

    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route("/greetings", get(list).post(create)))
    }
}

// ----- HTTP -------------------------------------------------------------------------

#[derive(Deserialize)]
pub struct NewGreeting {
    pub name: String,
}

#[derive(Serialize)]
pub struct Created {
    pub workflow_id: String,
    pub message: String,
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

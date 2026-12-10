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

use axum::Router;
use parton_axum::{AxumSlice, HTTP_ROUTES};
use parton_sea_orm::{SeaOrmSlice, DB_SCHEMA};
use parton_temporal::{TemporalSlice, WorkerOptions, TEMPORAL_WORKER};
use sandwich::{slice, Error, Loaf, ResultExt};
use sea_orm::SchemaBuilder;

pub mod activities;
pub mod entities;
pub mod routes;
pub mod workflows;

pub use activities::GreetActivities;
pub use entities::greeting;
pub use routes::{Created, NewGreeting};
pub use workflows::{GreetInput, GreetWorkflow};

/// The task queue the greetings worker polls.
pub const TASK_QUEUE: &str = "greetings";

pub struct GreetingsSlice;

#[slice(name = "greetings", depends(SeaOrmSlice, AxumSlice, TemporalSlice))]
impl GreetingsSlice {
    #[on(DB_SCHEMA)]
    async fn schema(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
        Ok(entities::register_schema(b))
    }

    #[on(TEMPORAL_WORKER)]
    async fn worker(
        self: Arc<Self>,
        loaf: Loaf,
        mut opts: WorkerOptions,
    ) -> Result<WorkerOptions, Error> {
        if opts.task_queue == TASK_QUEUE {
            opts.register_workflow::<GreetWorkflow>().handler_err()?;
            opts.register_activities(GreetActivities::new(loaf));
        }
        Ok(opts)
    }

    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(routes::router(r))
    }
}

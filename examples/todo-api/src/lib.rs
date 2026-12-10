//! A todo slice: it contributes the `todo` entity to `parton-sea-orm` and a
//! REST API to `parton-axum`.
//!
//! | Method | Path | |
//! | --- | --- | --- |
//! | `GET` | `/todos` | list |
//! | `POST` | `/todos` | create from `{"title": ".."}` |
//! | `GET` | `/todos/{id}` | one todo |
//! | `PATCH` | `/todos/{id}` | update `{"title"?, "done"?}` |
//! | `DELETE` | `/todos/{id}` | delete |

use std::sync::Arc;

use axum::Router;
use parton_axum::{AxumSlice, HTTP_ROUTES};
use parton_sea_orm::{SeaOrmSlice, DB_SCHEMA};
use sandwich::{slice, Error, Event, Loaf};
use sea_orm::SchemaBuilder;

pub mod entities;
pub mod routes;

pub use entities::todo;
pub use routes::{NewTodo, TodoPatch};

/// Fired after a todo is created. Other slices can observe it.
pub const TODO_CREATED: Event<todo::Model> = Event::new("todos:created");

pub struct TodosSlice;

#[slice(name = "todos", depends(SeaOrmSlice, AxumSlice), allow(TODO_CREATED))]
impl TodosSlice {
    #[on(DB_SCHEMA)]
    async fn schema(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
        Ok(entities::register_schema(b))
    }

    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(routes::router(r))
    }
}

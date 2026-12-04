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

use axum::extract::Path;
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Json, Router};
use parton_axum::{AxumSlice, HttpError, Inject, HTTP_ROUTES};
use parton_sea_orm::{Db, SeaOrmSlice, DB_SCHEMA};
use sandwich::{slice, Error, Event, Loaf, ResultExt};
use sea_orm::{ActiveModelTrait, EntityTrait, IntoActiveModel, ModelTrait, SchemaBuilder, Set};
use serde::Deserialize;

pub mod entity;
pub use entity::todo;

/// Fired after a todo is created. Other slices can observe it.
pub const TODO_CREATED: Event<todo::Model> = Event::new("todos:created");

pub struct TodosSlice;

#[slice(name = "todos", depends(SeaOrmSlice, AxumSlice), allow(TODO_CREATED))]
impl TodosSlice {
    #[on(DB_SCHEMA)]
    async fn schema(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
        Ok(b.register(todo::Entity))
    }

    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route("/todos", get(list).post(create))
            .route("/todos/{id}", get(read).patch(update).delete(remove)))
    }
}

#[derive(Deserialize)]
pub struct NewTodo {
    pub title: String,
}

#[derive(Deserialize)]
pub struct TodoPatch {
    pub title: Option<String>,
    pub done: Option<bool>,
}

async fn list(Inject(db): Inject<Db>) -> Result<Json<Vec<todo::Model>>, HttpError> {
    Ok(Json(todo::Entity::find().all(&*db).await.handler_err()?))
}

async fn create(
    Inject(db): Inject<Db>,
    Inject(loaf): Inject<Loaf>,
    Json(new): Json<NewTodo>,
) -> Result<(StatusCode, Json<todo::Model>), HttpError> {
    if new.title.trim().is_empty() {
        return Err(HttpError::bad_request("title must not be empty"));
    }
    let created = todo::ActiveModel {
        title: Set(new.title),
        done: Set(false),
        ..Default::default()
    }
    .insert(&*db)
    .await
    .handler_err()?;
    let created = loaf.execute(TODO_CREATED, created, ()).await?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn find(db: &Db, id: i32) -> Result<todo::Model, HttpError> {
    todo::Entity::find_by_id(id)
        .one(&**db)
        .await
        .handler_err()?
        .ok_or_else(|| HttpError::not_found(format!("no todo {id}")))
}

async fn read(Path(id): Path<i32>, Inject(db): Inject<Db>) -> Result<Json<todo::Model>, HttpError> {
    Ok(Json(find(&db, id).await?))
}

async fn update(
    Path(id): Path<i32>,
    Inject(db): Inject<Db>,
    Json(patch): Json<TodoPatch>,
) -> Result<Json<todo::Model>, HttpError> {
    let mut active = find(&db, id).await?.into_active_model();
    if let Some(title) = patch.title {
        active.title = Set(title);
    }
    if let Some(done) = patch.done {
        active.done = Set(done);
    }
    Ok(Json(active.update(&*db).await.handler_err()?))
}

async fn remove(Path(id): Path<i32>, Inject(db): Inject<Db>) -> Result<StatusCode, HttpError> {
    find(&db, id).await?.delete(&*db).await.handler_err()?;
    Ok(StatusCode::NO_CONTENT)
}

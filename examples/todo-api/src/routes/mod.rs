//! HTTP routes contributed by `TodosSlice`.

use axum::Router;
use sandwich::Loaf;

pub mod todos;

pub use todos::{NewTodo, TodoPatch};

pub fn router(r: Router<Loaf>) -> Router<Loaf> {
    todos::router(r)
}

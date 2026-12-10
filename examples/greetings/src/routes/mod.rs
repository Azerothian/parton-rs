//! HTTP routes contributed by `GreetingsSlice`.

use axum::Router;
use sandwich::Loaf;

pub mod greetings;

pub use greetings::{Created, NewGreeting};

pub fn router(r: Router<Loaf>) -> Router<Loaf> {
    greetings::router(r)
}

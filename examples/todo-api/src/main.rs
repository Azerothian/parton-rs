//! ```text
//! cargo run -p todo-api
//! curl -s localhost:3000/todos -H 'content-type: application/json' -d '{"title":"buy bread"}'
//! curl -s localhost:3000/todos
//! ```
//!
//! `ADDR` (default `127.0.0.1:3000`) and `DATABASE_URL` (default an
//! in-memory SQLite database) configure it.

use parton_axum::AxumSlice;
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use sandwich::{Error, Jam};
use todo_api::TodosSlice;

#[tokio::main]
async fn main() -> Result<(), Error> {
    let addr = std::env::var("ADDR").unwrap_or_else(|_| "127.0.0.1:3000".into());
    let mut db = ConnectOptions::new(
        std::env::var("DATABASE_URL").unwrap_or_else(|_| "sqlite::memory:".into()),
    );
    // `sqlite::memory:` is per connection, so keep a single one
    db.max_connections(1).sqlx_logging(false);

    let (loaf, report) = Jam::new("todo-api")
        .slice(SeaOrmSlice::new(db))
        .slice(AxumSlice::bind(addr))
        .slice(TodosSlice)
        .load()
        .await?;
    for f in &report.failures {
        eprintln!("slice `{}` failed to load: {}", f.slice, f.error);
    }

    if let Err(e) = loaf.start().await {
        eprintln!("start failed: {e}");
        loaf.shutdown().await?;
        return Err(e);
    }
    if let Some(addr) = loaf.get::<AxumSlice>().and_then(|a| a.local_addr()) {
        println!("listening on http://{addr}");
    }

    tokio::signal::ctrl_c().await.ok();
    println!("shutting down");
    loaf.shutdown().await
}

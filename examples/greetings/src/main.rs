//! ```text
//! temporal server start-dev &
//! cargo run -p greetings
//! curl -s localhost:3000/greetings -H 'content-type: application/json' -d '{"name":"Ziggy"}'
//! curl -s localhost:3000/greetings
//! ```
//!
//! `ADDR` (default `127.0.0.1:3000`) and `DATABASE_URL` (default in-memory
//! SQLite) configure the app; the Temporal connection comes from the standard
//! `TEMPORAL_ADDRESS` / `TEMPORAL_NAMESPACE` / `temporal.toml` settings
//! (default `localhost:7233`, namespace `default`).

use greetings::{GreetingsSlice, TASK_QUEUE};
use parton_axum::AxumSlice;
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use parton_temporal::TemporalSlice;
use sandwich::{Error, Jam};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let addr = std::env::var("ADDR").unwrap_or_else(|_| "127.0.0.1:3000".into());
    let mut db = ConnectOptions::new(
        std::env::var("DATABASE_URL").unwrap_or_else(|_| "sqlite::memory:".into()),
    );
    // `sqlite::memory:` is per connection, so keep a single one
    db.max_connections(1).sqlx_logging(false);

    let (loaf, report) = Jam::new("greetings")
        .slice(SeaOrmSlice::new(db))
        .slice(TemporalSlice::from_env()?.worker(TASK_QUEUE))
        .slice(AxumSlice::bind(addr))
        .slice(GreetingsSlice)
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

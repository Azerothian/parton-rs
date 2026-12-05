//! ```text
//! cargo run -p library-graphql
//! open http://127.0.0.1:3000/graphql            # GraphiQL
//! curl -s localhost:3000/graphql -H 'content-type: application/json' -H 'x-user-id: 1' \
//!   -d '{"query":"mutation { models { Book(create: [{ title: \"Dune\", year: 1965 }]) { id title } } }"}'
//! ```
//!
//! `ADDR` (default `127.0.0.1:3000`) and `DATABASE_URL` (default an
//! in-memory SQLite database) configure it.

use parton_axum::AxumSlice;
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use sandwich::{Error, Jam};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let addr = std::env::var("ADDR").unwrap_or_else(|_| "127.0.0.1:3000".into());
    let mut db = ConnectOptions::new(
        std::env::var("DATABASE_URL").unwrap_or_else(|_| "sqlite::memory:".into()),
    );
    db.max_connections(1).sqlx_logging(false);

    let (loaf, report) = Jam::new("library-graphql")
        .slice(SeaOrmSlice::new(db))
        .slice(AxumSlice::bind(addr))
        .slice(library_graphql::slice())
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
        println!("GraphQL on http://{addr}/graphql");
    }
    tokio::signal::ctrl_c().await.ok();
    loaf.shutdown().await
}

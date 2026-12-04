//! End to end: HTTP -> Temporal workflow -> activity -> SQLite, and back.
//!
//! Needs a Temporal server: set `TEMPORAL_ADDRESS` (and `TEMPORAL_NAMESPACE`).
//! Skipped without it.

use std::net::SocketAddr;

use greetings::GreetingsSlice;
use parton_axum::AxumSlice;
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use parton_temporal::TemporalSlice;
use sandwich::Jam;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

async fn request(addr: SocketAddr, method: &str, path: &str, body: &str) -> (u16, String) {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    let status = out.split(' ').nth(1).unwrap().parse().unwrap();
    let body = out.split_once("\r\n\r\n").unwrap().1.to_string();
    (status, body)
}

#[tokio::test(flavor = "multi_thread")]
async fn post_runs_the_workflow_and_get_lists_what_the_activity_stored() {
    let Ok(address) = std::env::var("TEMPORAL_ADDRESS") else {
        eprintln!("skipped: set TEMPORAL_ADDRESS (and TEMPORAL_NAMESPACE) to run");
        return;
    };
    let namespace = std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into());
    // The example's task queue is fixed, so use a namespace of your own.

    let mut db = ConnectOptions::new("sqlite::memory:");
    db.max_connections(1).sqlx_logging(false);
    let (loaf, report) = Jam::new("t")
        .slice(GreetingsSlice)
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(
            TemporalSlice::connect(&address, namespace)
                .unwrap()
                .worker(greetings::TASK_QUEUE),
        )
        .slice(SeaOrmSlice::new(db))
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();

    assert_eq!(
        request(addr, "GET", "/greetings", "").await,
        (200, "[]".into())
    );
    let (status, body) = request(addr, "POST", "/greetings", r#"{"name":"Ziggy"}"#).await;
    assert_eq!(status, 201, "{body}");
    assert!(body.contains(r#""message":"Hello, Ziggy!""#), "{body}");
    assert_eq!(
        request(addr, "POST", "/greetings", r#"{"name":" "}"#).await,
        (400, "name must not be empty".into())
    );

    let (status, body) = request(addr, "GET", "/greetings", "").await;
    assert_eq!(status, 200);
    assert!(
        body.starts_with(
            r#"[{"id":1,"name":"Ziggy","message":"Hello, Ziggy!","workflow_id":"greet-"#
        ),
        "{body}"
    );

    loaf.shutdown().await.unwrap();
}

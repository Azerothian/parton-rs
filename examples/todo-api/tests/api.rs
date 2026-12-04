//! End to end: the todo API over a real socket, backed by in-memory SQLite.

use std::net::SocketAddr;

use parton_axum::AxumSlice;
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use sandwich::{Jam, Loaf};
use todo_api::TodosSlice;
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

async fn start() -> (Loaf, SocketAddr) {
    let mut db = ConnectOptions::new("sqlite::memory:");
    db.max_connections(1).sqlx_logging(false);
    let (loaf, report) = Jam::new("t")
        .slice(TodosSlice)
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(SeaOrmSlice::new(db))
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
    (loaf, addr)
}

#[tokio::test]
async fn crud() {
    let (loaf, addr) = start().await;

    assert_eq!(request(addr, "GET", "/todos", "").await, (200, "[]".into()));
    let (status, body) = request(addr, "POST", "/todos", r#"{"title":"buy bread"}"#).await;
    assert_eq!(
        (status, body.as_str()),
        (201, r#"{"id":1,"title":"buy bread","done":false}"#)
    );
    assert_eq!(
        request(addr, "POST", "/todos", r#"{"title":"  "}"#).await,
        (400, "title must not be empty".into())
    );

    let (status, body) = request(addr, "PATCH", "/todos/1", r#"{"done":true}"#).await;
    assert_eq!(
        (status, body.as_str()),
        (200, r#"{"id":1,"title":"buy bread","done":true}"#)
    );
    assert_eq!(
        request(addr, "GET", "/todos/2", "").await,
        (404, "no todo 2".into())
    );
    assert_eq!(request(addr, "DELETE", "/todos/1", "").await.0, 204);
    assert_eq!(request(addr, "GET", "/todos", "").await, (200, "[]".into()));

    loaf.shutdown().await.unwrap();
}

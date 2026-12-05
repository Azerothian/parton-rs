//! End to end: the GraphQL API over a real socket, backed by in-memory SQLite.

use std::net::SocketAddr;

use parton_axum::AxumSlice;
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use sandwich::{Jam, Loaf};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

async fn http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &str,
    body: &str,
) -> (u16, String) {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: t\r\nConnection: close\r\n{headers}\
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

async fn gql(addr: SocketAddr, user: Option<i64>, query: &str) -> Value {
    let headers = user
        .map(|u| format!("x-user-id: {u}\r\n"))
        .unwrap_or_default();
    let body = json!({ "query": query }).to_string();
    let (status, body) = http(addr, "POST", "/graphql", &headers, &body).await;
    assert_eq!(status, 200, "{body}");
    serde_json::from_str(&body).unwrap()
}

async fn start() -> (Loaf, SocketAddr) {
    let mut db = ConnectOptions::new("sqlite::memory:");
    db.max_connections(1).sqlx_logging(false);
    let (loaf, report) = Jam::new("t")
        .slice(library_graphql::slice())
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
async fn graphql_over_http() {
    let (loaf, addr) = start().await;

    let created = gql(
        addr,
        Some(1),
        r#"mutation { models { Author(create: [{ name: "Le Guin", books: { create: [{ title: "The Dispossessed", year: 1974 }] } }]) { name books { total } } } }"#,
    )
    .await;
    assert_eq!(
        created,
        json!({ "data": { "models": { "Author": [{ "name": "Le Guin", "books": { "total": 1 } }] } } })
    );

    // user 2 adds a book; user 1 cannot change it, user 2 can
    gql(
        addr,
        Some(2),
        r#"mutation { models { Book(create: [{ title: "Lavinia", year: 2008 }]) { title } } }"#,
    )
    .await;
    let denied = gql(addr, Some(1), r#"mutation { models { Book(update: [{ where: { title: { eq: "Lavinia" } }, input: { year: 1 } }]) { title } } }"#).await;
    assert_eq!(denied, json!({ "data": { "models": { "Book": [] } } }));
    let allowed = gql(addr, Some(2), r#"mutation { models { Book(update: [{ where: { title: { eq: "Lavinia" } }, input: { year: 2009 } }]) { title year } } }"#).await;
    assert_eq!(
        allowed,
        json!({ "data": { "models": { "Book": [{ "title": "Lavinia", "year": 2009 }] } } })
    );

    // everyone reads every book
    let list = gql(
        addr,
        None,
        "{ models { Book(orderBy: [idASC]) { total edges { node { title author { name } } } } } }",
    )
    .await;
    assert_eq!(
        list,
        json!({ "data": { "models": { "Book": { "total": 2, "edges": [
            { "node": { "title": "The Dispossessed", "author": { "name": "Le Guin" } } },
            { "node": { "title": "Lavinia", "author": null } }
        ] } } } })
    );

    // GET: queries run, mutations are refused; a browser gets GraphiQL
    let (status, body) = http(
        addr,
        "GET",
        "/graphql?query=%7B%20models%20%7B%20Author%20%7B%20total%20%7D%20%7D%20%7D",
        "",
        "",
    )
    .await;
    assert_eq!(
        (status, body.as_str()),
        (200, r#"{"data":{"models":{"Author":{"total":1}}}}"#)
    );
    let (status, _) = http(
        addr,
        "GET",
        "/graphql?query=mutation%20%7B%20__typename%20%7D",
        "",
        "",
    )
    .await;
    assert_eq!(status, 405);
    let (status, body) = http(addr, "GET", "/graphql", "Accept: text/html\r\n", "").await;
    assert_eq!(status, 200);
    assert!(body.contains("GraphiQL"));

    // validation errors come back in gqlize's wording
    let bad = gql(addr, None, "{ models { Book { nope } } }").await;
    assert_eq!(
        bad,
        json!({ "errors": [{ "message": "Cannot query field \"nope\" on type \"BookList\".", "locations": [{ "line": 1, "column": 19 }] }] })
    );

    loaf.shutdown().await.unwrap();
}

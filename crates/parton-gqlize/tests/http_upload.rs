//! CSV uploads over HTTP: the GraphQL multipart request spec on
//! `GqlizeSlice`, its preflight-header guard, and the JSON-only rule for a
//! plain `POST`.

use std::net::SocketAddr;

use gqlize::ormize::describe;
use gqlize::{Models, SchemaOptions};
use parton_axum::AxumSlice;
use parton_gqlize::GqlizeSlice;
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use sandwich::{Jam, Loaf};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

mod task {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "tasks")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub name: String,
        pub done: bool,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

async fn start() -> (Loaf, SocketAddr) {
    start_with(Default::default()).await
}

async fn start_with(limits: gqlize::ormize::csv::CsvLimits) -> (Loaf, SocketAddr) {
    let mut db = ConnectOptions::new("sqlite::memory:");
    db.max_connections(1).sqlx_logging(false);
    let gqlize = GqlizeSlice::new(Models::new().model(describe::<task::Entity>("Task")))
        .unwrap()
        .options(SchemaOptions {
            csv: Some(limits),
            ..Default::default()
        });
    let (loaf, report) = Jam::new("t")
        .slice(gqlize)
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

async fn post(addr: SocketAddr, headers: &str, body: &str) -> (u16, Value) {
    post_bytes(addr, headers, body.as_bytes()).await
}

async fn post_bytes(addr: SocketAddr, headers: &str, body: &[u8]) -> (u16, Value) {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let mut req = format!(
        "POST /graphql HTTP/1.1\r\nHost: t\r\nConnection: close\r\n{headers}Content-Length: {}\r\n\r\n",
        body.len()
    )
    .into_bytes();
    req.extend_from_slice(body);
    s.write_all(&req).await.unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    let status = out.split(' ').nth(1).unwrap().parse().unwrap();
    let body = out.split_once("\r\n\r\n").unwrap().1;
    (status, serde_json::from_str(body).unwrap_or(Value::Null))
}

const BOUNDARY: &str = "XyZzY";

fn multipart(parts: &[(&str, Option<&str>, &str)]) -> String {
    let mut body = String::new();
    for (name, filename, content) in parts {
        body.push_str(&format!("--{BOUNDARY}\r\n"));
        match filename {
            Some(f) => body.push_str(&format!(
                "Content-Disposition: form-data; name=\"{name}\"; filename=\"{f}\"\r\nContent-Type: text/csv\r\n\r\n"
            )),
            None => body.push_str(&format!("Content-Disposition: form-data; name=\"{name}\"\r\n\r\n")),
        }
        body.push_str(content);
        body.push_str("\r\n");
    }
    body.push_str(&format!("--{BOUNDARY}--\r\n"));
    body
}

#[tokio::test]
async fn csv_uploads_over_multipart() {
    let (loaf, addr) = start().await;
    let operations = json!({
        "query": "mutation($f: GQLTUpload) { models { Task(createCsv: $f) { name done } } }",
        "variables": { "f": null }
    })
    .to_string();
    let body = multipart(&[
        ("operations", None, &operations),
        ("map", None, r#"{"0": ["variables.f"]}"#),
        (
            "0",
            Some("tasks.csv"),
            "name,done\r\nWash,yes\r\nDry,no\r\n",
        ),
    ]);
    let ct = format!("Content-Type: multipart/form-data; boundary={BOUNDARY}\r\n");

    // without the preflight header a cross-site form could send this
    let (status, refused) = post(addr, &ct, &body).await;
    assert_eq!(status, 400, "{refused}");

    let headers = format!("{ct}GraphQL-Require-Preflight: 1\r\n");
    let (status, created) = post(addr, &headers, &body).await;
    assert_eq!(status, 200, "{created}");
    assert_eq!(
        created,
        json!({ "data": { "models": { "Task": [{ "name": "Wash", "done": true }, { "name": "Dry", "done": false }] } } })
    );

    // a multi-file import, one file mapped into a list of inputs
    let operations = json!({
        "query": "mutation($files: [CsvImportFile!]!) { csvImport(files: $files) { files { name count } } }",
        "variables": { "files": [{ "model": "Task", "operation": "update", "keys": ["name"], "file": null }] }
    })
    .to_string();
    let body = multipart(&[
        ("operations", None, &operations),
        ("map", None, r#"{"a": ["variables.files.0.file"]}"#),
        ("a", Some("done.csv"), "name,done\nDry,true\n"),
    ]);
    let (status, imported) = post(addr, &headers, &body).await;
    assert_eq!(status, 200, "{imported}");
    assert_eq!(
        imported,
        json!({ "data": { "csvImport": { "files": [{ "name": "Task.update", "count": 1 }] } } })
    );

    // a map naming a file the request lacks
    let body = multipart(&[
        ("operations", None, &operations),
        ("map", None, r#"{"b": ["variables.files.0.file"]}"#),
    ]);
    let (status, _) = post(addr, &headers, &body).await;
    assert_eq!(status, 400);

    // a plain POST must be JSON
    let query = json!({ "query": "{ models { Task { total } } }" }).to_string();
    let (status, _) = post(addr, "Content-Type: text/plain\r\n", &query).await;
    assert_eq!(status, 415);
    let (status, total) = post(addr, "Content-Type: application/json\r\n", &query).await;
    assert_eq!(status, 200);
    assert_eq!(
        total,
        json!({ "data": { "models": { "Task": { "total": 2 } } } })
    );
    loaf.shutdown().await.unwrap();
}

/// A file arrives as bytes: one that is not UTF-8 is read as csv-parse
/// reads it (invalid bytes become U+FFFD), and one over the CSV byte limit
/// fails on its size as gqlize's does (`CSV_TOO_LARGE`), not on the
/// request's.
#[tokio::test]
async fn files_are_bytes_up_to_the_csv_limit() {
    let (loaf, addr) = start_with(gqlize::ormize::csv::CsvLimits {
        max_bytes: 64,
        ..Default::default()
    })
    .await;
    let headers = format!(
        "Content-Type: multipart/form-data; boundary={BOUNDARY}\r\nGraphQL-Require-Preflight: 1\r\n"
    );
    let operations = json!({
        "query": "mutation($f: GQLTUpload) { models { Task(createCsv: $f) { name done } } }",
        "variables": { "f": null }
    })
    .to_string();
    let body = |file: &[u8]| -> Vec<u8> {
        let head = multipart(&[
            ("operations", None, &operations),
            ("map", None, r#"{"0": ["variables.f"]}"#),
        ]);
        let mut out = head
            .strip_suffix(&format!("--{BOUNDARY}--\r\n"))
            .unwrap()
            .as_bytes()
            .to_vec();
        out.extend_from_slice(
            format!("--{BOUNDARY}\r\nContent-Disposition: form-data; name=\"0\"; filename=\"t.csv\"\r\nContent-Type: text/csv\r\n\r\n").as_bytes(),
        );
        out.extend_from_slice(file);
        out.extend_from_slice(format!("\r\n--{BOUNDARY}--\r\n").as_bytes());
        out
    };
    // Latin-1 "Café": not UTF-8
    let (status, created) =
        post_bytes(addr, &headers, &body(b"name,done\r\nCaf\xe9,yes\r\n")).await;
    assert_eq!(status, 200, "{created}");
    assert_eq!(
        created,
        json!({ "data": { "models": { "Task": [{ "name": "Caf\u{fffd}", "done": true }] } } })
    );
    let big = format!("name,done\n{}", "Mop,no\n".repeat(20));
    let (status, refused) = post_bytes(addr, &headers, &body(big.as_bytes())).await;
    assert_eq!(status, 200, "{refused}");
    assert_eq!(
        refused["errors"][0]["message"],
        json!("The CSV is larger than the 64-byte limit")
    );
    loaf.shutdown().await.unwrap();
}

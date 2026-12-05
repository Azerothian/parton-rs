//! Subscriptions over a websocket: `GqlizeSlice` speaks graphql-transport-ws
//! (the `graphql-ws` client), and refuses a foreign `Origin`.

use std::net::SocketAddr;

use futures_util::{SinkExt, StreamExt};
use gqlize::ormize::describe;
use gqlize::schema::SubscriptionField;
use gqlize::{Models, SchemaOptions};
use parton_axum::AxumSlice;
use parton_gqlize::GqlizeSlice;
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use sandwich::{Jam, Loaf};
use serde_json::{json, Value};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;

mod note {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "notes")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub body: String,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

async fn start() -> (Loaf, SocketAddr) {
    let mut options = SchemaOptions::default();
    options.extend_subscription.insert(
        "ticks".into(),
        SubscriptionField::new("Int!", |c| async move {
            let to = c.args["to"].as_i64().unwrap_or(0);
            Ok(futures_util::stream::iter((1..=to).map(|n| Ok(json!({ "ticks": n })))).boxed())
        })
        .arg("to", "Int!"),
    );
    let gqlize = GqlizeSlice::new(Models::new().model(describe::<note::Entity>("Note")))
        .unwrap()
        .options(options)
        .ws_origins(["https://app.example"]);
    let mut db = ConnectOptions::new("sqlite::memory:");
    db.max_connections(1).sqlx_logging(false);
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

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn connect(addr: SocketAddr, origin: Option<&str>, protocol: bool) -> Result<Ws, u16> {
    let mut req = format!("ws://{addr}/graphql")
        .into_client_request()
        .unwrap();
    if protocol {
        req.headers_mut().insert(
            "Sec-WebSocket-Protocol",
            "graphql-transport-ws".parse().unwrap(),
        );
    }
    if let Some(o) = origin {
        req.headers_mut().insert("Origin", o.parse().unwrap());
    }
    match tokio_tungstenite::connect_async(req).await {
        Ok((ws, _)) => Ok(ws),
        Err(tokio_tungstenite::tungstenite::Error::Http(r)) => Err(r.status().as_u16()),
        Err(e) => panic!("{e}"),
    }
}

async fn send(ws: &mut Ws, v: Value) {
    ws.send(Message::Text(v.to_string().into())).await.unwrap();
}

/// The next JSON message, or the close code.
async fn recv(ws: &mut Ws) -> Result<Value, u16> {
    loop {
        match ws.next().await {
            Some(Ok(Message::Text(t))) => return Ok(serde_json::from_str(&t).unwrap()),
            Some(Ok(Message::Close(f))) => return Err(f.map(|f| u16::from(f.code)).unwrap_or(0)),
            Some(Ok(_)) => continue,
            _ => return Err(0),
        }
    }
}

#[tokio::test]
async fn subscriptions_over_graphql_transport_ws() {
    let (loaf, addr) = start().await;
    let mut ws = connect(addr, Some(&format!("http://{addr}")), true)
        .await
        .unwrap();
    send(&mut ws, json!({ "type": "connection_init" })).await;
    assert_eq!(recv(&mut ws).await, Ok(json!({ "type": "connection_ack" })));
    send(&mut ws, json!({ "type": "ping" })).await;
    assert_eq!(recv(&mut ws).await, Ok(json!({ "type": "pong" })));
    send(
        &mut ws,
        json!({ "id": "1", "type": "subscribe", "payload": { "query": "subscription($to: Int!) { ticks(to: $to) }", "variables": { "to": 2 } } }),
    )
    .await;
    assert_eq!(
        recv(&mut ws).await,
        Ok(json!({ "id": "1", "type": "next", "payload": { "data": { "ticks": 1 } } }))
    );
    assert_eq!(
        recv(&mut ws).await,
        Ok(json!({ "id": "1", "type": "next", "payload": { "data": { "ticks": 2 } } }))
    );
    assert_eq!(
        recv(&mut ws).await,
        Ok(json!({ "id": "1", "type": "complete" }))
    );
    // a query is one `next`; a bad operation an `error`
    send(&mut ws, json!({ "id": "2", "type": "subscribe", "payload": { "query": "{ models { Note { total } } }" } })).await;
    assert_eq!(
        recv(&mut ws).await,
        Ok(
            json!({ "id": "2", "type": "next", "payload": { "data": { "models": { "Note": { "total": 0 } } } } })
        )
    );
    assert_eq!(
        recv(&mut ws).await,
        Ok(json!({ "id": "2", "type": "complete" }))
    );
    send(
        &mut ws,
        json!({ "id": "3", "type": "subscribe", "payload": { "query": "subscription { nope }" } }),
    )
    .await;
    let err = recv(&mut ws).await.unwrap();
    assert_eq!(
        (err["id"].clone(), err["type"].clone()),
        (json!("3"), json!("error"))
    );
    assert_eq!(
        err["payload"][0]["message"],
        json!("Cannot query field \"nope\" on type \"Subscription\".")
    );

    // subscribing before `connection_init`: 4401; no subprotocol: 4406
    let mut ws = connect(addr, None, true).await.unwrap();
    send(
        &mut ws,
        json!({ "id": "1", "type": "subscribe", "payload": { "query": "{ __typename }" } }),
    )
    .await;
    assert_eq!(recv(&mut ws).await, Err(4401));
    let mut ws = connect(addr, None, false).await.unwrap();
    assert_eq!(recv(&mut ws).await, Err(4406));
    // a page on another site may not open it; a listed one may
    assert_eq!(
        connect(addr, Some("https://evil.example"), true)
            .await
            .err(),
        Some(403)
    );
    assert!(connect(addr, Some("https://app.example"), true)
        .await
        .is_ok());
    loaf.shutdown().await.unwrap();
}

//! `AxumSlice::with_connect_info`: handlers and middleware see the peer's
//! address through `ConnectInfo<SocketAddr>`.

use std::net::SocketAddr;

use axum::extract::{ConnectInfo, Request};
use axum::http::HeaderValue;
use axum::middleware::{self, Next};
use axum::routing::get;
use axum::Router;
use parton_axum::{AxumSlice, HTTP_LAYERS, HTTP_ROUTES};
use sandwich::{Jam, Loaf};

async fn peer(ConnectInfo(addr): ConnectInfo<SocketAddr>) -> String {
    addr.to_string()
}

/// Loads `axum` with a `/peer` route and a middleware that reads the peer
/// address from the request extensions (as a rate limiter would).
async fn start(axum: AxumSlice) -> (Loaf, SocketAddr) {
    let (loaf, report) = Jam::new("t").slice(axum).load().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.push(HTTP_ROUTES, "test", |_cx, r: Router<Loaf>| async move {
        Ok(r.route("/peer", get(peer)))
    })
    .unwrap();
    loaf.push(HTTP_LAYERS, "test", |_cx, app: Router| async move {
        Ok(
            app.layer(middleware::from_fn(|req: Request, next: Next| async move {
                let seen = req
                    .extensions()
                    .get::<ConnectInfo<SocketAddr>>()
                    .map(|c| c.0.ip().to_string())
                    .unwrap_or_else(|| "none".into());
                let mut res = next.run(req).await;
                res.headers_mut()
                    .insert("x-peer-ip", HeaderValue::from_str(&seen).unwrap());
                res
            })),
        )
    })
    .unwrap();
    loaf.start().await.unwrap();
    let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
    (loaf, addr)
}

#[tokio::test]
async fn bind_with_connect_info_passes_the_peer_address() {
    let (loaf, addr) = start(AxumSlice::bind("127.0.0.1:0").with_connect_info()).await;
    assert!(loaf.get::<AxumSlice>().unwrap().connect_info_enabled());
    let res = reqwest::get(format!("http://{addr}/peer")).await.unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.headers()["x-peer-ip"], "127.0.0.1");
    let body = res.text().await.unwrap();
    let peer: SocketAddr = body.parse().unwrap();
    assert_eq!(peer.ip().to_string(), "127.0.0.1");
    assert_ne!(
        peer.port(),
        addr.port(),
        "the client's port, not the server's"
    );
    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn from_listener_with_connect_info_passes_the_peer_address() {
    let std = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let (loaf, addr) = start(AxumSlice::from_listener(std).with_connect_info()).await;
    let res = reqwest::get(format!("http://{addr}/peer")).await.unwrap();
    assert_eq!(res.status(), 200);
    assert_eq!(res.headers()["x-peer-ip"], "127.0.0.1");
    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn without_connect_info_the_extractor_is_rejected() {
    let (loaf, addr) = start(AxumSlice::bind("127.0.0.1:0")).await;
    assert!(!loaf.get::<AxumSlice>().unwrap().connect_info_enabled());
    let res = reqwest::get(format!("http://{addr}/peer")).await.unwrap();
    assert_eq!(
        res.status(),
        500,
        "ConnectInfo is missing without the option"
    );
    assert_eq!(res.headers()["x-peer-ip"], "none");
    loaf.shutdown().await.unwrap();
}

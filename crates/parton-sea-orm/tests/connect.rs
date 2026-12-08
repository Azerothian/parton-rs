//! `SeaOrmSlice`'s `INITIALIZE` against a Postgres that drops connections
//! while they are made: retried up to the connect timeout, then a clear
//! error (no database needed); with `DATABASE_URL` (Postgres), a server
//! whose first connections are dropped is connected to.
#![cfg(feature = "postgres")]

use std::time::{Duration, Instant};

use parton_sea_orm::SeaOrmSlice;
use sandwich::Jam;

/// A TCP proxy to `upstream` (`None`: nowhere) on a port of its own: drops
/// the first `drop` connections at once (closed before a byte is read), then forwards.
async fn dropping_proxy(upstream: Option<String>, drop: usize) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut dropped = 0;
        while let Ok((mut inbound, _)) = listener.accept().await {
            let Some(upstream) = upstream.clone().filter(|_| dropped >= drop) else {
                dropped += 1;
                std::mem::drop(inbound);
                continue;
            };
            tokio::spawn(async move {
                if let Ok(mut out) = tokio::net::TcpStream::connect(&upstream).await {
                    let _ = tokio::io::copy_bidirectional(&mut inbound, &mut out).await;
                }
            });
        }
    });
    addr.to_string()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_that_drops_every_connection_fails_start_after_the_timeout() {
    let proxy = dropping_proxy(None, usize::MAX).await;
    let (loaf, _) = Jam::new("t")
        .slice(
            SeaOrmSlice::from_url(format!("postgres://u:p@{proxy}/db"))
                .connect_timeout(Duration::from_millis(1500)),
        )
        .load()
        .await
        .unwrap();
    let started = Instant::now();
    let e = loaf.start().await.unwrap_err();
    let took = started.elapsed();
    assert!(
        took >= Duration::from_millis(1400) && took < Duration::from_secs(10),
        "{took:?}"
    );
    let msg = format!("{e:?}");
    assert!(
        msg.contains("cannot connect to the database: still failing after 1.5s")
            && msg.contains("PARTON_DB_CONNECT_TIMEOUT"),
        "{msg}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn start_retries_a_server_that_drops_the_first_connections() {
    let url = match std::env::var("DATABASE_URL") {
        Ok(u) if u.starts_with("postgres") => u,
        _ => {
            eprintln!("skipped: set DATABASE_URL (Postgres) to run");
            return;
        }
    };
    // postgres://user:pass@host:port/db: the proxy in place of host:port
    let (scheme, rest) = url.split_once("://").unwrap();
    let (userinfo, hostpath) = rest.rsplit_once('@').unwrap();
    let (hostport, path) = hostpath.split_once('/').unwrap_or((hostpath, ""));
    let proxy = dropping_proxy(Some(hostport.to_string()), 3).await;
    let (loaf, _) = Jam::new("t")
        .slice(
            SeaOrmSlice::from_url(format!("{scheme}://{userinfo}@{proxy}/{path}"))
                .connect_timeout(Duration::from_secs(30)),
        )
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    db.ping().await.unwrap();
    loaf.shutdown().await.unwrap();
}

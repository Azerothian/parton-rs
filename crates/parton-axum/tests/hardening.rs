//! Server hardening, against a real server on 127.0.0.1:0: the client
//! address (only from trusted proxies), the connection limit, the idle
//! timeout (never an active request, an event stream or a websocket), and
//! `503` for requests still running when the drain times out (after which
//! the other slices' `SHUTDOWN` handlers run).

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::Path;
use axum::response::sse::{Event, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use futures::{SinkExt, StreamExt};
use parton_axum::{AxumSlice, Cidr, ClientIp, HTTP_ROUTES};
use sandwich::{events, slice, Dep, Error, Jam, Loaf};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Notify;

#[derive(Default)]
struct Routes {
    /// At this slice's `SHUTDOWN`: whether the server had stopped.
    server_stopped_at_shutdown: Mutex<Option<bool>>,
    /// Number of `/sleep/{ms}` requests that have entered their handler.
    sleep_started: AtomicUsize,
    sleep_notify: Notify,
    /// Set when `/raw`'s reader saw its socket end.
    raw_reader_ended: AtomicBool,
    raw_reader_notify: Notify,
}

#[slice(name = "routes", depends(AxumSlice))]
impl Routes {
    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        let for_sleep = self.clone();
        let for_raw = self.clone();
        Ok(r.route("/ip", get(ip))
            .route(
                "/sleep/{ms}",
                get(move |path: Path<u64>| {
                    let routes = for_sleep.clone();
                    async move { sleep(routes, path).await }
                }),
            )
            .route("/sse", get(sse))
            .route("/ws", get(ws))
            .route(
                "/raw",
                get(move |req: axum::extract::Request| {
                    let routes = for_raw.clone();
                    async move { raw(routes, req).await }
                }),
            ))
    }

    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>, axum: Dep<AxumSlice>) -> Result<(), Error> {
        *self.server_stopped_at_shutdown.lock().unwrap() = Some(!axum.is_serving());
        Ok(())
    }
}

async fn ip(c: ClientIp) -> String {
    c.0
}

async fn sleep(routes: Arc<Routes>, Path(ms): Path<u64>) -> &'static str {
    routes.sleep_started.fetch_add(1, Ordering::SeqCst);
    routes.sleep_notify.notify_waiters();
    tokio::time::sleep(Duration::from_millis(ms)).await;
    "slept"
}

/// Three events, 200 ms apart (longer than the test's 120 ms idle timeout).
async fn sse() -> Sse<impl futures::Stream<Item = Result<Event, Infallible>>> {
    Sse::new(futures::stream::iter(0..3).then(|i| async move {
        if i > 0 {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        Ok(Event::default().data(format!("tick {i}")))
    }))
}

async fn ws(up: WebSocketUpgrade) -> Response {
    up.on_upgrade(|mut s: WebSocket| async move {
        while let Some(Ok(m)) = s.recv().await {
            if let Message::Text(t) = m {
                if s.send(Message::Text(t)).await.is_err() {
                    break;
                }
            }
        }
    })
}

/// A raw upgrade, read and written from two tasks (`tokio::io::split`):
/// the reader parks first, the writer polls the socket last.
async fn raw(routes: Arc<Routes>, mut req: axum::extract::Request) -> Response {
    let on = hyper::upgrade::on(&mut req);
    tokio::spawn(async move {
        let Ok(up) = on.await else { return };
        let (mut r, mut w) = tokio::io::split(hyper_util::rt::TokioIo::new(up));
        let (ended_tx, ended_rx) = tokio::sync::oneshot::channel::<()>();
        let parked = Arc::new(Notify::new());
        let parked_tx = parked.clone();
        let reader = tokio::spawn(async move {
            let mut b = [0u8; 16];
            parked_tx.notify_one();
            // the client never sends: parked here until the socket ends
            while let Ok(n) = r.read(&mut b).await {
                if n == 0 {
                    break;
                }
            }
            routes.raw_reader_ended.store(true, Ordering::SeqCst);
            routes.raw_reader_notify.notify_waiters();
            let _ = ended_tx.send(());
            r
        });
        parked.notified().await;
        tokio::time::sleep(Duration::from_millis(15)).await;
        let _ = w.write_all(b"hi").await;
        let _ = w.flush().await;
        // hold the write half (not polling it) until the reader is done
        let _ = ended_rx.await;
        let r = reader.await;
        drop((r, w));
    });
    Response::builder()
        .status(axum::http::StatusCode::SWITCHING_PROTOCOLS)
        .header(axum::http::header::CONNECTION, "upgrade")
        .header(axum::http::header::UPGRADE, "raw")
        .body(axum::body::Body::empty())
        .unwrap()
}

/// Settings the environment cannot change: no trusted proxies, no limit,
/// no idle timeout.
fn axum() -> AxumSlice {
    AxumSlice::bind("127.0.0.1:0")
        .trusted_proxies(Vec::new())
        .max_connections(0)
        .idle_timeout(Duration::ZERO)
}

async fn start(axum: AxumSlice) -> (Loaf, SocketAddr, Arc<Routes>) {
    let routes = Arc::new(Routes::default());
    let (loaf, report) = Jam::new("t")
        .slice(axum)
        .slice_arc(routes.clone())
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
    (loaf, addr, routes)
}

/// Send a GET on `s` (kept alive unless `close`) with `extra` header lines.
async fn send(s: &mut TcpStream, path: &str, extra: &str, close: bool) {
    send_bytes(s, path, extra.as_bytes(), close).await
}

/// [`send`] with header lines that need not be text.
async fn send_bytes(s: &mut TcpStream, path: &str, extra: &[u8], close: bool) {
    let conn = if close { "close" } else { "keep-alive" };
    let mut req = format!("GET {path} HTTP/1.1\r\nHost: t\r\nConnection: {conn}\r\n").into_bytes();
    req.extend_from_slice(extra);
    req.extend_from_slice(b"\r\n");
    s.write_all(&req).await.unwrap();
}

/// Read a chunked response to its last chunk: (head, body as received).
async fn read_chunked(s: &mut TcpStream) -> (String, String) {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    while !buf.ends_with(b"0\r\n\r\n") {
        let n = s.read(&mut chunk).await.unwrap();
        assert!(
            n > 0,
            "closed mid-stream: {}",
            String::from_utf8_lossy(&buf)
        );
        buf.extend_from_slice(&chunk[..n]);
    }
    let text = String::from_utf8_lossy(&buf).to_string();
    let (head, body) = text.split_once("\r\n\r\n").unwrap();
    (head.to_string(), body.to_string())
}

/// Read one response with a `Content-Length` body: (status, body).
async fn read_response(s: &mut TcpStream) -> std::io::Result<(u16, String)> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buf[..end]).to_string();
            let len: usize = head
                .lines()
                .find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.eq_ignore_ascii_case("content-length")
                        .then(|| v.trim().parse().ok())?
                })
                .unwrap_or(0);
            if buf.len() >= end + 4 + len {
                let status = head
                    .split(' ')
                    .nth(1)
                    .and_then(|c| c.parse().ok())
                    .unwrap_or(0);
                let body = String::from_utf8_lossy(&buf[end + 4..end + 4 + len]).to_string();
                return Ok((status, body));
            }
        }
        let n = s.read(&mut chunk).await?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        buf.extend_from_slice(&chunk[..n]);
    }
}

async fn fetch(addr: SocketAddr, path: &str, extra: &str) -> (u16, String) {
    let mut s = TcpStream::connect(addr).await.unwrap();
    send(&mut s, path, extra, true).await;
    read_response(&mut s).await.unwrap()
}

/// Whether the server closes `s` within `within` (reads nothing more).
async fn closed_within(s: &mut TcpStream, within: Duration) -> bool {
    let mut b = [0u8; 64];
    matches!(
        tokio::time::timeout(within, s.read(&mut b)).await,
        Ok(Ok(0)) | Ok(Err(_))
    )
}

#[tokio::test]
async fn the_client_address_comes_only_from_trusted_proxies() {
    let spoof = "X-Forwarded-For: 6.6.6.6, 1.2.3.4\r\n";

    // no trusted proxies: the peer, whatever the header says
    let (loaf, addr, _) = start(axum()).await;
    assert_eq!(fetch(addr, "/ip", spoof).await, (200, "127.0.0.1".into()));
    assert_eq!(fetch(addr, "/ip", "").await, (200, "127.0.0.1".into()));
    loaf.shutdown().await.unwrap();

    // the peer is a trusted proxy: the rightmost entry that is not one
    let trusted = Cidr::parse_list("127.0.0.1, 10.0.0.0/8").unwrap();
    let (loaf, addr, _) = start(axum().trusted_proxies(trusted)).await;
    assert_eq!(fetch(addr, "/ip", spoof).await, (200, "1.2.3.4".into()));
    let two_hops = "X-Forwarded-For: 6.6.6.6, 1.2.3.4\r\nX-Forwarded-For: 10.0.0.7\r\n";
    assert_eq!(fetch(addr, "/ip", two_hops).await, (200, "1.2.3.4".into()));
    assert_eq!(fetch(addr, "/ip", "").await, (200, "127.0.0.1".into()));
    // a line that is not text (what nginx forwards for a client that sent
    // `\xff`) still has the proxy's entry, and never names the proxy
    for (line, want) in [
        (&b"X-Forwarded-For: \xff, 1.2.3.4\r\n"[..], Some("1.2.3.4")),
        (&b"X-Forwarded-For: \xff\r\n"[..], None),
    ] {
        let mut s = TcpStream::connect(addr).await.unwrap();
        send_bytes(&mut s, "/ip", line, true).await;
        let (status, ip) = read_response(&mut s).await.unwrap();
        assert_eq!(status, 200);
        match want {
            Some(want) => assert_eq!(ip, want),
            None => assert!(ip.parse::<std::net::IpAddr>().is_err(), "{ip}"),
        }
    }
    loaf.shutdown().await.unwrap();

    // trusted proxies, but the peer is not one: its header is ignored
    let others = Cidr::parse_list("10.0.0.0/8").unwrap();
    let (loaf, addr, _) = start(axum().trusted_proxies(others)).await;
    assert_eq!(fetch(addr, "/ip", spoof).await, (200, "127.0.0.1".into()));
    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn at_the_connection_limit_new_connections_wait() {
    let (loaf, addr, _) = start(axum().max_connections(1)).await;

    let mut first = TcpStream::connect(addr).await.unwrap();
    send(&mut first, "/ip", "", false).await;
    assert_eq!(read_response(&mut first).await.unwrap().0, 200);

    // the second connection is not served while the first is open
    let mut second = TcpStream::connect(addr).await.unwrap();
    send(&mut second, "/ip", "", true).await;
    let waited = tokio::time::timeout(Duration::from_millis(200), read_response(&mut second)).await;
    assert!(waited.is_err(), "served past the limit: {waited:?}");

    // the first closes: the second is served
    drop(first);
    let served = tokio::time::timeout(Duration::from_secs(5), read_response(&mut second))
        .await
        .expect("the waiting connection was never served")
        .unwrap();
    assert_eq!(served, (200, "127.0.0.1".into()));
    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn idle_connections_close_but_requests_streams_and_websockets_do_not() {
    let idle = Duration::from_millis(120);
    let (loaf, addr, _) = start(axum().idle_timeout(idle)).await;

    // Run all five independent checks concurrently.
    let kept_alive = async {
        // a kept-alive connection with nothing in flight is closed
        let mut s = TcpStream::connect(addr).await.unwrap();
        send(&mut s, "/ip", "", false).await;
        assert_eq!(read_response(&mut s).await.unwrap().0, 200);
        let started = Instant::now();
        assert!(
            closed_within(&mut s, Duration::from_secs(3)).await,
            "the idle connection stayed open"
        );
        assert!(started.elapsed() >= idle / 2, "closed too soon");
    };

    let silent = async {
        // so is one that never sends a request
        let mut silent = TcpStream::connect(addr).await.unwrap();
        assert!(closed_within(&mut silent, Duration::from_secs(3)).await);
    };

    let long_request = async {
        // a request running longer than the idle timeout is not idle: it is
        // answered, and the connection stays open for the next one (hyper would
        // finish the first even when closing, but not take a second)
        let mut s = TcpStream::connect(addr).await.unwrap();
        send(&mut s, "/sleep/350", "", false).await;
        assert_eq!(
            read_response(&mut s).await.unwrap(),
            (200, "slept".into()),
            "an active request was cut"
        );
        send(&mut s, "/ip", "", false).await;
        assert_eq!(
            read_response(&mut s).await.unwrap().0,
            200,
            "the connection was closing during the request"
        );
    };

    let event_stream = async {
        // an event stream with gaps longer than the idle timeout is not idle:
        // it runs to its end, and the connection stays open
        let mut s = TcpStream::connect(addr).await.unwrap();
        send(&mut s, "/sse", "", false).await;
        let (head, body) = read_chunked(&mut s).await;
        assert!(
            !head.to_ascii_lowercase().contains("connection: close"),
            "{head}"
        );
        for i in 0..3 {
            assert!(body.contains(&format!("data: tick {i}")), "{body}");
        }
        send(&mut s, "/ip", "", false).await;
        assert_eq!(
            read_response(&mut s).await.unwrap().0,
            200,
            "the connection was closing during the stream"
        );
    };

    let websocket = async {
        // a websocket quiet for longer than the idle timeout stays open
        let (mut sock, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws"))
            .await
            .unwrap();
        tokio::time::sleep(idle * 3).await;
        sock.send(tokio_tungstenite::tungstenite::Message::text("still here"))
            .await
            .expect("the websocket was closed");
        let echo = tokio::time::timeout(Duration::from_secs(3), sock.next())
            .await
            .expect("no echo")
            .expect("the websocket ended")
            .unwrap();
        assert_eq!(echo.to_text().unwrap(), "still here");
        sock.close(None).await.ok();
    };

    tokio::join!(kept_alive, silent, long_request, event_stream, websocket);
    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_request_still_running_at_the_drain_deadline_gets_503() {
    let timeout = Duration::from_millis(300);
    let (loaf, addr, routes) = start(axum().shutdown_timeout(timeout)).await;

    let slow = tokio::spawn(async move { fetch(addr, "/sleep/10000", "").await });
    let quick = tokio::spawn(async move { fetch(addr, "/sleep/100", "").await });
    while routes.sleep_started.load(Ordering::SeqCst) < 2 {
        routes.sleep_notify.notified().await;
    }

    let started = Instant::now();
    loaf.shutdown().await.unwrap();
    let took = started.elapsed();

    assert_eq!(quick.await.unwrap(), (200, "slept".into()));
    let (status, body) = slow.await.unwrap();
    assert_eq!(status, 503, "{body}");
    assert!(took >= timeout, "stopped before the timeout: {took:?}");
    assert!(
        took < timeout + parton_axum::DRAIN_GRACE + Duration::from_secs(1),
        "took {took:?}"
    );
    // axum:drain ran (and stopped the server) before this slice's SHUTDOWN
    assert_eq!(
        *routes.server_stopped_at_shutdown.lock().unwrap(),
        Some(true)
    );
}

#[tokio::test]
async fn a_websocket_keeps_its_slot_and_closes_when_the_drain_ends() {
    let (loaf, addr, _) = start(
        axum()
            .max_connections(1)
            .shutdown_timeout(Duration::from_secs(5)),
    )
    .await;

    // an open websocket holds the only slot
    let (mut sock, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws"))
        .await
        .unwrap();
    let mut second = TcpStream::connect(addr).await.unwrap();
    send(&mut second, "/ip", "", true).await;
    let waited = tokio::time::timeout(Duration::from_millis(200), read_response(&mut second)).await;
    assert!(waited.is_err(), "served past the limit: {waited:?}");

    // it closes: the waiting connection is served
    sock.close(None).await.unwrap();
    while sock.next().await.is_some() {}
    let served = tokio::time::timeout(Duration::from_secs(5), read_response(&mut second))
        .await
        .expect("the waiting connection was never served")
        .unwrap();
    assert_eq!(served.0, 200);

    // a websocket still open at shutdown is closed when the drain ends (no
    // request in flight: at once, not at the timeout)
    let (mut sock, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws"))
        .await
        .unwrap();
    let started = Instant::now();
    loaf.shutdown().await.unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(1) + parton_axum::DRAIN_GRACE,
        "took {:?}",
        started.elapsed()
    );
    let ended = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match sock.next().await {
                None | Some(Err(_)) => return,
                Some(Ok(m)) if m.is_close() => return,
                Some(Ok(_)) => {}
            }
        }
    })
    .await;
    assert!(ended.is_ok(), "the websocket outlived the server");
}

#[tokio::test]
async fn limits_out_of_range_fail_start() {
    for axum in [
        axum().max_connections(usize::MAX),
        axum().idle_timeout(Duration::MAX),
    ] {
        let (loaf, report) = Jam::new("t").slice(axum).load().await.unwrap();
        assert!(report.failures.is_empty(), "{:?}", report.failures);
        assert!(loaf.start().await.is_err());
        assert!(!loaf.get::<AxumSlice>().unwrap().is_serving());
    }
}

#[tokio::test]
async fn an_upgraded_socket_split_across_tasks_is_closed_in_both_directions() {
    let (loaf, addr, routes) = start(axum().shutdown_timeout(Duration::from_secs(5))).await;

    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(b"GET /raw HTTP/1.1\r\nHost: t\r\nConnection: upgrade\r\nUpgrade: raw\r\n\r\n")
        .await
        .unwrap();
    // the 101, then what the writer sent (so it polled the socket last)
    let mut buf = Vec::new();
    let mut chunk = [0u8; 256];
    while !(buf.windows(4).any(|w| w == b"\r\n\r\n") && buf.ends_with(b"hi")) {
        let n = tokio::time::timeout(Duration::from_secs(3), s.read(&mut chunk))
            .await
            .expect("no upgrade")
            .unwrap();
        assert!(n > 0, "{}", String::from_utf8_lossy(&buf));
        buf.extend_from_slice(&chunk[..n]);
    }
    assert!(
        buf.starts_with(b"HTTP/1.1 101"),
        "{}",
        String::from_utf8_lossy(&buf)
    );
    assert!(!routes.raw_reader_ended.load(Ordering::SeqCst));

    // the drain ends at once (no request in flight): the parked reader is
    // woken although the writer was the last to poll
    loaf.shutdown().await.unwrap();
    let woke = tokio::time::timeout(Duration::from_secs(3), async {
        while !routes.raw_reader_ended.load(Ordering::SeqCst) {
            routes.raw_reader_notify.notified().await;
        }
    })
    .await;
    assert!(woke.is_ok(), "the reader was never woken by the cut");
}

/// Shut down with one request still running past the drain deadline and
/// return what it got.
async fn answer_at_the_drain_deadline(axum: AxumSlice) -> (u16, String) {
    let (loaf, addr, routes) = start(axum.shutdown_timeout(Duration::from_millis(200))).await;
    let slow = tokio::spawn(async move {
        let res = reqwest::get(format!("http://{addr}/sleep/10000"))
            .await
            .unwrap();
        let close = res.headers().get("connection").cloned();
        assert_eq!(close.as_ref().map(|v| v.as_bytes()), Some(&b"close"[..]));
        (res.status().as_u16(), res.text().await.unwrap())
    });
    while routes.sleep_started.load(Ordering::SeqCst) < 1 {
        routes.sleep_notify.notified().await;
    }
    loaf.shutdown().await.unwrap();
    slow.await.unwrap()
}

#[tokio::test]
async fn the_drain_deadline_answer_uses_the_apps_error_shape() {
    // the default: plain text
    let (status, body) = answer_at_the_drain_deadline(axum()).await;
    assert_eq!(
        (status, body.as_str()),
        (503, "the server is shutting down")
    );

    // the error formatter renders it, like any other error
    let formatted = axum().error_formatter(|e: parton_axum::ErrorInfo| {
        let body = serde_json::json!({ "error": e.code, "message": e.message });
        (e.status, axum::Json(body)).into_response()
    });
    let (status, body) = answer_at_the_drain_deadline(formatted).await;
    assert_eq!(status, 503);
    let body: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        body,
        serde_json::json!({ "error": "unavailable", "message": "the server is shutting down" })
    );

    // the app's own drain response wins over the formatter
    let custom = axum()
        .error_formatter(|e: parton_axum::ErrorInfo| e.status.into_response())
        .drain_response(|| {
            (
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                [("retry-after", "5")],
                "come back later",
            )
                .into_response()
        });
    let (status, body) = answer_at_the_drain_deadline(custom).await;
    assert_eq!((status, body.as_str()), (503, "come back later"));
}

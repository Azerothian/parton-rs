//! The accept loop: a connection limit, an idle timeout for connections
//! with no request in flight, a graceful drain, and `503` for requests
//! still running when the drain times out.

use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{header, HeaderValue, Request, Response, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder;
use hyper_util::service::TowerToHyperService;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, watch, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tower::ServiceExt;

/// How long requests answered `503` at the drain deadline get to be
/// written before their connections are aborted (and how long upgraded
/// connections get to close once the drain ends).
pub const DRAIN_GRACE: Duration = Duration::from_secs(1);

/// Builds the response for a request still running at the drain deadline
/// (`AxumSlice::drain_response`, else the error formatter, else
/// [`plain_unavailable`]). `Connection: close` is added to whatever it
/// returns.
pub(crate) type DrainResponse = Arc<dyn Fn() -> Response<Body> + Send + Sync>;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    /// `0`: no limit.
    pub max_connections: usize,
    pub idle_timeout: Option<Duration>,
    pub shutdown_timeout: Duration,
    /// Expose `ConnectInfo<SocketAddr>` to handlers/middleware (`AxumSlice::with_connect_info`).
    pub connect_info: bool,
}

/// Serve `app` on `listener` until `stop` fires (or its sender is
/// dropped), then drain: stop accepting, close idle connections, let the
/// requests in flight finish for up to `shutdown_timeout`, answer `503` to
/// those whose response has not started, give those [`DRAIN_GRACE`] to be
/// written, and abort what is left. Then close every upgraded connection
/// (websockets: they never finish on their own) and wait up to
/// [`DRAIN_GRACE`] for their handlers to let go of them.
pub(crate) async fn serve(
    listener: TcpListener,
    app: Router,
    limits: Limits,
    drain_response: DrainResponse,
    mut stop: oneshot::Receiver<()>,
) -> io::Result<()> {
    let slots =
        (limits.max_connections > 0).then(|| Arc::new(Semaphore::new(limits.max_connections)));
    // every connection: finish what is in flight, then close
    let (closing_tx, closing_rx) = watch::channel(false);
    // the drain timed out: answer 503 to every request still running
    let (deadline_tx, deadline_rx) = watch::channel(false);
    // the drain is over: close every socket left (upgraded connections)
    let (cut_tx, cut_rx) = watch::channel(false);
    // every socket holds a sender: `recv` ends once all of them are gone
    let (alive_tx, mut alive_rx) = mpsc::channel::<()>(1);
    let mut conns = JoinSet::new();

    loop {
        // at the limit, wait for a slot; new connections wait in the
        // listen backlog meanwhile
        let permit = match &slots {
            Some(s) => tokio::select! {
                p = s.clone().acquire_owned() => match p {
                    Ok(p) => Some(p),
                    Err(_) => break,
                },
                _ = &mut stop => break,
            },
            None => None,
        };
        let (stream, peer) = tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok(c) => c,
                Err(e) if is_connection_error(&e) => continue,
                Err(e) => {
                    // out of file descriptors and the like: back off
                    tracing::error!(error = %e, "axum: accept failed");
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_secs(1)) => continue,
                        _ = &mut stop => break,
                    }
                }
            },
            _ = &mut stop => break,
        };
        while conns.try_join_next().is_some() {}
        let socket = Socket::new(stream, permit, alive_tx.clone(), cut_rx.clone());
        conns.spawn(connection(
            socket,
            peer,
            app.clone(),
            limits,
            drain_response.clone(),
            closing_rx.clone(),
            deadline_rx.clone(),
        ));
    }

    drop(listener);
    let _ = closing_tx.send(true);
    let drained = tokio::time::timeout(limits.shutdown_timeout, async {
        while conns.join_next().await.is_some() {}
    })
    .await;
    if drained.is_err() {
        tracing::warn!(
            timeout = ?limits.shutdown_timeout,
            "axum: in-flight requests did not finish in time; answering them 503"
        );
        let _ = deadline_tx.send(true);
        let written = tokio::time::timeout(DRAIN_GRACE, async {
            while conns.join_next().await.is_some() {}
        })
        .await;
        if written.is_err() {
            conns.shutdown().await;
        }
    }

    // what is left are upgraded connections, whose handlers own them
    let _ = cut_tx.send(true);
    drop(alive_tx);
    if tokio::time::timeout(DRAIN_GRACE, alive_rx.recv())
        .await
        .is_err()
    {
        tracing::warn!("axum: upgraded connections were not released in time");
    }
    Ok(())
}

async fn connection(
    socket: Socket,
    peer: SocketAddr,
    app: Router,
    limits: Limits,
    drain_response: DrainResponse,
    mut closing: watch::Receiver<bool>,
    deadline: watch::Receiver<bool>,
) {
    let Limits {
        idle_timeout,
        connect_info,
        ..
    } = limits;
    let activity = Activity::new();
    let service = {
        let activity = activity.clone();
        tower::service_fn(move |req: Request<Incoming>| {
            let app = app.clone();
            let drain_response = drain_response.clone();
            let busy = activity.start();
            let mut deadline = deadline.clone();
            async move {
                let mut req = req.map(Body::new);
                req.extensions_mut().insert(crate::client::PeerAddr(peer));
                if connect_info {
                    req.extensions_mut().insert(ConnectInfo(peer));
                }
                let res = tokio::select! {
                    res = app.oneshot(req) => match res {
                        Ok(res) => res,
                        Err(never) => match never {},
                    },
                    _ = reached(&mut deadline) => unavailable(&drain_response),
                };
                // the request stays in flight until its body is written
                // (an event stream: until it ends)
                Ok::<_, Infallible>(res.map(|body| {
                    Body::new(body.map_frame(move |frame| {
                        let _ = &busy;
                        frame
                    }))
                }))
            }
        })
    };

    let mut builder = Builder::new(TokioExecutor::new());
    // CONNECT protocol, for HTTP/2 websockets
    builder.http2().enable_connect_protocol();
    let conn = builder
        .serve_connection_with_upgrades(TokioIo::new(socket), TowerToHyperService::new(service));
    tokio::pin!(conn);

    // An upgraded connection (a websocket) leaves this future with its
    // socket: it is the upgrade handler's from then on, so the idle timeout
    // never reaches it, but the socket keeps the connection's slot and is
    // closed when the drain ends.
    let mut shutting_down = false;
    loop {
        tokio::select! {
            res = conn.as_mut() => {
                if let Err(e) = res {
                    tracing::trace!(%peer, error = %e, "axum: connection ended");
                }
                break;
            }
            _ = closing.wait_for(|c| *c), if !shutting_down => {
                conn.as_mut().graceful_shutdown();
                shutting_down = true;
            }
            _ = activity.idle_for(idle_timeout.unwrap_or_default()), if !shutting_down && idle_timeout.is_some() => {
                tracing::trace!(%peer, "axum: closing an idle connection");
                conn.as_mut().graceful_shutdown();
                shutting_down = true;
            }
        }
    }
}

/// Resolves once the drain deadline passed; never when the server is gone
/// without one.
async fn reached(deadline: &mut watch::Receiver<bool>) {
    if deadline.wait_for(|d| *d).await.is_err() {
        std::future::pending::<()>().await;
    }
}

/// A connection's socket. It carries the connection's slot (the connection
/// limit) and the drain's end, and moves with hyper's IO into an upgraded
/// connection, so a websocket keeps its slot until it ends and is closed
/// (reads end, writes fail) when the drain is over.
struct Socket {
    io: TcpStream,
    _slot: Option<OwnedSemaphorePermit>,
    _alive: mpsc::Sender<()>,
    // One wait per direction: a future keeps only the waker of its last
    // poll, and an upgraded socket may be read and written from two tasks
    // (`tokio::io::split`); each direction must be woken by the cut.
    read_cut: CutWait,
    write_cut: CutWait,
    is_cut: bool,
}

type CutWait = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Resolves once the drain is over, or the server is gone without saying so
/// (its task aborted): either way nothing will serve this socket.
fn cut_wait(mut cut: watch::Receiver<bool>) -> CutWait {
    Box::pin(async move {
        let _ = cut.wait_for(|c| *c).await;
    })
}

#[derive(Clone, Copy)]
enum Direction {
    Read,
    Write,
}

impl Socket {
    fn new(
        io: TcpStream,
        slot: Option<OwnedSemaphorePermit>,
        alive: mpsc::Sender<()>,
        cut: watch::Receiver<bool>,
    ) -> Self {
        Socket {
            io,
            _slot: slot,
            _alive: alive,
            read_cut: cut_wait(cut.clone()),
            write_cut: cut_wait(cut),
            is_cut: false,
        }
    }

    fn poll_cut(&mut self, cx: &mut Context<'_>, dir: Direction) -> bool {
        if !self.is_cut {
            let wait = match dir {
                Direction::Read => &mut self.read_cut,
                Direction::Write => &mut self.write_cut,
            };
            if wait.as_mut().poll(cx).is_ready() {
                self.is_cut = true;
            }
        }
        self.is_cut
    }
}

fn closed() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "the server has shut down")
}

impl AsyncRead for Socket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.poll_cut(cx, Direction::Read) {
            // end of stream
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl AsyncWrite for Socket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.poll_cut(cx, Direction::Write) {
            return Poll::Ready(Err(closed()));
        }
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        if self.poll_cut(cx, Direction::Write) {
            return Poll::Ready(Err(closed()));
        }
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.poll_cut(cx, Direction::Write) {
            return Poll::Ready(Err(closed()));
        }
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

/// The drain-deadline response, with `Connection: close` (the connection
/// is closing whatever the app answered).
fn unavailable(make: &DrainResponse) -> Response<Body> {
    let mut res = make();
    res.headers_mut()
        .insert(header::CONNECTION, HeaderValue::from_static("close"));
    res
}

/// The drain-deadline message, for the default response and the
/// [`crate::ErrorInfo`] the error formatter gets.
pub(crate) const SHUTTING_DOWN: &str = "the server is shutting down";

/// The default drain-deadline response: `503`, plain text.
pub(crate) fn plain_unavailable() -> Response<Body> {
    let mut res = Response::new(Body::from(SHUTTING_DOWN));
    *res.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
    res.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    res
}

fn is_connection_error(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
    )
}

/// A connection's requests in flight, and since when it has had none.
#[derive(Clone)]
struct Activity(Arc<watch::Sender<(usize, Instant)>>);

/// One request in flight; dropped when its response is written (or
/// dropped).
struct Busy(Activity);

impl Activity {
    fn new() -> Self {
        Activity(Arc::new(watch::channel((0, Instant::now())).0))
    }

    fn start(&self) -> Busy {
        self.0.send_modify(|(n, _)| *n += 1);
        Busy(self.clone())
    }

    /// Resolves once the connection has had no request in flight for
    /// `timeout`.
    async fn idle_for(&self, timeout: Duration) {
        let mut rx = self.0.subscribe();
        loop {
            let (in_flight, since) = *rx.borrow_and_update();
            if in_flight == 0 {
                // a timeout too far off to represent: never
                let Some(at) = since.checked_add(timeout) else {
                    return std::future::pending().await;
                };
                tokio::select! {
                    _ = tokio::time::sleep_until(at) => return,
                    _ = rx.changed() => {}
                }
            } else if rx.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }
}

impl Drop for Busy {
    fn drop(&mut self) {
        self.0 .0.send_modify(|(n, since)| {
            *n = n.saturating_sub(1);
            if *n == 0 {
                *since = Instant::now();
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn socket(cut: watch::Receiver<bool>) -> (Socket, TcpStream, mpsc::Receiver<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let (alive, alive_rx) = mpsc::channel(1);
        (Socket::new(server, None, alive, cut), client, alive_rx)
    }

    #[tokio::test]
    async fn a_server_gone_without_a_cut_still_closes_its_sockets() {
        let (cut_tx, cut_rx) = watch::channel(false);
        let (mut s, _client, _alive) = socket(cut_rx).await;
        let read = tokio::spawn(async move {
            let mut b = [0u8; 8];
            let n = s.read(&mut b).await;
            (n.ok(), s.write_all(b"x").await.is_err())
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        // the serve task aborted: the sender is dropped, never sent
        drop(cut_tx);
        let (n, write_failed) = tokio::time::timeout(Duration::from_secs(2), read)
            .await
            .expect("the read was never woken")
            .unwrap();
        assert_eq!(n, Some(0), "the read did not end");
        assert!(write_failed, "a write still went through");
    }
}

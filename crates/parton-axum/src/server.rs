//! The accept loop: a connection limit, an idle timeout for connections
//! with no request in flight, a graceful drain, and `503` for requests
//! still running when the drain times out.

use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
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
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, watch, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tower::ServiceExt;

/// How long requests answered `503` at the drain deadline get to be
/// written before their connections are aborted.
pub const DRAIN_GRACE: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    /// `0`: no limit.
    pub max_connections: usize,
    pub idle_timeout: Option<Duration>,
    pub shutdown_timeout: Duration,
}

/// Serve `app` on `listener` until `stop` fires (or its sender is
/// dropped), then drain: stop accepting, close idle connections, let the
/// requests in flight finish for up to `shutdown_timeout`, answer `503` to
/// those whose response has not started, give those [`DRAIN_GRACE`] to be
/// written, and abort what is left.
pub(crate) async fn serve(
    listener: TcpListener,
    app: Router,
    limits: Limits,
    mut stop: oneshot::Receiver<()>,
) -> io::Result<()> {
    let slots =
        (limits.max_connections > 0).then(|| Arc::new(Semaphore::new(limits.max_connections)));
    // every connection: finish what is in flight, then close
    let (closing_tx, closing_rx) = watch::channel(false);
    // the drain timed out: answer 503 to every request still running
    let (deadline_tx, deadline_rx) = watch::channel(false);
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
        conns.spawn(connection(
            stream,
            peer,
            app.clone(),
            limits.idle_timeout,
            closing_rx.clone(),
            deadline_rx.clone(),
            permit,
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
    Ok(())
}

async fn connection(
    stream: TcpStream,
    peer: SocketAddr,
    app: Router,
    idle_timeout: Option<Duration>,
    mut closing: watch::Receiver<bool>,
    deadline: watch::Receiver<bool>,
    _slot: Option<OwnedSemaphorePermit>,
) {
    let activity = Activity::new();
    let service = {
        let activity = activity.clone();
        tower::service_fn(move |req: Request<Incoming>| {
            let app = app.clone();
            let busy = activity.start();
            let mut deadline = deadline.clone();
            async move {
                let mut req = req.map(Body::new);
                req.extensions_mut().insert(ConnectInfo(peer));
                let res = tokio::select! {
                    res = app.oneshot(req) => match res {
                        Ok(res) => res,
                        Err(never) => match never {},
                    },
                    _ = reached(&mut deadline) => unavailable(),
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
        .serve_connection_with_upgrades(TokioIo::new(stream), TowerToHyperService::new(service));
    tokio::pin!(conn);

    // An upgraded connection (a websocket) leaves this future: it is the
    // upgrade handler's from then on, so the idle timeout never reaches it.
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

fn unavailable() -> Response<Body> {
    let mut res = Response::new(Body::from("the server is shutting down"));
    *res.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
    res.headers_mut()
        .insert(header::CONNECTION, HeaderValue::from_static("close"));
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
                tokio::select! {
                    _ = tokio::time::sleep_until(since + timeout) => return,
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

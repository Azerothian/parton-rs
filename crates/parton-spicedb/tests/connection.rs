//! The SpiceDB connection's timeouts, keepalive and reconnects.
//!
//! - `SpiceDbSlice`'s `INITIALIZE` retries a server that refuses or drops
//!   its first connections (with `SPICEDB_ENDPOINT`), and fails with a
//!   clear error after its connect timeout (no SpiceDB needed).
//! - A server that accepts connections and never answers: every call ends
//!   with `DEADLINE_EXCEEDED` after the request timeout (no SpiceDB needed).
//! - With `SPICEDB_RESTART_ENDPOINT` and `SPICEDB_RESTART_CONTAINER` (a
//!   SpiceDB container of the run's own, and the Docker socket at
//!   `/var/run/docker.sock`; `test-support/spicedb-stack.sh` sets them up):
//!   the container is paused (a hung server: the call times out, then
//!   works once it is unpaused) and restarted (the same `Authz` works again
//!   without reconnecting by hand).

use std::process::Command;
use std::time::{Duration, Instant};

use parton_spicedb::{Authz, AuthzOptions, Consistency, Object, SpiceDbSlice, Subject};
use sandwich::Jam;

fn quick() -> AuthzOptions {
    AuthzOptions::default()
        .connect_timeout(Duration::from_secs(2))
        .request_timeout(Some(Duration::from_millis(500)))
        .keepalive(Duration::from_secs(2), Duration::from_secs(2))
}

#[tokio::test]
async fn a_hung_server_times_out() {
    // accepts, reads, never answers
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((s, _)) = listener.accept().await {
            held.push(s);
        }
    });
    let authz = Authz::connect_lazy(&format!("http://{addr}"), "key", quick()).unwrap();
    let started = Instant::now();
    let err = authz
        .check(
            &Object::new("item", 1),
            "view",
            &Subject::user(1),
            Consistency::Full,
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, Some(tonic::Code::DeadlineExceeded), "{err}");
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
    // streamed calls too
    let err = authz
        .lookup_resources("item", "view", &Subject::user(1), Consistency::Full)
        .await
        .unwrap_err();
    assert_eq!(err.code, Some(tonic::Code::DeadlineExceeded), "{err}");
    // the readiness ping: once, within its own bound
    let started = Instant::now();
    let err = authz.ping(Duration::from_millis(300)).await.unwrap_err();
    assert_eq!(err.code, Some(tonic::Code::DeadlineExceeded), "{err}");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
}

/// The slice's `spicedb` readiness check fails while it has no connection
/// (loaded, not started), and is a readiness check only.
#[tokio::test]
async fn the_readiness_check_fails_without_a_connection() {
    use sandwich::Probe;
    let (loaf, report) = Jam::new("t")
        .slice(SpiceDbSlice::new("http://127.0.0.1:1", "key"))
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    assert_eq!(loaf.check_names(Probe::Readiness), ["spicedb"]);
    assert!(loaf.check_names(Probe::Liveness).is_empty());
    let report = loaf.readiness().await;
    let why = report.checks[0].result.clone().unwrap_err();
    assert!(why.contains("no SpiceDB connection"), "{why}");
    let (loaf, _) = Jam::new("t")
        .slice(SpiceDbSlice::new("http://127.0.0.1:1", "key").readiness_check(false))
        .load()
        .await
        .unwrap();
    assert!(loaf.check_names(Probe::Readiness).is_empty());
}

#[tokio::test]
async fn connecting_to_nothing_fails_fast() {
    // a port nothing listens on
    let addr = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap()
    };
    let started = Instant::now();
    let r = Authz::connect_with(&format!("http://{addr}"), "key", quick()).await;
    assert!(r.is_err());
    assert!(started.elapsed() < Duration::from_secs(3));
}

/// A TCP proxy to `upstream` on a port of its own: refuses connections for
/// `closed` (nothing listens), then accepts and drops the first `drop`
/// connections at once (closed before a byte is read), then forwards.
async fn flaky_proxy(upstream: String, closed: Duration, drop: usize) -> String {
    let probe = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = probe.local_addr().unwrap();
    std::mem::drop(probe);
    tokio::spawn(async move {
        tokio::time::sleep(closed).await;
        let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
        let mut dropped = 0;
        while let Ok((mut inbound, _)) = listener.accept().await {
            if dropped < drop {
                dropped += 1;
                std::mem::drop(inbound);
                continue;
            }
            let upstream = upstream.clone();
            tokio::spawn(async move {
                if let Ok(mut out) = tokio::net::TcpStream::connect(&upstream).await {
                    let _ = tokio::io::copy_bidirectional(&mut inbound, &mut out).await;
                }
            });
        }
    });
    format!("http://{addr}")
}

#[tokio::test(flavor = "multi_thread")]
async fn the_slice_retries_a_server_that_refuses_then_drops_connections() {
    let (Ok(endpoint), Ok(key)) = (
        std::env::var("SPICEDB_ENDPOINT"),
        std::env::var("SPICEDB_PRESHARED_KEY"),
    ) else {
        eprintln!("skipped: set SPICEDB_ENDPOINT and SPICEDB_PRESHARED_KEY to run");
        return;
    };
    let upstream = endpoint
        .split_once("://")
        .map_or(endpoint.as_str(), |(_, a)| a)
        .trim_end_matches('/')
        .to_string();
    // refused for 300 ms (a connect used to fail at once), then one
    // connection dropped. The schema is not written: SpiceDB's is the
    // other stack tests' (WriteSchema replaces all of it).
    let proxy = flaky_proxy(upstream, Duration::from_millis(300), 1).await;
    let (loaf, report) = Jam::new("t")
        .slice(
            SpiceDbSlice::new(proxy, key)
                .options(quick())
                .write_schema(false)
                .connect_timeout(Duration::from_secs(30)),
        )
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let started = Instant::now();
    loaf.start().await.unwrap();
    assert!(started.elapsed() >= Duration::from_millis(200));
    let authz = loaf.get::<SpiceDbSlice>().unwrap().authz().unwrap();
    // the connection works (a call on a dropped connection is retried):
    // SpiceDB answers, with its schema or that it has none yet
    if let Err(e) = authz.read_schema().await {
        assert_eq!(e.code, Some(tonic::Code::NotFound), "{e}");
    }
    // the readiness check passes on the live connection, and fails once
    // the connection is gone
    let report = loaf.readiness().await;
    assert!(report.is_ok(), "{report}");
    loaf.shutdown().await.unwrap();
    assert!(!loaf.readiness().await.checks[0].is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_slice_fails_start_after_the_connect_timeout() {
    let addr = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap()
    };
    let (loaf, _) = Jam::new("t")
        .slice(
            SpiceDbSlice::new(format!("http://{addr}"), "key")
                .options(quick())
                .connect_timeout(Duration::from_millis(400)),
        )
        .load()
        .await
        .unwrap();
    let started = Instant::now();
    let e = loaf.start().await.unwrap_err();
    let took = started.elapsed();
    assert!(
        took >= Duration::from_millis(300) && took < Duration::from_secs(10),
        "{took:?}"
    );
    let msg = format!("{e:?}");
    assert!(
        msg.contains("still failing after 400ms")
            && msg.contains(&format!("cannot connect to `http://{addr}`"))
            && msg.contains("PARTON_SPICEDB_CONNECT_TIMEOUT"),
        "{msg}"
    );
}

/// `POST` to the Docker Engine API over its socket.
fn docker(path: &str) {
    let out = Command::new("curl")
        .args([
            "-sf",
            "--unix-socket",
            "/var/run/docker.sock",
            "-X",
            "POST",
            &format!("http://localhost{path}"),
        ])
        .output()
        .expect("curl");
    assert!(
        out.status.success(),
        "docker {path}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

async fn until_serving(endpoint: &str, key: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(a) = Authz::connect_with(endpoint, key, quick()).await {
            if a.read_schema().await.is_ok() {
                return;
            }
        }
        assert!(Instant::now() < deadline, "spicedb did not come back");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test]
async fn calls_recover_after_a_restart_and_time_out_while_hung() {
    let get = |k| std::env::var(k).ok().filter(|v: &String| !v.is_empty());
    let (Some(endpoint), Some(container), Some(key)) = (
        get("SPICEDB_RESTART_ENDPOINT"),
        get("SPICEDB_RESTART_CONTAINER"),
        get("SPICEDB_PRESHARED_KEY"),
    ) else {
        eprintln!("skipped: set SPICEDB_RESTART_ENDPOINT, SPICEDB_RESTART_CONTAINER and SPICEDB_PRESHARED_KEY");
        return;
    };
    let opts = AuthzOptions::default()
        .request_timeout(Some(Duration::from_secs(2)))
        .keepalive(Duration::from_secs(2), Duration::from_secs(2));
    let authz = Authz::connect_with(&endpoint, &key, opts).await.unwrap();
    authz.write_schema("definition user {}").await.unwrap();
    assert!(authz.read_schema().await.unwrap().contains("user"));

    // hung: paused, the call times out instead of waiting forever.
    // Drop guard ensures the container is always unpaused even on panic.
    struct UnpauseGuard(Option<String>);
    impl Drop for UnpauseGuard {
        fn drop(&mut self) {
            if let Some(c) = self.0.take() {
                let _ = Command::new("curl")
                    .args([
                        "-sf",
                        "--unix-socket",
                        "/var/run/docker.sock",
                        "-X",
                        "POST",
                        &format!("http://localhost/containers/{c}/unpause"),
                    ])
                    .output();
            }
        }
    }
    docker(&format!("/containers/{container}/pause"));
    let mut unpause = UnpauseGuard(Some(container.clone()));
    let started = Instant::now();
    let err = authz.read_schema().await.unwrap_err();
    unpause.0 = None;
    docker(&format!("/containers/{container}/unpause"));
    assert_eq!(err.code, Some(tonic::Code::DeadlineExceeded), "{err}");
    assert!(
        started.elapsed() < Duration::from_secs(8),
        "{:?}",
        started.elapsed()
    );
    authz
        .read_schema()
        .await
        .expect("works again once unpaused");

    // restarted (the memory datastore starts empty): once it serves again,
    // the same Authz works, its first call included
    docker(&format!("/containers/{container}/restart?t=1"));
    until_serving(&endpoint, &key).await;
    let schema = authz
        .read_schema()
        .await
        .expect("the first call after the restart reconnects");
    assert_eq!(schema, "", "a new (empty) server");
    authz
        .write_schema("definition user {}")
        .await
        .expect("writes work too");
}

//! The SpiceDB connection's timeouts, keepalive and reconnects.
//!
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

use parton_spicedb::{Authz, AuthzOptions, Consistency, Object, Subject};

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

    // hung: paused, the call times out instead of waiting forever
    docker(&format!("/containers/{container}/pause"));
    let started = Instant::now();
    let err = authz.read_schema().await.unwrap_err();
    docker(&format!("/containers/{container}/unpause"));
    assert_eq!(err.code, Some(tonic::Code::DeadlineExceeded), "{err}");
    assert!(
        started.elapsed() < Duration::from_secs(5),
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

//! Sessions on the axum slice. The Redis tests need the `redis` feature and
//! `REDIS_URL` (for example `redis://127.0.0.1:6379/0`), and are skipped
//! without them.

use std::sync::Arc;

use axum::extract::Request;
use axum::http::header::{COOKIE, SET_COOKIE};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::get;
use axum::Router;
use parton_axum::{AxumSlice, MemoryStore, Session, SessionCookie, HTTP_LAYERS, HTTP_ROUTES};
use sandwich::{slice, Error, Jam, Loaf};

/// A counter kept in the session, and a middleware that reads the session.
struct Counter;

#[slice(name = "counter", depends(AxumSlice))]
impl Counter {
    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route("/count", get(count)).route("/forget", get(forget)))
    }

    /// Middleware from HTTP_LAYERS sits inside the session layer.
    #[on(HTTP_LAYERS)]
    async fn layers(self: Arc<Self>, app: Router) -> Result<Router, Error> {
        Ok(
            app.layer(middleware::from_fn(|req: Request, next: Next| async move {
                let seen = match req.extensions().get::<Session>() {
                    Some(s) => s.get::<u32>("n").await.ok().flatten().unwrap_or(0),
                    None => 999,
                };
                let mut res: Response = next.run(req).await;
                res.headers_mut()
                    .insert("x-seen", seen.to_string().parse().unwrap());
                res
            })),
        )
    }
}

async fn count(session: Session) -> String {
    let n: u32 = session.get("n").await.unwrap().unwrap_or(0) + 1;
    session.insert("n", n).await.unwrap();
    n.to_string()
}

async fn forget(session: Session) -> &'static str {
    session.flush().await.unwrap();
    "forgotten"
}

async fn start(axum: AxumSlice) -> Result<(Loaf, String), Error> {
    start_in(Jam::new("t"), axum).await
}

/// [`start`] outside production: a cookie that is not `Secure` is refused
/// there (parton-config's checks).
async fn start_testing(axum: AxumSlice) -> Result<(Loaf, String), Error> {
    start_in(Jam::new("t").with_env("PARTON_ENV", "testing"), axum).await
}

async fn start_in(jam: Jam, axum: AxumSlice) -> Result<(Loaf, String), Error> {
    let (loaf, report) = jam.slice(axum).slice(Counter).load().await?;
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await?;
    let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
    Ok((loaf, format!("http://{addr}")))
}

fn client() -> reqwest::Client {
    reqwest::Client::new()
}

/// GET `path` with an optional cookie: (body, `name=value` it set, x-seen).
async fn get_with(
    base: &str,
    path: &str,
    cookie: Option<&str>,
) -> (String, Option<String>, String) {
    let mut req = client().get(format!("{base}{path}"));
    if let Some(c) = cookie {
        req = req.header(COOKIE, c);
    }
    let res = req.send().await.unwrap();
    assert!(res.status().is_success(), "{}", res.status());
    let set = res
        .headers()
        .get(SET_COOKIE)
        .map(|v| v.to_str().unwrap().to_owned());
    let seen = res.headers()["x-seen"].to_str().unwrap().to_owned();
    let body = res.text().await.unwrap();
    (body, set, seen)
}

fn pair(set_cookie: &str) -> String {
    set_cookie.split(';').next().unwrap().to_owned()
}

#[tokio::test]
async fn memory_sessions_keep_state_per_browser() {
    let (loaf, base) = start(AxumSlice::bind("127.0.0.1:0").sessions(MemoryStore::default()))
        .await
        .unwrap();

    let (n, set, seen) = get_with(&base, "/count", None).await;
    assert_eq!((n.as_str(), seen.as_str()), ("1", "0"));
    let set = set.expect("a session cookie");
    assert!(set.starts_with("parton.sid="), "{set}");
    for attr in [
        "HttpOnly",
        "SameSite=Lax",
        "Secure",
        "Path=/",
        "Max-Age=86400",
    ] {
        assert!(set.contains(attr), "{attr} in {set}");
    }
    let cookie = pair(&set);

    let (n, _, seen) = get_with(&base, "/count", Some(&cookie)).await;
    assert_eq!(
        (n.as_str(), seen.as_str()),
        ("2", "1"),
        "middleware sees the session"
    );
    // another browser starts from scratch
    assert_eq!(get_with(&base, "/count", None).await.0, "1");

    // flush deletes the session server-side: the old cookie is now unknown
    assert_eq!(
        get_with(&base, "/forget", Some(&cookie)).await.0,
        "forgotten"
    );
    assert_eq!(get_with(&base, "/count", Some(&cookie)).await.0, "1");
    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn sessions_with_adjusts_the_layer() {
    let axum = AxumSlice::bind("127.0.0.1:0").sessions_with(MemoryStore::default(), |l| {
        l.with_name("sid").with_secure(false)
    });
    assert!(axum.sessions_enabled());
    let (loaf, base) = start(axum).await.unwrap();
    let (_, set, _) = get_with(&base, "/count", None).await;
    let set = set.unwrap();
    assert!(set.starts_with("sid=") && !set.contains("Secure"), "{set}");
    loaf.shutdown().await.unwrap();
}

/// `sessions_from_with` applies its cookie options to the store it picks
/// (memory here; the Redis case is in `mod redis`).
#[tokio::test]
async fn sessions_from_with_sets_the_cookie_options() {
    let (loaf, base) = start_testing(
        AxumSlice::bind("127.0.0.1:0")
            .sessions_from_with(None, SessionCookie::default().secure(false)),
    )
    .await
    .unwrap();
    let (_, set, _) = get_with(&base, "/count", None).await;
    let set = set.unwrap();
    assert!(set.starts_with("parton.sid="), "{set}");
    assert!(!set.contains("Secure"), "{set}");
    for attr in ["HttpOnly", "SameSite=Lax"] {
        assert!(set.contains(attr), "{attr} in {set}");
    }
    loaf.shutdown().await.unwrap();
    // the default keeps `Secure`
    let (loaf, base) = start(AxumSlice::bind("127.0.0.1:0").sessions_from(None))
        .await
        .unwrap();
    let (_, set, _) = get_with(&base, "/count", None).await;
    assert!(set.unwrap().contains("Secure"));
    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn without_sessions_the_extractor_fails_cleanly() {
    let axum = AxumSlice::bind("127.0.0.1:0");
    assert!(!axum.sessions_enabled());
    let (loaf, base) = start(axum).await.unwrap();
    let res = client().get(format!("{base}/count")).send().await.unwrap();
    assert_eq!(res.status(), 500, "tower-sessions' rejection, not a panic");
    assert_eq!(res.headers()["x-seen"], "999");
    loaf.shutdown().await.unwrap();
}

#[cfg(feature = "redis")]
mod redis {
    use super::*;

    fn redis_url() -> Option<String> {
        match std::env::var("REDIS_URL") {
            Ok(u) if !u.is_empty() => Some(u),
            _ => {
                eprintln!("skipped: set REDIS_URL to run");
                None
            }
        }
    }

    #[tokio::test]
    async fn redis_sessions_survive_an_app_restart() {
        let Some(url) = redis_url() else { return };
        let (first, base) = start(AxumSlice::bind("127.0.0.1:0").redis_sessions(&url))
            .await
            .unwrap();
        let (n, set, _) = get_with(&base, "/count", None).await;
        assert_eq!(n, "1");
        let cookie = pair(&set.unwrap());
        assert_eq!(get_with(&base, "/count", Some(&cookie)).await.0, "2");
        first.shutdown().await.unwrap();

        // a new app instance (a restart, or another replica) on the same Redis
        let (second, base) = start(AxumSlice::bind("127.0.0.1:0").redis_sessions(&url))
            .await
            .unwrap();
        assert_eq!(get_with(&base, "/count", Some(&cookie)).await.0, "3");

        // flush deletes the key in Redis
        get_with(&base, "/forget", Some(&cookie)).await;
        assert_eq!(get_with(&base, "/count", Some(&cookie)).await.0, "1");
        second.shutdown().await.unwrap();
    }

    /// `sessions_from_env` is Redis when `REDIS_URL` is set: a second
    /// instance sees the first one's session.
    #[tokio::test]
    async fn sessions_from_env_uses_redis_url() {
        let Some(_) = redis_url() else { return };
        let (first, a) = start(AxumSlice::bind("127.0.0.1:0").sessions_from_env())
            .await
            .unwrap();
        let (second, b) = start(AxumSlice::bind("127.0.0.1:0").sessions_from_env())
            .await
            .unwrap();
        let (_, set, _) = get_with(&a, "/count", None).await;
        let cookie = pair(&set.unwrap());
        assert_eq!(get_with(&b, "/count", Some(&cookie)).await.0, "2");
        get_with(&b, "/forget", Some(&cookie)).await;
        first.shutdown().await.unwrap();
        second.shutdown().await.unwrap();
    }

    /// `sessions_from_with` sets the cookie options on the Redis layer too.
    #[tokio::test]
    async fn sessions_from_with_sets_the_redis_cookie_options() {
        let Some(url) = redis_url() else { return };
        let (loaf, base) = start_testing(
            AxumSlice::bind("127.0.0.1:0")
                .sessions_from_with(Some(url), SessionCookie::default().secure(false)),
        )
        .await
        .unwrap();
        let (_, set, _) = get_with(&base, "/count", None).await;
        let set = set.unwrap();
        assert!(!set.contains("Secure") && set.contains("HttpOnly"), "{set}");
        let cookie = pair(&set);
        get_with(&base, "/forget", Some(&cookie)).await;
        loaf.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn restart_reconnects_redis() {
        let Some(url) = redis_url() else { return };
        let (loaf, _) = start(AxumSlice::bind("127.0.0.1:0").redis_sessions(&url))
            .await
            .unwrap();
        loaf.shutdown().await.unwrap();
        loaf.start().await.unwrap();
        let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
        let (n, _, _) = get_with(&format!("http://{addr}"), "/count", None).await;
        assert_eq!(n, "1");
        loaf.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn unreachable_redis_fails_start() {
        // nothing listens on port 1
        let err = start(AxumSlice::bind("127.0.0.1:0").redis_sessions("redis://127.0.0.1:1/0"))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::Handler { slice, .. } if slice == "axum"),
            "{err}"
        );
    }
}

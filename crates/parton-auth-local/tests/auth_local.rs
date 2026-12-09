//! `AuthLocalSlice` over HTTP, on SQLite and memory sessions.
//!
//! The set-password workflow test also needs a Temporal server
//! (`TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE`) and is skipped without one.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{header, Request, StatusCode};
use axum::routing::get;
use axum::{Json, Router};
use http_body_util::BodyExt;
use parton_auth_local::entities::auth_rate_limit;
use parton_auth_local::{
    import_hash, password_reset, set_password, user_password, AuthLocalSlice, Cidr, FirstPassword,
    HashParams, RateLimit, SetPasswordInput, LOGIN_FAILED, RESET_FAILED,
};
use parton_axum::{AxumSlice, MemoryStore, Session, HTTP_ROUTES};
use parton_core::PartonContext;
use parton_data::{user, DataSlice};
use parton_email::{email, email_template, EmailSlice};
use parton_sea_orm::{ConnectOptions, Db, SchemaMode, SeaOrmSlice, DB_READY};
use parton_temporal::TemporalSlice;
use parton_temporalize::TemporalizeSlice;
use sandwich::{slice, Error, Jam, Loaf};
use sea_orm::{ActiveModelTrait, ColumnTrait, EntityTrait, QueryFilter, Set};
use serde_json::{json, Value};
use tower::ServiceExt;

const KEY: &[u8] = b"auth-local-test-signing-key-0123456789";

fn fast() -> HashParams {
    HashParams {
        memory_kib: 64,
        iterations: 1,
        lanes: 1,
    }
}

/// `alice` (password), `bob` (disabled, password), `carol` (legacy bcrypt
/// hash), `dave` (no local password), `  Erin ` (stored with surrounding
/// spaces and mixed case, as an older write or an import left it; password).
struct Seed;

#[slice(name = "seed", depends(DataSlice))]
impl Seed {
    #[on(DB_READY)]
    async fn seed(self: Arc<Self>, db: Db) -> Result<(), Error> {
        for (name, disabled) in [
            ("alice", false),
            ("bob", true),
            ("carol", false),
            ("dave", false),
        ] {
            user::ActiveModel {
                user_name: Set(name.into()),
                email: Set(Some(format!("{name}@example.test"))),
                first_name: Set(Some(name.to_uppercase())),
                disabled: Set(disabled),
                ..Default::default()
            }
            .insert(&*db)
            .await
            .map_err(Error::handler)?;
        }
        let h = parton_auth_local::Hasher::new(fast());
        set_password(&*db, &h, 1, "alice-password").await?;
        set_password(&*db, &h, 2, "bob-password").await?;
        // what the old app stored: bcrypt, cost 5
        let legacy = bcrypt::hash_with_result("carol-password", 5)
            .map_err(Error::handler)?
            .format_for_version(bcrypt::Version::TwoB);
        import_hash(&*db, 3, &legacy).await?;
        let erin = user::ActiveModel {
            user_name: Set("  Erin ".into()),
            email: Set(Some(" Erin@Example.Test  ".into())),
            disabled: Set(false),
            ..Default::default()
        }
        .insert(&*db)
        .await
        .map_err(Error::handler)?;
        set_password(&*db, &h, i64::from(erin.id), "erin-password").await?;
        Ok(())
    }
}

/// `/whoami` (the request's context user id) and `/touch` (starts a
/// session).
struct Probe;

#[slice(name = "probe")]
impl Probe {
    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route(
            "/whoami",
            get(|ctx: PartonContext| async move { Json(json!(ctx.user.map(|u| u.id))) }),
        )
        .route(
            "/touch",
            get(|s: Session| async move {
                s.insert("planted", 1).await.unwrap();
                "ok"
            }),
        ))
    }
}

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/emails")
}

fn sqlite() -> SeaOrmSlice {
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).sqlx_logging(false);
    SeaOrmSlice::new(opts)
}

fn local() -> AuthLocalSlice {
    AuthLocalSlice::new()
        .hash_params(fast())
        .reset_url("https://app.example.test/reset-password")
}

async fn app(auth: AuthLocalSlice) -> (Loaf, Router) {
    app_on(sqlite(), true, auth).await
}

/// On `db`; `seed`: create the schema and the users (the first instance).
async fn app_on(db: SeaOrmSlice, seed: bool, auth: AuthLocalSlice) -> (Loaf, Router) {
    let mut jam = Jam::new("auth-local-test")
        .slice(db)
        .slice(DataSlice::new());
    if seed {
        jam = jam.slice(Seed);
    }
    let (loaf, report) = jam
        .slice(EmailSlice::new().seed_dir(fixtures()))
        .slice(AxumSlice::bind("127.0.0.1:0").sessions(MemoryStore::default()))
        .slice(auth)
        // listed after auth-local on purpose: auth-local's layer must still
        // end up outside it, or the context would not see the login
        .slice(parton_graphql::ContextSlice::new())
        .slice(Probe)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    let router = parton_axum::build_router(&loaf).await.unwrap();
    (loaf, router)
}

struct Reply {
    status: StatusCode,
    cookie: Option<String>,
    location: Option<String>,
    body: Value,
}

async fn call(
    app: &Router,
    method: &str,
    path: &str,
    body: Option<Value>,
    cookie: Option<&str>,
    ip: &str,
) -> Reply {
    let mut b = Request::builder().method(method).uri(path);
    if let Some(c) = cookie {
        b = b.header(header::COOKIE, c);
    }
    let req_body = match body {
        Some(v) => {
            b = b.header(header::CONTENT_TYPE, "application/json");
            Body::from(v.to_string())
        }
        None => Body::empty(),
    };
    let mut req = b.body(req_body).unwrap();
    let peer: SocketAddr = format!("{ip}:40000").parse().unwrap();
    req.extensions_mut().insert(ConnectInfo(peer));
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let cookie = res
        .headers()
        .get(header::SET_COOKIE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .map(str::to_string);
    let location = res
        .headers()
        .get(header::LOCATION)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    Reply {
        status,
        cookie,
        location,
        body,
    }
}

async fn login(app: &Router, name: &str, password: &str, ip: &str) -> Reply {
    call(
        app,
        "POST",
        "/auth.api/login",
        Some(json!({"username": name, "password": password})),
        None,
        ip,
    )
    .await
}

async fn whoami(app: &Router, cookie: &str) -> Value {
    call(app, "GET", "/whoami", None, Some(cookie), "10.0.0.1")
        .await
        .body
}

#[tokio::test(flavor = "multi_thread")]
async fn login_changes_the_session_id_and_logout_flushes_it() {
    let (loaf, app) = app(local()).await;
    // a session planted before the login
    let planted = call(&app, "GET", "/touch", None, None, "10.0.0.1")
        .await
        .cookie
        .expect("a session cookie");
    assert_eq!(whoami(&app, &planted).await, Value::Null);

    let r = call(
        &app,
        "POST",
        "/auth.api/login",
        Some(json!({"username": "  ALICE ", "password": "alice-password"})),
        Some(&planted),
        "10.0.0.1",
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{:?}", r.body);
    assert_eq!(r.body["id"], json!(1));
    assert_eq!(r.body["userName"], json!("alice"));
    assert_eq!(r.body["firstName"], json!("ALICE"));
    assert_eq!(r.body["disabled"], json!(false));
    let cookie = r.cookie.expect("the login sets a cookie");
    assert_ne!(cookie, planted, "the session id changes at login");
    assert_eq!(whoami(&app, &cookie).await, json!(1));
    assert_eq!(
        whoami(&app, &planted).await,
        Value::Null,
        "the old id is dead"
    );

    // email works as the name too
    let r = login(&app, "Alice@Example.test", "alice-password", "10.0.0.2").await;
    assert_eq!(r.status, StatusCode::OK);

    // logout is POST only: a GET (a link, an image on another site) and a
    // form POST are refused, and the session stays
    let out = call(
        &app,
        "GET",
        "/auth.api/logout",
        None,
        Some(&cookie),
        "10.0.0.1",
    )
    .await;
    assert_eq!(out.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(whoami(&app, &cookie).await, json!(1), "GET did not log out");
    let mut form = Request::builder()
        .method("POST")
        .uri("/auth.api/logout")
        .header(header::COOKIE, &cookie)
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::empty())
        .unwrap();
    form.extensions_mut()
        .insert(ConnectInfo::<SocketAddr>("10.0.0.1:1".parse().unwrap()));
    let res = app.clone().oneshot(form).await.unwrap();
    assert_eq!(res.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert_eq!(
        whoami(&app, &cookie).await,
        json!(1),
        "a form did not log out"
    );

    // a JSON POST deletes the session from the store
    let out = call(
        &app,
        "POST",
        "/auth.api/logout",
        Some(json!({})),
        Some(&cookie),
        "10.0.0.1",
    )
    .await;
    assert!(out.status.is_redirection());
    assert_eq!(out.location.as_deref(), Some("/"));
    assert_eq!(whoami(&app, &cookie).await, Value::Null);
    // with `Accept: application/json`, where to go next as JSON
    let c2 = login(&app, "alice", "alice-password", "10.0.0.1")
        .await
        .cookie
        .unwrap();
    let mut req = Request::builder()
        .method("POST")
        .uri("/auth.api/logout")
        .header(header::COOKIE, &c2)
        .header("x-requested-with", "fetch")
        .header(header::ACCEPT, "application/json")
        .body(Body::empty())
        .unwrap();
    req.extensions_mut()
        .insert(ConnectInfo::<SocketAddr>("10.0.0.1:1".parse().unwrap()));
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(body, json!({"redirect": "/"}));
    assert_eq!(whoami(&app, &c2).await, Value::Null);
    loaf.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn every_failed_login_answers_the_same() {
    let (loaf, app) = app(local()).await;
    let cases = [
        ("alice", "wrong-password"),  // wrong password
        ("nobody", "alice-password"), // unknown user
        ("bob", "bob-password"),      // disabled user, right password
        ("dave", "anything-at-all"),  // no local password
        ("", ""),                     // empty
    ];
    for (i, (name, pw)) in cases.iter().enumerate() {
        let r = login(&app, name, pw, &format!("10.1.0.{i}")).await;
        assert_eq!(r.status, StatusCode::UNAUTHORIZED, "{name}");
        assert_eq!(r.body, json!({"error": LOGIN_FAILED}), "{name}");
        assert!(r.cookie.is_none(), "{name}: no session");
    }
    let long = "x".repeat(2000);
    let r = login(&app, "alice", &long, "10.1.1.1").await;
    assert_eq!(r.body, json!({"error": LOGIN_FAILED}));

    // not JSON: a cross-site form can't log anyone in
    let mut req = Request::builder()
        .method("POST")
        .uri("/auth.api/login")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from("username=alice&password=alice-password"))
        .unwrap();
    req.extensions_mut()
        .insert(ConnectInfo("10.1.2.1:1".parse::<SocketAddr>().unwrap()));
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    loaf.shutdown().await.unwrap();
}

/// The lookup compares `lower(trim(..))` on both sides: a user name or email
/// stored with surrounding spaces and another case logs in by its trimmed
/// name, in any case, with or without spaces typed around it.
#[tokio::test(flavor = "multi_thread")]
async fn a_stored_name_with_surrounding_spaces_logs_in_trimmed() {
    let (loaf, app) = app(local()).await;
    for (i, name) in [
        "erin",
        "ERIN",
        " erin  ",
        "erin@example.test",
        " ERIN@example.TEST ",
    ]
    .iter()
    .enumerate()
    {
        let r = login(&app, name, "erin-password", &format!("10.3.0.{i}")).await;
        assert_eq!(r.status, StatusCode::OK, "{name:?}: {}", r.body);
        assert_eq!(r.body["id"], json!(5), "{name:?}");
        assert!(r.cookie.is_some(), "{name:?}: a session");
    }
    // still the password that decides
    let r = login(&app, "erin", "wrong-password", "10.3.1.1").await;
    assert_eq!(r.status, StatusCode::UNAUTHORIZED);
    loaf.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_legacy_hash_verifies_once_and_is_replaced_by_argon2id() {
    let (loaf, app) = app(local()).await;
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let before = user_password::Entity::find_by_id(3)
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    assert!(before.hash.starts_with("$2b$05$"));

    assert_eq!(
        login(&app, "carol", "wrong", "10.2.0.1").await.status,
        StatusCode::UNAUTHORIZED
    );
    let still = user_password::Entity::find_by_id(3)
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(still.hash, before.hash, "a failed login changes nothing");

    let r = login(&app, "carol", "carol-password", "10.2.0.1").await;
    assert_eq!(r.status, StatusCode::OK);
    // the rehash is no password change: the login's own session stays
    let carol = r.cookie.unwrap();
    assert_eq!(whoami(&app, &carol).await, json!(3));
    let after = user_password::Entity::find_by_id(3)
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    assert!(
        after.hash.starts_with("$argon2id$v=19$m=64,t=1,p=1$"),
        "{}",
        after.hash
    );
    assert_eq!(
        login(&app, "carol", "carol-password", "10.2.0.2")
            .await
            .status,
        StatusCode::OK
    );
    assert_eq!(
        login(&app, "carol", "wrong", "10.2.0.3").await.status,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(whoami(&app, &carol).await, json!(3));

    // migrations may only import hashes this crate verifies
    assert!(import_hash(&db, 4, "plaintext").await.is_err());
    assert!(import_hash(&db, 4, "$1$md5$crypt").await.is_err());
    loaf.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_logins_are_rate_limited_per_account_and_per_address() {
    let (loaf, app) = app(local()
        .account_limit(RateLimit::new(3, Duration::from_secs(60)))
        .ip_limit(RateLimit::new(5, Duration::from_secs(60))))
    .await;
    // per account: the right password from another address is refused too
    for i in 0..3 {
        let r = login(&app, "alice", "wrong", &format!("10.3.0.{i}")).await;
        assert_eq!(r.status, StatusCode::UNAUTHORIZED);
    }
    let r = login(&app, "alice", "alice-password", "10.3.1.1").await;
    assert_eq!(r.status, StatusCode::TOO_MANY_REQUESTS);
    assert!(r.cookie.is_none());
    // an unknown name is limited the same way, so a 429 says nothing
    for i in 0..3 {
        login(&app, "nobody", "wrong", &format!("10.3.2.{i}")).await;
    }
    assert_eq!(
        login(&app, "nobody", "wrong", "10.3.3.1").await.status,
        StatusCode::TOO_MANY_REQUESTS
    );
    // per address: many names from one address
    for i in 0..5 {
        login(&app, &format!("guess{i}"), "wrong", "10.3.4.1").await;
    }
    let r = login(&app, "carol", "carol-password", "10.3.4.1").await;
    assert_eq!(r.status, StatusCode::TOO_MANY_REQUESTS);
    // other addresses and accounts are unaffected
    assert_eq!(
        login(&app, "carol", "carol-password", "10.3.5.1")
            .await
            .status,
        StatusCode::OK
    );
    loaf.shutdown().await.unwrap();
}

/// A login from `peer` carrying `X-Forwarded-For: forwarded`.
async fn login_via(
    app: &Router,
    name: &str,
    password: &str,
    peer: &str,
    forwarded: &str,
) -> StatusCode {
    let mut req = Request::builder()
        .method("POST")
        .uri("/auth.api/login")
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-forwarded-for", forwarded)
        .body(Body::from(
            json!({"username": name, "password": password}).to_string(),
        ))
        .unwrap();
    let peer: SocketAddr = format!("{peer}:40000").parse().unwrap();
    req.extensions_mut().insert(ConnectInfo(peer));
    app.clone().oneshot(req).await.unwrap().status()
}

#[tokio::test(flavor = "multi_thread")]
async fn per_client_limits_hold_behind_a_trusted_proxy() {
    let proxy = "172.20.0.7";
    let (loaf, app) = app(local()
        .account_limit(RateLimit::new(100, Duration::from_secs(60)))
        .ip_limit(RateLimit::new(3, Duration::from_secs(60)))
        .trusted_proxies(Cidr::parse_list("172.20.0.0/16").unwrap()))
    .await;
    // every login comes from the proxy; each client has its own limit
    for i in 0..3 {
        let s = login_via(&app, &format!("guess{i}"), "wrong", proxy, "203.0.113.1").await;
        assert_eq!(s, StatusCode::UNAUTHORIZED);
    }
    assert_eq!(
        login_via(&app, "carol", "carol-password", proxy, "203.0.113.1").await,
        StatusCode::TOO_MANY_REQUESTS,
        "the client behind the proxy is limited"
    );
    assert_eq!(
        login_via(&app, "carol", "carol-password", proxy, "203.0.113.2").await,
        StatusCode::OK,
        "another client behind the same proxy is not"
    );
    // a client's own header (left of what the proxy appended) changes nothing
    assert_eq!(
        login_via(
            &app,
            "carol",
            "carol-password",
            proxy,
            "198.51.100.9, 203.0.113.1"
        )
        .await,
        StatusCode::TOO_MANY_REQUESTS,
        "a client cannot pick another address through the proxy"
    );
    // an untrusted peer's header is ignored: it is limited as itself
    for i in 0..3 {
        let s = login_via(
            &app,
            &format!("spoof{i}"),
            "wrong",
            "198.51.100.20",
            &format!("203.0.113.{}", 50 + i),
        )
        .await;
        assert_eq!(s, StatusCode::UNAUTHORIZED);
    }
    assert_eq!(
        login_via(
            &app,
            "carol",
            "carol-password",
            "198.51.100.20",
            "203.0.113.99"
        )
        .await,
        StatusCode::TOO_MANY_REQUESTS,
        "a spoofed header from an untrusted peer is ignored"
    );
    loaf.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn rate_limits_hold_across_replicas_and_restarts() {
    // one database file, as replicas share one database
    let path = std::env::temp_dir().join(format!("parton-auth-limits-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let file = |create: bool| {
        let mut opts = ConnectOptions::new(format!("sqlite://{}?mode=rwc", path.display()));
        opts.max_connections(1).sqlx_logging(false);
        let s = SeaOrmSlice::new(opts);
        if create {
            s
        } else {
            s.schema_mode(SchemaMode::None)
        }
    };
    let limits = || {
        local()
            .account_limit(RateLimit::new(3, Duration::from_secs(60)))
            .ip_limit(RateLimit::new(30, Duration::from_secs(60)))
    };
    let (first, a) = app_on(file(true), true, limits()).await;
    let (second, b) = app_on(file(false), false, limits()).await;
    // failures on two replicas count together
    for (i, app) in [&a, &b, &a].iter().enumerate() {
        let r = login(app, "alice", "wrong", &format!("10.6.0.{i}")).await;
        assert_eq!(r.status, StatusCode::UNAUTHORIZED);
    }
    assert_eq!(
        login(&b, "alice", "alice-password", "10.6.1.1")
            .await
            .status,
        StatusCode::TOO_MANY_REQUESTS,
        "the other replica knows"
    );
    // a restart (every instance) keeps the count
    first.shutdown().await.unwrap();
    second.shutdown().await.unwrap();
    let (again, c) = app_on(file(false), false, limits()).await;
    assert_eq!(
        login(&c, "alice", "alice-password", "10.6.1.2")
            .await
            .status,
        StatusCode::TOO_MANY_REQUESTS,
        "a restart forgets nothing"
    );
    again.shutdown().await.unwrap();
    let _ = std::fs::remove_file(&path);
}

async fn reset_mail(loaf: &Loaf, user_id: i32, after: i32) -> email::Model {
    let db = SeaOrmSlice::from_loaf(loaf).unwrap();
    let start = Instant::now();
    loop {
        let found = email::Entity::find()
            .filter(email::Column::UserId.eq(user_id))
            .filter(email::Column::Id.gt(after))
            .one(&db)
            .await
            .unwrap();
        if let Some(e) = found {
            return e;
        }
        assert!(start.elapsed() < Duration::from_secs(10), "no reset mail");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn token_of(mail: &email::Model) -> String {
    mail.secret_data.as_ref().unwrap()["token"]
        .as_str()
        .unwrap()
        .to_string()
}

async fn reset(app: &Router, token: &str, password: &str) -> Reply {
    call(
        app,
        "POST",
        "/auth.api/reset-password",
        Some(json!({"token": token, "password": password})),
        None,
        "10.4.9.9",
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn reset_tokens_are_single_use_and_expire() {
    let (loaf, app) = app(local()).await;
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let forgot = |name: &'static str| {
        let app = app.clone();
        async move {
            call(
                &app,
                "POST",
                "/auth.api/forgot-password",
                Some(json!({"username": name})),
                None,
                "10.4.0.1",
            )
            .await
        }
    };
    // the same answer whether or not the account exists
    for name in ["nobody", "bob", "dave", "alice"] {
        let r = forgot(name).await;
        assert_eq!(
            (r.status, r.body.clone()),
            (StatusCode::OK, json!({"ok": true})),
            "{name}"
        );
    }
    let mail = reset_mail(&loaf, 1, 0).await;
    assert_eq!(mail.to, "alice@example.test");
    assert_eq!(mail.data["userName"], json!("alice"));
    // whom to greet: the first name, else the user name
    assert_eq!(mail.data["name"], json!("ALICE"));
    assert_eq!(mail.data["expiresMinutes"], json!(60));
    let token = token_of(&mail);
    let url = mail.secret_data.as_ref().unwrap()["resetUrl"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        url,
        format!("https://app.example.test/reset-password?token={token}")
    );
    // only alice (enabled, with a password and an email) gets a mail
    tokio::time::sleep(Duration::from_millis(300)).await;
    let all = email::Entity::find().all(&db).await.unwrap();
    assert_eq!(all.len(), 1, "{all:?}");
    // the token itself is not stored
    let stored = password_reset::Entity::find().all(&db).await.unwrap();
    assert_eq!(stored.len(), 1);
    assert_ne!(stored[0].token_hash, token);
    assert_eq!(stored[0].token_hash.len(), 64);

    // the password rules apply, and a refused password does not use the token
    let r = reset(&app, &token, "short").await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert_ne!(r.body, json!({"error": RESET_FAILED}));
    let r = reset(&app, &token, "a-new-password").await;
    assert_eq!((r.status, r.body), (StatusCode::OK, json!({"ok": true})));
    assert_eq!(
        login(&app, "alice", "a-new-password", "10.4.1.1")
            .await
            .status,
        StatusCode::OK
    );
    assert_eq!(
        login(&app, "alice", "alice-password", "10.4.1.2")
            .await
            .status,
        StatusCode::UNAUTHORIZED
    );
    // single use
    let r = reset(&app, &token, "another-password").await;
    assert_eq!(
        (r.status, r.body),
        (StatusCode::BAD_REQUEST, json!({"error": RESET_FAILED}))
    );
    // unknown token
    let r = reset(&app, "not-a-token", "another-password").await;
    assert_eq!(r.body, json!({"error": RESET_FAILED}));

    // an expired token is refused
    forgot("alice@example.test").await;
    let mail2 = reset_mail(&loaf, 1, mail.id).await;
    let token2 = token_of(&mail2);
    let row = password_reset::Entity::find()
        .filter(password_reset::Column::UsedAt.is_null())
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    let mut am: password_reset::ActiveModel = row.into();
    am.expires_at = Set(chrono::Utc::now() - chrono::Duration::seconds(1));
    am.update(&db).await.unwrap();
    let r = reset(&app, &token2, "expired-password").await;
    assert_eq!(
        (r.status, r.body),
        (StatusCode::BAD_REQUEST, json!({"error": RESET_FAILED}))
    );
    assert_eq!(
        login(&app, "alice", "expired-password", "10.4.1.3")
            .await
            .status,
        StatusCode::UNAUTHORIZED
    );
    loaf.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reset_link_needs_the_address_it_went_to_and_a_user_never_disabled_since() {
    let (loaf, app) = app(local()).await;
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let forgot = || {
        call(
            &app,
            "POST",
            "/auth.api/forgot-password",
            Some(json!({"username": "alice"})),
            None,
            "10.4.2.1",
        )
    };
    let set_user = |email: Option<&'static str>, disabled: Option<bool>| {
        let db = db.clone();
        async move {
            let u = user::Entity::find_by_id(1).one(&db).await.unwrap().unwrap();
            let mut am: user::ActiveModel = u.into();
            if let Some(e) = email {
                am.email = Set(Some(e.to_string()));
            }
            if let Some(d) = disabled {
                am.disabled = Set(d);
            }
            am.update(&db).await.unwrap();
        }
    };
    let refused = json!({"error": RESET_FAILED});

    // the address changed after the link was mailed: refused
    forgot().await;
    let mail = reset_mail(&loaf, 1, 0).await;
    let stored = password_reset::Entity::find().all(&db).await.unwrap();
    assert_eq!(stored[0].sent_to.as_deref(), Some("alice@example.test"));
    set_user(Some("mallory@example.test"), None).await;
    let r = reset(&app, &token_of(&mail), "taken-over-password").await;
    assert_eq!(
        (r.status, r.body),
        (StatusCode::BAD_REQUEST, refused.clone())
    );
    assert_eq!(
        login(&app, "alice", "taken-over-password", "10.4.2.2")
            .await
            .status,
        StatusCode::UNAUTHORIZED
    );
    // the same address again (trimmed, any case): the link works
    set_user(Some("  Alice@Example.TEST "), None).await;
    let r = reset(&app, &token_of(&mail), "back-at-alice-1").await;
    assert_eq!((r.status, r.body), (StatusCode::OK, json!({"ok": true})));

    // disabled, then enabled again within the hour: the link is gone
    forgot().await;
    let mail2 = reset_mail(&loaf, 1, mail.id).await;
    let unused = || async {
        password_reset::Entity::find()
            .filter(password_reset::Column::UserId.eq(1))
            .filter(password_reset::Column::UsedAt.is_null())
            .all(&db)
            .await
            .unwrap()
            .len()
    };
    assert_eq!(unused().await, 1);
    set_user(None, Some(true)).await;
    assert_eq!(unused().await, 0, "disabling the user left a link");
    set_user(None, Some(false)).await;
    let r = reset(&app, &token_of(&mail2), "after-a-disable").await;
    assert_eq!((r.status, r.body), (StatusCode::BAD_REQUEST, refused));
    assert_eq!(
        login(&app, "alice", "back-at-alice-1", "10.4.2.3")
            .await
            .status,
        StatusCode::OK
    );
    loaf.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_password_change_ends_every_session_of_the_user() {
    let (loaf, app) = app(local()).await;
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let session = |ip: &'static str, name: &'static str, pw: &'static str| {
        let app = app.clone();
        async move { login(&app, name, pw, ip).await.cookie.unwrap() }
    };
    // two browsers signed in as alice, one as carol
    let a1 = session("10.7.0.1", "alice", "alice-password").await;
    let a2 = session("10.7.0.2", "alice", "alice-password").await;
    let c = session("10.7.0.3", "carol", "carol-password").await;
    assert_eq!(whoami(&app, &a1).await, json!(1));
    assert_eq!(whoami(&app, &a2).await, json!(1));

    // a reset (the mailed link, used from a third browser): every alice
    // session ends, carol's stays
    call(
        &app,
        "POST",
        "/auth.api/forgot-password",
        Some(json!({"username": "alice"})),
        None,
        "10.7.0.4",
    )
    .await;
    let token = token_of(&reset_mail(&loaf, 1, 0).await);
    let r = reset(&app, &token, "reset-password-1").await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(
        whoami(&app, &a1).await,
        Value::Null,
        "a session survived the reset"
    );
    assert_eq!(
        whoami(&app, &a2).await,
        Value::Null,
        "a session survived the reset"
    );
    assert_eq!(
        whoami(&app, &c).await,
        json!(3),
        "another user's session ended"
    );
    // gone for good: the session was ended, not just refused once
    assert_eq!(whoami(&app, &a1).await, Value::Null);

    // a new login with the new password works, and lasts until the next
    // change: a system set_password (what setPassword's workflow stores)
    let a3 = session("10.7.0.5", "alice", "reset-password-1").await;
    assert_eq!(whoami(&app, &a3).await, json!(1));
    let h = parton_auth_local::Hasher::new(fast());
    set_password(&db, &h, 1, "set-by-the-system").await.unwrap();
    assert_eq!(
        whoami(&app, &a3).await,
        Value::Null,
        "a session survived set_password"
    );
    let a4 = session("10.7.0.6", "alice", "set-by-the-system").await;
    assert_eq!(whoami(&app, &a4).await, json!(1));

    let row = user_password::Entity::find_by_id(1)
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    assert!(row.session_generation > 0);
    // the generation only grows, even if the row is written again
    user_password::Entity::delete_by_id(1)
        .exec(&db)
        .await
        .unwrap();
    assert_eq!(
        whoami(&app, &a4).await,
        Value::Null,
        "no password row: the login ends"
    );
    set_password(&db, &h, 1, "set-again").await.unwrap();
    let again = user_password::Entity::find_by_id(1)
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    assert!(again.session_generation >= row.session_generation);
    assert_eq!(whoami(&app, &c).await, json!(3));
    loaf.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_user_disabled_after_login_is_logged_out() {
    let (loaf, app) = app(local()).await;
    let cookie = login(&app, "alice", "alice-password", "10.5.0.1")
        .await
        .cookie
        .unwrap();
    assert_eq!(whoami(&app, &cookie).await, json!(1));
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let u = user::Entity::find_by_id(1).one(&db).await.unwrap().unwrap();
    let mut am: user::ActiveModel = u.clone().into();
    am.disabled = Set(true);
    am.update(&db).await.unwrap();
    assert_eq!(whoami(&app, &cookie).await, Value::Null);
    // enabling the user again does not bring the session back
    let mut am: user::ActiveModel = u.into();
    am.disabled = Set(false);
    am.update(&db).await.unwrap();
    assert_eq!(whoami(&app, &cookie).await, Value::Null);
    loaf.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn local_login_needs_sessions() {
    let (loaf, report) = Jam::new("auth-local-no-sessions")
        .slice(sqlite())
        .slice(DataSlice::new())
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(local())
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty());
    let err = loaf.start().await.unwrap_err().to_string();
    assert!(err.contains("sessions"), "{err}");
    loaf.shutdown().await.ok();
}

#[tokio::test(flavor = "multi_thread")]
async fn set_password_is_a_system_only_workflow() {
    let Ok(address) = std::env::var("TEMPORAL_ADDRESS") else {
        eprintln!("skipped: set TEMPORAL_ADDRESS (and TEMPORAL_NAMESPACE) to run");
        return;
    };
    let namespace = std::env::var("TEMPORAL_NAMESPACE").unwrap_or_else(|_| "default".into());
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let queue = format!("auth-local-test-{nanos:x}");
    let (loaf, report) = Jam::new("auth-local-workflow")
        .slice(sqlite())
        .slice(DataSlice::new())
        .slice(Seed)
        .slice(AxumSlice::bind("127.0.0.1:0").sessions(MemoryStore::default()))
        .slice(
            // the workflow and its activities on the one queue
            TemporalSlice::connect(&address, namespace)
                .unwrap()
                .workflow_queue(queue.clone())
                .worker(queue.clone()),
        )
        .slice(TemporalizeSlice::new(KEY).permissions(parton_spicedb::SpiceDbPermissions::new()))
        .slice(local().queue(queue.clone()))
        .slice(Probe)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    let app = parton_axum::build_router(&loaf).await.unwrap();
    let slice = loaf.get::<AuthLocalSlice>().unwrap();

    // the system (what the admin mutation runs as) sets it, ending the
    // user's sessions
    let before = login(&app, "alice", "alice-password", "10.6.0.9")
        .await
        .cookie
        .unwrap();
    assert_eq!(whoami(&app, &before).await, json!(1));
    slice
        .admin_set_password(&loaf, 1, "set-by-an-admin")
        .await
        .unwrap();
    assert_eq!(
        whoami(&app, &before).await,
        Value::Null,
        "a session survived setPassword"
    );
    assert_eq!(
        login(&app, "alice", "set-by-an-admin", "10.6.0.1")
            .await
            .status,
        StatusCode::OK
    );
    assert!(slice.admin_set_password(&loaf, 1, "short").await.is_err());

    // a user's signed context, or a forged one, is refused and changes nothing
    let signer = loaf.get::<TemporalizeSlice>().unwrap();
    let client = TemporalSlice::client_from_loaf(&loaf).unwrap();
    let hash = slice.hasher().hash("by-a-user-1").unwrap();
    let alice = PartonContext::user(parton_core::UserRef {
        id: 1,
        user_name: "alice".into(),
        email: None,
        role_id: None,
    });
    let mut forged = signer.sign(&PartonContext::system(), None);
    forged["sig"] = json!("AAAA");
    for context in [signer.sign(&alice, None), forged, json!({"system": true})] {
        let err = parton_auth_local::workflow::run_set_password(
            &client,
            &queue,
            SetPasswordInput {
                context,
                user_id: 1,
                hash: hash.clone(),
                activity_queue: None,
            },
            parton_temporal::DEFAULT_CALL_TIMEOUT,
        )
        .await;
        assert!(err.is_err());
    }
    assert_eq!(
        login(&app, "alice", "by-a-user-1", "10.6.0.2").await.status,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        login(&app, "alice", "set-by-an-admin", "10.6.0.3")
            .await
            .status,
        StatusCode::OK
    );
    // with PARTON_RECORD_HISTORIES: every history for tests/replay.rs
    parton_temporal::replay::record_from_env(&client, &[&queue])
        .await
        .unwrap();
    loaf.shutdown().await.unwrap();
}

async fn forgot_from(app: &Router, name: &str, ip: &str) -> Reply {
    call(
        app,
        "POST",
        "/auth.api/forgot-password",
        Some(json!({"username": name})),
        None,
        ip,
    )
    .await
}

/// A user with an OIDC subject and an email, and no local password (`sam`).
async fn add_sso_user(loaf: &Loaf) -> i32 {
    let db = SeaOrmSlice::from_loaf(loaf).unwrap();
    user::ActiveModel {
        user_name: Set("sam".into()),
        subject: Set(Some("kc|sam".into())),
        email: Set(Some("sam@example.test".into())),
        first_name: Set(Some("Sam".into())),
        disabled: Set(false),
        ..Default::default()
    }
    .insert(&db)
    .await
    .unwrap()
    .id
}

async fn template_of(loaf: &Loaf, mail: &email::Model) -> String {
    let db = SeaOrmSlice::from_loaf(loaf).unwrap();
    email_template::Entity::find_by_id(mail.template_id.unwrap())
        .one(&db)
        .await
        .unwrap()
        .unwrap()
        .name
}

async fn has_password(loaf: &Loaf, id: i32) -> bool {
    let db = SeaOrmSlice::from_loaf(loaf).unwrap();
    user_password::Entity::find_by_id(id)
        .one(&db)
        .await
        .unwrap()
        .is_some()
}

/// With `FirstPassword::UnlessSso`: a user without a local password and
/// without an SSO subject (migrated without a usable hash: `dave`) is
/// mailed a link that sets their first password, and logs in with it; an
/// SSO-only user (`sam`) is mailed the "sign in with SSO" template, no
/// link, and no password is set; the answers are the same for both (and
/// for nobody). A link sent before the user was linked to SSO no longer
/// sets a first password. `GET /auth.api/password` tells a signed-in user
/// which options are theirs.
#[tokio::test(flavor = "multi_thread")]
async fn a_first_password_by_mail_unless_the_user_signs_in_with_sso() {
    let (loaf, app) = app(local()
        .reset_sets_first_password(FirstPassword::UnlessSso)
        .sso_reset_template("forgot-password-sso"))
    .await;
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let sam = add_sso_user(&loaf).await;
    assert!(!has_password(&loaf, 4).await);
    for name in ["dave", "sam", "nobody"] {
        let r = forgot_from(&app, name, "10.6.0.1").await;
        assert_eq!(
            (r.status, r.body),
            (StatusCode::OK, json!({"ok": true})),
            "{name}"
        );
    }
    // dave: a link that sets his first password
    let mail = reset_mail(&loaf, 4, 0).await;
    assert_eq!(template_of(&loaf, &mail).await, "forgot-password");
    assert_eq!(mail.to, "dave@example.test");
    assert_eq!(mail.data["firstPassword"], json!(true));
    let token = token_of(&mail);
    let r = reset(&app, &token, "daves-first-password").await;
    assert_eq!((r.status, r.body), (StatusCode::OK, json!({"ok": true})));
    assert!(has_password(&loaf, 4).await);
    let r = login(&app, "dave", "daves-first-password", "10.6.1.1").await;
    assert_eq!(r.status, StatusCode::OK);
    let cookie = r.cookie.unwrap();
    let opts = call(
        &app,
        "GET",
        "/auth.api/password",
        None,
        Some(&cookie),
        "10.6.1.1",
    )
    .await;
    assert_eq!(
        (opts.status, opts.body),
        (
            StatusCode::OK,
            json!({"local": true, "sso": false, "reset": true})
        )
    );

    // sam: the SSO mail, no link, no password
    let mail = reset_mail(&loaf, sam, 0).await;
    assert_eq!(template_of(&loaf, &mail).await, "forgot-password-sso");
    assert_eq!(mail.to, "sam@example.test");
    assert_eq!(mail.data["name"], json!("Sam"));
    assert!(mail.secret_data.is_none(), "{:?}", mail.secret_data);
    let links = password_reset::Entity::find()
        .filter(password_reset::Column::UserId.eq(sam))
        .all(&db)
        .await
        .unwrap();
    assert!(links.is_empty(), "{links:?}");
    assert!(!has_password(&loaf, sam).await);
    // nothing else was mailed (nobody)
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(email::Entity::find().all(&db).await.unwrap().len(), 2);

    // a link mailed before the user was linked to SSO sets nothing now
    let before = email::Entity::find().all(&db).await.unwrap().len() as i32;
    let carl = user::ActiveModel {
        user_name: Set("carl".into()),
        email: Set(Some("carl@example.test".into())),
        disabled: Set(false),
        ..Default::default()
    }
    .insert(&db)
    .await
    .unwrap();
    forgot_from(&app, "carl", "10.6.2.1").await;
    let mail = reset_mail(&loaf, carl.id, before).await;
    assert_eq!(mail.data["firstPassword"], json!(true));
    let mut am: user::ActiveModel = carl.clone().into();
    am.subject = Set(Some("kc|carl".into()));
    am.update(&db).await.unwrap();
    let r = reset(&app, &token_of(&mail), "carls-password").await;
    assert_eq!(
        (r.status, r.body),
        (StatusCode::BAD_REQUEST, json!({"error": RESET_FAILED}))
    );
    assert!(!has_password(&loaf, carl.id).await);

    // signed out: no options
    let r = call(&app, "GET", "/auth.api/password", None, None, "10.6.3.1").await;
    assert_eq!(r.status, StatusCode::UNAUTHORIZED);
    loaf.shutdown().await.unwrap();
}

/// `first_password_excludes` keeps a user from a first password by mail
/// (here, by name: SNP's is its staff roles): no mail, no link, and a link
/// mailed before the user was excluded sets nothing; others still get
/// theirs.
#[tokio::test(flavor = "multi_thread")]
async fn first_password_exclusions_get_no_link() {
    let excluded = Arc::new(std::sync::Mutex::new(vec!["dave".to_string()]));
    let ex = excluded.clone();
    let (loaf, app) = app(local()
        .reset_sets_first_password(FirstPassword::UnlessSso)
        .first_password_excludes(move |_loaf, u: user::Model| {
            let hit = ex
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains(&u.user_name);
            async move { Ok(hit) }
        }))
    .await;
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let carl = user::ActiveModel {
        user_name: Set("carl".into()),
        email: Set(Some("carl@example.test".into())),
        disabled: Set(false),
        ..Default::default()
    }
    .insert(&db)
    .await
    .unwrap();
    for name in ["dave", "carl"] {
        forgot_from(&app, name, "10.8.0.1").await;
    }
    // carl (not excluded): a first-password link; dave: nothing
    let mail = reset_mail(&loaf, carl.id, 0).await;
    assert_eq!(mail.data["firstPassword"], json!(true));
    tokio::time::sleep(Duration::from_millis(500)).await;
    let all = email::Entity::find().all(&db).await.unwrap();
    assert_eq!(all.len(), 1, "{all:?}");
    let links = password_reset::Entity::find()
        .filter(password_reset::Column::UserId.eq(4))
        .all(&db)
        .await
        .unwrap();
    assert!(links.is_empty(), "{links:?}");
    // excluded after the mail: the link sets nothing
    excluded
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push("carl".into());
    let r = reset(&app, &token_of(&mail), "carls-password").await;
    assert_eq!(
        (r.status, r.body),
        (StatusCode::BAD_REQUEST, json!({"error": RESET_FAILED}))
    );
    assert!(!has_password(&loaf, carl.id).await);
    assert!(!has_password(&loaf, 4).await);
    loaf.shutdown().await.unwrap();
}

/// An exclusion that cannot answer (its closure returns an error: a query
/// that failed, say) excludes: no mail, no link, and a link mailed while it
/// answered is refused at reset once it errs.
#[tokio::test(flavor = "multi_thread")]
async fn a_first_password_exclusion_that_errs_excludes() {
    let failing = Arc::new(std::sync::Mutex::new(vec!["dave".to_string()]));
    let f = failing.clone();
    let (loaf, app) = app(local()
        .reset_sets_first_password(FirstPassword::UnlessSso)
        .first_password_excludes(move |_loaf, u: user::Model| {
            let fails = f
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains(&u.user_name);
            async move {
                if fails {
                    Err(Error::msg("the staff query failed"))
                } else {
                    Ok(false)
                }
            }
        }))
    .await;
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let carl = user::ActiveModel {
        user_name: Set("carl".into()),
        email: Set(Some("carl@example.test".into())),
        disabled: Set(false),
        ..Default::default()
    }
    .insert(&db)
    .await
    .unwrap();
    for name in ["dave", "carl"] {
        let r = forgot_from(&app, name, "10.9.0.1").await;
        // the same answer either way
        assert_eq!(
            (r.status, r.body),
            (StatusCode::OK, json!({"ok": true})),
            "{name}"
        );
    }
    // carl (the closure answers no): a first-password link; dave (it
    // errs): no mail, no link
    let mail = reset_mail(&loaf, carl.id, 0).await;
    assert_eq!(mail.data["firstPassword"], json!(true));
    tokio::time::sleep(Duration::from_millis(500)).await;
    let all = email::Entity::find().all(&db).await.unwrap();
    assert_eq!(all.len(), 1, "{all:?}");
    let links = password_reset::Entity::find()
        .filter(password_reset::Column::UserId.eq(4))
        .all(&db)
        .await
        .unwrap();
    assert!(links.is_empty(), "{links:?}");
    // the closure errs for carl after the mail: the link sets nothing
    failing
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push("carl".into());
    let r = reset(&app, &token_of(&mail), "carls-password").await;
    assert_eq!(
        (r.status, r.body),
        (StatusCode::BAD_REQUEST, json!({"error": RESET_FAILED}))
    );
    assert!(!has_password(&loaf, carl.id).await);
    assert!(!has_password(&loaf, 4).await);
    // it answers again: the same link works (refused, not used up)
    failing.lock().unwrap_or_else(|e| e.into_inner()).clear();
    let r = reset(&app, &token_of(&mail), "carls-password").await;
    assert_eq!((r.status, r.body), (StatusCode::OK, json!({"ok": true})));
    assert!(has_password(&loaf, carl.id).await);
    loaf.shutdown().await.unwrap();
}

/// By default (`FirstPassword::Never`) a user without a local password gets
/// no mail at all, SSO or not, and the options say so.
#[tokio::test(flavor = "multi_thread")]
async fn no_first_password_by_default() {
    let (loaf, app) = app(local()).await;
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let sam = add_sso_user(&loaf).await;
    for name in ["dave", "sam", "alice"] {
        forgot_from(&app, name, "10.7.0.1").await;
    }
    reset_mail(&loaf, 1, 0).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let all = email::Entity::find().all(&db).await.unwrap();
    assert_eq!(all.len(), 1, "{all:?}");
    assert!(!has_password(&loaf, 4).await && !has_password(&loaf, sam).await);
    let r = login(&app, "alice", "alice-password", "10.7.1.1").await;
    let opts = call(
        &app,
        "GET",
        "/auth.api/password",
        None,
        Some(&r.cookie.unwrap()),
        "10.7.1.1",
    )
    .await;
    assert_eq!(
        opts.body,
        json!({"local": true, "sso": false, "reset": true})
    );
    loaf.shutdown().await.unwrap();
}

async fn rate_row(loaf: &Loaf, key: &str) -> Option<auth_rate_limit::Model> {
    let db = SeaOrmSlice::from_loaf(loaf).unwrap();
    auth_rate_limit::Entity::find_by_id(key.to_string())
        .one(&db)
        .await
        .unwrap()
}

/// Forgot-password requests: 10 per address per hour, the 11th is `429`
/// (counted in `auth_rate_limits` as `forgot:i:<address>`); mails: 3 per
/// account per hour (`forgot:a:<user id>`), the 4th request (from other
/// addresses) still answered `200` but sends nothing; a completed reset
/// clears the account's count.
#[tokio::test(flavor = "multi_thread")]
async fn forgot_password_is_rate_limited_per_address_and_per_account() {
    let (loaf, app) = app(local()).await;
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    // per address: ten unknown names, then a 429 (even for a real one)
    for i in 0..10 {
        let r = forgot_from(&app, &format!("nobody{i}"), "10.8.0.1").await;
        assert_eq!(r.status, StatusCode::OK, "request {i}");
    }
    let row = rate_row(&loaf, "forgot:i:10.8.0.1").await.unwrap();
    assert_eq!(
        (row.count, row.max_count, row.window_ms),
        (10, 10, 3_600_000)
    );
    let r = forgot_from(&app, "alice", "10.8.0.1").await;
    assert_eq!(r.status, StatusCode::TOO_MANY_REQUESTS);
    // per account: three mails, then silence (each request from its own
    // address, so only the account limit applies)
    let mut last = 0;
    for i in 0..3 {
        let r = forgot_from(&app, "alice", &format!("10.8.1.{i}")).await;
        assert_eq!(r.status, StatusCode::OK);
        last = reset_mail(&loaf, 1, last).await.id;
    }
    let row = rate_row(&loaf, "forgot:a:1").await.unwrap();
    assert_eq!((row.count, row.max_count), (3, 3));
    let r = forgot_from(&app, "alice", "10.8.1.9").await;
    assert_eq!((r.status, r.body), (StatusCode::OK, json!({"ok": true})));
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mails = email::Entity::find()
        .filter(email::Column::UserId.eq(1))
        .all(&db)
        .await
        .unwrap();
    assert_eq!(mails.len(), 3, "the 4th mail was sent");
    // (the refused take is counted too: the row stays over its limit)
    let row = rate_row(&loaf, "forgot:a:1").await.unwrap();
    assert!(row.count >= row.max_count, "{row:?}");
    // a completed reset clears the account's count
    let mail = email::Entity::find_by_id(last)
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    let r = reset(&app, &token_of(&mail), "alice-new-password").await;
    assert_eq!(r.status, StatusCode::OK);
    assert!(rate_row(&loaf, "forgot:a:1")
        .await
        .is_none_or(|r| r.count == 0));
    loaf.shutdown().await.unwrap();
}

// ----- time on the slice's clock (parton-clock) ----------------------------------

/// A reset link works until one second before its expiry and is refused at
/// it, timed on the slice's clock rather than by editing the stored row.
#[tokio::test(flavor = "multi_thread")]
async fn a_reset_token_expires_on_the_slices_clock() {
    let fake = parton_clock::FakeClock::frozen_now();
    let (loaf, app) = app(local().clock(fake.clock())).await;
    let forgot = || {
        call(
            &app,
            "POST",
            "/auth.api/forgot-password",
            Some(json!({"username": "alice"})),
            None,
            "10.6.0.1",
        )
    };

    assert_eq!(forgot().await.status, StatusCode::OK);
    let first = reset_mail(&loaf, 1, 0).await;
    fake.travel(Duration::from_secs(3600));
    let r = reset(&app, &token_of(&first), "too-late-password").await;
    assert_eq!(
        (r.status, r.body),
        (StatusCode::BAD_REQUEST, json!({"error": RESET_FAILED})),
        "refused at its expiry"
    );
    assert_eq!(
        login(&app, "alice", "too-late-password", "10.6.1.1")
            .await
            .status,
        StatusCode::UNAUTHORIZED
    );

    assert_eq!(forgot().await.status, StatusCode::OK);
    let second = reset_mail(&loaf, 1, first.id).await;
    fake.travel(Duration::from_secs(3599));
    let r = reset(&app, &token_of(&second), "in-time-password").await;
    assert_eq!(
        (r.status, r.body),
        (StatusCode::OK, json!({"ok": true})),
        "good one second before its expiry"
    );
    assert_eq!(
        login(&app, "alice", "in-time-password", "10.6.1.2")
            .await
            .status,
        StatusCode::OK
    );
    loaf.shutdown().await.unwrap();
}

/// A login rate-limit window closes on the app's clock (`Jam::context`):
/// blocked until it ends, the right password works once it has.
#[tokio::test(flavor = "multi_thread")]
async fn a_login_rate_limit_window_reopens_after_travel() {
    let fake = parton_clock::FakeClock::frozen_now();
    let (loaf, report) = Jam::new("auth-local-clock")
        .context(fake.clock())
        .slice(sqlite())
        .slice(DataSlice::new())
        .slice(Seed)
        .slice(EmailSlice::new().seed_dir(fixtures()))
        .slice(AxumSlice::bind("127.0.0.1:0").sessions(MemoryStore::default()))
        .slice(local().account_limit(RateLimit::new(3, Duration::from_secs(15 * 60))))
        .slice(parton_graphql::ContextSlice::new())
        .slice(Probe)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    let app = parton_axum::build_router(&loaf).await.unwrap();

    for i in 0..3 {
        let r = login(&app, "alice", "wrong", &format!("10.7.0.{i}")).await;
        assert_eq!(r.status, StatusCode::UNAUTHORIZED);
    }
    assert_eq!(
        login(&app, "alice", "alice-password", "10.7.1.1")
            .await
            .status,
        StatusCode::TOO_MANY_REQUESTS
    );
    fake.travel(Duration::from_secs(15 * 60 - 1));
    assert_eq!(
        login(&app, "alice", "alice-password", "10.7.1.2")
            .await
            .status,
        StatusCode::TOO_MANY_REQUESTS,
        "still inside the window"
    );
    fake.travel(Duration::from_secs(1));
    assert_eq!(
        login(&app, "alice", "alice-password", "10.7.1.3")
            .await
            .status,
        StatusCode::OK,
        "the window has ended"
    );
    loaf.shutdown().await.unwrap();
}

/// A local login ends at `session_ttl` on the slice's clock.
#[tokio::test(flavor = "multi_thread")]
async fn a_local_session_ends_at_its_ttl_on_the_slices_clock() {
    let fake = parton_clock::FakeClock::frozen_now();
    let (loaf, app) = app(local()
        .session_ttl(Duration::from_secs(3600))
        .clock(fake.clock()))
    .await;
    let r = login(&app, "alice", "alice-password", "10.8.0.1").await;
    assert_eq!(r.status, StatusCode::OK, "{:?}", r.body);
    let cookie = r.cookie.unwrap();
    fake.travel(Duration::from_secs(3599));
    assert_eq!(whoami(&app, &cookie).await, json!(1));
    fake.travel(Duration::from_secs(1));
    assert_eq!(whoami(&app, &cookie).await, Value::Null, "past its end");
    loaf.shutdown().await.unwrap();
}

//! `OAuthSlice` against an in-process fake OpenID provider, over real
//! sockets.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Form, Query, State};
use axum::http::header::{AUTHORIZATION, COOKIE, LOCATION, SET_COOKIE, WWW_AUTHENTICATE};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use parton_axum::{AxumSlice, HttpError, MemoryStore, HTTP_ROUTES};
use parton_axum_oauth::{
    AuthContext, AuthRejection, AuthSource, AuthUser, BearerVerifier, BoxFuture, ClientConfig,
    MaybeAuthUser, OAuthError, OAuthSlice, ProviderResolver, RefreshConfig, SessionBackend,
    SessionHandle, OAUTH_AUTHENTICATE, OAUTH_LOGIN, OAUTH_LOGOUT,
};
use sandwich::{slice, Error, Jam, Loaf};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

// ----- a fake OpenID provider ------------------------------------------------------

struct SigningKey {
    kid: String,
    encoding: EncodingKey,
    jwk: Value,
}

impl SigningKey {
    fn generate() -> Self {
        use p256::pkcs8::{EncodePrivateKey, LineEnding};
        let secret = loop {
            let mut bytes = [0u8; 32];
            rand::fill(&mut bytes[..]);
            if let Ok(k) = p256::SecretKey::from_slice(&bytes) {
                break k;
            }
        };
        let pem = secret.to_pkcs8_pem(LineEnding::LF).unwrap();
        let kid = random(8);
        let mut jwk: Value = serde_json::from_str(&secret.public_key().to_jwk_string()).unwrap();
        jwk["kid"] = json!(kid);
        jwk["alg"] = json!("ES256");
        jwk["use"] = json!("sig");
        SigningKey {
            kid,
            encoding: EncodingKey::from_ec_pem(pem.as_bytes()).unwrap(),
            jwk,
        }
    }

    fn sign(&self, claims: &Value) -> String {
        parton_axum_oauth::install_crypto_provider();
        let mut h = Header::new(Algorithm::ES256);
        h.kid = Some(self.kid.clone());
        jsonwebtoken::encode(&h, claims, &self.encoding).unwrap()
    }
}

fn random(n: usize) -> String {
    let mut b = vec![0u8; n];
    rand::fill(&mut b[..]);
    URL_SAFE_NO_PAD.encode(b)
}

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

/// Who the fake provider logs in next.
#[derive(Clone)]
struct Person {
    sub: String,
    name: String,
    roles: Vec<String>,
}

struct Grant {
    nonce: String,
    challenge: String,
    redirect_uri: String,
    person: Person,
    client_id: String,
    acr_values: Option<String>,
    max_age: Option<String>,
}

struct Idp {
    issuer: String,
    keys: Mutex<Vec<Arc<SigningKey>>>,
    grants: Mutex<HashMap<String, Grant>>,
    next: Mutex<Person>,
    /// Basic-auth credentials seen by the token endpoint.
    token_auth: Mutex<Vec<String>>,
    /// Extra audiences to include in ID tokens (and whether to omit `azp`).
    id_token_extra_aud: Mutex<Option<(Vec<String>, bool)>>,
    /// Active rotating refresh tokens -> subject.
    refresh_tokens: Mutex<HashMap<String, String>>,
    /// `expires_in` returned on token responses.
    access_ttl: Mutex<u64>,
    /// Number of refresh exchanges completed.
    refresh_count: Mutex<usize>,
    /// Tokens revoked via `/revoke`.
    revoked_tokens: Mutex<Vec<String>>,
    /// Refresh tokens whose provider session was ended via a `POST /logout`.
    ended_sessions: Mutex<Vec<String>>,
    /// Omit `name`/`email` from the ID token (to test UserInfo fallback).
    omit_profile_in_id_token: Mutex<bool>,
    /// Override `sub` returned by `/userinfo`.
    userinfo_sub_override: Mutex<Option<String>>,
    /// Discovery fetch count.
    discovery_count: Mutex<usize>,
    /// Override `auth_time` in issued ID tokens (for testing stale step-up).
    auth_time_override: Mutex<Option<u64>>,
    /// Override `acr` in issued ID tokens (for testing wrong step-up acr).
    acr_override: Mutex<Option<String>>,
    /// While true, discovery returns 503 (simulates provider unavailable without
    /// dropping and rebinding the port).
    discovery_down: std::sync::atomic::AtomicBool,
}

impl Idp {
    async fn start() -> Arc<Idp> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        Self::start_on(listener).await
    }

    async fn start_on(listener: tokio::net::TcpListener) -> Arc<Idp> {
        Self::start_on_with(listener, false).await
    }

    async fn start_down() -> Arc<Idp> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        Self::start_on_with(listener, true).await
    }

    async fn start_on_with(listener: tokio::net::TcpListener, down: bool) -> Arc<Idp> {
        let issuer = format!("http://{}/realms/test", listener.local_addr().unwrap());
        let idp = Arc::new(Idp {
            issuer,
            keys: Mutex::new(vec![Arc::new(SigningKey::generate())]),
            grants: Mutex::new(HashMap::new()),
            next: Mutex::new(Person {
                sub: "user-1".into(),
                name: "Ada".into(),
                roles: vec!["admin".into()],
            }),
            token_auth: Mutex::new(Vec::new()),
            id_token_extra_aud: Mutex::new(None),
            refresh_tokens: Mutex::new(HashMap::new()),
            access_ttl: Mutex::new(300),
            refresh_count: Mutex::new(0),
            revoked_tokens: Mutex::new(Vec::new()),
            ended_sessions: Mutex::new(Vec::new()),
            omit_profile_in_id_token: Mutex::new(false),
            userinfo_sub_override: Mutex::new(None),
            discovery_count: Mutex::new(0),
            auth_time_override: Mutex::new(None),
            acr_override: Mutex::new(None),
            discovery_down: std::sync::atomic::AtomicBool::new(down),
        });
        let app = Router::new()
            .route(
                "/realms/test/.well-known/openid-configuration",
                get(discovery),
            )
            .route("/realms/test/jwks", get(jwks))
            .route("/realms/test/authorize", get(authorize))
            .route("/realms/test/token", post(token))
            .route("/realms/test/revoke", post(revoke))
            .route("/realms/test/logout", post(end_session))
            .route("/realms/test/userinfo", get(userinfo))
            .with_state(idp.clone());
        tokio::spawn(async move { axum::serve(listener, app).await });
        idp
    }

    fn key(&self) -> Arc<SigningKey> {
        self.keys.lock().unwrap()[0].clone()
    }

    /// Replace the signing key (the old one leaves the JWKS).
    fn rotate(&self) {
        *self.keys.lock().unwrap() = vec![Arc::new(SigningKey::generate())];
    }

    /// An access token for `aud`, valid for `ttl` seconds (negative: expired).
    fn access_token(&self, aud: &str, ttl: i64, roles: &[&str]) -> String {
        self.key().sign(&json!({
            "iss": self.issuer,
            "sub": "api-user",
            "aud": aud,
            "exp": (now() as i64 + ttl),
            "iat": now(),
            "preferred_username": "api",
            "realm_access": {"roles": roles},
        }))
    }
}

async fn discovery(State(idp): State<Arc<Idp>>) -> Result<Json<Value>, StatusCode> {
    if idp.discovery_down.load(std::sync::atomic::Ordering::SeqCst) {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    *idp.discovery_count.lock().unwrap() += 1;
    let i = &idp.issuer;
    Ok(Json(json!({
        "issuer": i,
        "authorization_endpoint": format!("{i}/authorize"),
        "token_endpoint": format!("{i}/token"),
        "jwks_uri": format!("{i}/jwks"),
        "end_session_endpoint": format!("{i}/logout"),
        "revocation_endpoint": format!("{i}/revoke"),
        "userinfo_endpoint": format!("{i}/userinfo"),
    })))
}

async fn revoke(State(idp): State<Arc<Idp>>, Form(f): Form<HashMap<String, String>>) -> StatusCode {
    if let Some(tok) = f.get("token") {
        idp.refresh_tokens.lock().unwrap().remove(tok);
        idp.revoked_tokens.lock().unwrap().push(tok.clone());
    }
    StatusCode::OK
}

async fn end_session(
    State(idp): State<Arc<Idp>>,
    Form(f): Form<HashMap<String, String>>,
) -> StatusCode {
    if let Some(tok) = f.get("refresh_token") {
        idp.refresh_tokens.lock().unwrap().remove(tok);
        idp.ended_sessions.lock().unwrap().push(tok.clone());
    }
    StatusCode::NO_CONTENT
}

async fn userinfo(State(idp): State<Arc<Idp>>) -> Json<Value> {
    let person = idp.next.lock().unwrap().clone();
    let sub = idp
        .userinfo_sub_override
        .lock()
        .unwrap()
        .clone()
        .unwrap_or(person.sub);
    Json(json!({
        "sub": sub,
        "name": person.name,
        "email": "userinfo@example.com",
        "preferred_username": "ada-ui",
    }))
}

async fn jwks(State(idp): State<Arc<Idp>>) -> Json<Value> {
    let keys: Vec<Value> = idp
        .keys
        .lock()
        .unwrap()
        .iter()
        .map(|k| k.jwk.clone())
        .collect();
    // an encryption key and an unknown key type must be skipped, not fail
    let mut all = keys;
    all.push(json!({"kty": "RSA", "use": "enc", "kid": "enc", "n": "AQAB", "e": "AQAB"}));
    all.push(json!({"kty": "weird", "kid": "w"}));
    Json(json!({ "keys": all }))
}

async fn authorize(
    State(idp): State<Arc<Idp>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    assert_eq!(q["response_type"], "code");
    assert!(!q["client_id"].is_empty());
    assert_eq!(q["code_challenge_method"], "S256");
    assert!(q["scope"].split(' ').any(|s| s == "openid"));
    let code = random(16);
    idp.grants.lock().unwrap().insert(
        code.clone(),
        Grant {
            nonce: q["nonce"].clone(),
            challenge: q["code_challenge"].clone(),
            redirect_uri: q["redirect_uri"].clone(),
            person: idp.next.lock().unwrap().clone(),
            client_id: q["client_id"].clone(),
            acr_values: q.get("acr_values").cloned(),
            max_age: q.get("max_age").cloned(),
        },
    );
    let mut to = url::Url::parse(&q["redirect_uri"]).unwrap();
    to.query_pairs_mut()
        .append_pair("code", &code)
        .append_pair("state", &q["state"]);
    Redirect::to(to.as_str()).into_response()
}

async fn token(
    State(idp): State<Arc<Idp>>,
    headers: HeaderMap,
    Form(f): Form<HashMap<String, String>>,
) -> Response {
    if let Some(auth) = headers.get(AUTHORIZATION) {
        let b64 = auth.to_str().unwrap().strip_prefix("Basic ").unwrap();
        let creds = String::from_utf8(STANDARD.decode(b64).unwrap()).unwrap();
        idp.token_auth.lock().unwrap().push(creds);
    }
    if f.get("grant_type").map(String::as_str) == Some("refresh_token") {
        let Some(rt) = f.get("refresh_token") else {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": "invalid_request"})),
            )
                .into_response();
        };
        // Rotating single-use refresh token: racing refreshes fail with invalid_grant.
        let Some(sub) = idp.refresh_tokens.lock().unwrap().remove(rt) else {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": "invalid_grant"})),
            )
                .into_response();
        };
        *idp.refresh_count.lock().unwrap() += 1;
        let new_rt = random(16);
        idp.refresh_tokens
            .lock()
            .unwrap()
            .insert(new_rt.clone(), sub.clone());
        let ttl = *idp.access_ttl.lock().unwrap();
        let access_token = idp.key().sign(&json!({
            "iss": idp.issuer, "sub": sub, "aud": "account", "exp": now() + ttl,
        }));
        return Json(json!({
            "access_token": access_token,
            "refresh_token": new_rt,
            "expires_in": ttl,
            "token_type": "Bearer",
        }))
        .into_response();
    }
    let Some(grant) = idp.grants.lock().unwrap().remove(&f["code"]) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "invalid_grant"})),
        )
            .into_response();
    };
    let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(f["code_verifier"].as_bytes()));
    if challenge != grant.challenge || f["redirect_uri"] != grant.redirect_uri {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "invalid_grant"})),
        )
            .into_response();
    }
    let p = grant.person;
    let key = idp.key();
    let mut id_claims = json!({
        "iss": idp.issuer, "sub": p.sub, "aud": grant.client_id, "azp": grant.client_id,
        "exp": now() + 300, "iat": now(), "nonce": grant.nonce,
        "name": p.name, "email": "ada@example.com",
    });
    if grant.max_age.as_deref() == Some("0") {
        let auth_time = idp.auth_time_override.lock().unwrap().unwrap_or_else(now);
        id_claims["auth_time"] = json!(auth_time);
    }
    if let Some(acr) = idp
        .acr_override
        .lock()
        .unwrap()
        .clone()
        .or(grant.acr_values)
    {
        id_claims["acr"] = json!(acr);
    }
    if *idp.omit_profile_in_id_token.lock().unwrap() {
        let obj = id_claims.as_object_mut().unwrap();
        obj.remove("name");
        obj.remove("email");
    }
    if let Some((auds, omit_azp)) = idp.id_token_extra_aud.lock().unwrap().clone() {
        id_claims["aud"] = json!(auds);
        if omit_azp {
            id_claims.as_object_mut().unwrap().remove("azp");
        }
    }
    let id_token = key.sign(&id_claims);
    let ttl = *idp.access_ttl.lock().unwrap();
    let refresh_token = random(16);
    idp.refresh_tokens
        .lock()
        .unwrap()
        .insert(refresh_token.clone(), p.sub.clone());
    // like Keycloak: roles only in the access token, whose aud is "account"
    let access_token = key.sign(&json!({
        "iss": idp.issuer, "sub": p.sub, "aud": "account", "exp": now() + ttl,
        "realm_access": {"roles": p.roles},
    }));
    Json(json!({
        "id_token": id_token,
        "access_token": access_token,
        "refresh_token": refresh_token,
        "expires_in": ttl,
        "token_type": "Bearer",
    }))
    .into_response()
}

// ----- the app under test ----------------------------------------------------------

struct Api;

#[slice(name = "api", allow(OAUTH_LOGIN))]
impl Api {
    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route("/private", get(private))
            .route("/admin", get(admin))
            .route("/maybe", get(maybe))
            .route("/local-login", post(local_login))
            .route("/local-user", get(local_user))
            .route("/deadline", get(deadline)))
    }

    /// Refuses `banned`, and tags everyone else.
    #[on(OAUTH_LOGIN)]
    async fn on_login(self: Arc<Self>, mut user: AuthUser) -> Result<AuthUser, Error> {
        if user.subject == "banned" {
            return Err(Error::msg("banned"));
        }
        if user.subject == "undecided" {
            return Err(Error::handler(parton_axum_oauth::LoginUnavailable(
                "the directory is down".into(),
            )));
        }
        user.roles.push("seen-by-hook".into());
        Ok(user)
    }
}

async fn private(user: AuthUser) -> String {
    format!("{} {:?} {:?}", user.display_name(), user.source, user.roles)
}

async fn admin(user: AuthUser) -> Result<&'static str, HttpError> {
    user.require_role("admin")?;
    Ok("welcome, admin")
}

/// What `parton-auth-local` does at a password login: the request's session
/// (whichever backend keeps it), logged in through `begin_session_in`, its
/// times on the sessions' clock.
async fn local_login(State(loaf): State<Loaf>, parts: Parts) -> Response {
    let session = parton_axum_oauth::request_session(&loaf, &parts)
        .await
        .unwrap()
        .expect("a session");
    let now = || parton_axum_oauth::session_clock(&loaf).unix_secs();
    let expires = now() + 3600;
    let user = AuthUser {
        subject: "local:7".into(),
        name: Some("Local".into()),
        email: None,
        username: Some("local".into()),
        roles: vec![],
        expires_at: Some(expires),
        auth_time: Some(now()),
        acr: None,
        source: AuthSource::Session,
        claims: json!({"sub": "local:7", "parton:auth": "local"}),
    };
    parton_axum_oauth::begin_session_in(
        &loaf,
        session.as_ref(),
        parton_axum_oauth::SessionUser::new(user, expires),
    )
    .await
    .unwrap();
    let mut res = StatusCode::NO_CONTENT.into_response();
    session.apply_to_response(&mut res);
    res
}

/// What `parton-auth-local`'s layer reads: the session's user, if live.
async fn local_user(State(loaf): State<Loaf>, parts: Parts) -> String {
    let Some(session) = parton_axum_oauth::request_session(&loaf, &parts)
        .await
        .unwrap()
    else {
        return "no session".into();
    };
    match parton_axum_oauth::session_user(&loaf, session.as_ref())
        .await
        .unwrap()
    {
        Some(s) => s.user.subject,
        None => "none".into(),
    }
}

/// The session's read-only deadline (`session_deadline`), as a stream would check it.
async fn deadline(State(loaf): State<Loaf>, parts: Parts) -> String {
    let slice = loaf.get::<OAuthSlice>().unwrap();
    let Some(session) = slice.resolve_session(&parts).await.unwrap() else {
        return "no session".into();
    };
    match slice.session_deadline(session.as_ref()).await.unwrap() {
        Some((_, until)) => until.to_string(),
        None => "none".into(),
    }
}

async fn maybe(MaybeAuthUser(user): MaybeAuthUser) -> String {
    user.map_or("anonymous".into(), |u| u.subject)
}

struct App {
    loaf: Loaf,
    addr: SocketAddr,
    idp: Arc<Idp>,
    http: reqwest::Client,
}

/// A new provider, and an app with in-memory sessions.
async fn app(configure: impl FnOnce(OAuthSlice, SocketAddr) -> OAuthSlice) -> App {
    app_with(Idp::start().await, memory_sessions, configure).await
}

fn memory_sessions(a: AxumSlice) -> AxumSlice {
    a.sessions(MemoryStore::default())
}

async fn app_with(
    idp: Arc<Idp>,
    sessions: impl FnOnce(AxumSlice) -> AxumSlice,
    configure: impl FnOnce(OAuthSlice, SocketAddr) -> OAuthSlice,
) -> App {
    app_clocked(idp, sessions, configure, None).await
}

/// [`app`] on the app clock `clock` (`Jam::context`).
async fn app_at(
    clock: parton_clock::Clock,
    configure: impl FnOnce(OAuthSlice, SocketAddr) -> OAuthSlice,
) -> App {
    app_clocked(Idp::start().await, memory_sessions, configure, Some(clock)).await
}

async fn app_clocked(
    idp: Arc<Idp>,
    sessions: impl FnOnce(AxumSlice) -> AxumSlice,
    configure: impl FnOnce(OAuthSlice, SocketAddr) -> OAuthSlice,
    clock: Option<parton_clock::Clock>,
) -> App {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let oauth = OAuthSlice::new(&idp.issuer, "my-app").jwks_refresh_interval(Duration::ZERO);
    let mut jam = Jam::new("t");
    if let Some(clock) = clock {
        jam = jam.context(clock);
    }
    let (loaf, report) = jam
        .slice(sessions(AxumSlice::from_listener(listener)))
        .slice(configure(oauth, addr))
        .slice(Api)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    App {
        loaf,
        addr,
        idp,
        http,
    }
}

fn with_login(o: OAuthSlice, addr: SocketAddr) -> OAuthSlice {
    o.client_secret("s3cret:+&")
        .login(&format!("http://{addr}/auth/callback"))
        .unwrap()
}

impl App {
    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }

    async fn get(&self, path: &str, headers: &[(&str, &str)]) -> reqwest::Response {
        let mut req = self.http.get(self.url(path));
        for (k, v) in headers {
            req = req.header(*k, *v);
        }
        req.send().await.unwrap()
    }

    /// `POST {path}` as the UI sends it: JSON.
    async fn post_json(&self, path: &str, headers: &[(&str, &str)]) -> reqwest::Response {
        let mut req = self
            .http
            .post(self.url(path))
            .header("content-type", "application/json")
            .body("{}");
        for (k, v) in headers {
            req = req.header(*k, *v);
        }
        req.send().await.unwrap()
    }

    async fn bearer(&self, path: &str, token: &str) -> (u16, String) {
        let res = self
            .get(path, &[("authorization", &format!("Bearer {token}"))])
            .await;
        (res.status().as_u16(), res.text().await.unwrap())
    }

    /// Start a login, optionally reusing an existing browser session cookie.
    async fn start_login_with_cookie(
        &self,
        return_to: &str,
        cookie: Option<&str>,
    ) -> (String, String) {
        let headers: Vec<(&str, &str)> = cookie.into_iter().map(|c| ("cookie", c)).collect();
        let start = self
            .get(&format!("/auth/login?return_to={return_to}"), &headers)
            .await;
        assert_eq!(start.status(), StatusCode::SEE_OTHER);
        let new_cookie = cookie_pairs(&start);
        let effective_cookie = if new_cookie.is_empty() {
            cookie.unwrap().to_owned()
        } else {
            assert!(new_cookie.starts_with("parton.sid="), "{new_cookie}");
            new_cookie
        };
        let to_idp = location(&start);
        assert!(
            to_idp.starts_with(&format!("{}/authorize?", self.idp.issuer)),
            "{to_idp}"
        );
        let back = self.http.get(&to_idp).send().await.unwrap();
        let callback = location(&back);
        assert!(
            callback.starts_with(&self.url("/auth/callback?")),
            "{callback}"
        );
        (effective_cookie, callback)
    }

    /// Start a login: (the session cookie holding the login in progress,
    /// the callback URL the provider sends the browser to).
    async fn start_login(&self, return_to: &str) -> (String, String) {
        self.start_login_with_cookie(return_to, None).await
    }

    async fn callback(&self, url: &str, cookie: Option<&str>) -> reqwest::Response {
        let mut req = self.http.get(url);
        if let Some(c) = cookie {
            req = req.header(COOKIE, c);
        }
        req.send().await.unwrap()
    }

    /// Run the whole browser login: (the pre-login cookie, the callback's
    /// response).
    async fn login(&self, return_to: &str) -> (String, reqwest::Response) {
        let (cookie, callback) = self.start_login(return_to).await;
        let res = self.callback(&callback, Some(&cookie)).await;
        (cookie, res)
    }
}

fn location(res: &reqwest::Response) -> String {
    res.headers()[LOCATION].to_str().unwrap().to_owned()
}

/// The `name=value` pairs a response sets (deletions excluded), as a
/// `Cookie` header.
fn cookie_pairs(res: &reqwest::Response) -> String {
    res.headers()
        .get_all(SET_COOKIE)
        .iter()
        .map(|v| v.to_str().unwrap())
        .filter(|v| !v.contains("Max-Age=0"))
        .map(|v| v.split(';').next().unwrap().to_owned())
        .collect::<Vec<_>>()
        .join("; ")
}

// ----- bearer tokens ---------------------------------------------------------------

#[tokio::test]
async fn bearer_tokens_are_checked() {
    let app = app(|o, _| o).await;
    let idp = &app.idp;

    let good = idp.access_token("my-app", 300, &["admin"]);
    let (status, body) = app.bearer("/private", &good).await;
    assert_eq!((status, body.as_str()), (200, r#"api Bearer ["admin"]"#));
    assert_eq!(app.bearer("/admin", &good).await.0, 200);
    let user = idp.access_token("my-app", 300, &["user"]);
    assert_eq!(app.bearer("/admin", &user).await.0, 403);
    assert_eq!(app.bearer("/maybe", &good).await.1, "api-user");

    let missing = app.get("/private", &[]).await;
    assert_eq!(missing.status(), 401);
    assert_eq!(missing.headers()[WWW_AUTHENTICATE], "Bearer");
    assert_eq!(
        app.get("/maybe", &[]).await.text().await.unwrap(),
        "anonymous"
    );

    let expired = idp.access_token("my-app", -120, &[]);
    let wrong_aud = idp.access_token("someone-else", 300, &[]);
    let wrong_iss = idp.key().sign(&json!({
        "iss": "http://evil.example", "sub": "x", "aud": "my-app", "exp": now() + 300,
    }));
    let unknown_signer = SigningKey::generate().sign(&json!({
        "iss": idp.issuer, "sub": "x", "aud": "my-app", "exp": now() + 300,
    }));
    let no_sub = idp
        .key()
        .sign(&json!({"iss": idp.issuer, "aud": "my-app", "exp": now() + 300}));
    // HS256 "signed" with the public JWK as the secret, claiming the real kid
    let mut hs = Header::new(Algorithm::HS256);
    hs.kid = Some(idp.key().kid.clone());
    let forged_hs = jsonwebtoken::encode(
        &hs,
        &json!({"iss": idp.issuer, "sub": "x", "aud": "my-app", "exp": now() + 300}),
        &EncodingKey::from_secret(idp.key().jwk.to_string().as_bytes()).unwrap(),
    )
    .unwrap();
    let alg_none = format!(
        "{}.{}.",
        URL_SAFE_NO_PAD.encode(r#"{"alg":"none","typ":"JWT"}"#),
        URL_SAFE_NO_PAD.encode(
            json!({"iss": idp.issuer, "sub": "x", "aud": "my-app", "exp": now() + 300}).to_string()
        )
    );
    for (what, token) in [
        ("expired", expired.as_str()),
        ("wrong audience", &wrong_aud),
        ("wrong issuer", &wrong_iss),
        ("unknown signer", &unknown_signer),
        ("no sub", &no_sub),
        ("HS256 forgery", &forged_hs),
        ("alg none", &alg_none),
        ("garbage", "not.a.jwt"),
    ] {
        let res = app
            .get("/private", &[("authorization", &format!("Bearer {token}"))])
            .await;
        assert_eq!(res.status(), 401, "{what}");
        assert_eq!(
            res.headers()[WWW_AUTHENTICATE],
            r#"Bearer error="invalid_token""#,
            "{what}"
        );
        assert_eq!(
            res.text().await.unwrap(),
            "invalid token",
            "{what}: no details leak"
        );
    }
    let basic = app
        .get("/private", &[("authorization", "Basic dXNlcjpwdw==")])
        .await;
    assert_eq!(basic.status(), 400);

    app.loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_rotated_key_is_fetched_on_first_use() {
    let app = app(|o, _| o).await;
    let before = app.idp.access_token("my-app", 300, &[]);
    assert_eq!(app.bearer("/private", &before).await.0, 200);
    app.idp.rotate();
    let after = app.idp.access_token("my-app", 300, &[]);
    assert_eq!(
        app.bearer("/private", &after).await.0,
        200,
        "new kid: JWKS refetched"
    );
    assert_eq!(
        app.bearer("/private", &before).await.0,
        401,
        "old key gone after refresh"
    );
    app.loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn audience_options() {
    let any = app(|o, _| o.any_audience()).await;
    let t = any.idp.access_token("account", 300, &[]);
    assert_eq!(any.bearer("/private", &t).await.0, 200);
    any.loaf.shutdown().await.unwrap();

    let listed = app(|o, _| o.audiences(["api-1", "api-2"])).await;
    assert_eq!(
        listed
            .bearer("/private", &listed.idp.access_token("api-2", 300, &[]))
            .await
            .0,
        200
    );
    assert_eq!(
        listed
            .bearer("/private", &listed.idp.access_token("my-app", 300, &[]))
            .await
            .0,
        401
    );
    listed.loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn bearer_only_has_no_login_routes() {
    let app = app(|o, _| o).await;
    assert_eq!(app.get("/auth/login", &[]).await.status(), 404);
    let t = app.idp.access_token("my-app", 300, &[]);
    let (status, body) = app.bearer("/auth/me", &t).await;
    assert_eq!(status, 200);
    let me: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        (me["subject"].as_str(), me["source"].as_str()),
        (Some("api-user"), Some("bearer"))
    );
    app.loaf.shutdown().await.unwrap();
}

// ----- browser login ---------------------------------------------------------------

#[tokio::test]
async fn browser_login_sets_a_session_and_logout_ends_it() {
    let app = app(with_login).await;

    let (before, done) = app.login("/private").await;
    assert_eq!(done.status(), StatusCode::SEE_OTHER);
    assert_eq!(location(&done), "/private");
    let set = done.headers()[SET_COOKIE].to_str().unwrap().to_owned();
    assert!(set.starts_with("parton.sid="), "{set}");
    for attr in ["HttpOnly", "SameSite=Lax", "Secure", "Path=/"] {
        assert!(set.contains(attr), "{attr} in {set}");
    }
    let max_age: u64 = set
        .split("Max-Age=")
        .nth(1)
        .and_then(|r| r.split(';').next())
        .unwrap()
        .parse()
        .unwrap();
    assert!((8 * 3600 - 60..=8 * 3600).contains(&max_age), "{set}");
    // the client secret went by Basic auth, form-encoded first (RFC 6749 2.3.1)
    assert_eq!(
        *app.idp.token_auth.lock().unwrap(),
        ["my-app:s3cret%3A%2B%26"]
    );

    let cookie = cookie_pairs(&done);
    assert_ne!(cookie, before, "the session id changes at login");
    assert_eq!(
        app.get("/private", &[("cookie", &before)]).await.status(),
        401,
        "the pre-login session id is not logged in (no fixation)"
    );
    let page = app.get("/private", &[("cookie", &cookie)]).await;
    assert_eq!(page.status(), 200);
    // roles from the access token, plus the OAUTH_LOGIN hook's
    assert_eq!(
        page.text().await.unwrap(),
        r#"Ada Session ["admin", "seen-by-hook"]"#
    );
    assert_eq!(
        app.get("/admin", &[("cookie", &cookie)]).await.status(),
        200
    );

    let me: Value = app
        .get("/auth/me", &[("cookie", &cookie)])
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(me["subject"], "user-1");
    assert_eq!(me["email"], "ada@example.com");
    assert!(me["expires_at"].as_u64().unwrap() > now() + 8 * 3600 - 60);
    assert!(
        me.get("claims").is_none(),
        "raw protocol claims must not leak on /auth/me: {me}"
    );

    // logout is POST only: a GET (a link or an image on another site, which
    // the SameSite=Lax cookie goes with) and a form POST are refused
    let out = app.get("/auth/logout", &[("cookie", &cookie)]).await;
    assert_eq!(out.status(), StatusCode::METHOD_NOT_ALLOWED);
    let out = app
        .http
        .post(app.url("/auth/logout"))
        .header("cookie", &cookie)
        .header("content-type", "application/x-www-form-urlencoded")
        .body("a=1")
        .send()
        .await
        .unwrap();
    assert_eq!(out.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert_eq!(
        app.get("/private", &[("cookie", &cookie)]).await.status(),
        200,
        "still logged in"
    );

    let out = app.post_json("/auth/logout", &[("cookie", &cookie)]).await;
    assert_eq!(out.status(), StatusCode::SEE_OTHER);
    assert_eq!(location(&out), "/");
    let cleared = out.headers()[SET_COOKIE].to_str().unwrap();
    assert!(
        cleared.starts_with("parton.sid=") && cleared.contains("Max-Age=0"),
        "{cleared}"
    );
    // the session is gone from the store: a copy of the cookie is useless
    assert_eq!(
        app.get("/private", &[("cookie", &cookie)]).await.status(),
        401
    );

    app.loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn logout_ends_the_provider_session_when_configured() {
    let app = app(|o, a| with_login(o, a).after_logout("http://app.example/bye")).await;
    let (_, done) = app.login("/").await;
    let cookie = cookie_pairs(&done);
    let out = app.post_json("/auth/logout", &[("cookie", &cookie)]).await;
    let to = url::Url::parse(&location(&out)).unwrap();
    assert_eq!(
        to.as_str().split('?').next().unwrap(),
        format!("{}/logout", app.idp.issuer)
    );
    let q: HashMap<_, _> = to.query_pairs().into_owned().collect();
    assert_eq!(q["client_id"], "my-app");
    assert_eq!(q["post_logout_redirect_uri"], "http://app.example/bye");
    assert!(
        q.get("id_token_hint").is_some_and(|h| !h.is_empty()),
        "logged-in logout should include id_token_hint: {q:?}"
    );
    // a script asks for JSON and navigates there itself
    let (_, done) = app.login("/").await;
    let cookie = cookie_pairs(&done);
    let out = app
        .http
        .post(app.url("/auth/logout"))
        .header("cookie", &cookie)
        .header("x-requested-with", "fetch")
        .header("accept", "application/json")
        .send()
        .await
        .unwrap();
    assert_eq!(out.status(), StatusCode::OK);
    let body: Value = out.json().await.unwrap();
    let to = url::Url::parse(body["redirect"].as_str().unwrap()).unwrap();
    assert_eq!(
        to.as_str().split('?').next().unwrap(),
        format!("{}/logout", app.idp.issuer)
    );
    let q: HashMap<_, _> = to.query_pairs().into_owned().collect();
    assert_eq!(q["post_logout_redirect_uri"], "http://app.example/bye");
    assert!(q.get("id_token_hint").is_some_and(|h| !h.is_empty()));
    assert_eq!(
        app.get("/private", &[("cookie", &cookie)]).await.status(),
        401
    );
    app.loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn allow_get_logout_and_disable_me_options() {
    let app = app(|o, a| with_login(o, a).allow_get_logout(true).disable_me()).await;
    let (_, done) = app.login("/").await;
    let cookie = cookie_pairs(&done);
    assert_eq!(
        app.get("/auth/me", &[("cookie", &cookie)]).await.status(),
        StatusCode::NOT_FOUND
    );
    // an opted-in GET still needs a header no other site can send: a link
    // or an image (which the SameSite=Lax cookie goes with) is refused
    let out = app.get("/auth/logout", &[("cookie", &cookie)]).await;
    assert_eq!(out.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert_eq!(
        app.get("/private", &[("cookie", &cookie)]).await.status(),
        200,
        "still logged in"
    );
    let out = app
        .get(
            "/auth/logout",
            &[("cookie", &cookie), ("x-requested-with", "fetch")],
        )
        .await;
    assert_eq!(out.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        app.get("/private", &[("cookie", &cookie)]).await.status(),
        401
    );
    app.loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn multi_tab_login_and_multi_audience_azp_validation() {
    let app = app(with_login).await;

    // Two tabs start login concurrently in the same browser session; both callbacks succeed.
    let (cookie, cb_a) = app.start_login_with_cookie("/private", None).await;
    let (cookie_b, cb_b) = app.start_login_with_cookie("/admin", Some(&cookie)).await;
    assert_eq!(cookie, cookie_b);
    let res_a = app.callback(&cb_a, Some(&cookie)).await;
    assert_eq!(res_a.status(), StatusCode::SEE_OTHER);
    assert_eq!(location(&res_a), "/private");
    let res_b = app.callback(&cb_b, Some(&cookie_pairs(&res_a))).await;
    assert_eq!(res_b.status(), StatusCode::SEE_OTHER);
    assert_eq!(location(&res_b), "/admin");

    // Multi-audience ID token without `azp` is rejected (OIDC Core §3.1.3.7).
    *app.idp.id_token_extra_aud.lock().unwrap() =
        Some((vec!["my-app".into(), "other-app".into()], true));
    let (_, refused) = app.login("/").await;
    assert_eq!(refused.status(), StatusCode::UNAUTHORIZED);

    // Multi-audience ID token with matching `azp` succeeds.
    *app.idp.id_token_extra_aud.lock().unwrap() =
        Some((vec!["my-app".into(), "other-app".into()], false));
    let (_, ok) = app.login("/").await;
    assert_eq!(ok.status(), StatusCode::SEE_OTHER);

    app.loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn login_rejects_bad_callbacks_and_unsafe_redirects() {
    let app = app(with_login).await;

    // open redirect: falls back to after_login
    let (_, done) = app.login("//evil.example/x").await;
    assert_eq!(location(&done), "/");
    let session = cookie_pairs(&done);

    // a callback without the browser's session
    let (_, callback) = app.start_login("/").await;
    assert_eq!(app.callback(&callback, None).await.status(), 400);

    // a forged state
    let (cookie, callback) = app.start_login("/").await;
    let forged = callback.replace("state=", "state=x");
    assert_eq!(app.callback(&forged, Some(&cookie)).await.status(), 400);
    // ...which used up that login: the real callback is refused too
    assert_eq!(app.callback(&callback, Some(&cookie)).await.status(), 400);

    // a callback can be used once
    let (cookie, callback) = app.start_login("/").await;
    let first = app.callback(&callback, Some(&cookie)).await;
    assert_eq!(first.status(), StatusCode::SEE_OTHER);
    assert_eq!(app.callback(&callback, Some(&cookie)).await.status(), 400);

    // the provider reports an error
    let (cookie, _) = app.start_login("/").await;
    let res = app
        .callback(
            &app.url("/auth/callback?error=%3Cscript%3Eleak%3C%2Fscript%3E&state=s"),
            Some(&cookie),
        )
        .await;
    assert_eq!(res.status(), 401);
    // the provider's error is not echoed
    let body = res.text().await.unwrap();
    assert!(!body.contains("leak") && !body.contains("script"), "{body}");

    // a tampered session id is just an unknown session
    let (name, value) = session.split_once('=').unwrap();
    let mut bytes = value.as_bytes().to_vec();
    let mid = bytes.len() / 2;
    bytes[mid] = if bytes[mid] == b'A' { b'B' } else { b'A' };
    let tampered = format!("{name}={}", String::from_utf8(bytes).unwrap());
    assert_eq!(
        app.get("/private", &[("cookie", &tampered)]).await.status(),
        401
    );
    assert_eq!(
        app.get("/private", &[("cookie", &session)]).await.status(),
        200
    );

    app.loaf.shutdown().await.unwrap();
}

/// `?return_to=` as the browser sends it (already percent-encoded): only an
/// on-site path comes back as the callback's `Location`; anything a browser
/// could turn into another host (a stripped tab / newline / CR, a second
/// slash or a backslash after decoding, a scheme, a lookalike) falls back to
/// `after_login`.
#[tokio::test]
async fn login_return_to_refuses_every_off_site_form() {
    let app = app(with_login).await;
    for (sent, back) in [
        ("%2Fclients%3Fq%3Da%2520b", "/clients?q=a%20b"),
        ("%2FZo%25C3%25AB", "/Zo%C3%AB"),
    ] {
        let (_, done) = app.login(sent).await;
        assert_eq!(done.status(), StatusCode::SEE_OTHER, "{sent}");
        assert_eq!(location(&done), back, "{sent}");
    }
    for bad in [
        "%2F%09%2Fevil.com",          // tab
        "%2F%0A%2Fevil.com",          // newline
        "%2F%0D%2Fevil.com",          // carriage return
        "%2F%20%2Fevil.com",          // space
        "%2F%252Fevil.com",           // "/%2Fevil.com"
        "%2F%255Cevil.com",           // "/%5Cevil.com"
        "%2F%2509%2Fevil.com",        // "/%09/evil.com"
        "%2F%5Cevil.com",             // a backslash
        "%2F%2Fevil.com",             // "//evil.com"
        "https%3A%2F%2Fevil.com",     // a scheme
        "javascript%3Aalert(1)",      // a script
        "%2F%EF%BC%8Fevil.com",       // fullwidth solidus
        "%2F%25EF%25BC%258Fevil.com", // ...encoded
        "%2F%E2%88%95evil.com",       // division slash
    ] {
        let (_, done) = app.login(bad).await;
        assert_eq!(done.status(), StatusCode::SEE_OTHER, "{bad}");
        assert_eq!(location(&done), "/", "{bad}");
    }
    app.loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn the_login_hook_can_refuse_a_user() {
    let app = app(with_login).await;
    app.idp.next.lock().unwrap().sub = "banned".into();
    let (before, res) = app.login("/").await;
    assert_eq!(res.status(), 403);
    assert_eq!(
        app.get("/private", &[("cookie", &before)]).await.status(),
        401,
        "no user in the session for a refused login"
    );
    assert_eq!(
        app.idp.revoked_tokens.lock().unwrap().len(),
        1,
        "a refused login leaves no session at the provider"
    );
    app.loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn sessions_live_in_the_store() {
    // another app instance with its own memory store doesn't know the session
    let a = app(with_login).await;
    let (_, done) = a.login("/").await;
    let cookie = cookie_pairs(&done);
    assert_eq!(
        a.get("/private", &[("cookie", &cookie)]).await.status(),
        200
    );
    let b = app_with(a.idp.clone(), memory_sessions, with_login).await;
    assert_eq!(
        b.get("/private", &[("cookie", &cookie)]).await.status(),
        401
    );
    a.loaf.shutdown().await.unwrap();
    b.loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn login_needs_sessions_on_the_axum_slice() {
    let idp = Idp::start().await;
    let (loaf, _) = Jam::new("t")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(
            OAuthSlice::new(&idp.issuer, "my-app")
                .login("http://localhost/auth/callback")
                .unwrap(),
        )
        .load()
        .await
        .unwrap();
    let e = loaf.start().await.unwrap_err();
    assert!(
        e.to_string().contains("browser login needs sessions"),
        "{e}"
    );
    loaf.shutdown().await.unwrap();

    // bearer-only needs no sessions
    let (loaf, _) = Jam::new("t")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(OAuthSlice::new(&idp.issuer, "my-app"))
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    loaf.shutdown().await.unwrap();
}

/// Needs `--features redis` and `REDIS_URL`; skipped without them.
#[cfg(feature = "redis")]
#[tokio::test]
async fn a_redis_session_survives_an_app_restart() {
    let Ok(url) = std::env::var("REDIS_URL") else {
        eprintln!("skipped: set REDIS_URL to run");
        return;
    };
    let redis = |a: AxumSlice| a.redis_sessions(url.clone());
    let first = app_with(Idp::start().await, redis, with_login).await;
    let (_, done) = first.login("/").await;
    let cookie = cookie_pairs(&done);
    first.loaf.shutdown().await.unwrap();

    // a restarted (or another) instance on the same Redis
    let second = app_with(first.idp.clone(), redis, with_login).await;
    let page = second.get("/private", &[("cookie", &cookie)]).await;
    assert_eq!(page.status(), 200);
    assert_eq!(
        page.text().await.unwrap(),
        r#"Ada Session ["admin", "seen-by-hook"]"#
    );
    // logout deletes it from Redis
    second
        .post_json("/auth/logout", &[("cookie", &cookie)])
        .await;
    assert_eq!(
        second
            .get("/private", &[("cookie", &cookie)])
            .await
            .status(),
        401
    );
    second.loaf.shutdown().await.unwrap();
}

// ----- lifecycle -------------------------------------------------------------------

#[tokio::test]
async fn discovery_problems_fail_start() {
    // peer accepts and immediately closes (fails discovery immediately without
    // relying on port 1 returning RST or drop-and-rebind port races)
    let dead = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = dead.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((sock, _)) = dead.accept().await {
            drop(sock);
        }
    });
    let (loaf, _) = Jam::new("t")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(OAuthSlice::new(
            format!("http://{dead_addr}/realms/x"),
            "my-app",
        ))
        .load()
        .await
        .unwrap();
    let e = loaf.start().await.unwrap_err();
    assert!(e.to_string().contains("OpenID discovery failed"), "{e}");
    loaf.shutdown().await.unwrap();

    // the discovery document names another issuer
    let idp = Idp::start().await;
    let other = idp.issuer.replace("127.0.0.1", "localhost");
    let (loaf, _) = Jam::new("t")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(OAuthSlice::new(other, "my-app"))
        .load()
        .await
        .unwrap();
    let e = loaf.start().await.unwrap_err();
    assert!(e.to_string().contains("issuer"), "{e}");
    loaf.shutdown().await.unwrap();

    // the default HTTP client does not follow redirects on discovery
    let redir_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let redir_issuer = format!("http://{}/realms/r", redir_listener.local_addr().unwrap());
    let target = format!("{}/.well-known/openid-configuration", idp.issuer);
    let redir_app = Router::new().route(
        "/realms/r/.well-known/openid-configuration",
        get(move || {
            let target = target.clone();
            async move { Redirect::temporary(&target) }
        }),
    );
    tokio::spawn(async move { axum::serve(redir_listener, redir_app).await });
    let (loaf, _) = Jam::new("t")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(OAuthSlice::new(redir_issuer, "my-app"))
        .load()
        .await
        .unwrap();
    let e = loaf.start().await.unwrap_err();
    assert!(e.to_string().contains("OpenID discovery failed"), "{e}");
    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn needs_the_axum_slice_and_rejects_without_the_oauth_slice() {
    let (_loaf, report) = Jam::new("t")
        .slice(OAuthSlice::new("http://127.0.0.1:1", "my-app"))
        .load()
        .await
        .unwrap();
    assert!(
        report.failure("axum-oauth").is_some(),
        "depends on AxumSlice"
    );

    // routes using AuthUser, but no OAuthSlice: 503, not a panic
    let (loaf, _) = Jam::new("t")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(Api)
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
    let res = reqwest::get(format!("http://{addr}/private"))
        .await
        .unwrap();
    assert_eq!(res.status(), 503);
    loaf.shutdown().await.unwrap();
}

#[test]
fn config_is_validated() {
    assert!(OAuthSlice::new("i", "c").login("not a url").is_err());
    assert!(OAuthSlice::new("i", "c").login("ftp://x/cb").is_err());
    let s = OAuthSlice::new("i", "c").login("https://app/cb").unwrap();
    assert!(s.login_enabled());
}

// ----- session lifecycle & discovery -----------------------------------------------

#[tokio::test]
async fn token_refresh_single_flight_revocation_and_backchannel_logout() {
    let app = app(|o, a| {
        with_login(o, a).token_refresh(RefreshConfig {
            margin: Duration::from_secs(30),
            backchannel_logout: true,
        })
    })
    .await;
    // Short access token TTL so the very next request triggers a refresh.
    *app.idp.access_ttl.lock().unwrap() = 5;
    let (_, done) = app.login("/").await;
    assert_eq!(done.status(), StatusCode::SEE_OTHER);
    let cookie = cookie_pairs(&done);

    // Next refresh returns a longer-lived token; fire 4 concurrent requests to
    // prove the per-session lock serializes rotating refresh tokens cleanly.
    *app.idp.access_ttl.lock().unwrap() = 600;
    let call = || async { app.get("/private", &[("cookie", &cookie)]).await.status() };
    let (r1, r2, r3, r4) = tokio::join!(call(), call(), call(), call());
    assert_eq!([r1, r2, r3, r4], [200, 200, 200, 200]);
    assert_eq!(
        *app.idp.refresh_count.lock().unwrap(),
        1,
        "concurrent requests must share a single refresh exchange"
    );

    // Back-channel logout revokes the refresh token at the provider.
    let out = app.post_json("/auth/logout", &[("cookie", &cookie)]).await;
    assert_eq!(out.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        app.idp.revoked_tokens.lock().unwrap().len(),
        1,
        "logout should revoke the stored refresh token"
    );

    // Remote revocation: clear all refresh tokens at the IDP, then expire access.
    *app.idp.access_ttl.lock().unwrap() = 5;
    let (_, done2) = app.login("/").await;
    let cookie2 = cookie_pairs(&done2);
    app.idp.refresh_tokens.lock().unwrap().clear();
    assert_eq!(
        app.get("/private", &[("cookie", &cookie2)]).await.status(),
        401,
        "revoked refresh token ends the local session"
    );

    app.loaf.shutdown().await.unwrap();
}

/// The idle timeout on the slice's clock: activity keeps the session, a
/// whole timeout without any logs it out, with no sleeping.
#[tokio::test]
async fn idle_timeout_reads_the_slices_clock() {
    let fake = parton_clock::FakeClock::frozen_now();
    let clock = fake.clock();
    let app = app(move |o, a| {
        with_login(o, a)
            .idle_timeout(Duration::from_secs(600))
            .clock(clock)
    })
    .await;
    let (_, done) = app.login("/").await;
    let cookie = cookie_pairs(&done);
    let headers = [("cookie", cookie.as_str())];
    let private = || app.get("/private", &headers);
    fake.travel(Duration::from_secs(599));
    assert_eq!(private().await.status(), 200);
    // that request was activity: another 599 s is still inside the timeout
    fake.travel(Duration::from_secs(599));
    assert_eq!(private().await.status(), 200);
    fake.travel(Duration::from_secs(600));
    assert_eq!(private().await.status(), 401, "idle for the whole timeout");
    // and it stays logged out
    fake.travel_back(Duration::from_secs(600));
    assert_eq!(private().await.status(), 401);
    app.loaf.shutdown().await.unwrap();
}

/// A session ends at `session_ttl` on the app's clock (`Jam::context`)
/// however active it is.
#[tokio::test]
async fn a_session_ends_at_its_ttl_on_the_app_clock() {
    let fake = parton_clock::FakeClock::frozen_now();
    let app = app_at(fake.clock(), |o, a| {
        with_login(o, a).session_ttl(Duration::from_secs(3600))
    })
    .await;
    let (_, done) = app.login("/").await;
    let cookie = cookie_pairs(&done);
    let headers = [("cookie", cookie.as_str())];
    let private = || app.get("/private", &headers);
    fake.travel(Duration::from_secs(3599));
    assert_eq!(private().await.status(), 200);
    fake.travel(Duration::from_secs(1));
    assert_eq!(private().await.status(), 401, "past the session's end");
    app.loaf.shutdown().await.unwrap();
}

/// A login must come back within its flow's limit (10 minutes) on the
/// slice's clock.
#[tokio::test]
async fn a_login_flow_expires_on_the_slices_clock() {
    let fake = parton_clock::FakeClock::frozen_now();
    let clock = fake.clock();
    let app = app(move |o, a| with_login(o, a).clock(clock)).await;

    let (cookie, callback) = app.start_login("/").await;
    fake.travel(Duration::from_secs(600));
    let done = app.callback(&callback, Some(&cookie)).await;
    assert_eq!(done.status(), 303, "back at the limit: still good");

    let (cookie, callback) = app.start_login("/").await;
    fake.travel(Duration::from_secs(601));
    assert_eq!(
        app.callback(&callback, Some(&cookie)).await.status(),
        400,
        "back after the limit"
    );
    app.loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn lazy_discovery_recovers_when_provider_appears_and_refreshes_metadata() {
    // Keep the IDP listener bound the whole time (no drop-and-rebind port race),
    // answering 503 until we enable it.
    let idp = Idp::start_down().await;

    let app_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let app_addr = app_listener.local_addr().unwrap();
    let (loaf, _) = Jam::new("t")
        .slice(AxumSlice::from_listener(app_listener))
        .slice(
            OAuthSlice::new(&idp.issuer, "my-app")
                .lazy_discovery(true)
                .metadata_ttl(Some(Duration::from_millis(50))),
        )
        .slice(Api)
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    assert!(!loaf.get::<OAuthSlice>().unwrap().is_ready());

    // While IDP is down, requests get 503.
    let res = reqwest::get(format!("http://{app_addr}/private"))
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);

    // Bring up the IDP: lazy discovery now succeeds.
    idp.discovery_down
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let tok = idp.access_token("my-app", 300, &["admin"]);
    let http = reqwest::Client::new();
    let ok = http
        .get(format!("http://{app_addr}/private"))
        .bearer_auth(&tok)
        .send()
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    assert!(loaf.get::<OAuthSlice>().unwrap().is_ready());
    let first_count = *idp.discovery_count.lock().unwrap();
    assert!(first_count >= 1);

    // After metadata_ttl elapses, the next request refreshes discovery metadata.
    tokio::time::sleep(Duration::from_millis(80)).await;
    let ok2 = http
        .get(format!("http://{app_addr}/private"))
        .bearer_auth(&tok)
        .send()
        .await
        .unwrap();
    assert_eq!(ok2.status(), StatusCode::OK);
    assert!(
        *idp.discovery_count.lock().unwrap() > first_count,
        "metadata_ttl should trigger re-discovery"
    );

    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn fetch_userinfo_and_custom_role_extractor() {
    let app = app(|o, a| {
        with_login(o, a)
            .fetch_userinfo(true)
            .role_extractor(|claims, extra, _| {
                let mut out = Vec::new();
                for src in [Some(claims), extra].into_iter().flatten() {
                    if let Some(arr) = src.get("groups").and_then(Value::as_array) {
                        out.extend(arr.iter().filter_map(Value::as_str).map(str::to_owned));
                    }
                }
                out
            })
    })
    .await;
    *app.idp.omit_profile_in_id_token.lock().unwrap() = true;
    let (_, done) = app.login("/").await;
    assert_eq!(done.status(), StatusCode::SEE_OTHER);
    let cookie = cookie_pairs(&done);
    let me: Value = app
        .get("/auth/me", &[("cookie", &cookie)])
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(me["name"], "Ada");
    assert_eq!(me["email"], "userinfo@example.com");
    assert_eq!(me["username"], "ada-ui");

    // Custom role_extractor picks up `groups` on bearer tokens too.
    let tok = app.idp.key().sign(&json!({
        "iss": app.idp.issuer, "sub": "u-groups", "aud": "my-app",
        "exp": now() + 300, "groups": ["admin", "ops"],
    }));
    assert_eq!(app.bearer("/admin", &tok).await.0, 200);

    // Mismatched `sub` from UserInfo must refuse login (OIDC Core §5.3.4).
    *app.idp.userinfo_sub_override.lock().unwrap() = Some("someone-else".into());
    let (_, bad) = app.login("/").await;
    assert_eq!(bad.status(), StatusCode::UNAUTHORIZED);

    app.loaf.shutdown().await.unwrap();
}

// ----- extensibility: multi-tenant, step-up, bearer verifier, session backend ------

struct TenantResolver {
    tenants: HashMap<String, ClientConfig>,
}

impl ProviderResolver for TenantResolver {
    fn resolve<'a>(
        &'a self,
        parts: &'a Parts,
    ) -> BoxFuture<'a, Result<ClientConfig, AuthRejection>> {
        let tenant = parts
            .headers
            .get("x-tenant")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        Box::pin(async move {
            let Some(name) = tenant else {
                return Err(AuthRejection::BadHeader);
            };
            self.tenants
                .get(&name)
                .cloned()
                .ok_or_else(|| AuthRejection::Forbidden(format!("unknown tenant {name}")))
        })
    }
}

#[tokio::test]
async fn multi_tenant_resolver_isolates_issuers_and_sessions() {
    let idp_a = Idp::start().await;
    let idp_b = Idp::start().await;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let cb = url::Url::parse(&format!("http://{addr}/auth/callback")).unwrap();

    let mut tenants = HashMap::new();
    tenants.insert(
        "acme".into(),
        ClientConfig::new(&idp_a.issuer, "acme-client")
            .redirect_url(cb.clone())
            .tenant("acme"),
    );
    tenants.insert(
        "beta".into(),
        ClientConfig::new(&idp_b.issuer, "beta-client")
            .redirect_url(cb)
            .tenant("beta"),
    );

    let (loaf, _) = Jam::new("t")
        .slice(AxumSlice::from_listener(listener).sessions(MemoryStore::default()))
        .slice(OAuthSlice::with_resolver(TenantResolver { tenants }).login_path("/auth/callback"))
        .slice(Api)
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();

    // Bearer token from idp_a works for tenant acme, fails for tenant beta.
    let tok_a = idp_a.access_token("acme-client", 300, &["admin"]);
    let ok = http
        .get(format!("http://{addr}/private"))
        .header("x-tenant", "acme")
        .bearer_auth(&tok_a)
        .send()
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    let cross = http
        .get(format!("http://{addr}/private"))
        .header("x-tenant", "beta")
        .bearer_auth(&tok_a)
        .send()
        .await
        .unwrap();
    assert_eq!(cross.status(), StatusCode::UNAUTHORIZED);

    // Browser login for acme sets a session that cannot be reused at beta.
    let start = http
        .get(format!("http://{addr}/auth/login?return_to=/private"))
        .header("x-tenant", "acme")
        .send()
        .await
        .unwrap();
    assert_eq!(start.status(), StatusCode::SEE_OTHER);
    let pre_cookie = cookie_pairs(&start);
    let back = http.get(location(&start)).send().await.unwrap();
    let done = http
        .get(location(&back))
        .header("x-tenant", "acme")
        .header(COOKIE, &pre_cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(done.status(), StatusCode::SEE_OTHER);
    let acme_cookie = cookie_pairs(&done);

    assert_eq!(
        http.get(format!("http://{addr}/private"))
            .header("x-tenant", "acme")
            .header(COOKIE, &acme_cookie)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        http.get(format!("http://{addr}/private"))
            .header("x-tenant", "beta")
            .header(COOKIE, &acme_cookie)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED,
        "acme session must not be accepted at tenant beta"
    );

    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn step_up_mfa_updates_session_acr_and_auth_time() {
    let app = app(|o, a| with_login(o, a).step_up_acrs(["mfa"])).await;

    // Unauthenticated step-up is 401; disallowed acr is 400.
    assert_eq!(
        app.get("/auth/step-up?acr=mfa", &[]).await.status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        app.get("/auth/step-up?acr=unknown", &[]).await.status(),
        StatusCode::BAD_REQUEST
    );

    // Normal login first.
    let (_, done) = app.login("/private").await;
    let cookie = cookie_pairs(&done);
    let me_before: Value = app
        .get("/auth/me", &[("cookie", &cookie)])
        .await
        .json()
        .await
        .unwrap();
    assert!(me_before["acr"].is_null());

    // Step-up to `mfa`: preserves session and records fresh `auth_time` + `acr`.
    let start = app
        .get(
            "/auth/step-up?acr=mfa&return_to=/private",
            &[("cookie", &cookie)],
        )
        .await;
    assert_eq!(start.status(), StatusCode::SEE_OTHER);
    let to_idp = location(&start);
    assert!(to_idp.contains("max_age=0"), "{to_idp}");
    assert!(to_idp.contains("acr_values=mfa"), "{to_idp}");
    let back = app.http.get(&to_idp).send().await.unwrap();
    let stepped = app.callback(&location(&back), Some(&cookie)).await;
    assert_eq!(stepped.status(), StatusCode::SEE_OTHER);
    assert_eq!(location(&stepped), "/private");
    // a new session id after the step-up: the old one is worthless
    let old_cookie = cookie;
    let cookie = cookie_pairs(&stepped);
    assert!(cookie.starts_with("parton.sid="), "{cookie}");
    assert_ne!(cookie, old_cookie);
    assert_eq!(
        app.get("/private", &[("cookie", &old_cookie)])
            .await
            .status(),
        StatusCode::UNAUTHORIZED
    );

    let me_after: Value = app
        .get("/auth/me", &[("cookie", &cookie)])
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(me_after["acr"], "mfa");
    assert!(me_after["auth_time"].as_u64().is_some());
    // Original roles from OAUTH_LOGIN are preserved across step-up.
    assert_eq!(me_after["roles"], json!(["admin", "seen-by-hook"]));

    // Stale `auth_time` is rejected.
    *app.idp.auth_time_override.lock().unwrap() = Some(100);
    let start_stale = app
        .get("/auth/step-up?acr=mfa", &[("cookie", &cookie)])
        .await;
    let back_stale = app.http.get(location(&start_stale)).send().await.unwrap();
    let stale_res = app.callback(&location(&back_stale), Some(&cookie)).await;
    assert_eq!(stale_res.status(), StatusCode::UNAUTHORIZED);

    // Wrong `acr` is rejected.
    *app.idp.auth_time_override.lock().unwrap() = None;
    *app.idp.acr_override.lock().unwrap() = Some("aal1".into());
    let start_wrong = app
        .get("/auth/step-up?acr=mfa", &[("cookie", &cookie)])
        .await;
    let back_wrong = app.http.get(location(&start_wrong)).send().await.unwrap();
    let wrong_res = app.callback(&location(&back_wrong), Some(&cookie)).await;
    assert_eq!(wrong_res.status(), StatusCode::UNAUTHORIZED);

    app.loaf.shutdown().await.unwrap();
}

struct OpaqueVerifier;

impl BearerVerifier for OpaqueVerifier {
    fn verify<'a>(
        &'a self,
        token: &'a str,
        _parts: &'a Parts,
    ) -> BoxFuture<'a, Result<Option<AuthUser>, AuthRejection>> {
        let matched = token == "mwt_service_key_1";
        Box::pin(async move {
            if matched {
                Ok(Some(AuthUser {
                    subject: "svc-1".into(),
                    name: Some("Service".into()),
                    email: None,
                    username: None,
                    roles: vec!["admin".into()],
                    expires_at: None,
                    auth_time: None,
                    acr: None,
                    source: AuthSource::Bearer,
                    claims: Value::Null,
                }))
            } else {
                Ok(None)
            }
        })
    }
}

/// A careless verifier: accepts every token it sees.
struct AcceptAll;

impl BearerVerifier for AcceptAll {
    fn verify<'a>(
        &'a self,
        _token: &'a str,
        _parts: &'a Parts,
    ) -> BoxFuture<'a, Result<Option<AuthUser>, AuthRejection>> {
        Box::pin(async move {
            Ok(Some(AuthUser {
                subject: "anyone".into(),
                name: None,
                email: None,
                username: None,
                roles: vec!["admin".into()],
                expires_at: None,
                auth_time: None,
                acr: None,
                source: AuthSource::Bearer,
                claims: Value::Null,
            }))
        })
    }
}

/// `HS*` and `none` tokens are refused before any `BearerVerifier` runs, so
/// not even one that accepts everything lets them in.
#[tokio::test]
async fn a_bearer_verifier_never_sees_hs_or_none_tokens() {
    let app = app(|o, _| o.bearer_verifier(AcceptAll)).await;
    let claims = json!({"iss": app.idp.issuer, "sub": "x", "aud": "my-app", "exp": now() + 300});
    let mut tokens = Vec::new();
    for alg in [Algorithm::HS256, Algorithm::HS384, Algorithm::HS512] {
        tokens.push(
            jsonwebtoken::encode(
                &Header::new(alg),
                &claims,
                &EncodingKey::from_secret(b"secret").unwrap(),
            )
            .unwrap(),
        );
    }
    for header in [
        r#"{"alg":"none","typ":"JWT"}"#,
        r#"{"alg":"None"}"#,
        r#"{"alg":"hs256"}"#,
        r#"{"alg":""}"#,
        r#"{"alg":null}"#,
    ] {
        tokens.push(format!(
            "{}.{}.",
            URL_SAFE_NO_PAD.encode(header),
            URL_SAFE_NO_PAD.encode(claims.to_string())
        ));
    }
    for token in &tokens {
        let (status, body) = app.bearer("/private", token).await;
        assert_eq!((status, body.as_str()), (401, "invalid token"), "{token}");
    }
    // an opaque token is the verifier's to judge
    let (status, body) = app.bearer("/private", "opaque-key").await;
    assert_eq!((status, body.as_str()), (200, r#"anyone Bearer ["admin"]"#));
    app.loaf.shutdown().await.unwrap();
}

struct LiveAuthz {
    revoked: Mutex<bool>,
}

#[slice(name = "live-authz", allow(OAUTH_AUTHENTICATE))]
impl LiveAuthz {
    #[on(OAUTH_AUTHENTICATE)]
    async fn check(self: Arc<Self>, mut user: AuthUser) -> Result<AuthUser, Error> {
        if *self.revoked.lock().unwrap() {
            return Err(Error::msg("revoked by live authz"));
        }
        user.roles.push("live-checked".into());
        Ok(user)
    }
}

#[tokio::test]
async fn custom_bearer_verifier_and_per_request_authenticate_hook() {
    let idp = Idp::start().await;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let oauth = OAuthSlice::new(&idp.issuer, "my-app")
        .bearer_verifier(OpaqueVerifier)
        .disable_jwt_bearer();
    let (loaf, _) = Jam::new("t")
        .slice(AxumSlice::from_listener(listener))
        .slice(oauth)
        .slice(Api)
        .slice(LiveAuthz {
            revoked: Mutex::new(false),
        })
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let http = reqwest::Client::new();

    // Opaque token accepted and enriched by OAUTH_AUTHENTICATE.
    let ok = http
        .get(format!("http://{addr}/private"))
        .bearer_auth("mwt_service_key_1")
        .send()
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    assert_eq!(
        ok.text().await.unwrap(),
        r#"Service Bearer ["admin", "live-checked"]"#
    );

    // JWT rejected when disable_jwt_bearer() is set.
    let jwt = idp.access_token("my-app", 300, &["admin"]);
    let no_jwt = http
        .get(format!("http://{addr}/private"))
        .bearer_auth(&jwt)
        .send()
        .await
        .unwrap();
    assert_eq!(no_jwt.status(), StatusCode::UNAUTHORIZED);

    // Live revocation via OAUTH_AUTHENTICATE immediately returns 403.
    *loaf.get::<LiveAuthz>().unwrap().revoked.lock().unwrap() = true;
    let revoked = http
        .get(format!("http://{addr}/private"))
        .bearer_auth("mwt_service_key_1")
        .send()
        .await
        .unwrap();
    assert_eq!(revoked.status(), StatusCode::FORBIDDEN);

    loaf.shutdown().await.unwrap();
}

struct MapSessionBackend {
    store: Arc<Mutex<HashMap<String, HashMap<String, Value>>>>,
}

struct MapSessionHandle {
    store: Arc<Mutex<HashMap<String, HashMap<String, Value>>>>,
    sid: Mutex<String>,
    dirty_cookie: Mutex<Option<String>>,
}

impl SessionHandle for MapSessionHandle {
    fn id(&self) -> Option<String> {
        Some(self.sid.lock().unwrap().clone())
    }

    fn get_value<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<Value>, String>> {
        let sid = self.sid.lock().unwrap().clone();
        let val = self
            .store
            .lock()
            .unwrap()
            .get(&sid)
            .and_then(|m| m.get(key))
            .cloned();
        Box::pin(async move { Ok(val) })
    }

    fn set_value<'a>(&'a self, key: &'a str, value: Value) -> BoxFuture<'a, Result<(), String>> {
        let sid = self.sid.lock().unwrap().clone();
        self.store
            .lock()
            .unwrap()
            .entry(sid.clone())
            .or_default()
            .insert(key.to_owned(), value);
        *self.dirty_cookie.lock().unwrap() = Some(format!("custom.sid={sid}; Path=/; HttpOnly"));
        Box::pin(async { Ok(()) })
    }

    fn remove_value<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<Value>, String>> {
        let sid = self.sid.lock().unwrap().clone();
        let removed = self
            .store
            .lock()
            .unwrap()
            .get_mut(&sid)
            .and_then(|m| m.remove(key));
        Box::pin(async move { Ok(removed) })
    }

    fn reload<'a>(&'a self) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    fn save<'a>(&'a self) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    fn cycle_id<'a>(&'a self) -> BoxFuture<'a, Result<(), String>> {
        let mut sid = self.sid.lock().unwrap();
        let old = self.store.lock().unwrap().remove(&*sid).unwrap_or_default();
        let new_id = random(12);
        self.store.lock().unwrap().insert(new_id.clone(), old);
        *sid = new_id.clone();
        *self.dirty_cookie.lock().unwrap() = Some(format!("custom.sid={new_id}; Path=/; HttpOnly"));
        Box::pin(async { Ok(()) })
    }

    fn set_expiry(&self, _unix_seconds: i64) -> Result<(), String> {
        Ok(())
    }

    fn flush<'a>(&'a self) -> BoxFuture<'a, Result<(), String>> {
        let sid = self.sid.lock().unwrap().clone();
        self.store.lock().unwrap().remove(&sid);
        *self.dirty_cookie.lock().unwrap() =
            Some("custom.sid=; Path=/; HttpOnly; Max-Age=0".into());
        Box::pin(async { Ok(()) })
    }

    fn apply_to_response(&self, response: &mut Response) {
        if let Some(cookie) = self.dirty_cookie.lock().unwrap().clone() {
            response
                .headers_mut()
                .append(SET_COOKIE, HeaderValue::from_str(&cookie).unwrap());
        }
    }
}

impl SessionBackend for MapSessionBackend {
    fn resolve<'a>(
        &'a self,
        parts: &'a Parts,
    ) -> BoxFuture<'a, Result<Option<Arc<dyn SessionHandle>>, String>> {
        let existing = parts
            .headers
            .get_all(COOKIE)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .flat_map(|s| s.split(';'))
            .filter_map(|p| p.trim().split_once('='))
            .find(|(k, _)| *k == "custom.sid")
            .map(|(_, v)| v.to_owned());
        let sid = existing.unwrap_or_else(|| random(12));
        let handle = Arc::new(MapSessionHandle {
            store: self.store.clone(),
            sid: Mutex::new(sid),
            dirty_cookie: Mutex::new(None),
        });
        Box::pin(async move { Ok(Some(handle as Arc<dyn SessionHandle>)) })
    }
}

#[tokio::test]
async fn custom_session_backend_and_json_error_formatter() {
    let idp = Idp::start().await;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let oauth = OAuthSlice::new(&idp.issuer, "my-app")
        .login(&format!("http://{addr}/auth/callback"))
        .unwrap()
        .session_backend(MapSessionBackend {
            store: Arc::new(Mutex::new(HashMap::new())),
        })
        .error_formatter(|err: OAuthError| {
            (
                err.status,
                Json(json!({ "code": err.code, "message": err.message })),
            )
                .into_response()
        });

    // Note: AxumSlice has NO `.sessions(..)` configured — custom SessionBackend handles it.
    let (loaf, _) = Jam::new("t")
        .slice(AxumSlice::from_listener(listener))
        .slice(oauth)
        .slice(Api)
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();

    // Unauthenticated extractor rejection uses the custom JSON error formatter.
    let unauth = http
        .get(format!("http://{addr}/private"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
    let body: Value = unauth.json().await.unwrap();
    assert_eq!(body["code"], "unauthenticated");

    // OAuth route error uses the custom JSON error formatter too.
    let bad_cb = http
        .get(format!("http://{addr}/auth/callback?code=x&state=y"))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_cb.status(), StatusCode::BAD_REQUEST);
    let cb_body: Value = bad_cb.json().await.unwrap();
    assert_eq!(cb_body["code"], "bad_request");

    // Full login + authenticated request + logout via custom SessionBackend.
    let start = http
        .get(format!("http://{addr}/auth/login?return_to=/private"))
        .send()
        .await
        .unwrap();
    assert_eq!(start.status(), StatusCode::SEE_OTHER);
    let pre = cookie_pairs(&start);
    assert!(pre.starts_with("custom.sid="), "{pre}");
    let back = http.get(location(&start)).send().await.unwrap();
    let done = http
        .get(location(&back))
        .header(COOKIE, &pre)
        .send()
        .await
        .unwrap();
    assert_eq!(done.status(), StatusCode::SEE_OTHER);
    let authed = cookie_pairs(&done);
    assert_ne!(authed, pre);

    let ok = http
        .get(format!("http://{addr}/private"))
        .header(COOKIE, &authed)
        .send()
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);

    // the formatter only renders: it never learns why a token failed
    let forged = format!(
        "{}.{}.",
        URL_SAFE_NO_PAD.encode(r#"{"alg":"none","typ":"JWT"}"#),
        URL_SAFE_NO_PAD.encode(json!({"iss": idp.issuer, "sub": "x", "aud": "my-app"}).to_string())
    );
    for token in [
        forged.as_str(),
        "not.a.jwt",
        &idp.access_token("my-app", -120, &[]),
    ] {
        let res = http
            .get(format!("http://{addr}/private"))
            .bearer_auth(token)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        let body: Value = res.json().await.unwrap();
        assert_eq!(
            body,
            json!({"code": "invalid_token", "message": "invalid token"}),
            "{token}"
        );
    }
    // ...nor what the provider said about a refused login
    let start = http
        .get(format!("http://{addr}/auth/login"))
        .header(COOKIE, &authed)
        .send()
        .await
        .unwrap();
    let state = url::Url::parse(&location(&start))
        .unwrap()
        .query_pairs()
        .find(|(k, _)| k == "state")
        .unwrap()
        .1
        .into_owned();
    let refused = http
        .get(format!(
            "http://{addr}/auth/callback?error=%3Cscript%3Eleak%3C%2Fscript%3E&state={state}"
        ))
        .header(COOKIE, &authed)
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status(), StatusCode::UNAUTHORIZED);
    let body: Value = refused.json().await.unwrap();
    assert_eq!(
        body,
        json!({"code": "login_failed", "message": "login failed"})
    );

    // logout through the custom backend: a form POST is refused (415, by
    // the formatter) and changes nothing
    let out = http
        .post(format!("http://{addr}/auth/logout"))
        .header(COOKIE, &authed)
        .header("content-type", "application/x-www-form-urlencoded")
        .body("a=1")
        .send()
        .await
        .unwrap();
    assert_eq!(out.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let body: Value = out.json().await.unwrap();
    assert_eq!(body["code"], "unsupported_media_type");
    assert_eq!(
        http.get(format!("http://{addr}/private"))
            .header(COOKIE, &authed)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK,
        "still logged in"
    );
    assert_eq!(
        http.get(format!("http://{addr}/auth/logout"))
            .header(COOKIE, &authed)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::METHOD_NOT_ALLOWED
    );

    let out = http
        .post(format!("http://{addr}/auth/logout"))
        .header(COOKIE, &authed)
        .header("x-requested-with", "fetch")
        .send()
        .await
        .unwrap();
    assert_eq!(out.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        http.get(format!("http://{addr}/private"))
            .header(COOKIE, &authed)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );

    loaf.shutdown().await.unwrap();
}

/// Another login slice (`parton-auth-local`) logs in through
/// `request_session` + `begin_session_with`: the OIDC slice then sees that
/// login, on tower-sessions and on a custom `SessionBackend` alike, with a
/// new session id, and its logout ends it.
#[tokio::test]
async fn other_login_slices_share_the_session_whatever_its_backend() {
    // tower-sessions
    let app = app(|o, a| with_login(o, a).idle_timeout(Duration::from_secs(600))).await;
    let start = app.get("/maybe", &[]).await;
    assert_eq!(start.text().await.unwrap(), "anonymous");
    let res = app.post_json("/local-login", &[]).await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
    let cookie = cookie_pairs(&res);
    let page = app.get("/private", &[("cookie", &cookie)]).await;
    assert_eq!(page.text().await.unwrap(), r#"Local Session []"#);
    let me: Value = app
        .get("/auth/me", &[("cookie", &cookie)])
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(me["subject"], "local:7");
    assert!(me.get("claims").is_none(), "{me}");
    let out = app.post_json("/auth/logout", &[("cookie", &cookie)]).await;
    assert_eq!(out.status(), StatusCode::SEE_OTHER);
    assert_eq!(location(&out), "/");
    assert_eq!(
        app.get("/private", &[("cookie", &cookie)]).await.status(),
        401
    );
    app.loaf.shutdown().await.unwrap();

    // a custom backend, without sessions on the axum slice
    let idp = Idp::start().await;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let oauth = OAuthSlice::new(&idp.issuer, "my-app")
        .login(&format!("http://{addr}/auth/callback"))
        .unwrap()
        .session_backend(MapSessionBackend {
            store: Arc::new(Mutex::new(HashMap::new())),
        });
    let (loaf, _) = Jam::new("t")
        .slice(AxumSlice::from_listener(listener))
        .slice(oauth)
        .slice(Api)
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let res = http
        .post(format!("http://{addr}/local-login"))
        .header("content-type", "application/json")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
    let cookie = cookie_pairs(&res);
    assert!(cookie.starts_with("custom.sid="), "{cookie}");
    let page = http
        .get(format!("http://{addr}/private"))
        .header(COOKIE, &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(page.text().await.unwrap(), r#"Local Session []"#);
    loaf.shutdown().await.unwrap();
}

/// Another login slice's session (`begin_session_in`) is timed on the app's
/// clock, even a day ahead of the system's: live inside the idle timeout,
/// ended after it, never idle at once.
#[tokio::test]
async fn other_login_slices_sessions_are_timed_on_the_app_clock() {
    let fake = parton_clock::FakeClock::frozen_now();
    fake.travel(Duration::from_secs(24 * 3600));
    let app = app_at(fake.clock(), |o, a| {
        with_login(o, a).idle_timeout(Duration::from_secs(600))
    })
    .await;
    let res = app.post_json("/local-login", &[]).await;
    let cookie = cookie_pairs(&res);
    let headers = [("cookie", cookie.as_str())];
    let user = || async { app.get("/local-user", &headers).await.text().await.unwrap() };
    assert_eq!(user().await, "local:7", "not idle at once");
    fake.travel(Duration::from_secs(599));
    assert_eq!(user().await, "local:7");
    fake.travel(Duration::from_secs(600));
    assert_eq!(user().await, "none", "idle for the whole timeout");
    assert_eq!(app.get("/private", &headers).await.status(), 401);
    app.loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn the_axum_slice_error_formatter_renders_oauth_errors() {
    // No OAuthSlice::error_formatter: the axum slice's formatter renders
    // OAuth rejections and route errors like every other error.
    let app = app_with(
        Idp::start().await,
        |a| {
            a.sessions(MemoryStore::default())
                .error_formatter(|e: parton_axum::ErrorInfo| {
                    (
                        e.status,
                        Json(json!({ "code": e.code, "message": e.message })),
                    )
                        .into_response()
                })
        },
        with_login,
    )
    .await;

    let missing = app.get("/private", &[]).await;
    assert_eq!(missing.status(), 401);
    assert_eq!(missing.headers()[WWW_AUTHENTICATE], "Bearer");
    let body: Value = missing.json().await.unwrap();
    assert_eq!(
        body,
        json!({ "code": "unauthenticated", "message": "authentication required" })
    );

    let forged = SigningKey::generate().sign(&json!({
        "iss": app.idp.issuer, "sub": "x", "aud": "my-app", "exp": now() + 300,
    }));
    let bad = app
        .get(
            "/private",
            &[("authorization", &format!("Bearer {forged}"))],
        )
        .await;
    assert_eq!(bad.status(), 401);
    assert_eq!(
        bad.headers()[WWW_AUTHENTICATE],
        r#"Bearer error="invalid_token""#
    );
    let body: Value = bad.json().await.unwrap();
    assert_eq!(
        body,
        json!({ "code": "invalid_token", "message": "invalid token" })
    );

    let user = app.idp.access_token("my-app", 300, &["user"]);
    let refused = app
        .get("/admin", &[("authorization", &format!("Bearer {user}"))])
        .await;
    assert_eq!(refused.status(), 403);
    let body: Value = refused.json().await.unwrap();
    assert_eq!(body["code"], "forbidden");

    let bad_cb = app.get("/auth/callback?code=x&state=y", &[]).await;
    assert_eq!(bad_cb.status(), 400);
    let body: Value = bad_cb.json().await.unwrap();
    assert_eq!(body["code"], "bad_request");
}

parton_axum::axum_instance!(pub struct AdminPort = "admin");

/// The `Api` routes, on the admin server.
struct AdminApi;

#[slice(name = "admin-api")]
impl AdminApi {
    #[on(AdminPort::ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route("/private", get(private))
            .route("/admin", get(admin)))
    }
}

#[tokio::test]
async fn oauth_mounts_on_another_axum_instance() {
    let idp = Idp::start().await;
    let main = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let admin_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let (main_addr, admin_addr) = (
        main.local_addr().unwrap(),
        admin_listener.local_addr().unwrap(),
    );
    let oauth = OAuthSlice::new(&idp.issuer, "my-app")
        .jwks_refresh_interval(Duration::ZERO)
        .login(&format!("http://{admin_addr}/auth/callback"))
        .unwrap()
        .on_instance::<AdminPort>();
    assert_eq!(oauth.axum_instance(), "admin");
    let (loaf, report) = Jam::new("t")
        // the primary server has no sessions: login only needs the admin one's
        .slice(AxumSlice::from_listener(main))
        .slice(
            AxumSlice::from_listener(admin_listener)
                .sessions(MemoryStore::default())
                .instance::<AdminPort>(),
        )
        .slice(oauth)
        .slice(AdminApi)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();

    let token = idp.access_token("my-app", 300, &["admin"]);
    let ok = http
        .get(format!("http://{admin_addr}/admin"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(ok.status(), 200);
    assert_eq!(ok.text().await.unwrap(), "welcome, admin");
    let missing = http
        .get(format!("http://{admin_addr}/private"))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), 401);

    // the login routes live on the admin server only
    let login = http
        .get(format!("http://{admin_addr}/auth/login"))
        .send()
        .await
        .unwrap();
    assert_eq!(login.status(), StatusCode::SEE_OTHER);
    let on_main = http
        .get(format!("http://{main_addr}/auth/login"))
        .send()
        .await
        .unwrap();
    assert_eq!(on_main.status(), 404);
    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn oauth_on_an_instance_needs_that_instance() {
    // only the primary server is loaded: the slice fails to load
    let (_loaf, report) = Jam::new("t")
        .slice(AxumSlice::bind("127.0.0.1:0").sessions(MemoryStore::default()))
        .slice(OAuthSlice::new("http://127.0.0.1:1", "my-app").on_instance::<AdminPort>())
        .load()
        .await
        .unwrap();
    assert!(report.failure("axum-oauth").is_some(), "depends on admin");

    // login on an instance without sessions fails start, even when the
    // primary server has them
    let idp = Idp::start().await;
    let (loaf, report) = Jam::new("t")
        .slice(AxumSlice::bind("127.0.0.1:0").sessions(MemoryStore::default()))
        .slice(AxumSlice::bind("127.0.0.1:0").instance::<AdminPort>())
        .slice(
            OAuthSlice::new(&idp.issuer, "my-app")
                .login("http://127.0.0.1:1/auth/callback")
                .unwrap()
                .on_instance::<AdminPort>(),
        )
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let err = loaf.start().await.unwrap_err();
    assert!(err.to_string().contains("sessions"), "{err}");
}

#[tokio::test]
async fn a_failed_step_up_can_return_with_the_session_as_it_was() {
    let app = app(|o, a| {
        with_login(o, a)
            .step_up_acrs(["mfa"])
            .step_up_failure_returns(true)
    })
    .await;
    let (_, done) = app.login("/private").await;
    let cookie = cookie_pairs(&done);

    // the wrong level: back to where it started, no new id, no acr
    *app.idp.acr_override.lock().unwrap() = Some("aal1".into());
    let start = app
        .get(
            "/auth/step-up?acr=mfa&return_to=/private",
            &[("cookie", &cookie)],
        )
        .await;
    let back = app.http.get(location(&start)).send().await.unwrap();
    let res = app.callback(&location(&back), Some(&cookie)).await;
    assert_eq!(res.status(), StatusCode::SEE_OTHER);
    assert_eq!(location(&res), "/private");
    let me: Value = app
        .get("/auth/me", &[("cookie", &cookie)])
        .await
        .json()
        .await
        .unwrap();
    assert!(me["acr"].is_null(), "{me}");

    // given up at the provider: back too
    *app.idp.acr_override.lock().unwrap() = None;
    let start = app
        .get(
            "/auth/step-up?acr=mfa&return_to=/private",
            &[("cookie", &cookie)],
        )
        .await;
    let to_idp = url::Url::parse(&location(&start)).unwrap();
    let state = to_idp
        .query_pairs()
        .find(|(k, _)| k == "state")
        .unwrap()
        .1
        .into_owned();
    let res = app
        .callback(
            &app.url(&format!("/auth/callback?error=access_denied&state={state}")),
            Some(&cookie),
        )
        .await;
    assert_eq!(res.status(), StatusCode::SEE_OTHER);
    assert_eq!(location(&res), "/private");

    // another person is refused either way
    let start = app
        .get(
            "/auth/step-up?acr=mfa&return_to=/private",
            &[("cookie", &cookie)],
        )
        .await;
    app.idp.next.lock().unwrap().sub = "someone-else".into();
    let back = app.http.get(location(&start)).send().await.unwrap();
    let res = app.callback(&location(&back), Some(&cookie)).await;
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

    app.loaf.shutdown().await.unwrap();
}

/// Each tenant's own client, and which other tenants' sessions it lets in.
struct AllowingResolver {
    tenants: HashMap<String, ClientConfig>,
    allow: Arc<Mutex<HashMap<String, Vec<String>>>>,
}

impl AllowingResolver {
    fn tenant(parts: &Parts) -> Option<String> {
        parts
            .headers
            .get("x-tenant")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    }
}

impl ProviderResolver for AllowingResolver {
    fn resolve<'a>(
        &'a self,
        parts: &'a Parts,
    ) -> BoxFuture<'a, Result<ClientConfig, AuthRejection>> {
        let tenant = Self::tenant(parts);
        Box::pin(async move {
            tenant
                .and_then(|t| self.tenants.get(&t).cloned())
                .ok_or(AuthRejection::BadHeader)
        })
    }

    fn session_clients<'a>(
        &'a self,
        parts: &'a Parts,
        own: &'a ClientConfig,
    ) -> BoxFuture<'a, Result<Vec<ClientConfig>, AuthRejection>> {
        let tenant = Self::tenant(parts).unwrap_or_default();
        Box::pin(async move {
            let mut clients = vec![own.clone()];
            for other in self
                .allow
                .lock()
                .unwrap()
                .get(&tenant)
                .into_iter()
                .flatten()
            {
                clients.extend(self.tenants.get(other).cloned());
            }
            Ok(clients)
        })
    }
}

/// What `OAUTH_AUTHENTICATE` and `OAUTH_LOGOUT` were given.
#[derive(Clone, Debug, PartialEq)]
struct Seen {
    tenant: Option<String>,
    session: bool,
}

struct Contextual {
    logouts: Mutex<Vec<Seen>>,
}

#[slice(name = "contextual", allow(OAUTH_AUTHENTICATE, OAUTH_LOGOUT))]
impl Contextual {
    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route("/context", get(context)))
    }

    /// Hands the request's handlers what it was given.
    #[on(OAUTH_AUTHENTICATE)]
    async fn check(
        self: Arc<Self>,
        cx: Arc<AuthContext>,
        user: AuthUser,
    ) -> Result<AuthUser, Error> {
        assert_eq!(cx.session.is_some(), cx.session_id().is_some());
        cx.insert(Seen {
            tenant: cx.tenant().map(str::to_owned),
            session: cx.session.is_some(),
        });
        Ok(user)
    }

    #[on(OAUTH_LOGOUT)]
    async fn logout(self: Arc<Self>, cx: Arc<AuthContext>) -> Result<(), Error> {
        self.logouts.lock().unwrap().push(Seen {
            tenant: cx.tenant().map(str::to_owned),
            session: cx.session.is_some(),
        });
        Ok(())
    }
}

async fn context(_user: AuthUser, axum::Extension(seen): axum::Extension<Seen>) -> String {
    format!("{:?} {}", seen.tenant, seen.session)
}

#[tokio::test]
async fn a_session_counts_only_where_its_client_is_allowed() {
    let idp_a = Idp::start().await;
    let idp_b = Idp::start().await;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let cb = url::Url::parse(&format!("http://{addr}/auth/callback")).unwrap();
    let mut tenants = HashMap::new();
    tenants.insert(
        "acme".into(),
        ClientConfig::new(&idp_a.issuer, "acme-client")
            .redirect_url(cb.clone())
            .tenant("acme"),
    );
    tenants.insert(
        "beta".into(),
        ClientConfig::new(&idp_b.issuer, "beta-client")
            .redirect_url(cb)
            .tenant("beta"),
    );
    let allow = Arc::new(Mutex::new(HashMap::<String, Vec<String>>::new()));
    let (loaf, _) = Jam::new("t")
        .slice(AxumSlice::from_listener(listener).sessions(MemoryStore::default()))
        .slice(
            OAuthSlice::with_resolver(AllowingResolver {
                tenants,
                allow: allow.clone(),
            })
            .login_path("/auth/callback"),
        )
        .slice(Api)
        .slice(Contextual {
            logouts: Mutex::new(Vec::new()),
        })
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let get = |tenant: &'static str, path: &str, cookie: &str| {
        http.get(format!("http://{addr}{path}"))
            .header("x-tenant", tenant)
            .header(COOKIE, cookie)
            .send()
    };

    // logged in at acme
    let start = get("acme", "/auth/login?returnTo=/context", "")
        .await
        .unwrap();
    let back = http.get(location(&start)).send().await.unwrap();
    let done = http
        .get(location(&back))
        .header("x-tenant", "acme")
        .header(COOKIE, cookie_pairs(&start))
        .send()
        .await
        .unwrap();
    assert_eq!(location(&done), "/context", "returnTo is read too");
    let acme = cookie_pairs(&done);
    let at_acme = get("acme", "/context", &acme).await.unwrap();
    assert_eq!(at_acme.text().await.unwrap(), r#"Some("acme") true"#);

    // beta lets in only its own: the acme session is no session there
    let refused = get("beta", "/context", &acme).await.unwrap();
    assert_eq!(refused.status(), StatusCode::UNAUTHORIZED);

    // beta lets acme's sessions in: accepted, with acme's client
    allow
        .lock()
        .unwrap()
        .insert("beta".into(), vec!["acme".into()]);
    let allowed = get("beta", "/context", &acme).await.unwrap();
    assert_eq!(allowed.status(), StatusCode::OK);
    assert_eq!(allowed.text().await.unwrap(), r#"Some("acme") true"#);

    // a login at beta still goes to beta's own provider
    let start = get("beta", "/auth/login", &acme).await.unwrap();
    assert!(
        location(&start).starts_with(&format!("{}/authorize?", idp_b.issuer)),
        "{}",
        location(&start)
    );

    // the allowance is decided per request: withdrawn, refused at once
    allow.lock().unwrap().clear();
    assert_eq!(
        get("beta", "/context", &acme).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );

    // logout: the signal sees the session and the client it is bound to,
    // before it is deleted
    allow
        .lock()
        .unwrap()
        .insert("beta".into(), vec!["acme".into()]);
    let out = http
        .post(format!("http://{addr}/auth/logout"))
        .header("x-tenant", "beta")
        .header(COOKIE, &acme)
        .header("x-requested-with", "test")
        .send()
        .await
        .unwrap();
    assert_eq!(out.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        *loaf.get::<Contextual>().unwrap().logouts.lock().unwrap(),
        vec![Seen {
            tenant: Some("acme".into()),
            session: true,
        }]
    );
    assert_eq!(
        get("acme", "/context", &acme).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );

    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn backchannel_logout_can_end_the_providers_session() {
    let app = app(|o, a| {
        with_login(o, a)
            .refresh_tokens(true)
            .backchannel_end_session(true)
    })
    .await;
    let (_, done) = app.login("/").await;
    let cookie = cookie_pairs(&done);
    let out = app.post_json("/auth/logout", &[("cookie", &cookie)]).await;
    assert_eq!(out.status(), StatusCode::SEE_OTHER);
    assert_eq!(app.idp.ended_sessions.lock().unwrap().len(), 1);
    assert!(app.idp.revoked_tokens.lock().unwrap().is_empty());

    // a refused login ends its provider session the same way
    app.idp.next.lock().unwrap().sub = "banned".into();
    let (_, res) = app.login("/").await;
    assert_eq!(res.status(), 403);
    assert_eq!(app.idp.ended_sessions.lock().unwrap().len(), 2);
    assert!(app.idp.revoked_tokens.lock().unwrap().is_empty());
    app.loaf.shutdown().await.unwrap();
}

/// A read-only liveness check (a stream's) never keeps a session alive: its
/// deadline is the last activity plus the idle timeout, and it ends there.
#[tokio::test]
async fn a_read_only_deadline_records_no_activity() {
    let fake = parton_clock::FakeClock::frozen_now();
    let clock = fake.clock();
    let app = app(move |o, a| {
        with_login(o, a)
            .idle_timeout(Duration::from_secs(600))
            .clock(clock)
    })
    .await;
    let (_, done) = app.login("/").await;
    let cookie = cookie_pairs(&done);
    let headers = [("cookie", cookie.as_str())];
    let start = fake.clock().unix_secs();
    let deadline = || async { app.get("/deadline", &headers).await.text().await.unwrap() };
    assert_eq!(deadline().await, (start + 600).to_string());
    // checked again and again: the deadline does not move
    fake.travel(Duration::from_secs(300));
    assert_eq!(deadline().await, (start + 600).to_string());
    fake.travel(Duration::from_secs(299));
    assert_eq!(deadline().await, (start + 600).to_string());
    // at the idle deadline it is over
    fake.travel(Duration::from_secs(1));
    assert_eq!(deadline().await, "none");
    assert_eq!(app.get("/private", &headers).await.status(), 401);
    app.loaf.shutdown().await.unwrap();
}

/// A login handler that cannot decide (`LoginUnavailable`) answers 503 and
/// leaves the provider's session alone; a refusal ends it.
#[tokio::test]
async fn a_login_that_cannot_be_decided_is_unavailable_not_refused() {
    let app = app(|o, a| {
        with_login(o, a)
            .refresh_tokens(true)
            .backchannel_end_session(true)
    })
    .await;
    app.idp.next.lock().unwrap().sub = "undecided".into();
    let (before, res) = app.login("/").await;
    assert_eq!(res.status(), 503);
    assert_eq!(
        app.get("/private", &[("cookie", &before)]).await.status(),
        401
    );
    assert!(app.idp.ended_sessions.lock().unwrap().is_empty());
    assert!(app.idp.revoked_tokens.lock().unwrap().is_empty());
    app.loaf.shutdown().await.unwrap();
}

/// `step_up_leeway(ZERO)`: an `auth_time` a second before the step-up began
/// is not fresh.
#[tokio::test]
async fn a_zero_step_up_leeway_needs_an_auth_time_from_the_step_up() {
    let app = app(|o, a| {
        with_login(o, a)
            .step_up_acrs(["mfa"])
            .step_up_leeway(Duration::ZERO)
    })
    .await;
    let (_, done) = app.login("/private").await;
    let cookie = cookie_pairs(&done);
    *app.idp.auth_time_override.lock().unwrap() = Some(now() - 2);
    let start = app
        .get(
            "/auth/step-up?acr=mfa&return_to=/private",
            &[("cookie", &cookie)],
        )
        .await;
    let back = app.http.get(location(&start)).send().await.unwrap();
    let res = app.callback(&location(&back), Some(&cookie)).await;
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    // with the default leeway (30 s) the same is fresh
    *app.idp.auth_time_override.lock().unwrap() = None;
    app.loaf.shutdown().await.unwrap();
}

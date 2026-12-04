//! `{prefix}/login`, the callback, `{prefix}/logout` and `{prefix}/me`.

use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::header::{ACCEPT, AUTHORIZATION, SET_COOKIE};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::get;
use axum::{Json, Router};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use parton_axum::HttpError;
use sandwich::Loaf;
use serde::Deserialize;
use serde_json::Value;
use url::Url;

use crate::session::{self, Flow, Session};
use crate::{AuthSource, AuthUser, OAuthSlice, OAUTH_LOGIN};

const FLOW_COOKIE_SUFFIX: &str = "_flow";
/// A login must come back from the provider within 10 minutes.
const FLOW_TTL: u64 = 600;

pub(crate) fn add(me: Arc<OAuthSlice>, r: Router<Loaf>) -> Router<Loaf> {
    let p = me.prefix.clone();
    let r = r.route(&format!("{p}/me"), get(current_user));
    let Some(redirect) = me.redirect_url.clone() else {
        return r;
    };
    let login_me = me.clone();
    let callback_me = me.clone();
    let logout_me = me.clone();
    let logout_me2 = me;
    r.route(
        &format!("{p}/login"),
        get(move |q: Query<LoginParams>| login(login_me.clone(), q)),
    )
    .route(
        redirect.path(),
        get(
            move |loaf: State<Loaf>, q: Query<CallbackParams>, headers: HeaderMap| {
                callback(callback_me.clone(), loaf, q, headers)
            },
        ),
    )
    .route(
        &format!("{p}/logout"),
        get(move || logout(logout_me.clone())).post(move || logout(logout_me2.clone())),
    )
}

async fn current_user(user: AuthUser) -> Json<AuthUser> {
    Json(user)
}

#[derive(Deserialize)]
struct LoginParams {
    return_to: Option<String>,
}

async fn login(me: Arc<OAuthSlice>, Query(q): Query<LoginParams>) -> Result<Response, HttpError> {
    let provider = me
        .provider()
        .ok_or_else(|| HttpError::new(StatusCode::SERVICE_UNAVAILABLE, "login is not available"))?;
    let redirect = me
        .redirect_url
        .as_ref()
        .expect("login routes need a redirect URL");
    let endpoint = provider
        .metadata
        .authorization_endpoint
        .as_deref()
        .ok_or_else(|| HttpError::internal("the provider has no authorization endpoint"))?;

    let flow = Flow {
        state: session::random_token(24),
        nonce: session::random_token(24),
        verifier: session::random_token(32),
        return_to: session::safe_return_to(q.return_to.as_deref(), &me.after_login),
        created: session::now(),
    };
    let mut url = Url::parse(endpoint)
        .map_err(|e| HttpError::internal(format!("bad authorization endpoint: {e}")))?;
    url.query_pairs_mut()
        .append_pair("response_type", "code")
        .append_pair("client_id", &me.client_id)
        .append_pair("redirect_uri", redirect.as_str())
        .append_pair("scope", &me.scopes.join(" "))
        .append_pair("state", &flow.state)
        .append_pair("nonce", &flow.nonce)
        .append_pair("code_challenge", &session::pkce_challenge(&flow.verifier))
        .append_pair("code_challenge_method", "S256");

    let cookie = session::write(
        &me.cookie_key,
        &flow_cookie(&me),
        &flow,
        FLOW_TTL as i64,
        me.secure(),
    )
    .ok_or_else(|| HttpError::internal("could not write the login cookie"))?;
    let mut res = Redirect::to(url.as_str()).into_response();
    res.headers_mut().append(SET_COOKIE, cookie);
    Ok(res)
}

#[derive(Deserialize)]
struct CallbackParams {
    code: Option<String>,
    state: Option<String>,
    error: Option<String>,
}

#[derive(Deserialize)]
struct TokenResponse {
    id_token: Option<String>,
    access_token: Option<String>,
}

async fn callback(
    me: Arc<OAuthSlice>,
    State(loaf): State<Loaf>,
    Query(q): Query<CallbackParams>,
    headers: HeaderMap,
) -> Response {
    // the login cookie is single-use: clear it whatever happens
    let clear_flow = session::remove(&flow_cookie(&me), me.secure());
    let mut res = match finish_login(&me, &loaf, q, &headers).await {
        Ok((return_to, session_cookie)) => {
            let mut res = Redirect::to(&return_to).into_response();
            res.headers_mut().append(SET_COOKIE, session_cookie);
            res
        }
        Err(e) => e.into_response(),
    };
    res.headers_mut().append(SET_COOKIE, clear_flow);
    res
}

async fn finish_login(
    me: &OAuthSlice,
    loaf: &Loaf,
    q: CallbackParams,
    headers: &HeaderMap,
) -> Result<(String, HeaderValue), HttpError> {
    let provider = me
        .provider()
        .ok_or_else(|| HttpError::new(StatusCode::SERVICE_UNAVAILABLE, "login is not available"))?;
    let flow: Flow = session::read(headers, &me.cookie_key, &flow_cookie(me)).ok_or_else(|| {
        HttpError::bad_request("the login expired or was started in another browser; try again")
    })?;
    if let Some(error) = q.error {
        return Err(HttpError::new(
            StatusCode::UNAUTHORIZED,
            format!("login failed: {error}"),
        ));
    }
    if q.state.as_deref() != Some(flow.state.as_str()) {
        return Err(HttpError::bad_request(
            "the login state doesn't match; try again",
        ));
    }
    if session::now().saturating_sub(flow.created) > FLOW_TTL {
        return Err(HttpError::bad_request("the login expired; try again"));
    }
    let code = q
        .code
        .ok_or_else(|| HttpError::bad_request("the provider sent no code"))?;

    let tokens = exchange_code(me, &provider, &code, &flow.verifier).await?;
    let id_token = tokens
        .id_token
        .ok_or_else(|| HttpError::new(StatusCode::BAD_GATEWAY, "the provider sent no ID token"))?;

    let leeway = me.leeway.as_secs();
    let audience = [me.client_id.clone()];
    let claims = provider
        .verify(&id_token, Some(&audience), leeway)
        .await
        .map_err(|e| login_failed(&format!("the ID token is not valid: {e}")))?;
    if claims.get("nonce").and_then(Value::as_str) != Some(flow.nonce.as_str()) {
        return Err(login_failed("the ID token's nonce doesn't match"));
    }
    if let Some(azp) = claims.get("azp").and_then(Value::as_str) {
        if azp != me.client_id {
            return Err(login_failed("the ID token was issued to another client"));
        }
    }
    // roles often live only in the access token; take them if it is a JWT
    // from the same provider
    let access_claims = match &tokens.access_token {
        Some(at) => provider.verify(at, None, leeway).await.ok(),
        None => None,
    };
    let mut user = AuthUser::from_claims(
        claims,
        access_claims.as_ref(),
        &me.client_id,
        AuthSource::Session,
    )
    .map_err(|e| login_failed(&e.to_string()))?;
    let expires = session::now() + me.session_ttl.as_secs();
    user.expires_at = Some(expires);

    let mut user = loaf.execute(OAUTH_LOGIN, user, ()).await.map_err(|e| {
        tracing::info!(error = %e, "oauth: a slice refused the login");
        HttpError::new(StatusCode::FORBIDDEN, "login refused")
    })?;

    let max_age = me.session_ttl.as_secs() as i64;
    let mut cookie = session::write(
        &me.cookie_key,
        &me.cookie_name,
        &Session {
            user: user.clone(),
            expires,
        },
        max_age,
        me.secure(),
    );
    if cookie.is_none() {
        tracing::warn!(
            "oauth: the ID token's claims don't fit in the session cookie; dropping them"
        );
        user.claims = Value::Null;
        cookie = session::write(
            &me.cookie_key,
            &me.cookie_name,
            &Session { user, expires },
            max_age,
            me.secure(),
        );
    }
    let cookie =
        cookie.ok_or_else(|| HttpError::internal("the session doesn't fit in a cookie"))?;
    Ok((flow.return_to, cookie))
}

async fn exchange_code(
    me: &OAuthSlice,
    provider: &crate::Provider,
    code: &str,
    verifier: &str,
) -> Result<TokenResponse, HttpError> {
    let endpoint = provider
        .metadata
        .token_endpoint
        .as_deref()
        .ok_or_else(|| HttpError::internal("the provider has no token endpoint"))?;
    let redirect = me
        .redirect_url
        .as_ref()
        .expect("login routes need a redirect URL");
    let mut req = provider
        .http()
        .post(endpoint)
        .header(ACCEPT, "application/json")
        .form(&[
            ("grant_type", "authorization_code"),
            ("code", code),
            ("redirect_uri", redirect.as_str()),
            ("code_verifier", verifier),
            ("client_id", me.client_id.as_str()),
        ]);
    if let Some(secret) = &me.client_secret {
        // RFC 6749 §2.3.1: form-encode both parts before base64
        let enc = |s: &str| url::form_urlencoded::byte_serialize(s.as_bytes()).collect::<String>();
        let basic = STANDARD.encode(format!("{}:{}", enc(&me.client_id), enc(secret)));
        req = req.header(AUTHORIZATION, format!("Basic {basic}"));
    }
    let res = req.send().await.map_err(|e| {
        tracing::error!(error = %e, "oauth: the token endpoint is unreachable");
        HttpError::new(
            StatusCode::BAD_GATEWAY,
            "the identity provider is unreachable",
        )
    })?;
    if !res.status().is_success() {
        let status = res.status();
        let body = res.text().await.unwrap_or_default();
        tracing::warn!(%status, %body, "oauth: the token endpoint refused the code");
        return Err(login_failed("the identity provider refused the login"));
    }
    res.json().await.map_err(|e| {
        tracing::error!(error = %e, "oauth: bad token response");
        HttpError::new(
            StatusCode::BAD_GATEWAY,
            "bad response from the identity provider",
        )
    })
}

async fn logout(me: Arc<OAuthSlice>) -> Response {
    let location = match (
        &me.after_logout,
        me.provider()
            .and_then(|p| p.metadata.end_session_endpoint.clone()),
    ) {
        (Some(after), Some(end)) => match Url::parse(&end) {
            Ok(mut url) => {
                url.query_pairs_mut()
                    .append_pair("client_id", &me.client_id)
                    .append_pair("post_logout_redirect_uri", after);
                url.to_string()
            }
            Err(_) => after.clone(),
        },
        (Some(after), None) => after.clone(),
        (None, _) => "/".to_owned(),
    };
    let mut res = Redirect::to(&location).into_response();
    res.headers_mut()
        .append(SET_COOKIE, session::remove(&me.cookie_name, me.secure()));
    res
}

fn flow_cookie(me: &OAuthSlice) -> String {
    format!("{}{FLOW_COOKIE_SUFFIX}", me.cookie_name)
}

fn login_failed(why: &str) -> HttpError {
    tracing::warn!(reason = why, "oauth: login failed");
    HttpError::new(StatusCode::UNAUTHORIZED, "login failed")
}

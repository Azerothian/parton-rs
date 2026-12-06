//! `{prefix}/login`, the callback, `POST {prefix}/logout` and `{prefix}/me`.

use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE};
use axum::http::HeaderMap;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use parton_axum::{HttpError, Session};
use sandwich::Loaf;
use serde::Deserialize;
use serde_json::Value;
use url::Url;

use crate::session::{self, Flow, FLOW_KEY};
use crate::{AuthSource, AuthUser, OAuthSlice, OAUTH_LOGIN};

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
    let logout_me = me;
    r.route(
        &format!("{p}/login"),
        get(move |s: Session, q: Query<LoginParams>| login(login_me.clone(), s, q)),
    )
    .route(
        redirect.path(),
        get(
            move |loaf: State<Loaf>, s: Session, q: Query<CallbackParams>| {
                callback(callback_me.clone(), loaf, s, q)
            },
        ),
    )
    .route(
        &format!("{p}/logout"),
        post(move |s: Session, h: HeaderMap| logout(logout_me.clone(), s, h)),
    )
}

async fn current_user(user: AuthUser) -> Json<AuthUser> {
    Json(user)
}

#[derive(Deserialize)]
struct LoginParams {
    return_to: Option<String>,
}

async fn login(
    me: Arc<OAuthSlice>,
    session: Session,
    Query(q): Query<LoginParams>,
) -> Result<Response, HttpError> {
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

    session.insert(FLOW_KEY, &flow).await.map_err(store_error)?;
    Ok(Redirect::to(url.as_str()).into_response())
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
    session: Session,
    Query(q): Query<CallbackParams>,
) -> Result<Response, HttpError> {
    let provider = me
        .provider()
        .ok_or_else(|| HttpError::new(StatusCode::SERVICE_UNAVAILABLE, "login is not available"))?;
    // the login in progress is single-use: taken out whatever happens next
    let flow: Flow = session
        .remove(FLOW_KEY)
        .await
        .map_err(store_error)?
        .ok_or_else(|| {
            HttpError::bad_request("the login expired or was started in another browser; try again")
        })?;
    if let Some(error) = q.error {
        // the provider's reason is logged, never echoed: it is the
        // provider's (or a forged callback's) text, not ours to show
        tracing::info!(error = %error, "oauth: the provider refused the login");
        return Err(HttpError::new(StatusCode::UNAUTHORIZED, "login failed"));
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

    let tokens = exchange_code(&me, &provider, &code, &flow.verifier).await?;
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

    let user = loaf.execute(OAUTH_LOGIN, user, ()).await.map_err(|e| {
        tracing::info!(error = %e, "oauth: a slice refused the login");
        HttpError::new(StatusCode::FORBIDDEN, "login refused")
    })?;

    // a new session id at login, so an id planted before it is useless
    crate::begin_session(&session, user, expires)
        .await
        .map_err(store_error)?;
    Ok(Redirect::to(&flow.return_to).into_response())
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

async fn logout(me: Arc<OAuthSlice>, session: Session, headers: HeaderMap) -> Response {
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
    end_session(&session, &headers, &location).await
}

/// Whether a `POST` is one a page on another site cannot forge: sent as
/// `application/json`, or with a non-empty `X-Requested-With` or
/// `GraphQL-Require-Preflight` header (each needs a CORS preflight the
/// server never grants another site). A plain HTML form can send neither.
pub fn is_preflighted_post(headers: &HeaderMap) -> bool {
    let json = headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("application/json"));
    json || ["x-requested-with", "graphql-require-preflight"]
        .iter()
        .any(|h| headers.get(*h).is_some_and(|v| !v.is_empty()))
}

/// The logout every login slice serves (`POST {prefix}/logout` only; a
/// `GET` is `405`, so another site cannot log a user out with a link or an
/// image, even though the `SameSite=Lax` cookie goes with top-level `GET`s).
///
/// Refuses (`415`) a `POST` that is not [`is_preflighted_post`], then
/// deletes the session from the store (not just the cookie: a copy of it
/// stops working too) and answers where the browser goes next, `location`
/// (`/`, or the provider's end-session URL): `200 {"redirect": location}`
/// when the request accepts `application/json` (a script then navigates
/// there), else `303` to it.
pub async fn end_session(session: &Session, headers: &HeaderMap, location: &str) -> Response {
    if !is_preflighted_post(headers) {
        return (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Json(serde_json::json!({
                "error": "Send the request as application/json."
            })),
        )
            .into_response();
    }
    if let Err(e) = session.flush().await {
        return store_error(e).into_response();
    }
    let wants_json = headers
        .get(ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("application/json"));
    if wants_json {
        Json(serde_json::json!({ "redirect": location })).into_response()
    } else {
        Redirect::to(location).into_response()
    }
}

fn store_error(e: parton_axum::tower_sessions::session::Error) -> HttpError {
    tracing::error!(error = %e, "oauth: the session store failed");
    HttpError::new(StatusCode::SERVICE_UNAVAILABLE, "sessions are unavailable")
}

fn login_failed(why: &str) -> HttpError {
    tracing::warn!(reason = why, "oauth: login failed");
    HttpError::new(StatusCode::UNAUTHORIZED, "login failed")
}

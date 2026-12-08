//! `{prefix}/login`, the callback, `{prefix}/logout` and `{prefix}/me`.

use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::header::ACCEPT;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use parton_axum::tower_sessions::cookie::time::OffsetDateTime;
use parton_axum::{Expiry, HttpError, Session};
use sandwich::Loaf;
use serde::Deserialize;
use serde_json::Value;
use url::Url;

use crate::provider::apply_client_auth;
use crate::session::{self, Flow, PendingFlows, SessionTokens, SessionUser, FLOW_KEY, USER_KEY};
use crate::{AuthSource, AuthUser, OAuthSlice, PublicUser, OAUTH_LOGIN};

/// A login must come back from the provider within 10 minutes.
const FLOW_TTL: u64 = 600;

pub(crate) fn add(me: Arc<OAuthSlice>, r: Router<Loaf>) -> Router<Loaf> {
    let p = me.prefix.clone();
    let r = if me.serve_me {
        r.route(&format!("{p}/me"), get(current_user))
    } else {
        r
    };
    let Some(redirect) = me.redirect_url.clone() else {
        return r;
    };
    let login_me = me.clone();
    let callback_me = me.clone();
    let logout_me = me.clone();
    let logout_handler = if me.allow_get_logout {
        let logout_get_me = me.clone();
        post(move |s: Session| logout(logout_me.clone(), s))
            .get(move |s: Session| logout(logout_get_me.clone(), s))
    } else {
        post(move |s: Session| logout(logout_me.clone(), s))
    };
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
    .route(&format!("{p}/logout"), logout_handler)
}

async fn current_user(user: AuthUser) -> Json<PublicUser> {
    Json(user.into())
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
        .ensure_provider()
        .await
        .map_err(|_| HttpError::new(StatusCode::SERVICE_UNAVAILABLE, "login is not available"))?;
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

    let mut pending: PendingFlows = session
        .get(FLOW_KEY)
        .await
        .map_err(store_error)?
        .unwrap_or_default();
    pending.push(flow, session::now(), FLOW_TTL);
    session
        .insert(FLOW_KEY, &pending)
        .await
        .map_err(store_error)?;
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
    refresh_token: Option<String>,
    expires_in: Option<u64>,
}

async fn callback(
    me: Arc<OAuthSlice>,
    State(loaf): State<Loaf>,
    session: Session,
    Query(q): Query<CallbackParams>,
) -> Result<Response, HttpError> {
    let provider = me
        .ensure_provider()
        .await
        .map_err(|_| HttpError::new(StatusCode::SERVICE_UNAVAILABLE, "login is not available"))?;
    let mut pending: PendingFlows = session
        .get(FLOW_KEY)
        .await
        .map_err(store_error)?
        .ok_or_else(|| {
            HttpError::bad_request("the login expired or was started in another browser; try again")
        })?;
    if pending.flows.is_empty() {
        return Err(HttpError::bad_request(
            "the login expired or was started in another browser; try again",
        ));
    }
    if let Some(error) = q.error {
        if let Some(st) = q.state.as_deref() {
            if pending.take_by_state(st).is_some() && !pending.flows.is_empty() {
                session
                    .insert(FLOW_KEY, &pending)
                    .await
                    .map_err(store_error)?;
            } else {
                session
                    .remove::<PendingFlows>(FLOW_KEY)
                    .await
                    .map_err(store_error)?;
            }
        } else {
            session
                .remove::<PendingFlows>(FLOW_KEY)
                .await
                .map_err(store_error)?;
        }
        return Err(HttpError::new(
            StatusCode::UNAUTHORIZED,
            format!("login failed: {error}"),
        ));
    }
    // Single-use: match by state (so concurrent tabs work). If the state is
    // missing or forged, invalidate all pending flows in this session.
    let flow = match q.state.as_deref().and_then(|st| pending.take_by_state(st)) {
        Some(flow) => {
            if pending.flows.is_empty() {
                session
                    .remove::<PendingFlows>(FLOW_KEY)
                    .await
                    .map_err(store_error)?;
            } else {
                session
                    .insert(FLOW_KEY, &pending)
                    .await
                    .map_err(store_error)?;
            }
            flow
        }
        None => {
            session
                .remove::<PendingFlows>(FLOW_KEY)
                .await
                .map_err(store_error)?;
            return Err(HttpError::bad_request(
                "the login state doesn't match; try again",
            ));
        }
    };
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
    match claims.get("nonce").and_then(Value::as_str) {
        Some(n) if session::constant_time_eq(n, &flow.nonce) => {}
        _ => return Err(login_failed("the ID token's nonce doesn't match")),
    }
    // OIDC Core §3.1.3.7: if `aud` has multiple audiences, `azp` MUST be
    // present; whenever `azp` is present, it MUST equal `client_id`.
    let multi_aud = claims
        .get("aud")
        .and_then(Value::as_array)
        .is_some_and(|a| a.len() > 1);
    match claims.get("azp").and_then(Value::as_str) {
        Some(azp) if azp != me.client_id => {
            return Err(login_failed("the ID token was issued to another client"));
        }
        None if multi_aud => {
            return Err(login_failed(
                "the ID token has multiple audiences but no `azp`",
            ));
        }
        _ => {}
    }
    // roles often live only in the access token; take them if it is a JWT
    // verifiable with our cached keys (never trigger a JWKS refetch for it)
    let access_claims = match &tokens.access_token {
        Some(at) => provider.verify_without_refresh(at, None, leeway).ok(),
        None => None,
    };
    let mut user = AuthUser::from_claims(
        claims,
        access_claims.as_ref(),
        &me.client_id,
        AuthSource::Session,
        me.role_extractor.as_ref(),
    )
    .map_err(|e| login_failed(&e.to_string()))?;

    if me.fetch_userinfo && provider.metadata.userinfo_endpoint.is_some() {
        if let Some(at) = tokens.access_token.as_deref() {
            let info = provider
                .fetch_userinfo(at)
                .await
                .map_err(|e| login_failed(&format!("userinfo fetch failed: {e}")))?;
            // OIDC Core §5.3.4: UserInfo `sub` MUST match the ID token's `sub`.
            if info.get("sub").and_then(Value::as_str) != Some(user.subject.as_str()) {
                return Err(login_failed("userinfo subject doesn't match the ID token"));
            }
            user.merge_userinfo(&info);
        }
    }

    let now = session::now();
    let expires = now + me.session_ttl.as_secs();
    user.expires_at = Some(expires);

    let user = loaf.execute(OAUTH_LOGIN, user, ()).await.map_err(|e| {
        tracing::info!(error = %e, "oauth: a slice refused the login");
        HttpError::new(StatusCode::FORBIDDEN, "login refused")
    })?;

    let session_tokens = if me.refresh_config.is_some() {
        tokens.access_token.map(|access_token| SessionTokens {
            access_token,
            access_expires_at: now.saturating_add(tokens.expires_in.unwrap_or(300)),
            refresh_token: tokens.refresh_token,
        })
    } else {
        None
    };

    // a new session id at login, so an id planted before it is useless
    session.cycle_id().await.map_err(store_error)?;
    session
        .insert(
            USER_KEY,
            SessionUser {
                user,
                expires,
                id_token: Some(id_token),
                touched_at: now,
                tokens: session_tokens,
            },
        )
        .await
        .map_err(store_error)?;
    let at = OffsetDateTime::from_unix_timestamp(expires as i64)
        .map_err(|e| HttpError::internal(format!("bad session expiry: {e}")))?;
    session.set_expiry(Some(Expiry::AtDateTime(at)));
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
    let req = provider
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
    let req = apply_client_auth(req, &me.client_id, me.client_secret.as_deref());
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

async fn logout(me: Arc<OAuthSlice>, session: Session) -> Result<Response, HttpError> {
    let stored = session.get::<SessionUser>(USER_KEY).await.ok().flatten();
    let id_token = stored.as_ref().and_then(|s| s.id_token.clone());
    let refresh_token = stored
        .as_ref()
        .and_then(|s| s.tokens.as_ref())
        .and_then(|t| t.refresh_token.clone());
    // delete it from the store, not just the cookie: a copy of the cookie
    // stops working too
    session.flush().await.map_err(store_error)?;
    let provider = me.ensure_provider().await.ok();
    if let (Some(provider), Some(rt)) = (&provider, refresh_token.as_deref()) {
        if me.refresh_config.is_some_and(|c| c.backchannel_logout) {
            provider
                .backchannel_logout(&me.client_id, me.client_secret.as_deref(), rt)
                .await;
        }
    }
    let location = match (
        &me.after_logout,
        provider.and_then(|p| p.metadata.end_session_endpoint.clone()),
    ) {
        (Some(after), Some(end)) => match Url::parse(&end) {
            Ok(mut url) => {
                {
                    let mut pairs = url.query_pairs_mut();
                    pairs
                        .append_pair("client_id", &me.client_id)
                        .append_pair("post_logout_redirect_uri", after);
                    if let Some(hint) = id_token.as_deref() {
                        pairs.append_pair("id_token_hint", hint);
                    }
                }
                url.to_string()
            }
            Err(_) => after.clone(),
        },
        (Some(after), None) => after.clone(),
        (None, _) => "/".to_owned(),
    };
    Ok(Redirect::to(&location).into_response())
}

fn store_error(e: parton_axum::tower_sessions::session::Error) -> HttpError {
    tracing::error!(error = %e, "oauth: the session store failed");
    HttpError::new(StatusCode::SERVICE_UNAVAILABLE, "sessions are unavailable")
}

fn login_failed(why: &str) -> HttpError {
    tracing::warn!(reason = why, "oauth: login failed");
    HttpError::new(StatusCode::UNAUTHORIZED, "login failed")
}

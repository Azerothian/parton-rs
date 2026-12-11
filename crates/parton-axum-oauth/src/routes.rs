//! `{prefix}/login`, the callback, `{prefix}/step-up`, `POST {prefix}/logout`
//! and `{prefix}/me`.

use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::header::{ACCEPT, CONTENT_TYPE};
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use parton_axum::{HttpError, Session};
use sandwich::Loaf;
use serde::Deserialize;
use serde_json::Value;
use url::Url;

use crate::ext::{
    session_get, session_set, AuthContext, ClientConfig, SessionHandle, TowerSessionHandle,
};
use crate::provider::apply_client_auth;
use crate::session::{self, Flow, PendingFlows, SessionTokens, SessionUser, FLOW_KEY, USER_KEY};
use crate::{AuthSource, AuthUser, OAuthError, OAuthSlice, PublicUser, OAUTH_LOGIN, OAUTH_LOGOUT};

/// A login or step-up flow must come back from the provider within 10 minutes.
const FLOW_TTL: u64 = 600;

pub(crate) fn add(me: Arc<OAuthSlice>, r: Router<Loaf>) -> Router<Loaf> {
    let p = me.prefix.clone();
    let r = if me.serve_me {
        r.route(&format!("{p}/me"), get(current_user))
    } else {
        r
    };
    let Some(callback_path) = me.callback_path.get().cloned() else {
        return r;
    };
    let login_me = me.clone();
    let callback_me = me.clone();
    let logout_me = me.clone();
    // POST only (a GET is 405: a link or an image on another site could
    // trigger it, and the SameSite=Lax cookie goes with top-level GETs);
    // `allow_get_logout` adds a GET that still needs a preflight header
    let logout_handler = if me.allow_get_logout {
        let logout_get_me = me.clone();
        post(move |loaf: State<Loaf>, parts: Parts| logout(logout_me.clone(), loaf, parts))
            .get(move |loaf: State<Loaf>, parts: Parts| logout(logout_get_me.clone(), loaf, parts))
    } else {
        post(move |loaf: State<Loaf>, parts: Parts| logout(logout_me.clone(), loaf, parts))
    };
    let mut r = r
        .route(
            &format!("{p}/login"),
            get(move |parts: Parts, q: Query<LoginParams>| login(login_me.clone(), parts, q)),
        )
        .route(
            &callback_path,
            get(
                move |loaf: State<Loaf>, parts: Parts, q: Query<CallbackParams>| {
                    callback(callback_me.clone(), loaf, parts, q)
                },
            ),
        )
        .route(&format!("{p}/logout"), logout_handler);

    if !me.step_up_acrs.is_empty() {
        let step_up_me = me;
        r = r.route(
            &format!("{p}/step-up"),
            get(move |parts: Parts, q: Query<StepUpParams>| step_up(step_up_me.clone(), parts, q)),
        );
    }
    r
}

async fn current_user(user: AuthUser) -> Json<PublicUser> {
    Json(user.into())
}

#[derive(Deserialize)]
struct LoginParams {
    #[serde(alias = "returnTo")]
    return_to: Option<String>,
}

#[derive(Deserialize)]
struct StepUpParams {
    acr: String,
    #[serde(alias = "returnTo")]
    return_to: Option<String>,
}

async fn login(me: Arc<OAuthSlice>, parts: Parts, Query(q): Query<LoginParams>) -> Response {
    match start_auth_flow(&me, &parts, q.return_to.as_deref(), None).await {
        Ok(res) => res,
        Err(err) => me.format_route_error(err),
    }
}

async fn step_up(me: Arc<OAuthSlice>, parts: Parts, Query(q): Query<StepUpParams>) -> Response {
    if !me.step_up_acrs.iter().any(|allowed| allowed == &q.acr) {
        return me.format_route_error(OAuthError {
            status: StatusCode::BAD_REQUEST,
            code: "invalid_acr",
            message: "unsupported step-up acr".into(),
            www_authenticate: None,
        });
    }
    match start_auth_flow(&me, &parts, q.return_to.as_deref(), Some(&q.acr)).await {
        Ok(res) => res,
        Err(err) => me.format_route_error(err),
    }
}

pub(crate) async fn start_step_up_flow(
    me: &OAuthSlice,
    parts: &Parts,
    acr: &str,
    return_to: Option<&str>,
) -> Result<Response, HttpError> {
    start_auth_flow(me, parts, return_to, Some(acr))
        .await
        .map_err(HttpError::from)
}

async fn start_auth_flow(
    me: &OAuthSlice,
    parts: &Parts,
    return_to: Option<&str>,
    step_up_acr: Option<&str>,
) -> Result<Response, OAuthError> {
    let config = me.resolve_client(parts).await.map_err(|rej| {
        rej.into_oauth_error().unwrap_or(OAuthError {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "unavailable",
            message: "login is not available".into(),
            www_authenticate: None,
        })
    })?;
    let provider = me
        .ensure_provider(&config, true)
        .await
        .map_err(|_| unavailable("login is not available"))?;
    let redirect = config
        .redirect_url
        .as_ref()
        .ok_or_else(|| internal_error("the resolved client configuration has no redirect URL"))?;
    let endpoint = provider
        .metadata
        .authorization_endpoint
        .as_deref()
        .ok_or_else(|| internal_error("the provider has no authorization endpoint"))?;
    let session = require_session(me, parts).await?;

    // Step-up requires an existing signed-in session for this issuer/tenant.
    if step_up_acr.is_some() {
        let existing: Option<SessionUser> = session_get(session.as_ref(), USER_KEY)
            .await
            .map_err(store_error)?;
        let Some(existing) = existing else {
            return Err(OAuthError {
                status: StatusCode::UNAUTHORIZED,
                code: "unauthenticated",
                message: "authentication required".into(),
                www_authenticate: Some("Bearer"),
            });
        };
        let issuer_ok = existing
            .issuer
            .as_deref()
            .is_none_or(|i| i == config.normalized_issuer());
        if !issuer_ok || existing.tenant != config.tenant || existing.expires <= me.now() {
            return Err(OAuthError {
                status: StatusCode::UNAUTHORIZED,
                code: "unauthenticated",
                message: "authentication required".into(),
                www_authenticate: Some("Bearer"),
            });
        }
    }

    let flow = Flow {
        state: session::random_token(24),
        nonce: session::random_token(24),
        verifier: session::random_token(32),
        return_to: session::safe_return_to(return_to, &me.after_login),
        created: me.now(),
        step_up_acr: step_up_acr.map(str::to_owned),
    };
    let mut url = Url::parse(endpoint)
        .map_err(|e| internal_error(&format!("bad authorization endpoint: {e}")))?;
    {
        let mut pairs = url.query_pairs_mut();
        pairs
            .append_pair("response_type", "code")
            .append_pair("client_id", &config.client_id)
            .append_pair("redirect_uri", redirect.as_str())
            .append_pair("scope", &config.scopes.join(" "))
            .append_pair("state", &flow.state)
            .append_pair("nonce", &flow.nonce)
            .append_pair("code_challenge", &session::pkce_challenge(&flow.verifier))
            .append_pair("code_challenge_method", "S256");
        if let Some(acr) = step_up_acr {
            pairs
                .append_pair("max_age", "0")
                .append_pair("acr_values", acr);
        }
    }

    let mut pending = pending_flows(session.as_ref()).await?;
    pending.push(flow, me.now(), FLOW_TTL);
    session_set(session.as_ref(), FLOW_KEY, &pending)
        .await
        .map_err(store_error)?;
    let mut res = Redirect::to(url.as_str()).into_response();
    session.apply_to_response(&mut res);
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
    refresh_token: Option<String>,
    expires_in: Option<u64>,
}

async fn callback(
    me: Arc<OAuthSlice>,
    State(loaf): State<Loaf>,
    parts: Parts,
    Query(q): Query<CallbackParams>,
) -> Response {
    match callback_inner(&me, &loaf, &parts, q).await {
        Ok(res) => res,
        Err(err) => me.format_route_error(err),
    }
}

async fn callback_inner(
    me: &OAuthSlice,
    loaf: &Loaf,
    parts: &Parts,
    q: CallbackParams,
) -> Result<Response, OAuthError> {
    let config = me.resolve_client(parts).await.map_err(|rej| {
        rej.into_oauth_error().unwrap_or(OAuthError {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "unavailable",
            message: "login is not available".into(),
            www_authenticate: None,
        })
    })?;
    let provider = me
        .ensure_provider(&config, true)
        .await
        .map_err(|_| unavailable("login is not available"))?;
    let session = require_session(me, parts).await?;

    let mut pending = pending_flows(session.as_ref()).await?;
    if pending.flows.is_empty() {
        return Err(bad_request(
            "the login expired or was started in another browser; try again",
        ));
    }
    if let Some(error) = q.error {
        let mut taken = None;
        if let Some(st) = q.state.as_deref() {
            taken = pending.take_by_state(st);
            if taken.is_some() && !pending.flows.is_empty() {
                session_set(session.as_ref(), FLOW_KEY, &pending)
                    .await
                    .map_err(store_error)?;
            } else {
                session.remove_value(FLOW_KEY).await.map_err(store_error)?;
            }
        } else {
            session.remove_value(FLOW_KEY).await.map_err(store_error)?;
        }
        // the provider's reason is logged, never echoed: it is the
        // provider's (or a forged callback's) text, not ours to show
        tracing::info!(error = %error, "oauth: the provider refused the login");
        // a step-up the person gave up on: back to where they were, the
        // session as it was
        if let Some(flow) = taken.filter(|f| f.step_up_acr.is_some()) {
            if me.step_up_failure_returns && me.now().saturating_sub(flow.created) <= FLOW_TTL {
                return Ok(step_up_not_reached(&session, &flow.return_to));
            }
        }
        return Err(OAuthError {
            status: StatusCode::UNAUTHORIZED,
            code: "login_failed",
            message: "login failed".into(),
            www_authenticate: None,
        });
    }
    // Single-use: match by state (so concurrent tabs work). If the state is
    // missing or forged, invalidate all pending flows in this session.
    let flow = match q.state.as_deref().and_then(|st| pending.take_by_state(st)) {
        Some(flow) => {
            if pending.flows.is_empty() {
                session.remove_value(FLOW_KEY).await.map_err(store_error)?;
            } else {
                session_set(session.as_ref(), FLOW_KEY, &pending)
                    .await
                    .map_err(store_error)?;
            }
            flow
        }
        None => {
            session.remove_value(FLOW_KEY).await.map_err(store_error)?;
            return Err(bad_request("the login state doesn't match; try again"));
        }
    };
    if me.now().saturating_sub(flow.created) > FLOW_TTL {
        return Err(bad_request("the login expired; try again"));
    }
    let code = q
        .code
        .ok_or_else(|| bad_request("the provider sent no code"))?;

    let tokens = exchange_code(&config, &provider, &code, &flow.verifier).await?;
    let id_token = tokens.id_token.ok_or_else(|| OAuthError {
        status: StatusCode::BAD_GATEWAY,
        code: "bad_gateway",
        message: "the provider sent no ID token".into(),
        www_authenticate: None,
    })?;

    let leeway = me.leeway.as_secs();
    let audience = [config.client_id.clone()];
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
        Some(azp) if azp != config.client_id => {
            return Err(login_failed("the ID token was issued to another client"));
        }
        None if multi_aud => {
            return Err(login_failed(
                "the ID token has multiple audiences but no `azp`",
            ));
        }
        _ => {}
    }

    let now = me.now();

    // Step-up flow: verify `acr` and fresh `auth_time` and update the existing
    // session in place rather than replacing it.
    if let Some(expected_acr) = flow.step_up_acr.as_deref() {
        let Some(mut existing) = session_get::<SessionUser>(session.as_ref(), USER_KEY)
            .await
            .map_err(store_error)?
        else {
            return Err(login_failed("step-up requires an active session"));
        };
        let sub = claims.get("sub").and_then(Value::as_str);
        if sub != Some(existing.user.subject.as_str()) {
            return Err(login_failed("step-up subject does not match the session"));
        }
        let issuer_ok = existing
            .issuer
            .as_deref()
            .is_none_or(|i| i == config.normalized_issuer());
        if !issuer_ok || existing.tenant != config.tenant {
            return Err(login_failed("step-up tenant does not match the session"));
        }
        let actual_acr = claims.get("acr").and_then(Value::as_str);
        let auth_time = claims.get("auth_time").and_then(Value::as_u64);
        let failure = if actual_acr != Some(expected_acr) {
            Some("step-up did not reach the requested acr")
        } else if auth_time.is_none() {
            Some("step-up ID token has no `auth_time`")
        } else if auth_time
            .is_some_and(|t| t.saturating_add(me.step_up_slack().as_secs()) < flow.created)
        {
            Some("step-up `auth_time` is not fresh")
        } else {
            None
        };
        if let Some(why) = failure {
            if me.step_up_failure_returns {
                tracing::info!(reason = why, "oauth: step-up not reached");
                return Ok(step_up_not_reached(&session, &flow.return_to));
            }
            return Err(login_failed(why));
        }
        let auth_time = auth_time.unwrap_or_default();
        existing.user.auth_time = Some(auth_time);
        existing.user.acr = Some(expected_acr.to_owned());
        existing.id_token = Some(id_token);
        existing.touched_at = now;
        if me.refresh_config.is_some() {
            if let Some(access_token) = tokens.access_token {
                existing.tokens = Some(SessionTokens {
                    access_token,
                    access_expires_at: now.saturating_add(tokens.expires_in.unwrap_or(300)),
                    refresh_token: tokens
                        .refresh_token
                        .or_else(|| existing.tokens.and_then(|t| t.refresh_token)),
                });
            }
        }
        // a new session id after the step-up, as at login: an id seen
        // before it never carries the stronger authentication
        session.cycle_id().await.map_err(store_error)?;
        session_set(session.as_ref(), USER_KEY, &existing)
            .await
            .map_err(store_error)?;
        session.save().await.map_err(store_error)?;
        let mut res = Redirect::to(&flow.return_to).into_response();
        session.apply_to_response(&mut res);
        return Ok(res);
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
        &config.client_id,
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

    let expires = now + me.session_ttl.as_secs();
    user.expires_at = Some(expires);

    let cx = AuthContext::new(parts, Some(config.clone()), Some(session.clone()));
    let user = match loaf.execute(OAUTH_LOGIN, user, cx).await {
        Ok(user) => user,
        Err(e) if crate::LoginUnavailable::is_in(&e) => {
            // not a refusal: something the login needs is down; the
            // provider's session is left alone and the person can retry
            tracing::warn!(error = %e, "oauth: a slice could not decide the login");
            return Err(unavailable("login is not available"));
        }
        Err(e) => {
            tracing::info!(error = %e, "oauth: a slice refused the login");
            // a refused login leaves no session at the provider either
            if let Some(rt) = tokens.refresh_token.as_deref() {
                provider
                    .backchannel_logout(
                        &config.client_id,
                        config.client_secret.as_deref(),
                        rt,
                        me.backchannel_end_session,
                    )
                    .await;
            }
            return Err(OAuthError {
                status: StatusCode::FORBIDDEN,
                code: "login_refused",
                message: "login refused".into(),
                www_authenticate: None,
            });
        }
    };

    let session_tokens = if me.refresh_config.is_some() {
        tokens.access_token.map(|access_token| SessionTokens {
            access_token,
            access_expires_at: now.saturating_add(tokens.expires_in.unwrap_or(300)),
            refresh_token: tokens.refresh_token,
        })
    } else {
        None
    };

    // the same session every login slice makes (a new session id first, so
    // an id planted before the login is useless)
    crate::begin_session_with(
        session.as_ref(),
        SessionUser {
            user,
            expires,
            id_token: Some(id_token),
            touched_at: now,
            active_set: true,
            tokens: session_tokens,
            issuer: Some(config.normalized_issuer().to_owned()),
            tenant: config.tenant.clone(),
        },
    )
    .await
    .map_err(store_error)?;
    let mut res = Redirect::to(&flow.return_to).into_response();
    session.apply_to_response(&mut res);
    Ok(res)
}

async fn exchange_code(
    config: &ClientConfig,
    provider: &crate::Provider,
    code: &str,
    verifier: &str,
) -> Result<TokenResponse, OAuthError> {
    let endpoint = provider
        .metadata
        .token_endpoint
        .as_deref()
        .ok_or_else(|| internal_error("the provider has no token endpoint"))?;
    let redirect = config
        .redirect_url
        .as_ref()
        .ok_or_else(|| internal_error("the resolved client configuration has no redirect URL"))?;
    let req = provider
        .http()
        .post(endpoint)
        .header(ACCEPT, "application/json")
        .form(&[
            ("grant_type", "authorization_code"),
            ("code", code),
            ("redirect_uri", redirect.as_str()),
            ("code_verifier", verifier),
            ("client_id", config.client_id.as_str()),
        ]);
    let req = apply_client_auth(req, &config.client_id, config.client_secret.as_deref());
    let res = req.send().await.map_err(|e| {
        tracing::error!(error = %e, "oauth: the token endpoint is unreachable");
        OAuthError {
            status: StatusCode::BAD_GATEWAY,
            code: "bad_gateway",
            message: "the identity provider is unreachable".into(),
            www_authenticate: None,
        }
    })?;
    if !res.status().is_success() {
        let status = res.status();
        let body = res.text().await.unwrap_or_default();
        tracing::warn!(%status, %body, "oauth: the token endpoint refused the code");
        return Err(login_failed("the identity provider refused the login"));
    }
    res.json().await.map_err(|e| {
        tracing::error!(error = %e, "oauth: bad token response");
        OAuthError {
            status: StatusCode::BAD_GATEWAY,
            code: "bad_gateway",
            message: "bad response from the identity provider".into(),
            www_authenticate: None,
        }
    })
}

async fn logout(me: Arc<OAuthSlice>, State(loaf): State<Loaf>, parts: Parts) -> Response {
    // checked before anything is read or flushed: a forged request changes
    // nothing
    if !is_preflighted_post(&parts.headers) {
        return me.format_route_error(not_preflighted());
    }
    match logout_inner(&me, &loaf, &parts).await {
        Ok(res) => res,
        Err(err) => me.format_route_error(err),
    }
}

async fn logout_inner(me: &OAuthSlice, loaf: &Loaf, parts: &Parts) -> Result<Response, OAuthError> {
    let session = require_session(me, parts).await?;
    let stored = session_get::<SessionUser>(session.as_ref(), USER_KEY)
        .await
        .ok()
        .flatten();
    let id_token = stored.as_ref().and_then(|s| s.id_token.clone());
    let refresh_token = stored
        .as_ref()
        .and_then(|s| s.tokens.as_ref())
        .and_then(|t| t.refresh_token.clone());

    // the client the session is bound to (an allowed one, else the
    // address's): its provider ends it
    let config = match me.resolve_client(parts).await {
        Ok(own) => {
            let bound = match &stored {
                Some(s) => me
                    .session_clients(parts, &own)
                    .await
                    .ok()
                    .and_then(|allowed| {
                        allowed
                            .into_iter()
                            .find(|c| c.binds(s.issuer.as_deref(), s.tenant.as_ref()))
                    }),
                None => None,
            };
            Some(bound.unwrap_or(own))
        }
        Err(_) => None,
    };
    if stored.is_some() {
        let cx = AuthContext::new(parts, config.clone(), Some(session.clone()));
        if let Err(e) = loaf.emit(OAUTH_LOGOUT, cx).await {
            tracing::warn!(error = %e, "oauth: a logout handler failed");
        }
    }
    let provider = match &config {
        Some(cfg) => me.ensure_provider(cfg, false).await.ok(),
        None => None,
    };
    let client_id = config.as_ref().map(|c| c.client_id.as_str()).unwrap_or("");
    let location = match (
        &me.after_logout,
        provider
            .as_ref()
            .and_then(|p| p.metadata.end_session_endpoint.clone()),
    ) {
        (Some(after), Some(end)) => match Url::parse(&end) {
            Ok(mut url) => {
                {
                    let mut pairs = url.query_pairs_mut();
                    pairs
                        .append_pair("client_id", client_id)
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
    // delete it from the store, not just the cookie: a copy of the cookie
    // stops working too
    session.flush().await.map_err(store_error)?;
    if let (Some(cfg), Some(provider), Some(rt)) = (&config, &provider, refresh_token.as_deref()) {
        if me.refresh_config.is_some_and(|c| c.backchannel_logout) {
            provider
                .backchannel_logout(
                    &cfg.client_id,
                    cfg.client_secret.as_deref(),
                    rt,
                    me.backchannel_end_session,
                )
                .await;
        }
    }
    Ok(logged_out(session.as_ref(), &parts.headers, &location))
}

/// Whether a request is one a page on another site cannot forge: sent as
/// `application/json`, or with a non-empty `X-Requested-With` or
/// `GraphQL-Require-Preflight` header (each needs a CORS preflight the
/// server never grants another site). A plain HTML form, a link or an image
/// can send neither.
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

fn not_preflighted() -> OAuthError {
    OAuthError {
        status: StatusCode::UNSUPPORTED_MEDIA_TYPE,
        code: "unsupported_media_type",
        message: "Send the request as application/json.".into(),
        www_authenticate: None,
    }
}

/// The logout every login slice serves (`POST {prefix}/logout` only; a
/// `GET` is `405`, so another site cannot log a user out with a link or an
/// image, even though the `SameSite=Lax` cookie goes with top-level `GET`s).
///
/// Refuses (`415`) a request that is not [`is_preflighted_post`], then
/// deletes the session from the store (not just the cookie: a copy of it
/// stops working too) and answers where the browser goes next, `location`
/// (`/`, or the provider's end-session URL): `200 {"redirect": location}`
/// when the request accepts `application/json` (a script then navigates
/// there), else `303` to it.
pub async fn end_session(session: &Session, headers: &HeaderMap, location: &str) -> Response {
    end_session_with(&TowerSessionHandle(session.clone()), headers, location).await
}

/// [`end_session`] on any [`SessionHandle`] (a custom
/// [`crate::SessionBackend`]'s too).
pub async fn end_session_with(
    session: &dyn SessionHandle,
    headers: &HeaderMap,
    location: &str,
) -> Response {
    if !is_preflighted_post(headers) {
        let e = not_preflighted();
        return (e.status, Json(serde_json::json!({ "error": e.message }))).into_response();
    }
    if let Err(e) = session.flush().await {
        let e = store_error(e);
        return HttpError::new(e.status, e.message).into_response();
    }
    logged_out(session, headers, location)
}

/// `200 {"redirect": location}` to a request that accepts JSON, else `303`.
fn logged_out(session: &dyn SessionHandle, headers: &HeaderMap, location: &str) -> Response {
    let wants_json = headers
        .get(ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("application/json"));
    let mut res = if wants_json {
        Json(serde_json::json!({ "redirect": location })).into_response()
    } else {
        Redirect::to(location).into_response()
    };
    session.apply_to_response(&mut res);
    res
}

/// A step-up that did not reach its level: back to `return_to`, the session
/// as it was.
fn step_up_not_reached(session: &Arc<dyn SessionHandle>, return_to: &str) -> Response {
    let mut res = Redirect::to(return_to).into_response();
    session.apply_to_response(&mut res);
    res
}

/// The logins in progress in this session. One kept in another shape (a
/// single flow, from before several tabs could log in at once) is none: that
/// login starts again (`400`), it doesn't fail the session (`503`).
async fn pending_flows(session: &dyn SessionHandle) -> Result<PendingFlows, OAuthError> {
    Ok(session
        .get_value(FLOW_KEY)
        .await
        .map_err(store_error)?
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default())
}

async fn require_session(
    me: &OAuthSlice,
    parts: &Parts,
) -> Result<Arc<dyn SessionHandle>, OAuthError> {
    me.resolve_session(parts)
        .await
        .map_err(|_| unavailable("sessions are unavailable"))?
        .ok_or_else(|| unavailable("sessions are unavailable"))
}

fn store_error(e: String) -> OAuthError {
    tracing::error!(error = %e, "oauth: the session store failed");
    unavailable("sessions are unavailable")
}

fn unavailable(message: &str) -> OAuthError {
    OAuthError {
        status: StatusCode::SERVICE_UNAVAILABLE,
        code: "unavailable",
        message: message.into(),
        www_authenticate: None,
    }
}

fn bad_request(message: &str) -> OAuthError {
    OAuthError {
        status: StatusCode::BAD_REQUEST,
        code: "bad_request",
        message: message.into(),
        www_authenticate: None,
    }
}

fn internal_error(message: &str) -> OAuthError {
    OAuthError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        code: "internal_error",
        message: message.into(),
        www_authenticate: None,
    }
}

fn login_failed(why: &str) -> OAuthError {
    tracing::warn!(reason = why, "oauth: login failed");
    OAuthError {
        status: StatusCode::UNAUTHORIZED,
        code: "login_failed",
        message: "login failed".into(),
        www_authenticate: None,
    }
}

//! [`AuthUser`] and the extractors that produce it.

use axum::extract::{FromRef, FromRequestParts};
use axum::http::header::WWW_AUTHENTICATE;
use axum::http::request::Parts;
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use parton_axum::HttpError;
use sandwich::Loaf;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{AuthContext, OAuthError, OAuthSlice, TokenError, OAUTH_AUTHENTICATE};

/// Where an [`AuthUser`] came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AuthSource {
    /// An `Authorization: Bearer` access token.
    Bearer,
    /// The login session.
    #[default]
    Session,
}

/// The authenticated caller.
///
/// As an extractor it reads, in order, an `Authorization: Bearer` token
/// (validated against the provider's keys, issuer and audiences) and the
/// login session. Without either it rejects with `401`; for
/// optional authentication use [`MaybeAuthUser`].
///
/// ```ignore
/// async fn admin(user: AuthUser) -> Result<String, HttpError> {
///     user.require_role("admin")?;
///     Ok(format!("hello {}", user.display_name()))
/// }
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AuthUser {
    /// The `sub` claim: the provider's stable user id.
    pub subject: String,
    pub name: Option<String>,
    pub email: Option<String>,
    /// `preferred_username`.
    pub username: Option<String>,
    /// From `roles`, `realm_access.roles` and `resource_access.<client>.roles`
    /// (Keycloak's layout).
    pub roles: Vec<String>,
    /// Unix seconds: the token's `exp`, or the session's end.
    pub expires_at: Option<u64>,
    /// When the user last actively authenticated (OIDC `auth_time`, unix seconds).
    #[serde(default)]
    pub auth_time: Option<u64>,
    /// Authentication Context Class Reference (OIDC `acr`), e.g. after step-up MFA.
    #[serde(default)]
    pub acr: Option<String>,
    #[serde(default)]
    pub source: AuthSource,
    /// Every claim of the token (the ID token, for a session).
    ///
    /// Kept in server-side sessions and available to Rust handlers, but omitted
    /// from the JSON returned by `GET {prefix}/me` (see [`PublicUser`]).
    #[serde(default)]
    pub claims: Value,
}

/// The caller view returned by `GET {prefix}/me`: omits raw protocol `claims`
/// (`nonce`, `sid`, `azp`, `at_hash`, etc.).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicUser {
    pub subject: String,
    pub name: Option<String>,
    pub email: Option<String>,
    pub username: Option<String>,
    pub roles: Vec<String>,
    pub expires_at: Option<u64>,
    #[serde(default)]
    pub auth_time: Option<u64>,
    #[serde(default)]
    pub acr: Option<String>,
    pub source: AuthSource,
}

impl From<AuthUser> for PublicUser {
    fn from(u: AuthUser) -> Self {
        PublicUser {
            subject: u.subject,
            name: u.name,
            email: u.email,
            username: u.username,
            roles: u.roles,
            expires_at: u.expires_at,
            auth_time: u.auth_time,
            acr: u.acr,
            source: u.source,
        }
    }
}

/// Extracts role names from verified ID/access token claims for `client_id`.
pub type RoleExtractor =
    std::sync::Arc<dyn Fn(&Value, Option<&Value>, &str) -> Vec<String> + Send + Sync>;

impl AuthUser {
    /// A view of this user safe to serialize to browser clients (omits raw `claims`).
    pub fn public_view(&self) -> PublicUser {
        PublicUser {
            subject: self.subject.clone(),
            name: self.name.clone(),
            email: self.email.clone(),
            username: self.username.clone(),
            roles: self.roles.clone(),
            expires_at: self.expires_at,
            auth_time: self.auth_time,
            acr: self.acr.clone(),
            source: self.source,
        }
    }

    pub fn has_role(&self, role: &str) -> bool {
        self.roles.iter().any(|r| r == role)
    }

    /// `Ok` if the user has `role`, else a `403 Forbidden` [`HttpError`].
    pub fn require_role(&self, role: &str) -> Result<(), HttpError> {
        if self.has_role(role) {
            Ok(())
        } else {
            Err(HttpError::new(
                StatusCode::FORBIDDEN,
                format!("requires the `{role}` role"),
            ))
        }
    }

    /// `name`, else `preferred_username`, else `email`, else `sub`.
    pub fn display_name(&self) -> &str {
        self.name
            .as_deref()
            .or(self.username.as_deref())
            .or(self.email.as_deref())
            .unwrap_or(&self.subject)
    }

    /// Build a user from verified claims. `extra` adds roles from a second
    /// token (Keycloak puts roles in the access token, not the ID token).
    pub(crate) fn from_claims(
        claims: Value,
        extra: Option<&Value>,
        client_id: &str,
        source: AuthSource,
        role_extractor: Option<&RoleExtractor>,
    ) -> Result<AuthUser, TokenError> {
        let text = |k: &str| claims.get(k).and_then(Value::as_str).map(str::to_owned);
        let subject = text("sub").ok_or_else(|| TokenError::Invalid("missing `sub`".into()))?;
        let roles = match role_extractor {
            Some(f) => f(&claims, extra, client_id),
            None => default_roles(&claims, extra, client_id),
        };
        Ok(AuthUser {
            subject,
            name: text("name"),
            email: text("email"),
            username: text("preferred_username"),
            roles,
            expires_at: claims.get("exp").and_then(Value::as_u64),
            auth_time: claims.get("auth_time").and_then(Value::as_u64),
            acr: text("acr"),
            source,
            claims,
        })
    }

    /// Merge missing profile fields from an OIDC UserInfo response.
    pub(crate) fn merge_userinfo(&mut self, info: &Value) {
        let text = |k: &str| info.get(k).and_then(Value::as_str).map(str::to_owned);
        if self.name.is_none() {
            self.name = text("name");
        }
        if self.email.is_none() {
            self.email = text("email");
        }
        if self.username.is_none() {
            self.username = text("preferred_username");
        }
    }
}

/// The default role extractor: reads `roles`, `realm_access.roles`, and
/// `resource_access.<client_id>.roles` from `claims` and `extra`, deduplicated.
pub fn default_roles(claims: &Value, extra: Option<&Value>, client_id: &str) -> Vec<String> {
    let mut roles = roles_in(claims, client_id);
    if let Some(extra) = extra {
        for r in roles_in(extra, client_id) {
            if !roles.contains(&r) {
                roles.push(r);
            }
        }
    }
    roles
}

fn roles_in(claims: &Value, client_id: &str) -> Vec<String> {
    let paths: [&[&str]; 3] = [
        &["roles"],
        &["realm_access", "roles"],
        &["resource_access", client_id, "roles"],
    ];
    let mut out: Vec<String> = Vec::new();
    for path in paths {
        let mut v = claims;
        for p in path {
            match v.get(p) {
                Some(next) => v = next,
                None => {
                    v = &Value::Null;
                    break;
                }
            }
        }
        for r in v.as_array().into_iter().flatten().filter_map(Value::as_str) {
            if !out.iter().any(|o| o == r) {
                out.push(r.to_owned());
            }
        }
    }
    out
}

/// Why authentication failed.
#[derive(Debug)]
pub enum AuthRejection {
    /// No bearer token and no session: `401` with `WWW-Authenticate: Bearer`.
    Missing,
    /// A bearer token was sent but is not valid: `401` with
    /// `WWW-Authenticate: Bearer error="invalid_token"`.
    Invalid(TokenError),
    /// The `Authorization` header isn't `Bearer <token>`: `400`.
    BadHeader,
    /// Rejected by [`OAUTH_AUTHENTICATE`] or a custom verifier/resolver: `403`.
    Forbidden(String),
    /// No `OAuthSlice` loaded, or it hasn't reached the provider yet: `503`.
    Unavailable,
    /// A rejection already rendered by a custom [`crate::ErrorFormatter`].
    Custom {
        status: StatusCode,
        message: String,
        response: Response,
    },
}

impl AuthRejection {
    pub(crate) fn into_oauth_error(self) -> Result<OAuthError, Response> {
        match self {
            AuthRejection::Custom { response, .. } => Err(response),
            AuthRejection::Missing => Ok(OAuthError {
                status: StatusCode::UNAUTHORIZED,
                code: "unauthenticated",
                message: "authentication required".into(),
                www_authenticate: Some("Bearer"),
            }),
            AuthRejection::Invalid(e) => {
                tracing::debug!(error = %e, "oauth: rejected a bearer token");
                Ok(OAuthError {
                    status: StatusCode::UNAUTHORIZED,
                    code: "invalid_token",
                    // the reason stays in the log: clients only learn the token failed
                    message: "invalid token".into(),
                    www_authenticate: Some(r#"Bearer error="invalid_token""#),
                })
            }
            AuthRejection::BadHeader => Ok(OAuthError {
                status: StatusCode::BAD_REQUEST,
                code: "bad_authorization_header",
                message: "the Authorization header must be `Bearer <token>`".into(),
                www_authenticate: None,
            }),
            AuthRejection::Forbidden(why) => {
                tracing::debug!(reason = %why, "oauth: request refused");
                Ok(OAuthError {
                    status: StatusCode::FORBIDDEN,
                    code: "forbidden",
                    message: "forbidden".into(),
                    www_authenticate: None,
                })
            }
            AuthRejection::Unavailable => Ok(OAuthError {
                status: StatusCode::SERVICE_UNAVAILABLE,
                code: "unavailable",
                message: "authentication is not available".into(),
                www_authenticate: None,
            }),
        }
    }
}

impl std::fmt::Display for AuthRejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AuthRejection::Missing => f.write_str("authentication required"),
            AuthRejection::Invalid(e) => e.fmt(f),
            AuthRejection::BadHeader => {
                f.write_str("the Authorization header must be `Bearer <token>`")
            }
            AuthRejection::Forbidden(why) => write!(f, "forbidden: {why}"),
            AuthRejection::Unavailable => f.write_str("authentication is not available"),
            AuthRejection::Custom { message, .. } => f.write_str(message),
        }
    }
}

impl std::error::Error for AuthRejection {}

impl IntoResponse for AuthRejection {
    fn into_response(self) -> Response {
        match self.into_oauth_error() {
            Err(response) => response,
            Ok(err) => {
                let www_authenticate = err.www_authenticate;
                // tagged, so the axum slice's error formatter can render it
                let mut res = parton_axum::ErrorInfo::from(err).into_response();
                if let Some(c) = www_authenticate {
                    res.headers_mut()
                        .insert(WWW_AUTHENTICATE, HeaderValue::from_static(c));
                }
                res
            }
        }
    }
}

/// The result of authenticating one request, cached in its extensions so
/// several extractors don't verify the token twice.
#[derive(Clone)]
struct Authenticated(Option<AuthUser>);

async fn authenticate(parts: &mut Parts, loaf: &Loaf) -> Result<Option<AuthUser>, AuthRejection> {
    if let Some(Authenticated(done)) = parts.extensions.get::<Authenticated>() {
        return Ok(done.clone());
    }
    let slice = loaf.get::<OAuthSlice>().ok_or(AuthRejection::Unavailable)?;
    let user = match slice.authenticate_request(parts).await {
        Ok(Some(found)) => {
            let cx = AuthContext::new(parts, found.client, found.session);
            match loaf
                .execute(OAUTH_AUTHENTICATE, found.user, cx.clone())
                .await
            {
                Ok(user) => {
                    // what the handlers handed the request's handlers
                    parts.extensions.extend(cx.take_inserted());
                    Some(user)
                }
                Err(e) => {
                    tracing::info!(error = %e, "oauth: a slice refused the request");
                    return Err(slice.format_rejection(AuthRejection::Forbidden(e.to_string())));
                }
            }
        }
        Ok(None) => None,
        Err(rej) => return Err(slice.format_rejection(rej)),
    };
    parts.extensions.insert(Authenticated(user.clone()));
    Ok(user)
}

impl<S> FromRequestParts<S> for AuthUser
where
    Loaf: FromRef<S>,
    S: Send + Sync,
{
    type Rejection = AuthRejection;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let loaf = Loaf::from_ref(state);
        match authenticate(parts, &loaf).await? {
            Some(user) => Ok(user),
            None => {
                let rej = AuthRejection::Missing;
                Err(match loaf.get::<OAuthSlice>() {
                    Some(slice) => slice.format_rejection(rej),
                    None => rej,
                })
            }
        }
    }
}

/// Like [`AuthUser`], but `None` when the request carries no credentials.
/// An invalid bearer token is still rejected with `401`.
#[derive(Debug, Clone)]
pub struct MaybeAuthUser(pub Option<AuthUser>);

impl<S> FromRequestParts<S> for MaybeAuthUser
where
    Loaf: FromRef<S>,
    S: Send + Sync,
{
    type Rejection = AuthRejection;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        authenticate(parts, &Loaf::from_ref(state))
            .await
            .map(MaybeAuthUser)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn roles_come_from_every_known_place_without_duplicates() {
        let claims = json!({
            "sub": "u1",
            "roles": ["a"],
            "realm_access": {"roles": ["b", "a"]},
            "resource_access": {"my-app": {"roles": ["c"]}, "other": {"roles": ["x"]}},
        });
        let extra = json!({"realm_access": {"roles": ["d", "b"]}});
        let u = AuthUser::from_claims(claims, Some(&extra), "my-app", AuthSource::Bearer, None)
            .unwrap();
        assert_eq!(u.roles, ["a", "b", "c", "d"]);
        assert!(u.has_role("c") && !u.has_role("x"));
        assert_eq!(u.display_name(), "u1");
        assert_eq!(
            u.require_role("x").unwrap_err().status(),
            StatusCode::FORBIDDEN
        );
    }

    #[test]
    fn a_user_needs_a_subject() {
        assert!(AuthUser::from_claims(json!({}), None, "c", AuthSource::Bearer, None).is_err());
    }
}

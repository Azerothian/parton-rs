//! [`AuthUser`] and the extractors that produce it.

use axum::extract::{FromRef, FromRequestParts};
use axum::http::header::WWW_AUTHENTICATE;
use axum::http::request::Parts;
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use parton_axum::{HttpError, Session};
use sandwich::Loaf;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{OAuthSlice, TokenError};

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
    /// No `OAuthSlice` loaded, or it hasn't reached the provider yet: `503`.
    Unavailable,
}

impl std::fmt::Display for AuthRejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AuthRejection::Missing => f.write_str("authentication required"),
            AuthRejection::Invalid(e) => e.fmt(f),
            AuthRejection::BadHeader => {
                f.write_str("the Authorization header must be `Bearer <token>`")
            }
            AuthRejection::Unavailable => f.write_str("authentication is not available"),
        }
    }
}

impl std::error::Error for AuthRejection {}

impl IntoResponse for AuthRejection {
    fn into_response(self) -> Response {
        let (status, challenge) = match &self {
            AuthRejection::Missing => (StatusCode::UNAUTHORIZED, Some("Bearer")),
            AuthRejection::Invalid(e) => {
                tracing::debug!(error = %e, "oauth: rejected a bearer token");
                (
                    StatusCode::UNAUTHORIZED,
                    Some(r#"Bearer error="invalid_token""#),
                )
            }
            AuthRejection::BadHeader => (StatusCode::BAD_REQUEST, None),
            AuthRejection::Unavailable => (StatusCode::SERVICE_UNAVAILABLE, None),
        };
        // the reason stays in the log: clients only learn the token failed
        let body = match &self {
            AuthRejection::Invalid(_) => "invalid token".to_string(),
            other => other.to_string(),
        };
        let mut res = (status, body).into_response();
        if let Some(c) = challenge {
            res.headers_mut()
                .insert(WWW_AUTHENTICATE, HeaderValue::from_static(c));
        }
        res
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
    // the axum slice's session layer puts the session here
    let session = parts.extensions.get::<Session>().cloned();
    let user = slice.authenticate(&parts.headers, session.as_ref()).await?;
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
        authenticate(parts, &Loaf::from_ref(state))
            .await?
            .ok_or(AuthRejection::Missing)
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

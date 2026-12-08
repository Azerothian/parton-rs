//! What a login keeps in the axum slice's session, and the PKCE / state /
//! nonce values.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::AuthUser;

/// Session key of logins in progress, between `/login` and the callback.
pub(crate) const FLOW_KEY: &str = "parton.oauth.flow";
/// Session key of the logged-in user.
pub(crate) const USER_KEY: &str = "parton.oauth.user";
/// Maximum concurrent login flows kept in a single browser session (multi-tab login).
pub(crate) const MAX_PENDING_FLOWS: usize = 4;

/// A login (or step-up MFA) in progress.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Flow {
    pub state: String,
    pub nonce: String,
    pub verifier: String,
    pub return_to: String,
    pub created: u64,
    /// When `Some`, this flow is a step-up re-authentication requiring this
    /// `acr` value and a fresh `auth_time`, updating an existing session.
    #[serde(default)]
    pub step_up_acr: Option<String>,
}

/// Pending login flows in a browser session (bounded so multiple tabs can start
/// a login without overwriting each other).
#[derive(Debug, Default, Serialize, Deserialize)]
pub(crate) struct PendingFlows {
    pub flows: Vec<Flow>,
}

impl PendingFlows {
    /// Drop expired entries and add `flow`, keeping at most `MAX_PENDING_FLOWS`.
    pub fn push(&mut self, flow: Flow, now: u64, ttl: u64) {
        self.flows.retain(|f| now.saturating_sub(f.created) <= ttl);
        if self.flows.len() >= MAX_PENDING_FLOWS {
            let drop_count = self.flows.len() + 1 - MAX_PENDING_FLOWS;
            self.flows.drain(..drop_count);
        }
        self.flows.push(flow);
    }

    /// Remove and return the flow whose `state` matches (in constant time).
    pub fn take_by_state(&mut self, state: &str) -> Option<Flow> {
        let mut matched = None;
        for (i, flow) in self.flows.iter().enumerate() {
            if constant_time_eq(&flow.state, state) && matched.is_none() {
                matched = Some(i);
            }
        }
        matched.map(|i| self.flows.remove(i))
    }
}

/// Server-side provider tokens kept in the session when token refresh is enabled.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct SessionTokens {
    pub access_token: String,
    pub access_expires_at: u64,
    pub refresh_token: Option<String>,
}

/// The logged-in user, and when the login ends (unix seconds).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct SessionUser {
    pub user: AuthUser,
    pub expires: u64,
    /// Raw ID token kept server-side for `id_token_hint` on provider logout.
    #[serde(default)]
    pub id_token: Option<String>,
    /// Last activity timestamp (unix seconds), used for idle timeouts.
    #[serde(default)]
    pub touched_at: u64,
    /// Server-side access/refresh tokens (never serialized to `/me`).
    #[serde(default)]
    pub tokens: Option<SessionTokens>,
    /// Normalized issuer this session was authenticated against.
    #[serde(default)]
    pub issuer: Option<String>,
    /// Optional tenant key this session is bound to.
    #[serde(default)]
    pub tenant: Option<String>,
}

/// Compares two strings without short-circuiting on the first differing byte.
pub(crate) fn constant_time_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// `n` random bytes, base64url without padding.
pub(crate) fn random_token(n: usize) -> String {
    let mut bytes = vec![0u8; n];
    rand::fill(&mut bytes[..]);
    URL_SAFE_NO_PAD.encode(bytes)
}

/// The PKCE `S256` challenge for `verifier`.
pub(crate) fn pkce_challenge(verifier: &str) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()))
}

/// Accept only a path on this site (`/x`), never `//host` or `https://..`,
/// so the login can't be used as an open redirect.
pub(crate) fn safe_return_to(path: Option<&str>, fallback: &str) -> String {
    match path {
        Some(p) if p.starts_with('/') && !p.starts_with("//") && !p.contains('\\') => p.to_owned(),
        _ => fallback.to_owned(),
    }
}

pub(crate) fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pkce_matches_rfc_7636_appendix_b() {
        assert_eq!(
            pkce_challenge("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"),
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
        );
    }

    #[test]
    fn return_to_must_stay_on_site() {
        assert_eq!(safe_return_to(Some("/a?b=c"), "/"), "/a?b=c");
        for bad in ["//evil.com", "https://evil.com", "evil", "/\\evil.com"] {
            assert_eq!(safe_return_to(Some(bad), "/home"), "/home", "{bad}");
        }
        assert_eq!(safe_return_to(None, "/home"), "/home");
    }
}

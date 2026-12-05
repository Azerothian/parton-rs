//! What a login keeps in the axum slice's session, and the PKCE / state /
//! nonce values.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::AuthUser;

/// Session key of a login in progress, between `/login` and the callback.
pub(crate) const FLOW_KEY: &str = "parton.oauth.flow";
/// Session key of the logged-in user (a [`SessionUser`]), whichever slice
/// logged it in.
pub const USER_KEY: &str = "parton.oauth.user";

/// A login in progress.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Flow {
    pub state: String,
    pub nonce: String,
    pub verifier: String,
    pub return_to: String,
    pub created: u64,
}

/// The logged-in user, and when the login ends (unix seconds).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionUser {
    pub user: AuthUser,
    pub expires: u64,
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

//! What a login keeps in the axum slice's session, and the PKCE / state /
//! nonce values.

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::AuthUser;

/// Session key of logins in progress, between `/login` and the callback.
pub(crate) const FLOW_KEY: &str = "parton.oauth.flow";
/// Session key of the logged-in user (a [`SessionUser`]), whichever slice
/// logged it in.
pub const USER_KEY: &str = "parton.oauth.user";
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

/// The logged-in user, and when the login ends (unix seconds), as every
/// login slice keeps it under [`USER_KEY`] (the OIDC callback, and
/// `parton-auth-local` through [`crate::begin_session`]). The provider's
/// tokens, the ID token, the issuer / tenant binding and the idle clock are
/// kept here too, server-side only (never in `/me`), and are not public.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionUser {
    pub user: AuthUser,
    pub expires: u64,
    /// Raw ID token kept server-side for `id_token_hint` on provider logout.
    #[serde(default)]
    pub(crate) id_token: Option<String>,
    /// Last activity timestamp (unix seconds), used for idle timeouts.
    #[serde(default)]
    pub(crate) touched_at: u64,
    /// Whether `touched_at` was given ([`SessionUser::active_at`]) rather
    /// than taken from the system time by [`SessionUser::new`]: then
    /// [`crate::begin_session_in`] keeps it. Not stored.
    #[serde(skip)]
    pub(crate) active_set: bool,
    /// Server-side access/refresh tokens (never serialized to `/me`).
    #[serde(default)]
    pub(crate) tokens: Option<SessionTokens>,
    /// Normalized issuer this session was authenticated against.
    #[serde(default)]
    pub(crate) issuer: Option<String>,
    /// Optional tenant key this session is bound to.
    #[serde(default)]
    pub(crate) tenant: Option<String>,
}

impl SessionUser {
    /// A login of `user` until `expires` (unix seconds), not bound to an
    /// issuer or tenant and without provider tokens (a local login).
    pub fn new(user: AuthUser, expires: u64) -> Self {
        SessionUser {
            user,
            expires,
            id_token: None,
            touched_at: now(),
            active_set: false,
            tokens: None,
            issuer: None,
            tenant: None,
        }
    }

    /// Record its last activity (for the idle timeout) as `at` (unix
    /// seconds) instead of the system time: a login slice reading its own
    /// clock passes that clock's now.
    pub fn active_at(mut self, at: u64) -> Self {
        self.touched_at = at;
        self.active_set = true;
        self
    }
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

/// Accept only a path on this site, so the login can't be used as an open
/// redirect: `/`, or `/` followed by a character that is neither `/` nor
/// `\`, made of printable ASCII only (no spaces, tabs, newlines or other
/// control characters, which browsers strip from a `Location`, turning
/// `/\t/evil.com` into `//evil.com`; no non-ASCII lookalikes such as `／`),
/// and no `\` anywhere. The same rules are checked again after each round
/// of percent-decoding (until it stops changing), so `/%2Fevil.com`,
/// `/%5Cevil.com` or `/%09/evil.com` are refused too; there only an encoded
/// space (`%20`) and non-ASCII letters or digits (a path like `/Zo%C3%AB`)
/// are allowed beyond printable ASCII. Anything else gives `fallback`.
pub fn safe_return_to(path: Option<&str>, fallback: &str) -> String {
    match path {
        Some(p) if is_safe_return_to(p) => p.to_owned(),
        _ => fallback.to_owned(),
    }
}

/// Whether `p` is a path [`safe_return_to`] accepts.
pub fn is_safe_return_to(p: &str) -> bool {
    if !p.bytes().all(|b| b.is_ascii_graphic()) || !on_site(p) {
        return false;
    }
    let mut current = p.to_owned();
    // a few rounds are plenty: a fourth layer of encoding is refused
    for _ in 0..4 {
        let Some(decoded) = percent_decode(&current) else {
            return false;
        };
        if decoded == current {
            return true;
        }
        let allowed =
            |c: char| c == ' ' || c.is_ascii_graphic() || (!c.is_ascii() && c.is_alphanumeric());
        if !decoded.chars().all(allowed) || !on_site(&decoded) {
            return false;
        }
        current = decoded;
    }
    false
}

/// `/` alone, or `/` then neither `/` nor `\`; no `\` anywhere.
fn on_site(p: &str) -> bool {
    let mut chars = p.chars();
    chars.next() == Some('/') && !matches!(chars.next(), Some('/' | '\\')) && !p.contains('\\')
}

/// One round of percent-decoding; `None` when the result is not UTF-8. A `%`
/// not followed by two hex digits is kept as it is.
fn percent_decode(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = |b: u8| (b as char).to_digit(16);
        let pair = (bytes[i] == b'%' && i + 2 < bytes.len())
            .then(|| hex(bytes[i + 1]).zip(hex(bytes[i + 2])))
            .flatten();
        match pair {
            Some((h, l)) => {
                out.push((h * 16 + l) as u8);
                i += 3;
            }
            None => {
                out.push(bytes[i]);
                i += 1;
            }
        }
    }
    String::from_utf8(out).ok()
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
        for good in [
            "/",
            "/a?b=c",
            "/clients?q=a%20b&page=2#top",
            "/Zo%C3%AB",
            "/a%2Fb",
            "/%7Euser",
        ] {
            assert_eq!(safe_return_to(Some(good), "/home"), good, "{good}");
        }
        for bad in [
            "//evil.com",
            "https://evil.com",
            "javascript:alert(1)",
            "evil",
            "",
            "/\\evil.com",
            "\\/evil.com",
            "/a\\b",
            // control characters and whitespace, raw (browsers strip them)
            "/\t/evil.com",
            "/\n/evil.com",
            "/\r/evil.com",
            "/ /evil.com",
            "/a b",
            "/\u{0}x",
            "/\u{7f}x",
            // ...and encoded
            "/%09/evil.com",
            "/%0A/evil.com",
            "/%0D/evil.com",
            "/%00",
            "/a%0Ab",
            // a second slash or backslash once decoded, in any layer
            "/%2Fevil.com",
            "/%2fevil.com",
            "/%5Cevil.com",
            "/%252Fevil.com",
            "/%25252F%25252Fevil.com",
            "%2F%2Fevil.com",
            // unicode lookalikes, raw and encoded
            "/\u{ff0f}evil.com",
            "/\u{2215}evil.com",
            "/\u{2044}evil.com",
            "/%EF%BC%8Fevil.com",
            "/%E2%88%95evil.com",
            "/a%E2%80%AEb",
            "/%C0%AF",
            "/\u{e9}",
        ] {
            assert_eq!(safe_return_to(Some(bad), "/home"), "/home", "{bad:?}");
        }
        assert_eq!(safe_return_to(None, "/home"), "/home");
    }
}

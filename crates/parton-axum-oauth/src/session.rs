//! Encrypted cookies and the PKCE / state / nonce values of a login.

use axum::http::header::COOKIE;
use axum::http::{HeaderMap, HeaderValue};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use cookie::{Cookie, CookieJar, Key, SameSite};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::AuthUser;

/// Browsers cap a cookie at about 4 KiB.
const MAX_COOKIE: usize = 4000;

/// A login in progress, kept in a short-lived cookie between `/login` and
/// the callback.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Flow {
    pub state: String,
    pub nonce: String,
    pub verifier: String,
    pub return_to: String,
    pub created: u64,
}

/// The logged-in session.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Session {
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

/// A random 64-byte cookie key.
pub(crate) fn random_key() -> Key {
    let mut bytes = [0u8; 64];
    rand::fill(&mut bytes[..]);
    Key::from(&bytes)
}

/// Decrypt and decode the private cookie `name`. `None` if it is missing,
/// tampered with, encrypted with another key, or not valid JSON.
pub(crate) fn read<T: DeserializeOwned>(headers: &HeaderMap, key: &Key, name: &str) -> Option<T> {
    let mut jar = CookieJar::new();
    for header in headers.get_all(COOKIE) {
        let Ok(s) = header.to_str() else { continue };
        for part in s.split(';') {
            if let Ok(c) = Cookie::parse(part.trim().to_owned()) {
                jar.add_original(c);
            }
        }
    }
    let c = jar.private(key).get(name)?;
    serde_json::from_str(c.value()).ok()
}

/// A `Set-Cookie` value for the private cookie `name`, or `None` if it
/// would be bigger than browsers accept.
pub(crate) fn write<T: Serialize>(
    key: &Key,
    name: &str,
    value: &T,
    max_age_secs: i64,
    secure: bool,
) -> Option<HeaderValue> {
    let json = serde_json::to_string(value).ok()?;
    let mut jar = CookieJar::new();
    jar.private_mut(key).add(
        Cookie::build((name.to_owned(), json))
            .path("/")
            .http_only(true)
            .secure(secure)
            .same_site(SameSite::Lax)
            .max_age(cookie::time::Duration::seconds(max_age_secs))
            .build(),
    );
    let header = jar.get(name)?.to_string();
    if header.len() > MAX_COOKIE {
        return None;
    }
    HeaderValue::from_str(&header).ok()
}

/// A `Set-Cookie` value that deletes `name`.
pub(crate) fn remove(name: &str, secure: bool) -> HeaderValue {
    let c = Cookie::build((name.to_owned(), ""))
        .path("/")
        .http_only(true)
        .secure(secure)
        .same_site(SameSite::Lax)
        .max_age(cookie::time::Duration::ZERO)
        .expires(cookie::time::OffsetDateTime::UNIX_EPOCH)
        .build();
    HeaderValue::from_str(&c.to_string()).expect("a cookie header is valid ASCII")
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

    #[test]
    fn cookies_round_trip_and_reject_other_keys() {
        let key = random_key();
        let set = write(&key, "c", &vec![1, 2, 3], 60, false).unwrap();
        let pair = set.to_str().unwrap().split(';').next().unwrap().to_owned();
        let mut headers = HeaderMap::new();
        headers.insert(
            COOKIE,
            HeaderValue::from_str(&format!("other=1; {pair}")).unwrap(),
        );
        assert_eq!(read::<Vec<i32>>(&headers, &key, "c"), Some(vec![1, 2, 3]));
        assert_eq!(read::<Vec<i32>>(&headers, &random_key(), "c"), None);
        assert_eq!(read::<Vec<i32>>(&headers, &key, "missing"), None);
    }
}

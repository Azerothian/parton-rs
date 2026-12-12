//! The OpenID provider: discovery, signing keys (JWKS) and token checks.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::{Duration, Instant};

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use jsonwebtoken::jwk::{AlgorithmParameters, Jwk, PublicKeyUse};
use jsonwebtoken::{errors::ErrorKind, Algorithm, DecodingKey, Header, Validation};
use serde::Deserialize;
use serde_json::Value;

/// The parts of the provider's discovery document this crate uses.
#[derive(Debug, Clone, Deserialize)]
#[non_exhaustive]
pub struct ProviderMetadata {
    pub issuer: String,
    pub authorization_endpoint: Option<String>,
    pub token_endpoint: Option<String>,
    pub jwks_uri: String,
    pub end_session_endpoint: Option<String>,
    pub revocation_endpoint: Option<String>,
    pub userinfo_endpoint: Option<String>,
}

/// Signature algorithms a token may use. Symmetric (`HS*`) and `none` are
/// never accepted: anyone holding a public key could forge those.
const ALLOWED: &[Algorithm] = &[
    Algorithm::RS256,
    Algorithm::RS384,
    Algorithm::RS512,
    Algorithm::PS256,
    Algorithm::PS384,
    Algorithm::PS512,
    Algorithm::ES256,
    Algorithm::ES384,
    Algorithm::EdDSA,
];

/// The `alg` a JWT-shaped token (`header.payload[.signature]`) names when
/// it is a symmetric (`HS*`) or `none` one: such a token is refused before
/// any verifier sees it (a [`crate::BearerVerifier`] included), so no
/// configuration can accept one. `None` for anything else (an opaque token,
/// or a JWT with another algorithm).
pub(crate) fn forbidden_algorithm(token: &str) -> Option<String> {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let mut parts = token.split('.');
    let (header, _payload) = (parts.next()?, parts.next()?);
    let bytes = URL_SAFE_NO_PAD.decode(header.trim_end_matches('=')).ok()?;
    let value: Value = serde_json::from_slice(&bytes).ok()?;
    let alg = value.as_object()?.get("alg")?;
    let Some(alg) = alg.as_str() else {
        // a JWT header whose `alg` isn't even a string
        return Some(alg.to_string());
    };
    let lower = alg.trim().to_ascii_lowercase();
    (lower.is_empty() || lower == "none" || lower.starts_with("hs")).then(|| alg.to_owned())
}

/// Why a token was rejected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenError {
    /// Not a JWT.
    Malformed,
    /// A signature algorithm this crate never accepts.
    UnsupportedAlgorithm(String),
    /// No signing key matches, even after refreshing the JWKS.
    UnknownKey,
    /// `exp` is in the past.
    Expired,
    /// Bad signature, issuer, audience, nonce or claims.
    Invalid(String),
}

impl std::fmt::Display for TokenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TokenError::Malformed => f.write_str("the token is not a JWT"),
            TokenError::UnsupportedAlgorithm(a) => {
                write!(f, "signature algorithm {a} is not accepted")
            }
            TokenError::UnknownKey => f.write_str("no signing key matches the token"),
            TokenError::Expired => f.write_str("the token has expired"),
            TokenError::Invalid(why) => write!(f, "invalid token: {why}"),
        }
    }
}

impl std::error::Error for TokenError {}

#[derive(Clone, Copy)]
enum KeyFamily {
    Rsa,
    Ec,
    Okp,
    Other,
}

struct PreparedKey {
    kid: Option<String>,
    key_algorithm: Option<jsonwebtoken::jwk::KeyAlgorithm>,
    family: KeyFamily,
    decoding: Result<DecodingKey, String>,
}

impl PreparedKey {
    fn from_jwk(k: &Jwk) -> Self {
        let family = match &k.algorithm {
            AlgorithmParameters::RSA(_) => KeyFamily::Rsa,
            AlgorithmParameters::EllipticCurve(_) => KeyFamily::Ec,
            AlgorithmParameters::OctetKeyPair(_) => KeyFamily::Okp,
            _ => KeyFamily::Other,
        };
        PreparedKey {
            kid: k.common.key_id.clone(),
            key_algorithm: k.common.key_algorithm,
            family,
            decoding: DecodingKey::from_jwk(k).map_err(|e| e.to_string()),
        }
    }

    fn fits(&self, alg: Algorithm) -> bool {
        if let Some(ka) = self.key_algorithm {
            if !key_alg_matches(ka, alg) {
                return false;
            }
        }
        use Algorithm::*;
        matches!(
            (self.family, alg),
            (
                KeyFamily::Rsa,
                RS256 | RS384 | RS512 | PS256 | PS384 | PS512
            ) | (KeyFamily::Ec, ES256 | ES384)
                | (KeyFamily::Okp, EdDSA)
        )
    }
}

fn key_alg_matches(ka: jsonwebtoken::jwk::KeyAlgorithm, alg: Algorithm) -> bool {
    use jsonwebtoken::jwk::KeyAlgorithm as K;
    use Algorithm as A;
    matches!(
        (ka, alg),
        (K::RS256, A::RS256)
            | (K::RS384, A::RS384)
            | (K::RS512, A::RS512)
            | (K::PS256, A::PS256)
            | (K::PS384, A::PS384)
            | (K::PS512, A::PS512)
            | (K::ES256, A::ES256)
            | (K::ES384, A::ES384)
            | (K::EdDSA, A::EdDSA)
    )
}

struct Keys {
    set: Arc<Vec<PreparedKey>>,
    fetched: Instant,
}

pub(crate) struct Provider {
    pub(crate) metadata: ProviderMetadata,
    http: reqwest::Client,
    keys: RwLock<Keys>,
    refresh: tokio::sync::Mutex<()>,
    min_refresh: Duration,
    discovered_at: Instant,
}

pub(crate) struct RefreshedTokens {
    pub access_token: String,
    pub expires_in: Option<u64>,
    pub refresh_token: Option<String>,
    pub id_token: Option<String>,
}

pub(crate) enum RefreshError {
    /// The provider rejected the refresh token (e.g. `invalid_grant`, revoked,
    /// or user signed out elsewhere). The local session should be ended.
    Revoked,
    /// Network failure, 5xx, or unreadable response.
    Unavailable(String),
}

impl Provider {
    /// Fetch `{issuer}/.well-known/openid-configuration` and the JWKS.
    pub(crate) async fn discover(
        http: reqwest::Client,
        issuer: &str,
        min_refresh: Duration,
    ) -> Result<Provider, String> {
        let issuer = issuer.trim_end_matches('/');
        let url = format!("{issuer}/.well-known/openid-configuration");
        let metadata: ProviderMetadata = get_json(&http, &url).await?;
        if metadata.issuer.trim_end_matches('/') != issuer {
            return Err(format!(
                "the discovery document's issuer `{}` is not `{issuer}`",
                metadata.issuer
            ));
        }
        let set = fetch_jwks(&http, &metadata.jwks_uri).await?;
        let now = Instant::now();
        Ok(Provider {
            metadata,
            http,
            keys: RwLock::new(Keys {
                set: Arc::new(set),
                fetched: now,
            }),
            refresh: tokio::sync::Mutex::new(()),
            min_refresh,
            discovered_at: now,
        })
    }

    pub(crate) fn is_stale(&self, ttl: Duration) -> bool {
        self.discovered_at.elapsed() >= ttl
    }

    pub(crate) fn http(&self) -> &reqwest::Client {
        &self.http
    }

    /// Exchange a refresh token for fresh tokens.
    pub(crate) async fn exchange_refresh_token(
        &self,
        client_id: &str,
        client_secret: Option<&str>,
        refresh_token: &str,
    ) -> Result<RefreshedTokens, RefreshError> {
        #[derive(Deserialize)]
        struct Body {
            access_token: String,
            expires_in: Option<u64>,
            refresh_token: Option<String>,
            id_token: Option<String>,
        }
        let Some(endpoint) = self.metadata.token_endpoint.as_deref() else {
            return Err(RefreshError::Unavailable(
                "the provider has no token endpoint".into(),
            ));
        };
        let req = self
            .http
            .post(endpoint)
            .header(reqwest::header::ACCEPT, "application/json")
            .form(&[
                ("grant_type", "refresh_token"),
                ("refresh_token", refresh_token),
                ("client_id", client_id),
            ]);
        let req = apply_client_auth(req, client_id, client_secret);
        let res = req
            .send()
            .await
            .map_err(|e| RefreshError::Unavailable(e.to_string()))?;
        let status = res.status();
        if status.is_success() {
            let body: Body = res
                .json()
                .await
                .map_err(|e| RefreshError::Unavailable(e.to_string()))?;
            Ok(RefreshedTokens {
                access_token: body.access_token,
                expires_in: body.expires_in,
                refresh_token: body.refresh_token,
                id_token: body.id_token,
            })
        } else if status == reqwest::StatusCode::BAD_REQUEST
            || status == reqwest::StatusCode::UNAUTHORIZED
        {
            Err(RefreshError::Revoked)
        } else {
            Err(RefreshError::Unavailable(format!(
                "token endpoint returned {status}"
            )))
        }
    }

    /// Best-effort back-channel logout / token revocation when a user signs out:
    /// the revocation endpoint, else the end-session endpoint; the end-session
    /// endpoint first with `end_session_first` (it ends the provider's whole
    /// session, as Keycloak's does).
    pub(crate) async fn backchannel_logout(
        &self,
        client_id: &str,
        client_secret: Option<&str>,
        refresh_token: &str,
        end_session_first: bool,
    ) {
        let end_session = self.metadata.end_session_endpoint.as_deref();
        let req = if let Some(endpoint) = end_session.filter(|_| end_session_first) {
            self.http
                .post(endpoint)
                .form(&[("refresh_token", refresh_token), ("client_id", client_id)])
        } else if let Some(endpoint) = self.metadata.revocation_endpoint.as_deref() {
            self.http.post(endpoint).form(&[
                ("token", refresh_token),
                ("token_type_hint", "refresh_token"),
                ("client_id", client_id),
            ])
        } else if let Some(endpoint) = self.metadata.end_session_endpoint.as_deref() {
            self.http
                .post(endpoint)
                .form(&[("refresh_token", refresh_token), ("client_id", client_id)])
        } else {
            return;
        };
        let req = apply_client_auth(req, client_id, client_secret);
        match req.send().await {
            Ok(res) if res.status().is_success() => {}
            Ok(res) => {
                tracing::warn!(
                    status = %res.status(),
                    "oauth: back-channel logout was refused by the provider"
                );
            }
            Err(e) => {
                tracing::warn!(error = %e, "oauth: back-channel logout failed");
            }
        }
    }

    /// Fetch the OIDC UserInfo document with an access token.
    pub(crate) async fn fetch_userinfo(&self, access_token: &str) -> Result<Value, String> {
        let Some(endpoint) = self.metadata.userinfo_endpoint.as_deref() else {
            return Err("the provider has no userinfo endpoint".into());
        };
        self.http
            .get(endpoint)
            .bearer_auth(access_token)
            .header(reqwest::header::ACCEPT, "application/json")
            .send()
            .await
            .and_then(|r| r.error_for_status())
            .map_err(|e| format!("GET {endpoint}: {e}"))?
            .json()
            .await
            .map_err(|e| format!("GET {endpoint}: {e}"))
    }

    /// Verify a JWT's signature, `iss`, `exp`/`nbf` and, if `audiences` is
    /// `Some`, `aud`. Returns its claims. An unknown `kid` refreshes the JWKS
    /// once (at most every `min_refresh`), for key rotation.
    pub(crate) async fn verify(
        &self,
        token: &str,
        audiences: Option<&[String]>,
        leeway: u64,
    ) -> Result<Value, TokenError> {
        ensure_crypto_provider();
        let header = jsonwebtoken::decode_header(token).map_err(|_| TokenError::Malformed)?;
        if !ALLOWED.contains(&header.alg) {
            return Err(TokenError::UnsupportedAlgorithm(format!(
                "{:?}",
                header.alg
            )));
        }
        match self.try_keys(token, &header, audiences, leeway) {
            Err(TokenError::UnknownKey) => {
                self.refresh_keys().await;
                self.try_keys(token, &header, audiences, leeway)
            }
            other => other,
        }
    }

    /// Verify a JWT against currently cached keys without triggering a JWKS
    /// refresh (used for best-effort access-token role extraction on callback).
    pub(crate) fn verify_without_refresh(
        &self,
        token: &str,
        audiences: Option<&[String]>,
        leeway: u64,
    ) -> Result<Value, TokenError> {
        ensure_crypto_provider();
        let header = jsonwebtoken::decode_header(token).map_err(|_| TokenError::Malformed)?;
        if !ALLOWED.contains(&header.alg) {
            return Err(TokenError::UnsupportedAlgorithm(format!(
                "{:?}",
                header.alg
            )));
        }
        self.try_keys(token, &header, audiences, leeway)
    }

    fn try_keys(
        &self,
        token: &str,
        header: &Header,
        audiences: Option<&[String]>,
        leeway: u64,
    ) -> Result<Value, TokenError> {
        let set = self
            .keys
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .set
            .clone();
        let candidates: Vec<&PreparedKey> = set
            .iter()
            .filter(|k| match &header.kid {
                Some(kid) => k.kid.as_deref() == Some(kid.as_str()),
                None => true,
            })
            .filter(|k| k.fits(header.alg))
            .collect();
        if candidates.is_empty() {
            return Err(TokenError::UnknownKey);
        }

        let mut v = Validation::new(header.alg);
        v.leeway = leeway;
        v.set_issuer(&[self.metadata.issuer.as_str()]);
        v.set_required_spec_claims(&["exp", "iss", "sub"]);
        match audiences {
            Some(a) => v.set_audience(a),
            None => v.validate_aud = false,
        }

        let mut last = TokenError::UnknownKey;
        for k in candidates {
            let key = k
                .decoding
                .as_ref()
                .map_err(|e| TokenError::Invalid(e.clone()))?;
            match jsonwebtoken::decode::<Value>(token, key, &v) {
                Ok(data) => return Ok(data.claims),
                Err(e) => {
                    last = match e.kind() {
                        ErrorKind::ExpiredSignature => return Err(TokenError::Expired),
                        ErrorKind::InvalidSignature => TokenError::Invalid("bad signature".into()),
                        ErrorKind::InvalidIssuer => TokenError::Invalid("wrong issuer".into()),
                        ErrorKind::InvalidAudience => TokenError::Invalid("wrong audience".into()),
                        ErrorKind::ImmatureSignature => TokenError::Invalid("not valid yet".into()),
                        ErrorKind::MissingRequiredClaim(c) => {
                            TokenError::Invalid(format!("missing `{c}`"))
                        }
                        _ => TokenError::Invalid(e.to_string()),
                    };
                    // with a matching kid there is exactly one key: stop
                    if header.kid.is_some() {
                        return Err(last);
                    }
                }
            }
        }
        Err(last)
    }

    async fn refresh_keys(&self) {
        // one refresh at a time; the others wait and reuse it
        let _guard = self.refresh.lock().await;
        let fetched = self.keys.read().unwrap_or_else(|e| e.into_inner()).fetched;
        if fetched.elapsed() < self.min_refresh {
            return;
        }
        match fetch_jwks(&self.http, &self.metadata.jwks_uri).await {
            Ok(set) => {
                *self.keys.write().unwrap_or_else(|e| e.into_inner()) = Keys {
                    set: Arc::new(set),
                    fetched: Instant::now(),
                };
            }
            Err(e) => tracing::warn!(error = %e, "oauth: could not refresh the JWKS"),
        }
    }
}

/// Install jsonwebtoken's process-wide `CryptoProvider` once, when the
/// features don't pick exactly one by themselves: with `ring` (ours; jsonwebtoken
/// has no ring backend of its own) or with both of jsonwebtoken's
/// (`--all-features`). Precedence: `aws-lc-rs`, then `ring`, then
/// `rust-crypto`. A provider the app installed first is kept.
#[cfg(any(feature = "ring", all(feature = "aws-lc-rs", feature = "rust-crypto")))]
pub(crate) fn ensure_crypto_provider() {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        #[cfg(feature = "aws-lc-rs")]
        let provider = &jsonwebtoken::crypto::aws_lc::DEFAULT_PROVIDER;
        #[cfg(not(feature = "aws-lc-rs"))]
        let provider = &crate::ring_crypto::RING_PROVIDER;
        let _ = provider.install_default();
    });
}

#[cfg(not(any(feature = "ring", all(feature = "aws-lc-rs", feature = "rust-crypto"))))]
pub(crate) fn ensure_crypto_provider() {}

/// Bounded cache of discovered [`Provider`] instances keyed by normalized
/// issuer URL, with per-issuer single-flight discovery locks.
pub(crate) struct ProviderRegistry {
    providers: RwLock<HashMap<String, Arc<Provider>>>,
    locks: Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
    max_entries: usize,
}

impl ProviderRegistry {
    pub(crate) fn new(max_entries: usize) -> Self {
        ProviderRegistry {
            providers: RwLock::new(HashMap::new()),
            locks: Mutex::new(HashMap::new()),
            max_entries: max_entries.max(1),
        }
    }

    pub(crate) fn get(&self, issuer: &str) -> Option<Arc<Provider>> {
        let key = issuer.trim_end_matches('/');
        self.providers
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(key)
            .cloned()
    }

    pub(crate) fn insert(&self, provider: Arc<Provider>) {
        let key = provider.metadata.issuer.trim_end_matches('/').to_owned();
        let mut map = self.providers.write().unwrap_or_else(|e| e.into_inner());
        if !map.contains_key(&key) && map.len() >= self.max_entries {
            if let Some(oldest_key) = map
                .iter()
                .min_by_key(|(_, p)| p.discovered_at)
                .map(|(k, _)| k.clone())
            {
                map.remove(&oldest_key);
            }
        }
        map.insert(key, provider);
    }

    pub(crate) fn clear(&self) {
        self.providers
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.locks.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }

    pub(crate) fn issuer_lock(&self, issuer: &str) -> Arc<tokio::sync::Mutex<()>> {
        let key = issuer.trim_end_matches('/');
        let mut locks = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = locks.get(key).and_then(Weak::upgrade) {
            return existing;
        }
        if locks.len() > self.max_entries {
            locks.retain(|_, v| v.strong_count() > 0);
        }
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        locks.insert(key.to_owned(), Arc::downgrade(&lock));
        lock
    }
}

/// Apply RFC 6749 §2.3.1 `client_secret_basic` authentication when a secret is set.
pub(crate) fn apply_client_auth(
    req: reqwest::RequestBuilder,
    client_id: &str,
    client_secret: Option<&str>,
) -> reqwest::RequestBuilder {
    let Some(secret) = client_secret else {
        return req;
    };
    let enc = |s: &str| url::form_urlencoded::byte_serialize(s.as_bytes()).collect::<String>();
    let basic = STANDARD.encode(format!("{}:{}", enc(client_id), enc(secret)));
    req.header(reqwest::header::AUTHORIZATION, format!("Basic {basic}"))
}

/// The signing keys from a JWKS. Keys of a type this crate can't parse, and
/// encryption keys, are skipped rather than failing the whole set.
async fn fetch_jwks(http: &reqwest::Client, url: &str) -> Result<Vec<PreparedKey>, String> {
    #[derive(Deserialize)]
    struct Raw {
        keys: Vec<Value>,
    }
    let raw: Raw = get_json(http, url).await?;
    let keys: Vec<PreparedKey> = raw
        .keys
        .into_iter()
        .filter_map(|k| serde_json::from_value::<Jwk>(k).ok())
        .filter(|k| !matches!(k.common.public_key_use, Some(PublicKeyUse::Encryption)))
        .map(|k| PreparedKey::from_jwk(&k))
        .collect();
    if keys.is_empty() {
        return Err(format!("the JWKS at {url} has no usable signing keys"));
    }
    Ok(keys)
}

async fn get_json<T: serde::de::DeserializeOwned>(
    http: &reqwest::Client,
    url: &str,
) -> Result<T, String> {
    http.get(url)
        .send()
        .await
        .and_then(|r| r.error_for_status())
        .map_err(|e| format!("GET {url}: {e}"))?
        .json()
        .await
        .map_err(|e| format!("GET {url}: {e}"))
}

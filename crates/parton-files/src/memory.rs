//! The in-memory object store behind [`Store::memory`](crate::Store::memory),
//! for tests: objects in a map, presigned URLs signed with an HMAC key of
//! the store's own and resolved by
//! [`Store::resolve_presigned`](crate::Store::resolve_presigned).

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard};

use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};

use crate::store::{now_secs, Bytes, ObjectInfo};

/// The scheme of a memory store's presigned URLs (`memory://<store>/<key>`).
const SCHEME: &str = "memory";
const METHOD: &str = "X-Parton-Method";
const EXPIRES: &str = "X-Parton-Expires";
const SIGNED_HEADERS: &str = "X-Parton-SignedHeaders";
const SIGNATURE: &str = "X-Parton-Signature";

/// What [`Store::resolve_presigned`](crate::Store::resolve_presigned)
/// answered: what S3 would have (a `403` with S3's XML error for a bad,
/// tampered or expired URL, a `404` `NoSuchKey`, or a `200`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryResponse {
    pub status: u16,
    /// Lower-case names.
    pub headers: Vec<(String, String)>,
    pub body: Bytes,
}

impl MemoryResponse {
    /// The header `name` (any case).
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    fn error(status: u16, code: &str, message: &str) -> Self {
        MemoryResponse {
            status,
            headers: vec![("content-type".into(), "application/xml".into())],
            body: Bytes::from(format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
                 <Error><Code>{code}</Code><Message>{message}</Message></Error>"
            )),
        }
    }
}

#[derive(Clone)]
pub(crate) struct Object {
    pub body: Bytes,
    pub content_type: String,
    pub content_disposition: Option<String>,
    modified: u64,
    etag: String,
}

pub(crate) struct Memory {
    /// The host of its presigned URLs: a URL from another store is refused.
    name: String,
    key: [u8; 32],
    objects: Mutex<BTreeMap<String, Object>>,
}

fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = Vec::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize]);
        out.push(HEX[(b & 0x0f) as usize]);
    }
    // SAFETY: `HEX` contains only ASCII bytes.
    unsafe { String::from_utf8_unchecked(out) }
}

/// 32 random bytes for the signing key.
fn random_key() -> [u8; 32] {
    let mut key = [0u8; 32];
    if getrandom::fill(&mut key).is_err() {
        // no OS randomness: the std hasher's per-process random keys
        use std::hash::{BuildHasher, Hasher};
        for chunk in key.chunks_mut(8) {
            let mut h = std::collections::hash_map::RandomState::new().build_hasher();
            h.write_u64(now_secs());
            chunk.copy_from_slice(&h.finish().to_le_bytes());
        }
    }
    key
}

impl Memory {
    pub fn new() -> Self {
        let key = random_key();
        Memory {
            name: format!("store-{}", hex(&key[..6])),
            key,
            objects: Mutex::new(BTreeMap::new()),
        }
    }

    fn objects(&self) -> MutexGuard<'_, BTreeMap<String, Object>> {
        self.objects.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn put(
        &self,
        key: &str,
        content_type: &str,
        content_disposition: Option<String>,
        body: Bytes,
    ) {
        let etag = format!("\"{}\"", hex(&Sha256::digest(&body)[..16]));
        self.objects().insert(
            key.to_string(),
            Object {
                body,
                content_type: content_type.to_string(),
                content_disposition,
                modified: now_secs(),
                etag,
            },
        );
    }

    pub fn get(&self, key: &str) -> Option<Object> {
        self.objects().get(key).cloned()
    }

    pub fn delete(&self, key: &str) {
        self.objects().remove(key);
    }

    pub fn list(&self, prefix: &str) -> Vec<ObjectInfo> {
        self.objects()
            .range(prefix.to_string()..)
            .take_while(|(k, _)| k.starts_with(prefix))
            .map(|(k, o)| ObjectInfo {
                key: k.clone(),
                size: o.body.len() as u64,
                last_modified: jiff::Timestamp::from_second(o.modified as i64)
                    .ok()
                    .map(|t| t.to_string()),
                etag: Some(o.etag.clone()),
            })
            .collect()
    }

    pub fn delete_prefix(&self, prefix: &str) -> usize {
        let mut objects = self.objects();
        let before = objects.len();
        objects.retain(|k, _| !k.starts_with(prefix));
        before - objects.len()
    }

    fn mac(&self, unsigned: &str, signed_headers: &[(String, String)]) -> Hmac<Sha256> {
        let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(&self.key)
            .expect("HMAC takes a key of any length");
        mac.update(unsigned.as_bytes());
        for (k, v) in signed_headers {
            mac.update(format!("\n{k}:{v}").as_bytes());
        }
        mac
    }

    /// A URL for `method` on `key` until `expires_at` (unix seconds), with
    /// `query` (response overrides) and the `headers` the request must send
    /// (lower-case names), all signed.
    pub fn presign(
        &self,
        method: &str,
        key: &str,
        expires_at: u64,
        query: &[(&str, &str)],
        headers: &[(String, String)],
    ) -> String {
        let mut url = url::Url::parse(&format!("{SCHEME}://{}/", self.name)).expect("valid");
        url.path_segments_mut()
            .expect("a base URL")
            .pop_if_empty()
            .extend(key.split('/'));
        {
            let mut q = url.query_pairs_mut();
            q.append_pair(METHOD, method)
                .append_pair(EXPIRES, &expires_at.to_string());
            for (k, v) in query {
                q.append_pair(k, v);
            }
            if !headers.is_empty() {
                let names: Vec<&str> = headers.iter().map(|(k, _)| k.as_str()).collect();
                q.append_pair(SIGNED_HEADERS, &names.join(";"));
            }
        }
        let signature = hex(&self.mac(url.as_str(), headers).finalize().into_bytes());
        url.query_pairs_mut().append_pair(SIGNATURE, &signature);
        url.to_string()
    }

    /// Answer `method` on presigned `url` the way S3 would.
    pub fn resolve(
        &self,
        method: &str,
        url: &str,
        headers: &[(String, String)],
        body: Bytes,
        now: u64,
    ) -> MemoryResponse {
        let denied = |m: &str| MemoryResponse::error(403, "AccessDenied", m);
        let mismatch = || {
            MemoryResponse::error(
                403,
                "SignatureDoesNotMatch",
                "The request signature we calculated does not match the signature you provided.",
            )
        };
        let Ok(parsed) = url::Url::parse(url) else {
            return denied("Not a presigned URL.");
        };
        if parsed.scheme() != SCHEME || parsed.host_str() != Some(self.name.as_str()) {
            return mismatch();
        }
        let marker = format!("&{SIGNATURE}=");
        let Some(at) = url.rfind(&marker) else {
            return denied("The request is not signed.");
        };
        let (unsigned, signature) = (&url[..at], &url[at + marker.len()..]);
        let query: Vec<(String, String)> = parsed.query_pairs().into_owned().collect();
        let get = |name: &str| {
            query
                .iter()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.as_str())
        };
        // the headers the URL was signed with, as this request sends them
        let mut signed = Vec::new();
        for name in get(SIGNED_HEADERS)
            .map(|s| s.split(';').collect::<Vec<_>>())
            .unwrap_or_default()
        {
            let Some((_, v)) = headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)) else {
                return mismatch();
            };
            signed.push((name.to_string(), v.clone()));
        }
        let Some(signature) = (0..signature.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(signature.get(i..i + 2)?, 16).ok())
            .collect::<Option<Vec<u8>>>()
        else {
            return mismatch();
        };
        if self
            .mac(unsigned, &signed)
            .verify_slice(&signature)
            .is_err()
        {
            return mismatch();
        }
        let expires: u64 = get(EXPIRES).and_then(|v| v.parse().ok()).unwrap_or(0);
        if now > expires {
            return denied("Request has expired");
        }
        if !get(METHOD).is_some_and(|m| m.eq_ignore_ascii_case(method)) {
            return mismatch();
        }
        let key = parsed
            .path_segments()
            .map(|s| {
                s.map(|p| {
                    percent_encoding::percent_decode_str(p)
                        .decode_utf8_lossy()
                        .into_owned()
                })
                .collect::<Vec<_>>()
                .join("/")
            })
            .unwrap_or_default();
        let header = |name: &str| {
            headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.clone())
        };
        if method.eq_ignore_ascii_case("PUT") {
            let ct = header("content-type").unwrap_or_else(|| "binary/octet-stream".into());
            self.put(&key, &ct, header("content-disposition"), body);
            return MemoryResponse {
                status: 200,
                headers: Vec::new(),
                body: Bytes::new(),
            };
        }
        let Some(o) = self.get(&key) else {
            return MemoryResponse::error(404, "NoSuchKey", "The specified key does not exist.");
        };
        let mut out = vec![
            (
                "content-type".to_string(),
                get("response-content-type")
                    .map(str::to_string)
                    .unwrap_or(o.content_type),
            ),
            ("content-length".to_string(), o.body.len().to_string()),
            ("etag".to_string(), o.etag),
        ];
        if let Some(d) = get("response-content-disposition")
            .map(str::to_string)
            .or(o.content_disposition)
        {
            out.push(("content-disposition".to_string(), d));
        }
        MemoryResponse {
            status: 200,
            headers: out,
            body: o.body,
        }
    }
}

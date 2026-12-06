//! The object store: one bucket on an S3-compatible service, reached with
//! presigned requests (rusty-s3) over reqwest.

use std::time::Duration;

use axum::http::{header, StatusCode};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use rusty_s3::actions::{
    CreateBucket, DeleteObject, GetObject, HeadBucket, ListObjectsV2, ObjectIdentifier, PutObject,
    S3Action,
};
use rusty_s3::{Bucket, Credentials, UrlStyle};
use sandwich::Error;

/// Where the objects are stored.
#[derive(Clone)]
pub struct S3Config {
    pub endpoint: String,
    pub bucket: String,
    pub access_key: String,
    pub secret_key: String,
    pub region: String,
    /// The endpoint presigned URLs handed to clients name (a browser cannot
    /// reach an internal `http://rustfs:9000`); `None`: `endpoint`. The
    /// signature covers the host, so it must be the address clients use.
    pub public_endpoint: Option<String>,
}

impl std::fmt::Debug for S3Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Config")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("public_endpoint", &self.public_endpoint)
            .finish_non_exhaustive()
    }
}

impl S3Config {
    /// From `S3_ENDPOINT`, `S3_BUCKET`, `S3_ACCESS_KEY_ID`,
    /// `S3_SECRET_ACCESS_KEY`, `S3_REGION` (default `us-east-1`) and
    /// `S3_PUBLIC_ENDPOINT` (optional).
    pub fn from_env() -> Result<Self, Error> {
        let get = |k: &str| std::env::var(k).map_err(|_| Error::msg(format!("{k} is not set")));
        Ok(S3Config {
            endpoint: get("S3_ENDPOINT")?,
            bucket: get("S3_BUCKET")?,
            access_key: get("S3_ACCESS_KEY_ID")?,
            secret_key: get("S3_SECRET_ACCESS_KEY")?,
            region: std::env::var("S3_REGION").unwrap_or_else(|_| "us-east-1".into()),
            public_endpoint: std::env::var("S3_PUBLIC_ENDPOINT")
                .ok()
                .filter(|v| !v.is_empty()),
        })
    }
}

/// Overrides for a presigned `GET`: the response headers S3 answers with.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GetOptions {
    /// `Content-Disposition` (`attachment; filename="a.jpg"`).
    pub content_disposition: Option<String>,
    /// `Content-Type`.
    pub content_type: Option<String>,
}

/// What a presigned `PUT` requires the uploader to send: both are signed,
/// so a request with another value (or without it) is refused, and S3
/// stores them with the object.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PutOptions {
    pub content_type: Option<String>,
    pub content_disposition: Option<String>,
}

/// A presigned request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Presigned {
    pub url: String,
    /// `PUT` only: the headers the request must carry, as signed.
    pub headers: Vec<(String, String)>,
    /// When the URL stops working (unix seconds).
    pub expires_at: u64,
}

/// One listed object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectInfo {
    pub key: String,
    pub size: u64,
    /// As S3 reports it (RFC 3339).
    pub last_modified: Option<String>,
    pub etag: Option<String>,
}

/// An object's body as a stream of chunks, with what S3 said about it.
pub struct ObjectStream {
    pub content_type: Option<String>,
    pub content_length: Option<u64>,
    pub stream: BoxStream<'static, Result<Bytes, Error>>,
}

impl std::fmt::Debug for ObjectStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectStream")
            .field("content_type", &self.content_type)
            .field("content_length", &self.content_length)
            .finish_non_exhaustive()
    }
}

impl ObjectStream {
    /// Read the whole body (for small objects).
    pub async fn collect(mut self) -> Result<Vec<u8>, Error> {
        let mut out = Vec::new();
        while let Some(chunk) = self.stream.next().await {
            out.extend_from_slice(&chunk?);
        }
        Ok(out)
    }
}

pub use axum::body::Bytes;

/// How [`Store::presign_get_stable`] signs: against the start of the
/// current time bucket (`floor(now / bucket) * bucket`) rather than now, so
/// the same key and options give the **same URL** for the whole bucket and
/// a client polling a page (thumbnails) keeps hitting its cache. Each URL
/// lasts `expires` from the bucket's start, so it works for at least
/// `expires - bucket` after it is handed out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StableSigning {
    /// Default 15 minutes.
    pub bucket: Duration,
    /// Default 1 hour; more than `bucket`, at most 7 days.
    pub expires: Duration,
}

impl Default for StableSigning {
    fn default() -> Self {
        StableSigning {
            bucket: Duration::from_secs(15 * 60),
            expires: Duration::from_secs(3600),
        }
    }
}

impl StableSigning {
    pub fn new(bucket: Duration, expires: Duration) -> Result<Self, Error> {
        let s = StableSigning { bucket, expires };
        s.check()?;
        Ok(s)
    }

    fn check(&self) -> Result<(), Error> {
        expiry(self.expires)?;
        if self.bucket.as_secs() == 0 || self.bucket >= self.expires {
            return Err(Error::msg(
                "object store: a stable signing bucket is at least 1 second and shorter than the expiry",
            ));
        }
        Ok(())
    }

    /// The bucket's start for `now` (unix seconds).
    fn start(&self, now: u64) -> u64 {
        let b = self.bucket.as_secs();
        now - now % b
    }
}

/// A bucket on an S3-compatible store (presigned requests over reqwest).
#[derive(Clone)]
pub struct Store {
    bucket: Bucket,
    /// The bucket as clients reach it (presigned URLs).
    public: Bucket,
    credentials: Credentials,
    http: reqwest::Client,
    stable: StableSigning,
}

const SIGNED_FOR: Duration = Duration::from_secs(60);

/// S3 accepts presigned URLs valid for 1 s to 7 days.
pub const MAX_EXPIRY: Duration = Duration::from_secs(7 * 24 * 3600);

/// `DeleteObjects` takes at most 1000 keys.
const DELETE_BATCH: usize = 1000;

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or_default()
}

/// A header value must not carry line breaks or other control characters.
fn header_value(name: &str, v: &str) -> Result<(), Error> {
    if v.chars().any(|c| c.is_control()) {
        return Err(Error::msg(format!(
            "object store: the {name} has control characters"
        )));
    }
    Ok(())
}

fn expiry(expires_in: Duration) -> Result<Duration, Error> {
    if expires_in < Duration::from_secs(1) || expires_in > MAX_EXPIRY {
        return Err(Error::msg(
            "object store: a presigned URL lasts from 1 second to 7 days",
        ));
    }
    Ok(expires_in)
}

impl Store {
    pub fn new(c: &S3Config) -> Result<Self, Error> {
        let bucket_at = |endpoint: &str| -> Result<Bucket, Error> {
            let endpoint = endpoint.parse().map_err(Error::handler)?;
            Bucket::new(endpoint, UrlStyle::Path, c.bucket.clone(), c.region.clone())
                .map_err(Error::handler)
        };
        Ok(Store {
            bucket: bucket_at(&c.endpoint)?,
            public: bucket_at(c.public_endpoint.as_deref().unwrap_or(&c.endpoint))?,
            credentials: Credentials::new(c.access_key.clone(), c.secret_key.clone()),
            http: reqwest::Client::new(),
            stable: StableSigning::default(),
        })
    }

    /// How [`Store::presign_get_stable`] signs (default
    /// [`StableSigning::default`]: 15 minute buckets, 1 hour URLs).
    pub fn stable_signing(mut self, s: StableSigning) -> Result<Self, Error> {
        s.check()?;
        self.stable = s;
        Ok(self)
    }

    /// The current [`StableSigning`].
    pub fn stable(&self) -> StableSigning {
        self.stable
    }

    fn check(r: reqwest::Response, what: &str) -> Result<reqwest::Response, Error> {
        if r.status().is_success() {
            Ok(r)
        } else {
            Err(Error::msg(format!(
                "object store: {what} answered {}",
                r.status()
            )))
        }
    }

    /// Create the bucket unless it exists.
    pub async fn ensure_bucket(&self) -> Result<(), Error> {
        let head = HeadBucket::new(&self.bucket, Some(&self.credentials)).sign(SIGNED_FOR);
        let r = self.http.head(head).send().await.map_err(Error::handler)?;
        if r.status().is_success() {
            return Ok(());
        }
        let create = CreateBucket::new(&self.bucket, &self.credentials).sign(SIGNED_FOR);
        let r = self.http.put(create).send().await.map_err(Error::handler)?;
        Self::check(r, "create bucket").map(|_| ())
    }

    /// Store `body` at `key`.
    pub async fn put(&self, key: &str, content_type: &str, body: Vec<u8>) -> Result<(), Error> {
        let url = PutObject::new(&self.bucket, Some(&self.credentials), key).sign(SIGNED_FOR);
        let len = body.len();
        let r = self
            .http
            .put(url)
            .header(header::CONTENT_TYPE, content_type)
            // reqwest leaves it out for an empty body, and S3 needs it
            .header(header::CONTENT_LENGTH, len)
            .body(body)
            .send()
            .await
            .map_err(Error::handler)?;
        Self::check(r, "put").map(|_| ())
    }

    /// Remove the object at `key` (a missing one is not an error).
    pub async fn delete(&self, key: &str) -> Result<(), Error> {
        let url = DeleteObject::new(&self.bucket, Some(&self.credentials), key).sign(SIGNED_FOR);
        let r = self.http.delete(url).send().await.map_err(Error::handler)?;
        if r.status() == StatusCode::NOT_FOUND {
            return Ok(());
        }
        Self::check(r, "delete").map(|_| ())
    }

    /// The object at `key`, as a streaming response.
    pub async fn get(&self, key: &str) -> Result<reqwest::Response, Error> {
        let url = GetObject::new(&self.bucket, Some(&self.credentials), key).sign(SIGNED_FOR);
        let r = self.http.get(url).send().await.map_err(Error::handler)?;
        Self::check(r, "get")
    }

    /// The object at `key` as a byte stream (never buffered whole): for
    /// large objects, zips, workers. `Ok(None)` when there is no such
    /// object.
    pub async fn get_stream(&self, key: &str) -> Result<Option<ObjectStream>, Error> {
        let url = GetObject::new(&self.bucket, Some(&self.credentials), key).sign(SIGNED_FOR);
        let r = self.http.get(url).send().await.map_err(Error::handler)?;
        if r.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let r = Self::check(r, "get")?;
        let content_type = r
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        Ok(Some(ObjectStream {
            content_type,
            content_length: r.content_length(),
            stream: r.bytes_stream().map_err(Error::handler).boxed(),
        }))
    }

    /// A URL that reads `key` until `expires_in` passes (1 s to 7 days),
    /// answering with the overrides in `options`. Hand it only to callers
    /// allowed to read the object: anyone holding it can, until it expires.
    /// Each call signs a new URL; for URLs a page shows again and again
    /// (and a browser should cache), use [`Store::presign_get_stable`].
    pub fn presign_get(
        &self,
        key: &str,
        expires_in: Duration,
        options: &GetOptions,
    ) -> Result<Presigned, Error> {
        self.presign_get_at(key, expiry(expires_in)?, options, now_secs())
    }

    /// Like [`Store::presign_get`], but the same `key` and `options` give
    /// the same URL for the whole current time bucket
    /// ([`Store::stable_signing`]): it is signed at the bucket's start and
    /// lasts the stable expiry from there, so it stays valid for at least
    /// `expires - bucket` (45 minutes by default). Signing is a local HMAC;
    /// nothing is cached.
    pub fn presign_get_stable(&self, key: &str, options: &GetOptions) -> Result<Presigned, Error> {
        self.presign_get_stable_at(key, options, now_secs())
    }

    /// [`Store::presign_get_stable`] as if it were `now` (unix seconds).
    pub fn presign_get_stable_at(
        &self,
        key: &str,
        options: &GetOptions,
        now: u64,
    ) -> Result<Presigned, Error> {
        let start = self.stable.start(now);
        self.presign_get_at(key, self.stable.expires, options, start)
    }

    fn presign_get_at(
        &self,
        key: &str,
        expires_in: Duration,
        options: &GetOptions,
        at: u64,
    ) -> Result<Presigned, Error> {
        let mut action = GetObject::new(&self.public, Some(&self.credentials), key);
        if let Some(v) = &options.content_disposition {
            header_value("content disposition", v)?;
            action
                .query_mut()
                .insert("response-content-disposition", v.clone());
        }
        if let Some(v) = &options.content_type {
            header_value("content type", v)?;
            action
                .query_mut()
                .insert("response-content-type", v.clone());
        }
        let time = jiff::Timestamp::from_second(i64::try_from(at).map_err(Error::handler)?)
            .map_err(Error::handler)?;
        Ok(Presigned {
            url: action.sign_with_time(expires_in, &time).to_string(),
            headers: Vec::new(),
            expires_at: at + expires_in.as_secs(),
        })
    }

    /// A URL that stores one object at `key` until `expires_in` passes
    /// (1 s to 7 days). The request must carry [`Presigned::headers`]
    /// exactly (the content type and disposition are signed). Hand it only
    /// to callers allowed to write `key`.
    pub fn presign_put(
        &self,
        key: &str,
        expires_in: Duration,
        options: &PutOptions,
    ) -> Result<Presigned, Error> {
        let expires_in = expiry(expires_in)?;
        let mut action = PutObject::new(&self.public, Some(&self.credentials), key);
        let mut headers = Vec::new();
        if let Some(v) = &options.content_disposition {
            header_value("content disposition", v)?;
            action
                .headers_mut()
                .insert("content-disposition", v.clone());
            headers.push(("content-disposition".to_string(), v.clone()));
        }
        if let Some(v) = &options.content_type {
            header_value("content type", v)?;
            action.headers_mut().insert("content-type", v.clone());
            headers.push(("content-type".to_string(), v.clone()));
        }
        Ok(Presigned {
            url: action.sign(expires_in).to_string(),
            headers,
            expires_at: now_secs() + expires_in.as_secs(),
        })
    }

    /// Every object whose key starts with `prefix`, in key order (all pages).
    pub async fn list(&self, prefix: &str) -> Result<Vec<ObjectInfo>, Error> {
        let mut out = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut action = ListObjectsV2::new(&self.bucket, Some(&self.credentials));
            action.with_prefix(prefix);
            if let Some(t) = &token {
                action.with_continuation_token(t.clone());
            }
            let url = action.sign(SIGNED_FOR);
            let r = self.http.get(url).send().await.map_err(Error::handler)?;
            let text = Self::check(r, "list")?
                .text()
                .await
                .map_err(Error::handler)?;
            let page = ListObjectsV2::parse_response(&text).map_err(Error::handler)?;
            out.extend(page.contents.into_iter().map(|c| ObjectInfo {
                key: c.key,
                size: c.size.unwrap_or_default(),
                last_modified: c.last_modified,
                etag: c.etag,
            }));
            match page.next_continuation_token {
                Some(t) if !t.is_empty() => token = Some(t),
                _ => break,
            }
        }
        Ok(out)
    }

    /// Remove every object whose key starts with `prefix`; returns how many
    /// were removed. An empty prefix (the whole bucket) is refused.
    pub async fn delete_prefix(&self, prefix: &str) -> Result<usize, Error> {
        if prefix.is_empty() {
            return Err(Error::msg(
                "object store: refusing to delete with an empty prefix (the whole bucket)",
            ));
        }
        let keys: Vec<ObjectIdentifier> = self
            .list(prefix)
            .await?
            .into_iter()
            .map(|o| ObjectIdentifier::new(o.key))
            .collect();
        let mut removed = 0;
        for batch in keys.chunks(DELETE_BATCH) {
            let action = self
                .bucket
                .delete_objects(Some(&self.credentials), batch.iter());
            let url = action.sign(SIGNED_FOR);
            let (body, md5) = action.body_with_md5();
            let r = self
                .http
                .post(url)
                .header("content-md5", md5)
                .body(body)
                .send()
                .await
                .map_err(Error::handler)?;
            let text = Self::check(r, "delete objects")?
                .text()
                .await
                .map_err(Error::handler)?;
            let answer =
                rusty_s3::actions::DeleteObjectsResponse::parse(&text).map_err(Error::handler)?;
            if let Some(e) = answer.errors.first() {
                return Err(Error::msg(format!(
                    "object store: deleting `{}` failed: {}",
                    e.key, e.message
                )));
            }
            removed += batch.len();
        }
        Ok(removed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> Store {
        Store::new(&S3Config {
            endpoint: "http://s3.internal:9000".into(),
            bucket: "files".into(),
            access_key: "ak".into(),
            secret_key: "sk".into(),
            region: "us-east-1".into(),
            public_endpoint: Some("https://files.example".into()),
        })
        .unwrap()
    }

    #[test]
    fn stable_urls_hold_within_a_bucket_and_change_across_buckets() {
        let s = store();
        let o = GetOptions {
            content_type: Some("image/jpeg".into()),
            ..Default::default()
        };
        let t0 = 900 * 2_000_001; // a bucket's start
        let a = s.presign_get_stable_at("t/1.jpg", &o, t0).unwrap();
        let b = s.presign_get_stable_at("t/1.jpg", &o, t0 + 899).unwrap();
        assert_eq!(a, b, "the same URL for the whole bucket");
        assert_eq!(a.expires_at, t0 + 3600);
        assert!(a.url.starts_with("https://files.example/files/t/1.jpg?"));
        let next = s.presign_get_stable_at("t/1.jpg", &o, t0 + 900).unwrap();
        assert_ne!(a.url, next.url, "a new bucket, a new URL");
        assert_eq!(next.expires_at, t0 + 900 + 3600);
        // other keys and options sign differently
        assert_ne!(
            a.url,
            s.presign_get_stable_at("t/2.jpg", &o, t0).unwrap().url
        );
        assert_ne!(
            a.url,
            s.presign_get_stable_at("t/1.jpg", &GetOptions::default(), t0)
                .unwrap()
                .url
        );
        // valid for at least expires - bucket after it is handed out
        assert!(b.expires_at - (t0 + 899) > 2700);
        // plain presigning signs at the time it is asked
        let p = s
            .presign_get("t/1.jpg", Duration::from_secs(60), &o)
            .unwrap();
        assert!(p.expires_at >= now_secs() + 59);
    }

    #[test]
    fn stable_signing_is_configurable_and_checked() {
        let s = store()
            .stable_signing(
                StableSigning::new(Duration::from_secs(60), Duration::from_secs(300)).unwrap(),
            )
            .unwrap();
        let a = s
            .presign_get_stable_at("k", &GetOptions::default(), 120)
            .unwrap();
        let b = s
            .presign_get_stable_at("k", &GetOptions::default(), 179)
            .unwrap();
        assert_eq!(a, b);
        assert_eq!(a.expires_at, 420);
        assert!(StableSigning::new(Duration::from_secs(600), Duration::from_secs(600)).is_err());
        assert!(StableSigning::new(Duration::ZERO, Duration::from_secs(600)).is_err());
        assert!(StableSigning::new(Duration::from_secs(60), MAX_EXPIRY * 2).is_err());
    }
}

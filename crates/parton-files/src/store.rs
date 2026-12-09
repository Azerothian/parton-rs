//! The object store: one bucket on an S3-compatible service, reached with
//! presigned requests (rusty-s3) over reqwest; or, in tests, a map in
//! memory ([`Store::memory`]).

use std::sync::Arc;
use std::time::Duration;

use axum::http::{header, StatusCode};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use parton_clock::{Clock, SliceClock};
use rusty_s3::actions::{
    CreateBucket, DeleteObject, GetObject, HeadBucket, ListObjectsV2, ObjectIdentifier, PutObject,
    S3Action,
};
use rusty_s3::{Bucket, Credentials, UrlStyle};
use sandwich::Error;

use crate::memory::{Memory, MemoryResponse};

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
    /// How long requests to the store may wait ([`StoreTimeouts`]).
    pub timeouts: StoreTimeouts,
}

/// How long the store's requests may wait: none of them hangs on a store
/// that stopped answering.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoreTimeouts {
    /// Connecting (TCP and TLS). Default 10 s; `S3_CONNECT_TIMEOUT`.
    pub connect: Duration,
    /// Each read: the response's headers, then every chunk of its body,
    /// must arrive within this of the one before. An idle timeout, so a
    /// large download that keeps moving is never cut off ([`Store::get`],
    /// [`Store::get_stream`]). Default 30 s; `S3_READ_TIMEOUT`.
    pub read: Duration,
    /// The whole of a request whose body is not streamed back (put,
    /// delete, list, bucket checks): sending it included. Default 120 s;
    /// `S3_REQUEST_TIMEOUT`.
    pub request: Duration,
}

impl Default for StoreTimeouts {
    fn default() -> Self {
        StoreTimeouts {
            connect: Duration::from_secs(10),
            read: Duration::from_secs(30),
            request: Duration::from_secs(120),
        }
    }
}

impl StoreTimeouts {
    /// The defaults, overridden by `S3_CONNECT_TIMEOUT`, `S3_READ_TIMEOUT`
    /// and `S3_REQUEST_TIMEOUT` ([`parse_timeout`]: `30`, `30s`, `500ms`,
    /// `2m`). A bad value is refused.
    pub fn from_env() -> Result<Self, Error> {
        let mut t = StoreTimeouts::default();
        for (k, slot) in [
            ("S3_CONNECT_TIMEOUT", &mut t.connect),
            ("S3_READ_TIMEOUT", &mut t.read),
            ("S3_REQUEST_TIMEOUT", &mut t.request),
        ] {
            if let Some(v) = std::env::var(k).ok().filter(|v| !v.trim().is_empty()) {
                *slot = parse_timeout(&v).map_err(|e| Error::msg(format!("{k}: {e}")))?;
            }
        }
        Ok(t)
    }
}

/// A timeout in config: whole seconds (`30`), or a number with `ms`, `s` or
/// `m`. Zero is refused.
pub fn parse_timeout(s: &str) -> Result<Duration, String> {
    let t = s.trim();
    let bad = || format!("not a duration (`30`, `30s`, `500ms`, `2m`): `{s}`");
    let (n, unit) = match t.find(|c: char| !c.is_ascii_digit()) {
        Some(i) => (&t[..i], t[i..].trim()),
        None => (t, "s"),
    };
    let n: u64 = n.parse().map_err(|_| bad())?;
    let d = match unit {
        "ms" => Duration::from_millis(n),
        "s" => Duration::from_secs(n),
        "m" => Duration::from_secs(n.saturating_mul(60)),
        _ => return Err(bad()),
    };
    if d.is_zero() {
        return Err(bad());
    }
    Ok(d)
}

impl std::fmt::Debug for S3Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Config")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("public_endpoint", &self.public_endpoint)
            .field("timeouts", &self.timeouts)
            .finish_non_exhaustive()
    }
}

impl S3Config {
    /// From `S3_ENDPOINT`, `S3_BUCKET`, `S3_ACCESS_KEY_ID`,
    /// `S3_SECRET_ACCESS_KEY`, `S3_REGION` (default `us-east-1`),
    /// `S3_PUBLIC_ENDPOINT` (optional) and the timeouts
    /// ([`StoreTimeouts::from_env`]).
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
            timeouts: StoreTimeouts::from_env()?,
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

/// A bucket on an S3-compatible store (presigned requests over reqwest),
/// or an in-memory one for tests ([`Store::memory`]). Clones share the
/// bucket (and a memory store's objects).
#[derive(Clone)]
pub struct Store {
    /// Set for [`Store::memory`]: every operation goes to it, never to the
    /// network (the S3 fields then point at an address that never resolves).
    memory: Option<Arc<Memory>>,
    bucket: Bucket,
    /// The bucket as clients reach it (presigned URLs).
    public: Bucket,
    credentials: Credentials,
    http: reqwest::Client,
    stable: StableSigning,
    timeouts: StoreTimeouts,
    /// The time presigned URLs are signed at and (in memory) checked
    /// against. Requests the store itself sends are signed at the system
    /// time: the S3 service checks them against its own.
    clock: SliceClock,
}

const SIGNED_FOR: Duration = Duration::from_secs(60);

/// S3 accepts presigned URLs valid for 1 s to 7 days.
pub const MAX_EXPIRY: Duration = Duration::from_secs(7 * 24 * 3600);

/// The chunks a memory store's streamed get answers in.
const MEMORY_CHUNK: usize = 64 * 1024;

/// What S3 answers for a missing key.
fn missing_key() -> S3Error {
    S3Error {
        status: StatusCode::NOT_FOUND.as_u16(),
        code: Some("NoSuchKey".into()),
        message: Some("The specified key does not exist.".into()),
    }
}

/// `DeleteObjects` takes at most 1000 keys.
const DELETE_BATCH: usize = 1000;

pub(crate) fn now_secs() -> u64 {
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

/// What [`Store::probe_bucket`] found wrong.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BucketErrorKind {
    /// The request itself failed (no connection, a timeout): the store may
    /// still be starting.
    Unreachable,
    /// The bucket does not exist (`NoSuchBucket`).
    Missing,
    /// The credentials or the bucket's policy refused it (`401` / `403`).
    Denied,
    /// Any other answer (a `5xx`, say).
    Other,
}

impl BucketErrorKind {
    /// A configuration error ([`BucketErrorKind::Missing`],
    /// [`BucketErrorKind::Denied`]): waiting does not fix it.
    pub fn is_configuration(self) -> bool {
        matches!(self, BucketErrorKind::Missing | BucketErrorKind::Denied)
    }
}

/// [`Store::probe_bucket`]'s error: its kind and the message
/// [`Store::check_bucket`] gives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketError {
    pub kind: BucketErrorKind,
    pub message: String,
}

impl std::fmt::Display for BucketError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for BucketError {}

/// A failed answer from the store: its status and, when its body is S3's
/// XML error (`<Error><Code>NoSuchKey</Code><Message>…</Message>…`), the
/// code and message. A `404` is "no such object" only when its code is
/// `NoSuchKey` or it has none ([`S3Error::is_missing_object`]): a missing
/// bucket (`NoSuchBucket`) is a configuration error, never "missing".
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3Error {
    pub status: u16,
    pub code: Option<String>,
    pub message: Option<String>,
}

impl S3Error {
    /// Read `status` and an error `body` (anything that is not S3's XML
    /// error leaves the code and message out).
    pub fn parse(status: u16, body: &str) -> S3Error {
        let tag = |name: &str| -> Option<String> {
            let open = format!("<{name}>");
            let close = format!("</{name}>");
            let start = body.find(&open)? + open.len();
            let end = start + body[start..].find(&close)?;
            let v = xml_unescape(body[start..end].trim());
            (!v.is_empty()).then_some(v)
        };
        let (code, message) = if body.contains("<Error") {
            (tag("Code"), tag("Message"))
        } else {
            (None, None)
        };
        S3Error {
            status,
            code,
            message,
        }
    }

    /// No such object: a `404` whose code is `NoSuchKey`, or that has none.
    /// Any other code (`NoSuchBucket` above all) is not.
    pub fn is_missing_object(&self) -> bool {
        self.status == StatusCode::NOT_FOUND.as_u16()
            && matches!(self.code.as_deref(), None | Some("NoSuchKey"))
    }

    /// The bucket does not exist (`NoSuchBucket`).
    pub fn is_missing_bucket(&self) -> bool {
        self.code.as_deref() == Some("NoSuchBucket")
    }

    /// The credentials or the bucket's policy refused the request (`401`,
    /// `403`: `AccessDenied`, `InvalidAccessKeyId`,
    /// `SignatureDoesNotMatch`, …).
    pub fn is_denied(&self) -> bool {
        matches!(self.status, 401 | 403)
    }

    /// `<status> (<code>: <message>)`, as much as is known.
    fn detail(&self) -> String {
        let status = StatusCode::from_u16(self.status)
            .map(|s| s.to_string())
            .unwrap_or_else(|_| self.status.to_string());
        match (&self.code, &self.message) {
            (Some(c), Some(m)) => format!("{status} ({c}: {m})"),
            (Some(c), None) => format!("{status} ({c})"),
            _ => status,
        }
    }

    /// The error for `what` (`object store: get answered 404 Not Found
    /// (NoSuchBucket: …)`).
    pub fn error(&self, what: &str) -> Error {
        Error::msg(format!("object store: {what} answered {}", self.detail()))
    }
}

/// The five predefined XML entities.
fn xml_unescape(s: &str) -> String {
    s.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

impl Store {
    pub fn new(c: &S3Config) -> Result<Self, Error> {
        let bucket_at = |endpoint: &str| -> Result<Bucket, Error> {
            let endpoint = endpoint.parse().map_err(Error::handler)?;
            Bucket::new(endpoint, UrlStyle::Path, c.bucket.clone(), c.region.clone())
                .map_err(Error::handler)
        };
        Ok(Store {
            memory: None,
            bucket: bucket_at(&c.endpoint)?,
            public: bucket_at(c.public_endpoint.as_deref().unwrap_or(&c.endpoint))?,
            credentials: Credentials::new(c.access_key.clone(), c.secret_key.clone()),
            http: reqwest::Client::builder()
                .connect_timeout(c.timeouts.connect)
                .read_timeout(c.timeouts.read)
                .build()
                .map_err(Error::handler)?,
            stable: StableSigning::default(),
            timeouts: c.timeouts,
            clock: SliceClock::default(),
        })
    }

    /// An empty store in memory, for tests and local tools: no S3 service,
    /// nothing leaves the process. It does what `/file.api` and apps use
    /// (put, get and streamed get, list and delete by prefix, the bucket
    /// checks, which always pass) with S3's answers (a missing key reads as
    /// missing). Its presigned URLs (`memory://<store>/<key>?…`) are signed
    /// with an HMAC key of its own, so the same checks apply: an expired
    /// URL, another method, a tampered URL or signature, or a `PUT`
    /// without its signed headers is refused; resolve them with
    /// [`Store::resolve_presigned`] (no HTTP client can). Clones share the
    /// objects; each call makes a new, separate store.
    ///
    /// Only ever chosen by calling this (never from the environment), and
    /// it never replaces the tests against RustFS.
    pub fn memory() -> Store {
        let config = S3Config {
            endpoint: "http://memory.invalid".into(),
            bucket: "memory".into(),
            access_key: "memory".into(),
            secret_key: "memory".into(),
            region: "us-east-1".into(),
            public_endpoint: None,
            timeouts: StoreTimeouts::default(),
        };
        let mut store = Store::new(&config).expect("a static, valid configuration");
        store.memory = Some(Arc::new(Memory::new()));
        store
    }

    /// Whether this is an in-memory store ([`Store::memory`]).
    pub fn is_memory(&self) -> bool {
        self.memory.is_some()
    }

    /// Answer a request to a presigned URL of this in-memory store the way
    /// S3 would: `method` (`GET` or `PUT`), the `url` as handed out, the
    /// request's `headers` and, for a `PUT`, its `body`. A bad, tampered or
    /// expired URL is a `403` with S3's XML error; a missing object a
    /// `404` (`NoSuchKey`). An error when this is not a memory store.
    pub fn resolve_presigned(
        &self,
        method: &str,
        url: &str,
        headers: &[(String, String)],
        body: impl Into<Bytes>,
    ) -> Result<MemoryResponse, Error> {
        let m = self.memory.as_ref().ok_or_else(|| {
            Error::msg("object store: only an in-memory store resolves presigned URLs itself")
        })?;
        Ok(m.resolve(method, url, headers, body.into(), self.now_secs()))
    }

    /// The timeouts its requests run with.
    pub fn timeouts(&self) -> StoreTimeouts {
        self.timeouts
    }

    /// A request whose answer is read whole: bounded as a whole too.
    fn bounded(&self, r: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        r.timeout(self.timeouts.request)
    }

    /// Sign presigned URLs (and check a memory store's) at `clock`'s time
    /// instead of the app's (`FilesSlice` adopts `Jam::context(clock)` on
    /// `INITIALIZE`, and clones share that), else the system time. Set it
    /// before cloning: a clone made earlier keeps the clock it had.
    pub fn clock(mut self, clock: Clock) -> Self {
        self.clock = SliceClock::fixed(clock);
        self
    }

    /// Take the app's clock unless [`Store::clock`] set one.
    pub(crate) fn adopt_clock(&self, loaf: &sandwich::Loaf) {
        self.clock.adopt(loaf);
    }

    fn now_secs(&self) -> u64 {
        self.clock.get().unix_secs()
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

    /// A failed answer `r`, its body read (bounded by the request timeout).
    async fn failed(&self, r: reqwest::Response) -> S3Error {
        let status = r.status().as_u16();
        let body = tokio::time::timeout(self.timeouts.request, r.text())
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or_default();
        S3Error::parse(status, &body)
    }

    /// `r` when it succeeded, else the error for `what`, naming S3's code.
    async fn check(&self, r: reqwest::Response, what: &str) -> Result<reqwest::Response, Error> {
        if r.status().is_success() {
            Ok(r)
        } else {
            Err(self.failed(r).await.error(what))
        }
    }

    /// Whether the bucket exists and these credentials may use it (one
    /// listing of at most one key). For workers to call at startup, so a
    /// misconfigured store fails clearly instead of answering every read as
    /// a missing object. The error names the bucket, the endpoint and S3's
    /// code:
    ///
    /// - `object store: the bucket `<bucket>` does not exist at
    ///   <endpoint> (404 Not Found (NoSuchBucket: …)); create it, or fix
    ///   S3_BUCKET / S3_ENDPOINT`
    /// - `object store: the bucket `<bucket>` at <endpoint> refused these
    ///   credentials (403 Forbidden (InvalidAccessKeyId: …)); check
    ///   S3_ACCESS_KEY_ID / S3_SECRET_ACCESS_KEY and the bucket's policy`
    /// - `object store: checking the bucket `<bucket>` at <endpoint>
    ///   answered <status> (<code>: <message>)` for anything else;
    /// - `object store: cannot reach <endpoint> to check the bucket
    ///   `<bucket>`: <error>` when the request itself failed.
    pub async fn check_bucket(&self) -> Result<(), Error> {
        self.probe_bucket()
            .await
            .map_err(|e| Error::msg(e.to_string()))
    }

    /// [`Store::check_bucket`], with what went wrong as a
    /// [`BucketError::kind`]: a caller waiting for a store to come up
    /// retries [`BucketErrorKind::Unreachable`] / [`BucketErrorKind::Other`]
    /// and stops at once on [`BucketErrorKind::is_configuration`] (no wait
    /// fixes a missing bucket or refused credentials). Same messages.
    pub async fn probe_bucket(&self) -> Result<(), BucketError> {
        if self.memory.is_some() {
            return Ok(());
        }
        let (bucket, endpoint) = (self.bucket.name(), self.bucket.base_url());
        let mut action = ListObjectsV2::new(&self.bucket, Some(&self.credentials));
        action.with_max_keys(1);
        let r = self
            .bounded(self.http.get(action.sign(SIGNED_FOR)))
            .send()
            .await
            .map_err(|e| BucketError {
                kind: BucketErrorKind::Unreachable,
                message: format!(
                    "object store: cannot reach {endpoint} to check the bucket `{bucket}`: {e}"
                ),
            })?;
        if r.status().is_success() {
            return Ok(());
        }
        let e = self.failed(r).await;
        Err(if e.is_missing_bucket() {
            BucketError {
                kind: BucketErrorKind::Missing,
                message: format!(
                    "object store: the bucket `{bucket}` does not exist at {endpoint} ({}); \
                     create it, or fix S3_BUCKET / S3_ENDPOINT",
                    e.detail()
                ),
            }
        } else if e.is_denied() {
            BucketError {
                kind: BucketErrorKind::Denied,
                message: format!(
                    "object store: the bucket `{bucket}` at {endpoint} refused these credentials ({}); \
                     check S3_ACCESS_KEY_ID / S3_SECRET_ACCESS_KEY and the bucket's policy",
                    e.detail()
                ),
            }
        } else {
            BucketError {
                kind: BucketErrorKind::Other,
                message: format!(
                    "object store: checking the bucket `{bucket}` at {endpoint} answered {}",
                    e.detail()
                ),
            }
        })
    }

    /// Create the bucket unless it exists.
    pub async fn ensure_bucket(&self) -> Result<(), Error> {
        if self.memory.is_some() {
            return Ok(());
        }
        let head = HeadBucket::new(&self.bucket, Some(&self.credentials)).sign(SIGNED_FOR);
        let r = self
            .bounded(self.http.head(head))
            .send()
            .await
            .map_err(Error::handler)?;
        if r.status().is_success() {
            return Ok(());
        }
        let create = CreateBucket::new(&self.bucket, &self.credentials).sign(SIGNED_FOR);
        let r = self
            .bounded(self.http.put(create))
            .send()
            .await
            .map_err(Error::handler)?;
        self.check(r, "create bucket").await.map(|_| ())
    }

    /// Store `body` at `key`.
    pub async fn put(&self, key: &str, content_type: &str, body: Vec<u8>) -> Result<(), Error> {
        if let Some(m) = &self.memory {
            m.put(key, content_type, None, body.into());
            return Ok(());
        }
        let url = PutObject::new(&self.bucket, Some(&self.credentials), key).sign(SIGNED_FOR);
        let len = body.len();
        let r = self
            .bounded(self.http.put(url))
            .header(header::CONTENT_TYPE, content_type)
            // reqwest leaves it out for an empty body, and S3 needs it
            .header(header::CONTENT_LENGTH, len)
            .body(body)
            .send()
            .await
            .map_err(Error::handler)?;
        self.check(r, "put").await.map(|_| ())
    }

    /// Remove the object at `key` (a missing one is not an error; a
    /// missing bucket is, see [`S3Error::is_missing_object`]).
    pub async fn delete(&self, key: &str) -> Result<(), Error> {
        if let Some(m) = &self.memory {
            m.delete(key);
            return Ok(());
        }
        let url = DeleteObject::new(&self.bucket, Some(&self.credentials), key).sign(SIGNED_FOR);
        let r = self
            .bounded(self.http.delete(url))
            .send()
            .await
            .map_err(Error::handler)?;
        if r.status().is_success() {
            return Ok(());
        }
        match self.failed(r).await {
            e if e.is_missing_object() => Ok(()),
            e => Err(e.error("delete")),
        }
    }

    /// The object at `key`, as a streaming response. Any failure is an
    /// error naming S3's code (a missing object included: see
    /// [`Store::get_stream`] to tell it apart).
    pub async fn get(&self, key: &str) -> Result<reqwest::Response, Error> {
        if let Some(m) = &self.memory {
            let Some(o) = m.get(key) else {
                return Err(missing_key().error("get"));
            };
            let r = axum::http::Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, o.content_type)
                .header(header::CONTENT_LENGTH, o.body.len())
                .body(reqwest::Body::from(o.body))
                .map_err(Error::handler)?;
            return Ok(reqwest::Response::from(r));
        }
        let url = GetObject::new(&self.bucket, Some(&self.credentials), key).sign(SIGNED_FOR);
        let r = self.http.get(url).send().await.map_err(Error::handler)?;
        self.check(r, "get").await
    }

    /// The object at `key` as a byte stream (never buffered whole): for
    /// large objects, zips, workers. `Ok(None)` when there is no such
    /// object (`404` with `NoSuchKey`, or no code); a missing bucket
    /// (`NoSuchBucket`), refused credentials (`403`, `AccessDenied`) and
    /// any other failure are errors naming S3's code: a configuration
    /// error to fix (or retry), never "missing" ([`Store::check_bucket`]
    /// checks the bucket at startup).
    pub async fn get_stream(&self, key: &str) -> Result<Option<ObjectStream>, Error> {
        if let Some(m) = &self.memory {
            return Ok(m.get(key).map(|o| {
                let len = o.body.len();
                // in chunks, like a body read off the network
                let chunks: Vec<Result<Bytes, Error>> = (0..len)
                    .step_by(MEMORY_CHUNK)
                    .map(|i| Ok(o.body.slice(i..(i + MEMORY_CHUNK).min(len))))
                    .collect();
                ObjectStream {
                    content_type: Some(o.content_type),
                    content_length: Some(len as u64),
                    stream: futures::stream::iter(chunks).boxed(),
                }
            }));
        }
        let url = GetObject::new(&self.bucket, Some(&self.credentials), key).sign(SIGNED_FOR);
        let r = self.http.get(url).send().await.map_err(Error::handler)?;
        if !r.status().is_success() {
            return match self.failed(r).await {
                e if e.is_missing_object() => Ok(None),
                e => Err(e.error("get")),
            };
        }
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
        self.presign_get_at(key, expiry(expires_in)?, options, self.now_secs())
    }

    /// Like [`Store::presign_get`], but the same `key` and `options` give
    /// the same URL for the whole current time bucket
    /// ([`Store::stable_signing`]): it is signed at the bucket's start and
    /// lasts the stable expiry from there, so it stays valid for at least
    /// `expires - bucket` (45 minutes by default). Signing is a local HMAC;
    /// nothing is cached.
    pub fn presign_get_stable(&self, key: &str, options: &GetOptions) -> Result<Presigned, Error> {
        self.presign_get_stable_at(key, options, self.now_secs())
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
        if let Some(m) = &self.memory {
            let mut query = Vec::new();
            if let Some(v) = &options.content_disposition {
                header_value("content disposition", v)?;
                query.push(("response-content-disposition", v.as_str()));
            }
            if let Some(v) = &options.content_type {
                header_value("content type", v)?;
                query.push(("response-content-type", v.as_str()));
            }
            let expires_at = at + expires_in.as_secs();
            return Ok(Presigned {
                url: m.presign("GET", key, expires_at, &query, &[]),
                headers: Vec::new(),
                expires_at,
            });
        }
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
        let at = self.now_secs();
        if let Some(m) = &self.memory {
            let mut headers = Vec::new();
            if let Some(v) = &options.content_disposition {
                header_value("content disposition", v)?;
                headers.push(("content-disposition".to_string(), v.clone()));
            }
            if let Some(v) = &options.content_type {
                header_value("content type", v)?;
                headers.push(("content-type".to_string(), v.clone()));
            }
            let expires_at = at + expires_in.as_secs();
            return Ok(Presigned {
                url: m.presign("PUT", key, expires_at, &[], &headers),
                headers,
                expires_at,
            });
        }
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
        let time = jiff::Timestamp::from_second(i64::try_from(at).map_err(Error::handler)?)
            .map_err(Error::handler)?;
        Ok(Presigned {
            url: action.sign_with_time(expires_in, &time).to_string(),
            headers,
            expires_at: at + expires_in.as_secs(),
        })
    }

    /// Every object whose key starts with `prefix`, in key order (all pages).
    pub async fn list(&self, prefix: &str) -> Result<Vec<ObjectInfo>, Error> {
        if let Some(m) = &self.memory {
            return Ok(m.list(prefix));
        }
        let mut out = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut action = ListObjectsV2::new(&self.bucket, Some(&self.credentials));
            action.with_prefix(prefix);
            if let Some(t) = &token {
                action.with_continuation_token(t.clone());
            }
            let url = action.sign(SIGNED_FOR);
            let r = self
                .bounded(self.http.get(url))
                .send()
                .await
                .map_err(Error::handler)?;
            let text = self
                .check(r, "list")
                .await?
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
        if let Some(m) = &self.memory {
            return Ok(m.delete_prefix(prefix));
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
                .bounded(self.http.post(url))
                .header("content-md5", md5)
                .body(body)
                .send()
                .await
                .map_err(Error::handler)?;
            let text = self
                .check(r, "delete objects")
                .await?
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
            timeouts: StoreTimeouts::default(),
        })
        .unwrap()
    }

    /// A store at a server that takes connections and then answers with
    /// `reply` (if anything) and never another byte.
    async fn stalled(reply: &'static [u8], read: Duration) -> Store {
        use tokio::io::AsyncWriteExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((mut sock, _)) = listener.accept().await {
                let _ = sock.write_all(reply).await;
                // keep it open, silent
                held.push(sock);
            }
        });
        Store::new(&S3Config {
            endpoint: format!("http://{addr}"),
            bucket: "files".into(),
            access_key: "ak".into(),
            secret_key: "sk".into(),
            region: "us-east-1".into(),
            public_endpoint: None,
            timeouts: StoreTimeouts {
                connect: Duration::from_secs(1),
                read,
                request: Duration::from_secs(2),
            },
        })
        .unwrap()
    }

    /// A store that never answers fails within the bounds, never hangs: a
    /// read waits at most `read` for headers or the next chunk (a download
    /// stalled half-way included), a whole request at most `request`.
    #[tokio::test]
    async fn a_store_that_never_answers_fails_within_the_bounds() {
        let within = |t0: std::time::Instant, d: u64| {
            let took = t0.elapsed();
            assert!(took < Duration::from_secs(d), "took {took:?}");
        };
        let s = stalled(b"", Duration::from_secs(1)).await;
        let t0 = std::time::Instant::now();
        assert!(s.get_stream("a").await.is_err());
        within(t0, 4);
        let t0 = std::time::Instant::now();
        assert!(s.get("a").await.is_err());
        within(t0, 4);
        let t0 = std::time::Instant::now();
        assert!(s.put("a", "text/plain", b"x".to_vec()).await.is_err());
        within(t0, 4);
        let t0 = std::time::Instant::now();
        assert!(s.delete("a").await.is_err());
        within(t0, 4);
        let t0 = std::time::Instant::now();
        assert!(s.list("a").await.is_err());
        within(t0, 4);
        let t0 = std::time::Instant::now();
        assert!(s.ensure_bucket().await.is_err());
        within(t0, 4);
        // headers and part of the body, then nothing: the stream fails at
        // the next chunk's timeout, not after a total
        let s = stalled(
            b"HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\ncontent-length: 100\r\n\r\nhalf",
            Duration::from_secs(1),
        )
        .await;
        let t0 = std::time::Instant::now();
        let o = s.get_stream("a").await.unwrap().expect("found");
        assert!(o.collect().await.is_err(), "the stalled body fails");
        within(t0, 4);
        assert!(parse_timeout("0").is_err() && parse_timeout("x").is_err());
        assert_eq!(parse_timeout("500ms"), Ok(Duration::from_millis(500)));
        assert_eq!(parse_timeout("2m"), Ok(Duration::from_secs(120)));
    }

    #[test]
    fn s3_error_bodies_tell_a_missing_object_from_a_missing_bucket() {
        let body = |code: &str| {
            format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code>\
                 <Message>it &amp; that</Message><Key>a</Key><BucketName>files</BucketName>\
                 <RequestId>1</RequestId></Error>"
            )
        };
        let key = S3Error::parse(404, &body("NoSuchKey"));
        assert_eq!(key.code.as_deref(), Some("NoSuchKey"));
        assert_eq!(key.message.as_deref(), Some("it & that"));
        assert!(key.is_missing_object() && !key.is_missing_bucket());
        let bucket = S3Error::parse(404, &body("NoSuchBucket"));
        assert!(!bucket.is_missing_object() && bucket.is_missing_bucket());
        let msg = bucket.error("get").to_string();
        assert!(
            msg.contains("404 Not Found") && msg.contains("NoSuchBucket"),
            "{msg}"
        );
        // a 404 with no S3 code (a HEAD, a proxy's page): no such object
        assert!(S3Error::parse(404, "").is_missing_object());
        assert!(S3Error::parse(404, "<html>not found</html>").is_missing_object());
        // any other code on a 404 is not "missing"
        assert!(!S3Error::parse(404, &body("NoSuchUpload")).is_missing_object());
        // refused
        for (status, code) in [
            (403, "AccessDenied"),
            (403, "InvalidAccessKeyId"),
            (403, "SignatureDoesNotMatch"),
        ] {
            let e = S3Error::parse(status, &body(code));
            assert!(e.is_denied() && !e.is_missing_object(), "{e:?}");
            assert!(e.error("get").to_string().contains(code));
        }
        let plain = S3Error::parse(500, "oops");
        assert_eq!(plain.code, None);
        assert_eq!(
            plain.error("put").to_string(),
            "object store: put answered 500 Internal Server Error"
        );
    }

    /// A store at a server answering every request with `reply`.
    async fn answering(reply: String) -> Store {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let reply = reply.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let _ = sock.read(&mut buf).await;
                    let _ = sock.write_all(reply.as_bytes()).await;
                });
            }
        });
        Store::new(&S3Config {
            endpoint: format!("http://{addr}"),
            bucket: "files".into(),
            access_key: "ak".into(),
            secret_key: "sk".into(),
            region: "us-east-1".into(),
            public_endpoint: None,
            timeouts: StoreTimeouts::default(),
        })
        .unwrap()
    }

    fn reply(status: &str, code: &str) -> String {
        let body = format!("<Error><Code>{code}</Code><Message>m</Message></Error>");
        format!(
            "HTTP/1.1 {status}\r\ncontent-type: application/xml\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    #[tokio::test]
    async fn only_a_missing_key_reads_as_missing() {
        let s = answering(reply("404 Not Found", "NoSuchKey")).await;
        assert!(s.get_stream("a").await.unwrap().is_none());
        s.delete("a").await.unwrap();
        let s = answering(reply("404 Not Found", "NoSuchBucket")).await;
        let Err(e) = s.get_stream("a").await else {
            panic!("a missing bucket is an error");
        };
        assert!(e.to_string().contains("NoSuchBucket"), "{e}");
        assert!(s.delete("a").await.is_err());
        let e = s.check_bucket().await.unwrap_err().to_string();
        assert!(
            e.contains("bucket `files` does not exist") && e.contains("NoSuchBucket"),
            "{e}"
        );
        let k = s.probe_bucket().await.unwrap_err().kind;
        assert_eq!(k, BucketErrorKind::Missing);
        assert!(k.is_configuration());
        let s = answering(reply("403 Forbidden", "AccessDenied")).await;
        let Err(e) = s.get_stream("a").await else {
            panic!("refused is an error");
        };
        assert!(e.to_string().contains("AccessDenied"), "{e}");
        let e = s.check_bucket().await.unwrap_err().to_string();
        assert!(
            e.contains("refused these credentials") && e.contains("AccessDenied"),
            "{e}"
        );
        let k = s.probe_bucket().await.unwrap_err().kind;
        assert_eq!(k, BucketErrorKind::Denied);
        assert!(k.is_configuration());
        let s = answering(reply("503 Service Unavailable", "SlowDown")).await;
        let k = s.probe_bucket().await.unwrap_err().kind;
        assert_eq!(k, BucketErrorKind::Other);
        assert!(!k.is_configuration());
        // nothing listening: unreachable, not a configuration error
        let gone = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let c = S3Config {
            endpoint: format!("http://127.0.0.1:{gone}"),
            bucket: "files".into(),
            access_key: "ak".into(),
            secret_key: "sk".into(),
            region: "us-east-1".into(),
            public_endpoint: None,
            timeouts: StoreTimeouts::default(),
        };
        let k = Store::new(&c)
            .unwrap()
            .probe_bucket()
            .await
            .unwrap_err()
            .kind;
        assert_eq!(k, BucketErrorKind::Unreachable);
        assert!(!k.is_configuration());
        let s = answering(
            "HTTP/1.1 200 OK\r\ncontent-type: application/xml\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                .to_string(),
        )
        .await;
        s.check_bucket().await.unwrap();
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

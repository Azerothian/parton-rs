//! [`FilesConfig`]: the files slice's settings, a sandwich config section
//! read through the jam (`Jam::with_env`, `Jam::configure`). A variable that
//! is unset, empty or only whitespace is unset; a bad value fails the slice
//! at load, naming the variable (never the secret key).

use std::net::IpAddr;
use std::time::Duration;

use sandwich::config::{
    Env, EnvValue, FieldInfo, FieldValue, FromEnv, Secret, SectionError, ValueKind,
};
use sandwich::Error;

use crate::store::{parse_timeout, S3Config, StoreTimeouts};

/// `PARTON_S3_ENDPOINT` (alias `S3_ENDPOINT`).
pub const S3_ENDPOINT_VAR: &str = "PARTON_S3_ENDPOINT";
/// `PARTON_S3_PUBLIC_ENDPOINT` (alias `S3_PUBLIC_ENDPOINT`).
pub const S3_PUBLIC_ENDPOINT_VAR: &str = "PARTON_S3_PUBLIC_ENDPOINT";
/// `PARTON_S3_BUCKET` (alias `S3_BUCKET`).
pub const S3_BUCKET_VAR: &str = "PARTON_S3_BUCKET";
/// `PARTON_S3_REGION` (alias `S3_REGION`).
pub const S3_REGION_VAR: &str = "PARTON_S3_REGION";
/// `PARTON_S3_ACCESS_KEY_ID` (alias `S3_ACCESS_KEY_ID`).
pub const S3_ACCESS_KEY_ID_VAR: &str = "PARTON_S3_ACCESS_KEY_ID";
/// `PARTON_S3_SECRET_ACCESS_KEY` (alias `S3_SECRET_ACCESS_KEY`).
pub const S3_SECRET_ACCESS_KEY_VAR: &str = "PARTON_S3_SECRET_ACCESS_KEY";
/// `PARTON_S3_CONNECT_TIMEOUT` (alias `S3_CONNECT_TIMEOUT`).
pub const S3_CONNECT_TIMEOUT_VAR: &str = "PARTON_S3_CONNECT_TIMEOUT";
/// `PARTON_S3_READ_TIMEOUT` (alias `S3_READ_TIMEOUT`).
pub const S3_READ_TIMEOUT_VAR: &str = "PARTON_S3_READ_TIMEOUT";
/// `PARTON_S3_REQUEST_TIMEOUT` (alias `S3_REQUEST_TIMEOUT`).
pub const S3_REQUEST_TIMEOUT_VAR: &str = "PARTON_S3_REQUEST_TIMEOUT";

/// The region when none is set.
pub const DEFAULT_REGION: &str = "us-east-1";

const ENDPOINT: &[&str] = &[S3_ENDPOINT_VAR, "S3_ENDPOINT"];
const PUBLIC_ENDPOINT: &[&str] = &[S3_PUBLIC_ENDPOINT_VAR, "S3_PUBLIC_ENDPOINT"];
const BUCKET: &[&str] = &[S3_BUCKET_VAR, "S3_BUCKET"];
const REGION: &[&str] = &[S3_REGION_VAR, "S3_REGION"];
const ACCESS_KEY: &[&str] = &[S3_ACCESS_KEY_ID_VAR, "S3_ACCESS_KEY_ID"];
const SECRET_KEY: &[&str] = &[S3_SECRET_ACCESS_KEY_VAR, "S3_SECRET_ACCESS_KEY"];
const CONNECT: &[&str] = &[S3_CONNECT_TIMEOUT_VAR, "S3_CONNECT_TIMEOUT"];
const READ: &[&str] = &[S3_READ_TIMEOUT_VAR, "S3_READ_TIMEOUT"];
const REQUEST: &[&str] = &[S3_REQUEST_TIMEOUT_VAR, "S3_REQUEST_TIMEOUT"];

/// A store timeout ([`parse_timeout`]: `30`, `30s`, `500ms`, `2m`; above
/// zero).
struct Timeout(Duration);

impl EnvValue for Timeout {
    fn parse_env(s: &str) -> Result<Self, String> {
        parse_timeout(s).map(Timeout)
    }
}

/// The first of `names` set to something other than whitespace (layer
/// order, then canonical before alias), parsed.
fn read<T: EnvValue>(env: &Env, names: &[&str]) -> Result<Option<T>, SectionError> {
    let mut rest = names.to_vec();
    while let Some((name, raw)) = env.get_any(&rest) {
        if !raw.trim().is_empty() {
            return sandwich::config::parse(FilesConfig::NAME, name, &raw).map(Some);
        }
        rest.retain(|n| *n != name);
    }
    Ok(None)
}

/// A URL that is plain `http://` to a host off this machine (not
/// `localhost`, `127.0.0.0/8` or `::1`).
pub(crate) fn is_plain_http_off_machine(endpoint: &str) -> bool {
    let Ok(url) = url::Url::parse(endpoint.trim()) else {
        return false;
    };
    if url.scheme() != "http" {
        return false;
    }
    match url.host() {
        Some(url::Host::Domain(d)) => !d.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(ip)) => !IpAddr::V4(ip).is_loopback(),
        Some(url::Host::Ipv6(ip)) => !IpAddr::V6(ip).is_loopback(),
        None => false,
    }
}

/// The files slice's settings. Every field is optional:
/// [`FilesSlice::new`](crate::FilesSlice::new) takes its [`S3Config`] in
/// code and never reads them; [`FilesSlice::from_env`](crate::FilesSlice::from_env)
/// and [`S3Config::from_env`] do (endpoint, bucket and both keys required).
///
/// The slice does not declare it: only `from_env` reads it, on `LOAD`, where
/// a bad value fails the load; `new(..)`, `with_store` and `memory()` never
/// read or validate it.
///
/// | Variable | Alias | Field |
/// |---|---|---|
/// | `PARTON_S3_ENDPOINT` | `S3_ENDPOINT` | `endpoint` |
/// | `PARTON_S3_PUBLIC_ENDPOINT` | `S3_PUBLIC_ENDPOINT` | `public_endpoint` |
/// | `PARTON_S3_BUCKET` | `S3_BUCKET` | `bucket` |
/// | `PARTON_S3_REGION` | `S3_REGION` | `region` (default `us-east-1`) |
/// | `PARTON_S3_ACCESS_KEY_ID` | `S3_ACCESS_KEY_ID` | `access_key_id` |
/// | `PARTON_S3_SECRET_ACCESS_KEY` | `S3_SECRET_ACCESS_KEY` | `secret_access_key` (`Secret`) |
/// | `PARTON_S3_CONNECT_TIMEOUT` | `S3_CONNECT_TIMEOUT` | `connect_timeout` (default 10 s) |
/// | `PARTON_S3_READ_TIMEOUT` | `S3_READ_TIMEOUT` | `read_timeout` (default 30 s) |
/// | `PARTON_S3_REQUEST_TIMEOUT` | `S3_REQUEST_TIMEOUT` | `request_timeout` (default 120 s) |
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FilesConfig {
    pub endpoint: Option<String>,
    pub public_endpoint: Option<String>,
    pub bucket: Option<String>,
    pub region: Option<String>,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<Secret<String>>,
    pub connect_timeout: Option<Duration>,
    pub read_timeout: Option<Duration>,
    pub request_timeout: Option<Duration>,
}

impl FilesConfig {
    /// The section's name in errors.
    pub const NAME: &'static str = "files";

    /// The timeouts: the defaults, overridden by those set.
    pub fn timeouts(&self) -> StoreTimeouts {
        let d = StoreTimeouts::default();
        StoreTimeouts {
            connect: self.connect_timeout.unwrap_or(d.connect),
            read: self.read_timeout.unwrap_or(d.read),
            request: self.request_timeout.unwrap_or(d.request),
        }
    }

    /// The store these settings name: an error naming the first required
    /// variable that is unset (`PARTON_S3_ENDPOINT is not set`).
    pub fn s3(&self) -> Result<S3Config, Error> {
        fn need<T: Clone>(v: &Option<T>, var: &str) -> Result<T, Error> {
            v.clone()
                .ok_or_else(|| Error::msg(format!("{var} is not set")))
        }
        Ok(S3Config {
            endpoint: need(&self.endpoint, S3_ENDPOINT_VAR)?,
            bucket: need(&self.bucket, S3_BUCKET_VAR)?,
            access_key: need(&self.access_key_id, S3_ACCESS_KEY_ID_VAR)?,
            secret_key: need(&self.secret_access_key, S3_SECRET_ACCESS_KEY_VAR)?.into_inner(),
            region: self.region.clone().unwrap_or_else(|| DEFAULT_REGION.into()),
            public_endpoint: self.public_endpoint.clone(),
            timeouts: self.timeouts(),
        })
    }
}

const FIELDS: &[FieldInfo] = &[
    FieldInfo::new(FilesConfig::NAME, "endpoint", S3_ENDPOINT_VAR)
        .with_aliases(&["S3_ENDPOINT"])
        .with_kind(ValueKind::Text)
        .with_doc("The S3 endpoint (`https://s3.example.com`); plain http to a non-local host is refused in production."),
    FieldInfo::new(FilesConfig::NAME, "public_endpoint", S3_PUBLIC_ENDPOINT_VAR)
        .with_aliases(&["S3_PUBLIC_ENDPOINT"])
        .with_kind(ValueKind::Text)
        .with_doc("The endpoint presigned URLs name, when clients reach the store elsewhere."),
    FieldInfo::new(FilesConfig::NAME, "bucket", S3_BUCKET_VAR)
        .with_aliases(&["S3_BUCKET"])
        .with_kind(ValueKind::Text)
        .with_doc("The bucket."),
    FieldInfo::new(FilesConfig::NAME, "region", S3_REGION_VAR)
        .with_aliases(&["S3_REGION"])
        .with_default(DEFAULT_REGION)
        .with_kind(ValueKind::Text)
        .with_doc("The region."),
    FieldInfo::new(FilesConfig::NAME, "access_key_id", S3_ACCESS_KEY_ID_VAR)
        .with_aliases(&["S3_ACCESS_KEY_ID"])
        .with_kind(ValueKind::Text)
        .with_doc("The access key id."),
    FieldInfo::new(FilesConfig::NAME, "secret_access_key", S3_SECRET_ACCESS_KEY_VAR)
        .with_aliases(&["S3_SECRET_ACCESS_KEY"])
        .with_kind(ValueKind::Text)
        .with_secret(true)
        .with_doc("The secret access key."),
    FieldInfo::new(FilesConfig::NAME, "connect_timeout", S3_CONNECT_TIMEOUT_VAR)
        .with_aliases(&["S3_CONNECT_TIMEOUT"])
        .with_default("10s")
        .with_kind(ValueKind::Time)
        .with_doc("Connecting to the store (`30`, `30s`, `500ms`, `2m`)."),
    FieldInfo::new(FilesConfig::NAME, "read_timeout", S3_READ_TIMEOUT_VAR)
        .with_aliases(&["S3_READ_TIMEOUT"])
        .with_default("30s")
        .with_kind(ValueKind::Time)
        .with_doc("Each read of a response (an idle timeout)."),
    FieldInfo::new(FilesConfig::NAME, "request_timeout", S3_REQUEST_TIMEOUT_VAR)
        .with_aliases(&["S3_REQUEST_TIMEOUT"])
        .with_default("120s")
        .with_kind(ValueKind::Time)
        .with_doc("The whole of a request whose body is not streamed back."),
];

fn show(d: Option<Duration>) -> FieldValue {
    FieldValue::shown(d.map(sandwich::config::format_duration))
}

impl FromEnv for FilesConfig {
    fn section_name() -> &'static str {
        Self::NAME
    }

    fn from_env(env: &Env) -> Result<Self, SectionError> {
        let mut c = FilesConfig::default();
        c.apply_env(env)?;
        Ok(c)
    }

    fn apply_env(&mut self, env: &Env) -> Result<(), SectionError> {
        if let Some(v) = read(env, ENDPOINT)? {
            self.endpoint = Some(v);
        }
        if let Some(v) = read(env, PUBLIC_ENDPOINT)? {
            self.public_endpoint = Some(v);
        }
        if let Some(v) = read(env, BUCKET)? {
            self.bucket = Some(v);
        }
        if let Some(v) = read(env, REGION)? {
            self.region = Some(v);
        }
        if let Some(v) = read(env, ACCESS_KEY)? {
            self.access_key_id = Some(v);
        }
        if let Some(v) = read(env, SECRET_KEY)? {
            self.secret_access_key = Some(v);
        }
        if let Some(Timeout(v)) = read(env, CONNECT)? {
            self.connect_timeout = Some(v);
        }
        if let Some(Timeout(v)) = read(env, READ)? {
            self.read_timeout = Some(v);
        }
        if let Some(Timeout(v)) = read(env, REQUEST)? {
            self.request_timeout = Some(v);
        }
        Ok(())
    }

    fn fields() -> &'static [FieldInfo] {
        FIELDS
    }

    fn field_values(&self) -> Vec<FieldValue> {
        vec![
            FieldValue::shown(self.endpoint.clone()),
            FieldValue::shown(self.public_endpoint.clone()),
            FieldValue::shown(self.bucket.clone()),
            FieldValue::shown(self.region.clone()),
            FieldValue::shown(self.access_key_id.clone()),
            FieldValue::secret(self.secret_access_key.as_ref().map(|s| s.expose().clone())),
            show(self.connect_timeout),
            show(self.read_timeout),
            show(self.request_timeout),
        ]
    }

    fn check(env: &Env) -> Vec<SectionError> {
        let mut errors = Vec::new();
        let mut push = |r: Result<(), SectionError>| {
            if let Err(e) = r {
                errors.push(e);
            }
        };
        for names in [ENDPOINT, PUBLIC_ENDPOINT, BUCKET, REGION, ACCESS_KEY] {
            push(read::<String>(env, names).map(drop));
        }
        push(read::<Secret<String>>(env, SECRET_KEY).map(drop));
        for names in [CONNECT, READ, REQUEST] {
            push(read::<Timeout>(env, names).map(drop));
        }
        errors
    }
}

#[cfg(test)]
mod tests {
    use super::is_plain_http_off_machine;

    #[test]
    fn plain_http_off_the_machine() {
        for u in [
            "http://rustfs:9000",
            "http://s3.example.com",
            "http://10.0.0.5:9000",
        ] {
            assert!(is_plain_http_off_machine(u), "{u}");
        }
        for u in [
            "https://s3.example.com",
            "http://localhost:9000",
            "http://127.0.0.1:9000",
            "http://[::1]:9000",
            "not a url",
        ] {
            assert!(!is_plain_http_off_machine(u), "{u}");
        }
    }
}

//! Signed caller contexts.
//!
//! A workflow's input, and so every activity request, is data anyone who can
//! start a workflow on the namespace can write. So the context parton puts in
//! a request is signed (HMAC-SHA256 over its canonical JSON) and says only
//! *who* is calling: the user's id, the host (which picks the site) and
//! whether it is the system. The worker verifies it and rebuilds the rest
//! (role, site, site role) from parton's own data, so a role claimed in the
//! payload is never trusted and a role change takes effect on the next call.
//!
//! ```json
//! { "parton": 1, "userId": 7, "hostname": "www.example", "siteId": 1, "override": false, "sig": "…" }
//! ```

use std::collections::BTreeMap;
use std::sync::Arc;

use hmac::{Hmac, Mac};
use parton_core::PartonContext;
use serde_json::{json, Map, Value};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

/// Who a verified context names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Caller {
    /// `None`: anonymous.
    pub user_id: Option<i64>,
    pub hostname: Option<String>,
    /// The site by id (wins over the hostname).
    pub site_id: Option<i64>,
    /// The system override.
    pub system: bool,
}

/// Why a context was refused. Never shown to the caller (it is logged).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Untrusted {
    NotSigned,
    BadSignature,
    Malformed(&'static str),
}

impl std::fmt::Display for Untrusted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Untrusted::NotSigned => f.write_str("the context is not signed"),
            Untrusted::BadSignature => f.write_str("the context's signature does not match"),
            Untrusted::Malformed(what) => write!(f, "the context is malformed: {what}"),
        }
    }
}

/// Signs and verifies caller contexts with a shared secret.
#[derive(Clone)]
pub struct ContextSigner {
    key: Arc<Vec<u8>>,
}

impl std::fmt::Debug for ContextSigner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ContextSigner(..)")
    }
}

/// Sorted keys, no whitespace: the bytes the signature covers.
fn canonical(v: &Value, out: &mut String) {
    match v {
        Value::Object(o) => {
            let sorted: BTreeMap<&String, &Value> = o.iter().collect();
            out.push('{');
            for (i, (k, v)) in sorted.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&Value::String(k.clone()).to_string());
                out.push(':');
                canonical(v, out);
            }
            out.push('}');
        }
        Value::Array(a) => {
            out.push('[');
            for (i, v) in a.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                canonical(v, out);
            }
            out.push(']');
        }
        other => out.push_str(&other.to_string()),
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    if s.len() % 2 != 0 {
        return None;
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok())
        .collect()
}

impl ContextSigner {
    /// `key`: a secret of at least 32 random bytes, shared by every process
    /// that starts workflows or runs workers.
    pub fn new(key: impl Into<Vec<u8>>) -> Self {
        ContextSigner {
            key: Arc::new(key.into()),
        }
    }

    fn mac(&self, body: &Map<String, Value>) -> HmacSha256 {
        let mut s = String::new();
        canonical(&Value::Object(body.clone()), &mut s);
        // HMAC takes keys of any length
        let mut mac = HmacSha256::new_from_slice(&self.key).expect("hmac accepts any key length");
        mac.update(s.as_bytes());
        mac
    }

    /// The signed context for `ctx` calling on `hostname`.
    pub fn sign(&self, ctx: &PartonContext, hostname: Option<&str>) -> Value {
        self.sign_for_site(ctx, hostname, None)
    }

    /// [`Self::sign`], naming the site by id (a context rebuilt for a known
    /// site, as the workflow mutation plugin does).
    pub fn sign_for_site(
        &self,
        ctx: &PartonContext,
        hostname: Option<&str>,
        site_id: Option<i64>,
    ) -> Value {
        let mut body = Map::new();
        body.insert("parton".into(), json!(1));
        body.insert(
            "userId".into(),
            match (&ctx.user, ctx.override_) {
                (Some(u), false) => json!(u.id),
                _ => Value::Null,
            },
        );
        body.insert("hostname".into(), json!(hostname));
        body.insert("override".into(), json!(ctx.override_));
        if let Some(id) = site_id {
            body.insert("siteId".into(), json!(id));
        }
        let sig = hex(&self.mac(&body).finalize().into_bytes());
        body.insert("sig".into(), json!(sig));
        Value::Object(body)
    }

    /// The caller a signed context names.
    pub fn verify(&self, context: &Value) -> Result<Caller, Untrusted> {
        let Some(o) = context.as_object() else {
            return Err(Untrusted::NotSigned);
        };
        let mut body = o.clone();
        let sig = match body.remove("sig") {
            Some(Value::String(s)) => unhex(&s).ok_or(Untrusted::BadSignature)?,
            _ => return Err(Untrusted::NotSigned),
        };
        self.mac(&body)
            .verify_slice(&sig)
            .map_err(|_| Untrusted::BadSignature)?;
        if body.get("parton") != Some(&json!(1)) {
            return Err(Untrusted::Malformed("unknown version"));
        }
        let user_id = match body.get("userId") {
            None | Some(Value::Null) => None,
            Some(v) => Some(v.as_i64().ok_or(Untrusted::Malformed("userId"))?),
        };
        let hostname = match body.get("hostname") {
            None | Some(Value::Null) => None,
            Some(Value::String(h)) => Some(h.clone()),
            Some(_) => return Err(Untrusted::Malformed("hostname")),
        };
        let site_id = match body.get("siteId") {
            None | Some(Value::Null) => None,
            Some(v) => Some(v.as_i64().ok_or(Untrusted::Malformed("siteId"))?),
        };
        let system = match body.get("override") {
            None | Some(Value::Null) => false,
            Some(Value::Bool(b)) => *b,
            Some(_) => return Err(Untrusted::Malformed("override")),
        };
        Ok(Caller {
            user_id,
            hostname,
            site_id,
            system,
        })
    }
}

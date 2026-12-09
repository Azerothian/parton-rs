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
//! A signed context also carries when it was issued and when it expires
//! (`iat`, `exp`: Unix seconds, signed with the rest), so a captured one
//! stops working: [`ContextSigner::max_age`] (default 24 hours, long enough
//! for a workflow's retries) sets `exp`, and the verifier refuses a context
//! past its `exp`, older than its own `max_age`, or issued in the future
//! (beyond a few minutes of clock skew). Both sides read the time from the
//! signer's clock ([`ContextSigner::clock`]; the slice's, see
//! [`TemporalizeSlice::clock`](crate::TemporalizeSlice::clock)), so a test
//! can move time instead of forging timestamps.
//!
//! ```json
//! { "parton": 1, "userId": 7, "hostname": "www.example", "siteId": 1, "override": false,
//!   "iat": 1767225600, "exp": 1767312000, "sig": "…" }
//! ```

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use hmac::{Hmac, Mac};
use parton_clock::{Clock, SliceClock};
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
    /// Past its `exp`, or older than the verifier's `max_age`.
    Expired,
}

impl std::fmt::Display for Untrusted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Untrusted::NotSigned => f.write_str("the context is not signed"),
            Untrusted::BadSignature => f.write_str("the context's signature does not match"),
            Untrusted::Malformed(what) => write!(f, "the context is malformed: {what}"),
            Untrusted::Expired => f.write_str("the context has expired"),
        }
    }
}

/// Signs and verifies caller contexts with a shared secret.
#[derive(Clone)]
pub struct ContextSigner {
    /// Shared by every clone; set once (by [`ContextSigner::new`], or at
    /// `LOAD` for [`TemporalizeSlice::from_env`](crate::TemporalizeSlice::from_env)).
    /// Unset reads as empty: verifies nothing.
    key: Arc<std::sync::OnceLock<Vec<u8>>>,
    max_age: Duration,
    clock: SliceClock,
}

/// The default [`ContextSigner::max_age`]: 24 hours.
pub const DEFAULT_MAX_AGE: Duration = Duration::from_secs(24 * 60 * 60);

/// How far in the future an `iat` may be (clock skew between processes).
const SKEW: u64 = 300;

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
    /// that starts workflows or runs workers. An empty (or whitespace-only)
    /// key verifies nothing.
    pub fn new(key: impl Into<Vec<u8>>) -> Self {
        let signer = Self::unkeyed();
        let _ = signer.key.set(key.into());
        signer
    }

    /// A signer whose key is set later ([`ContextSigner::set_key`]); until
    /// then it verifies nothing.
    pub(crate) fn unkeyed() -> Self {
        ContextSigner {
            key: Arc::new(std::sync::OnceLock::new()),
            max_age: DEFAULT_MAX_AGE,
            clock: SliceClock::default(),
        }
    }

    /// Set the key of an [`unkeyed`](Self::unkeyed) signer (and of every
    /// clone); `false` when it already had one, which stays.
    pub(crate) fn set_key(&self, key: Vec<u8>) -> bool {
        self.key.set(key).is_ok()
    }

    /// Whether the key was set (even to an empty one).
    pub(crate) fn has_key(&self) -> bool {
        self.key.get().is_some()
    }

    fn key(&self) -> &[u8] {
        self.key.get().map_or(&[], Vec::as_slice)
    }

    /// Read the time from `clock` (default: the system clock, or the app's
    /// when the signer belongs to a loaded [`TemporalizeSlice`](crate::TemporalizeSlice)).
    pub fn clock(mut self, clock: Clock) -> Self {
        self.clock = SliceClock::fixed(clock);
        self
    }

    /// Share `clock` (the slice's, adopted at `LOAD`).
    pub(crate) fn slice_clock(mut self, clock: SliceClock) -> Self {
        self.clock = clock;
        self
    }

    /// How long a signed context is valid (default [`DEFAULT_MAX_AGE`]):
    /// contexts this signs expire after it, and contexts older than it are
    /// refused whatever their `exp` says. Make it longer than the longest
    /// time a workflow may keep retrying an activity.
    pub fn max_age(mut self, d: Duration) -> Self {
        self.max_age = d;
        self
    }

    fn mac(&self, body: &Map<String, Value>) -> HmacSha256 {
        let mut s = String::new();
        canonical(&Value::Object(body.clone()), &mut s);
        // HMAC takes keys of any length
        let mut mac = HmacSha256::new_from_slice(self.key()).expect("hmac accepts any key length");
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
        let iat = self.clock.get().unix_secs();
        body.insert("iat".into(), json!(iat));
        body.insert(
            "exp".into(),
            json!(iat.saturating_add(self.max_age.as_secs())),
        );
        let sig = hex(&self.mac(&body).finalize().into_bytes());
        body.insert("sig".into(), json!(sig));
        Value::Object(body)
    }

    /// Whether the key is unusable: empty or only whitespace. Such a signer
    /// trusts nothing ([`Self::verify`] refuses every context), and
    /// [`TemporalizeSlice`](crate::TemporalizeSlice) refuses to load with it.
    pub fn key_is_empty(&self) -> bool {
        self.key().iter().all(u8::is_ascii_whitespace)
    }

    /// The key's length in bytes (never the key).
    pub fn key_len(&self) -> usize {
        self.key().len()
    }

    /// Whether the key has whitespace at either end (a trailing newline
    /// from a key file, say), which another process may not have.
    pub fn key_has_surrounding_whitespace(&self) -> bool {
        self.key().first().is_some_and(u8::is_ascii_whitespace)
            || self.key().last().is_some_and(u8::is_ascii_whitespace)
    }

    /// The caller a signed context names. With an empty key
    /// ([`Self::key_is_empty`]) every context is refused.
    pub fn verify(&self, context: &Value) -> Result<Caller, Untrusted> {
        if self.key_is_empty() {
            return Err(Untrusted::BadSignature);
        }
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
        let iat = body
            .get("iat")
            .and_then(Value::as_u64)
            .ok_or(Untrusted::Malformed("iat"))?;
        let exp = body
            .get("exp")
            .and_then(Value::as_u64)
            .ok_or(Untrusted::Malformed("exp"))?;
        let now = self.clock.get().unix_secs();
        if iat > now + SKEW {
            return Err(Untrusted::Malformed("issued in the future"));
        }
        if now >= exp || now.saturating_sub(iat) >= self.max_age.as_secs() {
            return Err(Untrusted::Expired);
        }
        Ok(Caller {
            user_id,
            hostname,
            site_id,
            system,
        })
    }
}

#[cfg(test)]
mod clock_tests {
    use super::*;
    use parton_clock::FakeClock;
    use std::time::UNIX_EPOCH;

    const HOUR: u64 = 3600;

    fn signer(fake: &FakeClock) -> ContextSigner {
        ContextSigner::new(b"a key of at least thirty-two bytes!!".to_vec())
            .max_age(Duration::from_secs(HOUR))
            .clock(fake.clock())
    }

    #[test]
    fn a_context_is_valid_until_its_exp_and_refused_after() {
        let fake = FakeClock::new(UNIX_EPOCH + Duration::from_secs(1_767_225_600));
        let s = signer(&fake);
        let ctx = s.sign(&PartonContext::system(), Some("www.example"));
        assert_eq!(ctx["iat"], json!(1_767_225_600u64));
        assert_eq!(ctx["exp"], json!(1_767_225_600u64 + HOUR));

        fake.travel(Duration::from_secs(HOUR - 1));
        let caller = s.verify(&ctx).expect("valid one second before exp");
        assert!(caller.system);
        fake.travel(Duration::from_secs(1));
        assert_eq!(s.verify(&ctx), Err(Untrusted::Expired));
        fake.travel(Duration::from_secs(1));
        assert_eq!(s.verify(&ctx), Err(Untrusted::Expired));
    }

    #[test]
    fn a_context_older_than_the_verifiers_max_age_is_refused() {
        let fake = FakeClock::new(UNIX_EPOCH + Duration::from_secs(1_767_225_600));
        // signed to last a day, verified by a signer allowing an hour
        let long = ContextSigner::new(b"a key of at least thirty-two bytes!!".to_vec())
            .clock(fake.clock())
            .sign(&PartonContext::system(), None);
        let s = signer(&fake);
        fake.travel(Duration::from_secs(HOUR - 1));
        assert!(s.verify(&long).is_ok());
        fake.travel(Duration::from_secs(1));
        assert_eq!(s.verify(&long), Err(Untrusted::Expired));
    }

    #[test]
    fn a_context_issued_in_the_future_is_refused() {
        let fake = FakeClock::new(UNIX_EPOCH + Duration::from_secs(1_767_225_600));
        let s = signer(&fake);
        let ctx = s.sign(&PartonContext::system(), None);
        // the verifier's clock behind the signer's by more than the skew
        fake.travel_back(Duration::from_secs(SKEW + 1));
        assert_eq!(
            s.verify(&ctx),
            Err(Untrusted::Malformed("issued in the future"))
        );
        fake.travel(Duration::from_secs(1));
        assert!(s.verify(&ctx).is_ok());
    }

    #[test]
    fn a_signer_reads_its_slices_clock_adopted_later() {
        let fake = FakeClock::new(UNIX_EPOCH + Duration::from_secs(10_000));
        let shared = SliceClock::fixed(fake.clock());
        let s = ContextSigner::new(b"k".to_vec()).slice_clock(shared);
        let ctx = s.sign(&PartonContext::system(), None);
        assert_eq!(ctx["iat"], json!(10_000u64));
    }
}

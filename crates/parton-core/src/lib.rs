//! # parton-core
//!
//! The types and events every parton slice shares. There is no slice here
//! and nothing touches a database or a socket:
//!
//! - [`PartonContext`]: who is calling (user, role, site, site role, or the
//!   system override), built per request by the [`CONTEXT_CREATE`] waterfall
//!   (`parton-data` resolves the site and role from the database);
//! - [`ROLES`]: every role, for anything built once per role (a GraphQL
//!   schema per role, a JTD document per role);
//! - [`CoreSlice`]: allows those two events when no `DataSlice` does.
//!
//! The TS parton carried the context in a cls session; here it is a value
//! you pass along (and, with the `axum` feature, an extractor).

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use sandwich::{slice, Error, Event, Loaf};

#[cfg(feature = "axum")]
mod extract;
#[cfg(feature = "axum")]
pub use extract::hostname;

/// The id the system override uses for its user and role.
pub const SYSTEM_ID: i64 = -1;

/// A signed-in user.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UserRef {
    pub id: i64,
    #[serde(rename = "userName")]
    pub user_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
    #[serde(rename = "roleId", default, skip_serializing_if = "Option::is_none")]
    pub role_id: Option<i64>,
}

/// A role. What it may do is SpiceDB's (`parton-spicedb`): role documents
/// are gone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoleRef {
    pub id: i64,
    pub name: String,
}

impl RoleRef {
    /// The role's id as `@parton/ui` addresses it in URLs
    /// (`/gqljdt.api/<hex>`): the hex of its decimal string.
    pub fn hex(&self) -> String {
        role_hex(self.id)
    }
}

/// `createHexString`: the hex of `id`'s decimal string (`12` → `"3132"`).
pub fn role_hex(id: i64) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    // Format decimal into a stack buffer (i64::MIN is 20 bytes) and hex-encode
    // directly with a single allocation.
    let mut dec = [0u8; 20];
    let mut pos = dec.len();
    let neg = id < 0;
    let mut mag = id.unsigned_abs();
    if mag == 0 {
        pos -= 1;
        dec[pos] = b'0';
    } else {
        while mag > 0 {
            pos -= 1;
            dec[pos] = b'0' + (mag % 10) as u8;
            mag /= 10;
        }
        if neg {
            pos -= 1;
            dec[pos] = b'-';
        }
    }
    let bytes = &dec[pos..];
    let mut out = Vec::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize]);
        out.push(HEX[(b & 0x0f) as usize]);
    }
    // SAFETY: `HEX` contains only ASCII bytes.
    unsafe { String::from_utf8_unchecked(out) }
}

/// The site a request is for.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SiteRef {
    pub id: i64,
    pub name: String,
    #[serde(default)]
    pub doc: Value,
}

/// A role's settings on a site.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SiteRoleRef {
    #[serde(rename = "siteId")]
    pub site_id: i64,
    #[serde(rename = "roleId")]
    pub role_id: i64,
    #[serde(default)]
    pub default: bool,
    #[serde(default)]
    pub doc: Value,
}

/// Who is calling, and for which site.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PartonContext {
    pub user: Option<UserRef>,
    pub role: Option<RoleRef>,
    pub site: Option<SiteRef>,
    pub site_role: Option<SiteRoleRef>,
    /// The system itself: permission checks are skipped.
    pub override_: bool,
}

impl PartonContext {
    /// An anonymous caller (the context waterfall gives it the site's
    /// default role).
    pub fn anonymous() -> Self {
        PartonContext::default()
    }

    /// A signed-in caller. An explicit `role` is kept by the waterfall;
    /// without one, the user's `role_id` is looked up.
    pub fn user(user: UserRef) -> Self {
        PartonContext {
            user: Some(user),
            ..Default::default()
        }
    }

    /// The system override: a `system` user and role (id
    /// [`SYSTEM_ID`]) that every check lets through.
    pub fn system() -> Self {
        PartonContext {
            user: Some(UserRef {
                id: SYSTEM_ID,
                user_name: "system".into(),
                email: None,
                role_id: Some(SYSTEM_ID),
            }),
            role: Some(RoleRef {
                id: SYSTEM_ID,
                name: "system".into(),
            }),
            override_: true,
            ..Default::default()
        }
    }

    /// The GraphQL / ormize context: `{user, role: {id, name}, site:
    /// {id, name}, siteRole, override}`. ormize's permission scopes read
    /// `user` (the principal) and `override`.
    pub fn to_json(&self) -> Value {
        json!({
            "user": self.user,
            "role": self.role.as_ref().map(|r| json!({"id": r.id, "name": r.name})),
            "site": self.site.as_ref().map(|s| json!({"id": s.id, "name": s.name})),
            "siteRole": self.site_role,
            "override": self.override_,
        })
    }

    /// Run [`CONTEXT_CREATE`] over `self` for `request`.
    pub async fn create(self, loaf: &Loaf, request: ContextRequest) -> Result<Self, Error> {
        loaf.execute(CONTEXT_CREATE, self, request).await
    }
}

/// Whether an ormize / GraphQL context (see [`PartonContext::to_json`]) is
/// the system override.
pub fn is_override(context: &Value) -> bool {
    context.get("override").and_then(Value::as_bool) == Some(true)
}

/// The caller's user id in an ormize / GraphQL context.
pub fn user_id(context: &Value) -> Option<i64> {
    context.get("user")?.get("id")?.as_i64()
}

/// What [`CONTEXT_CREATE`] is building a context for.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ContextRequest {
    /// The request's host (without the port), which picks the site.
    pub hostname: Option<String>,
    /// The site by id (wins over the hostname): a context rebuilt for a
    /// known site, such as a workflow's.
    pub site_id: Option<i64>,
}

impl ContextRequest {
    pub fn host(hostname: impl Into<String>) -> Self {
        ContextRequest {
            hostname: Some(hostname.into()),
            site_id: None,
        }
    }
}

/// Waterfall: fill in a request's context (site, role, site role). Each
/// handler gets the context so far and returns it. `parton-data` resolves
/// the site from the hostname and the role from the user or the site's
/// default.
pub const CONTEXT_CREATE: Event<PartonContext, ContextRequest> = Event::new("core:context:create");

/// Waterfall: every role, for anything built per role. Each handler appends
/// the roles it knows (`parton-data` appends the database's roles).
pub const ROLES: Event<Vec<RoleRef>> = Event::new("core:roles");

/// Activates [`CONTEXT_CREATE`] and [`ROLES`] (sandwich runs a custom
/// event only once a slice allows it). `parton-data`'s `DataSlice` allows
/// them too; add this slice when there is no `DataSlice`.
#[derive(Debug, Default)]
pub struct CoreSlice;

#[slice(name = "core", allow(CONTEXT_CREATE, ROLES))]
impl CoreSlice {}

/// Every role, from [`ROLES`].
pub async fn roles(loaf: &Loaf) -> Result<Vec<RoleRef>, Error> {
    loaf.execute(ROLES, Vec::new(), ()).await
}

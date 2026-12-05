//! parton's roles in SpiceDB.
//!
//! A role is shared by the sites that map it (`site_roles`), so a user's role
//! *on a site* is membership of that mapping:
//! `site_role:<site role id>#member@user:<user id>`. Granting by role across
//! sites uses `role:<role id>#member`.
//!
//! [`PartonAuthzSlice`] adds the base definitions (`user`, `role`,
//! `site_role`) to the schema; [`SpiceDbRoles`] is `DataSlice`'s role
//! resolver: a request's role on a site is the site role the user is a
//! member of in SpiceDB (one per user per site; with several, the lowest site
//! role id).

use std::sync::Arc;

use parton_core::UserRef;
use parton_data::{BoxFuture, RoleResolver};
use sandwich::{slice, Error, Loaf};

use crate::client::{Consistency, Subject};
use crate::model::{AuthzSchema, Definition};
use crate::slice::{SpiceDbSlice, SPICEDB_SCHEMA};

/// `user`, `role { relation member: user }` and
/// `site_role { relation member: user }`.
pub fn base_schema(schema: AuthzSchema) -> AuthzSchema {
    schema
        .definition(Definition::new("user"))
        .definition(Definition::new("role").relation("member", &["user"]))
        .definition(Definition::new("site_role").relation("member", &["user"]))
}

/// Adds [`base_schema`] to the SpiceDB schema.
#[derive(Debug, Default)]
pub struct PartonAuthzSlice;

#[slice(name = "parton-authz")]
impl PartonAuthzSlice {
    #[on(SPICEDB_SCHEMA)]
    async fn schema(self: Arc<Self>, s: AuthzSchema) -> Result<AuthzSchema, Error> {
        Ok(base_schema(s))
    }
}

/// Resolves a user's role on a site from SpiceDB role membership.
#[derive(Debug, Clone)]
pub struct SpiceDbRoles {
    consistency: Consistency,
}

impl Default for SpiceDbRoles {
    fn default() -> Self {
        Self::new()
    }
}

impl SpiceDbRoles {
    /// Reads at SpiceDB's cheapest consistency (a membership change applies
    /// within SpiceDB's quantization window, seconds).
    pub fn new() -> Self {
        SpiceDbRoles {
            consistency: Consistency::MinimizeLatency,
        }
    }

    /// Read the latest membership on every request.
    pub fn fully_consistent(mut self) -> Self {
        self.consistency = Consistency::Full;
        self
    }
}

impl RoleResolver for SpiceDbRoles {
    fn role_for<'a>(
        &'a self,
        loaf: &'a Loaf,
        user: &'a UserRef,
        _site_id: i64,
        candidates: &'a [(i64, i64)],
    ) -> BoxFuture<'a, Result<Option<i64>, Error>> {
        Box::pin(async move {
            if candidates.is_empty() {
                return Ok(None);
            }
            let authz = loaf
                .get::<SpiceDbSlice>()
                .ok_or_else(|| Error::missing(crate::slice::NAME))?
                .authz()?;
            let held = authz
                .lookup_resources(
                    "site_role",
                    "member",
                    &Subject::user(user.id),
                    self.consistency.clone(),
                )
                .await
                .map_err(Error::handler)?;
            Ok(candidates
                .iter()
                .find(|(sr, _)| held.iter().any(|h| h == &sr.to_string()))
                .map(|(_, role)| *role))
        })
    }
}

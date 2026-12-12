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
//!
//! **A role change applies to the next request.** SpiceDB's cheapest reads
//! (`minimize_latency`) may answer from a cached revision up to its
//! quantization window old (5 s by default), so a user whose role just
//! changed would flip between the old and the new role. Every writer of
//! role membership records the write's ZedToken per user in Postgres
//! ([`record_role_writes`], table `authz_role_token`, shared by every
//! replica); [`SpiceDbRoles`] reads a user's role `at_least_as_fresh` that
//! token, and at `minimize_latency` for users with none. A token is only a
//! lower bound: once SpiceDB's cached revision has passed it, the read costs
//! the same as `minimize_latency`, so users keep their token for good. The
//! writers in parton record it themselves (`parton-workflows`' grant and
//! assign-role workflows, `parton-authz`'s file and copies); an app writing
//! `site_role#member` itself calls [`record_role_writes`] after the write.

use std::collections::BTreeSet;
use std::sync::Arc;

use parton_core::UserRef;
use parton_data::{BoxFuture, RoleResolver};
use parton_sea_orm::SeaOrmSlice;
use sandwich::{slice, Error, Loaf};
use sea_orm::sea_query::OnConflict;
use sea_orm::{ConnectionTrait, EntityTrait, QuerySelect, Set};

use crate::client::{Consistency, Subject, Update};
use crate::model::{AuthzSchema, Definition};
use crate::slice::{SpiceDbSlice, SPICEDB_SCHEMA};
use crate::store::{authz_role_token, now_secs};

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

/// The users whose role membership `updates` change
/// (`site_role:<id>#member@user:<id>` or `role:<id>#member@user:<id>`).
pub fn role_members(updates: &[Update]) -> BTreeSet<String> {
    updates
        .iter()
        .map(Update::rel)
        .filter(|r| {
            matches!(r.resource.ty.as_str(), "site_role" | "role")
                && r.relation == "member"
                && r.subject.object.ty == "user"
                && r.subject.relation.is_none()
                && r.subject.object.id != "*"
        })
        .map(|r| r.subject.object.id.clone())
        .collect()
}

/// After `updates` were written to SpiceDB at revision `token` (what
/// `Authz::write` returned), record the token for every user whose role
/// membership they change, so [`SpiceDbRoles`] reads those users' roles at
/// least that fresh from now on (every replica: the table is in Postgres).
/// Does nothing when `updates` change no membership or `token` is empty.
/// Needs the `authz_role_token` table (`MaterializerSlice` registers it).
pub async fn record_role_writes<C: ConnectionTrait>(
    db: &C,
    updates: &[Update],
    token: &str,
) -> Result<(), Error> {
    let users = role_members(updates);
    if users.is_empty() || token.is_empty() {
        return Ok(());
    }
    let now = now_secs();
    let rows = users.into_iter().map(|u| authz_role_token::ActiveModel {
        user_id: Set(u),
        token: Set(token.to_string()),
        written_at: Set(now),
    });
    authz_role_token::Entity::insert_many(rows)
        .on_conflict(
            OnConflict::column(authz_role_token::Column::UserId)
                .update_columns([
                    authz_role_token::Column::Token,
                    authz_role_token::Column::WrittenAt,
                ])
                .to_owned(),
        )
        .exec(db)
        .await
        .map_err(Error::handler)?;
    Ok(())
}

/// The token [`record_role_writes`] recorded for `user`. `Err` when the
/// table cannot be read.
pub async fn role_token<C: ConnectionTrait>(db: &C, user: i64) -> Result<Option<String>, Error> {
    authz_role_token::Entity::find_by_id(user.to_string())
        .select_only()
        .column(authz_role_token::Column::Token)
        .into_tuple::<String>()
        .one(db)
        .await
        .map_err(Error::handler)
}

/// Resolves a user's role on a site from SpiceDB role membership.
///
/// By default ([`SpiceDbRoles::new`]) a user's role is read at least as
/// fresh as the last membership write recorded for them
/// ([`record_role_writes`]), else at `minimize_latency`; when the token
/// table cannot be read (no `MaterializerSlice`), fully consistent.
#[derive(Debug, Clone)]
pub struct SpiceDbRoles {
    fully_consistent: bool,
}

impl Default for SpiceDbRoles {
    fn default() -> Self {
        Self::new()
    }
}

impl SpiceDbRoles {
    /// Reads each user's role at least as fresh as their last recorded
    /// membership write (see the [module docs](self)).
    pub fn new() -> Self {
        SpiceDbRoles {
            fully_consistent: false,
        }
    }

    /// Read the latest membership on every request (a SpiceDB datastore
    /// round trip each time; for tests, or writers that cannot record
    /// tokens).
    pub fn fully_consistent(mut self) -> Self {
        self.fully_consistent = true;
        self
    }

    /// The consistency `user`'s role is read at.
    pub async fn consistency(&self, loaf: &Loaf, user: i64) -> Consistency {
        if self.fully_consistent {
            return Consistency::Full;
        }
        let db = match SeaOrmSlice::from_loaf(loaf) {
            Ok(db) => db,
            Err(_) => return Consistency::Full,
        };
        match role_token(&db, user).await {
            Ok(Some(t)) => Consistency::AtLeast(t),
            Ok(None) => Consistency::MinimizeLatency,
            Err(e) => {
                tracing::debug!(error = %e, "spicedb roles: no role tokens; reading fully consistent");
                Consistency::Full
            }
        }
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
            let consistency = self.consistency(loaf, user.id).await;
            let held = authz
                .lookup_resources("site_role", "member", &Subject::user(user.id), consistency)
                .await
                .map_err(Error::handler)?;
            let held_ids: Vec<i64> = held.iter().filter_map(|h| h.parse::<i64>().ok()).collect();
            Ok(candidates
                .iter()
                .find(|(sr, _)| held_ids.contains(sr))
                .map(|(_, role)| *role))
        })
    }
}

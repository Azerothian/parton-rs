//! Role membership owned by rows (an option; the default is SpiceDB).
//!
//! By default a user's role on a site is SpiceDB's
//! `site_role:<id>#member@user:<id>` ([`crate::SpiceDbRoles`]), written by
//! parton's `assignRole` / `grant` workflows after their provisional rows.
//! An app that wants a role change to take effect **at its commit**, in
//! the writer's own transaction, whatever SpiceDB is doing, makes the
//! membership row-owned instead:
//!
//! - a table, one row per user per site ([`RoleMembership::ddl`]:
//!   `user_site_roles (user_id, site_id, site_role_id)`, primary key
//!   `(user_id, site_id)`, the site role checked to be the site's), written
//!   by the app in its own transaction (under row-level security for a
//!   request: its policies decide who may), or by parton's `assignRole` as
//!   the system;
//! - its copy ([`RoleMembership::copy`], in the authorization file's
//!   `copies`), which mirrors the rows into `site_role#member` (the trigger
//!   queue, retried until SpiceDB accepts, never given up) and revokes a
//!   removal in the writing transaction (the copy trigger: the user leaves
//!   the sets the membership fed, and the materializer keeps it so until
//!   SpiceDB agrees with the rows);
//! - [`RowRoles`] as `DataSlice`'s role resolver: a request's role is the
//!   committed row's, read from Postgres (no SpiceDB read, no consistency
//!   token, no window in which an old role still answers);
//! - [`RoleMembershipSlice`] in the jam, which tells parton: `assignRole`
//!   writes the row (as the system) instead of SpiceDB, and `grant` refuses
//!   `site_role#member` relationships (`not allowed: …: role membership is
//!   set with assignRole`), since the copy owns that relation.
//!
//! SpiceDB stays the store for everything derived from the role (model,
//! field, function and item grants to `site_role:<id>#member`).

use parton_core::UserRef;
use parton_data::{BoxFuture, RoleResolver};
use parton_sea_orm::SeaOrmSlice;
use sandwich::{slice, Error, Loaf};
use sea_orm::{ConnectionTrait, DbBackend, Statement};

use crate::copy::RelationCopy;

/// A row-owned role membership table. See the [module docs](self).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoleMembership {
    table: String,
}

impl Default for RoleMembership {
    fn default() -> Self {
        Self::new("user_site_roles")
    }
}

impl RoleMembership {
    /// Membership kept in `table` (`user_id`, `site_id`, `site_role_id`).
    /// `table` must be a plain identifier (`[a-z_][a-z0-9_]*`); anything
    /// else falls back to `user_site_roles`.
    pub fn new(table: &str) -> Self {
        let plain = !table.is_empty()
            && table.len() <= 63
            && table
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
            && !table.starts_with(|c: char| c.is_ascii_digit());
        RoleMembership {
            table: if plain { table } else { "user_site_roles" }.to_string(),
        }
    }

    pub fn table(&self) -> &str {
        &self.table
    }

    /// `site_role:<site_role_id>#member@user:<user_id>` from the rows.
    pub fn copy(&self) -> RelationCopy {
        RelationCopy::new(
            &self.table,
            "site_role_id",
            "site_role",
            "member",
            "user",
            "user_id",
        )
    }

    /// The table (idempotent; after parton's own tables exist): one row per
    /// user per site, removed with the user, the site or the site role, and
    /// a site role of that site only (a trigger: a unique key on
    /// `site_roles (id, site_id)` for a composite foreign key would be
    /// dropped again by the schema sync, which owns `site_roles`).
    pub fn ddl(&self) -> Vec<String> {
        let t = &self.table;
        vec![
            format!(
                "CREATE TABLE IF NOT EXISTS \"{t}\" (
                    user_id integer NOT NULL REFERENCES users (id) ON DELETE CASCADE,
                    site_id integer NOT NULL REFERENCES sites (id) ON DELETE CASCADE,
                    site_role_id integer NOT NULL REFERENCES site_roles (id) ON DELETE CASCADE,
                    PRIMARY KEY (user_id, site_id)
                )"
            ),
            format!("CREATE INDEX IF NOT EXISTS \"{t}_site_role\" ON \"{t}\" (site_role_id)"),
            format!("REVOKE ALL ON \"{t}\" FROM PUBLIC"),
            format!(
                "CREATE OR REPLACE FUNCTION \"{t}_site_check\"() RETURNS trigger
                 LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public AS $f$
                 BEGIN
                   IF NOT EXISTS (SELECT 1 FROM public.site_roles WHERE id = NEW.site_role_id AND site_id = NEW.site_id) THEN
                     RAISE EXCEPTION 'site role % is not a role of site %', NEW.site_role_id, NEW.site_id
                       USING ERRCODE = 'foreign_key_violation';
                   END IF;
                   RETURN NEW;
                 END
                 $f$"
            ),
            format!("REVOKE ALL ON FUNCTION \"{t}_site_check\"() FROM PUBLIC"),
            format!("DROP TRIGGER IF EXISTS \"{t}_site_check\" ON \"{t}\""),
            format!(
                "CREATE TRIGGER \"{t}_site_check\" BEFORE INSERT OR UPDATE ON \"{t}\" \
                 FOR EACH ROW EXECUTE FUNCTION \"{t}_site_check\"()"
            ),
        ]
    }

    /// The site role `user` holds on `site` (committed, or written earlier
    /// in `db`'s transaction). Under row-level security the caller sees
    /// only what its policies show.
    pub async fn site_role_of<C: ConnectionTrait>(
        &self,
        db: &C,
        user: i64,
        site: i64,
    ) -> Result<Option<i64>, Error> {
        let row = db
            .query_one_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                format!(
                    "SELECT site_role_id::bigint AS sr FROM \"{}\" WHERE user_id = $1 AND site_id = $2",
                    self.table
                ),
                [id32(user)?.into(), id32(site)?.into()],
            ))
            .await
            .map_err(Error::handler)?;
        Ok(row.and_then(|r| r.try_get::<i64>("", "sr").ok()))
    }

    /// Give `user` exactly `site_role` on `site` (none: no row, the site's
    /// default applies), in `db` (the caller's transaction: it commits or
    /// rolls back with the caller's other writes). Returns whether anything
    /// changed. The copy's trigger queues the SpiceDB change and revokes a
    /// removal in the same transaction.
    pub async fn assign<C: ConnectionTrait>(
        &self,
        db: &C,
        user: i64,
        site: i64,
        site_role: Option<i64>,
    ) -> Result<bool, Error> {
        let t = &self.table;
        let (sql, values) = match site_role {
            None => (
                format!("DELETE FROM \"{t}\" WHERE user_id = $1 AND site_id = $2"),
                vec![id32(user)?.into(), id32(site)?.into()],
            ),
            Some(sr) => (
                format!(
                    "INSERT INTO \"{t}\" (user_id, site_id, site_role_id) VALUES ($1, $2, $3) \
                     ON CONFLICT (user_id, site_id) DO UPDATE SET site_role_id = EXCLUDED.site_role_id \
                     WHERE \"{t}\".site_role_id IS DISTINCT FROM EXCLUDED.site_role_id"
                ),
                vec![id32(user)?.into(), id32(site)?.into(), id32(sr)?.into()],
            ),
        };
        let r = db
            .execute_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                sql,
                values,
            ))
            .await
            .map_err(Error::handler)?;
        Ok(r.rows_affected() > 0)
    }
}

fn id32(v: i64) -> Result<i32, Error> {
    i32::try_from(v).map_err(|_| Error::msg(format!("{v} is not a row id")))
}

/// `DataSlice`'s role resolver for row-owned membership: the committed
/// row's site role (over the owner connection), so the role a request runs
/// with is always the committed one.
#[derive(Debug, Clone, Default)]
pub struct RowRoles(pub RoleMembership);

impl RoleResolver for RowRoles {
    fn role_for<'a>(
        &'a self,
        loaf: &'a Loaf,
        user: &'a UserRef,
        site_id: i64,
        candidates: &'a [(i64, i64)],
    ) -> BoxFuture<'a, Result<Option<i64>, Error>> {
        Box::pin(async move {
            if candidates.is_empty() {
                return Ok(None);
            }
            let db = SeaOrmSlice::from_loaf(loaf)?;
            let held = self.0.site_role_of(&db, user.id, site_id).await?;
            Ok(held.and_then(|sr| {
                candidates
                    .iter()
                    .find(|(c, _)| *c == sr)
                    .map(|(_, role)| *role)
            }))
        })
    }
}

/// Marks role membership as row-owned for parton's own writers (see the
/// [module docs](self)): `assignRole` writes the row, `grant` refuses
/// `site_role#member`.
#[derive(Debug, Clone, Default)]
pub struct RoleMembershipSlice(pub RoleMembership);

#[slice(name = "parton-role-membership")]
impl RoleMembershipSlice {}

/// The row-owned membership, when the jam has a [`RoleMembershipSlice`].
pub fn row_membership(loaf: &Loaf) -> Option<RoleMembership> {
    loaf.get::<RoleMembershipSlice>().map(|s| s.0.clone())
}

/// Refusal of a `site_role#member` grant when membership is row-owned.
pub fn refuse_membership_grant(loaf: &Loaf, rel: &crate::client::Rel) -> Option<String> {
    (rel.resource.ty == "site_role" && rel.relation == "member" && row_membership(loaf).is_some())
        .then(|| format!("not allowed: {rel}: role membership is set with assignRole"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_copy_owns_site_role_membership() {
        let m = RoleMembership::default();
        assert_eq!(m.copy().owns(), "site_role#member@user");
        assert_eq!(m.copy().revoke_column(), Some("user_id"));
        assert_eq!(
            RoleMembership::new("bad name; drop").table(),
            "user_site_roles"
        );
        assert!(m.ddl()[0].contains("PRIMARY KEY (user_id, site_id)"));
        assert!(
            !m.ddl().iter().any(|q| q.contains("UNIQUE INDEX")),
            "the schema sync owns site_roles"
        );
    }
}

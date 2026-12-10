//! Core workflow activities (`parton.*`).

use std::sync::Arc;

use parton_data::{site_role, user};
use parton_sea_orm::SeaOrmSlice;
use parton_spicedb::{MaterializerSlice, Object, Rel, SpiceDbSlice, Subject, SyncError};
use parton_temporalize::TemporalizeSlice;
use sandwich::Loaf;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, EntityTrait, QueryFilter, Set, SqlErr, TransactionTrait,
};
use serde_json::Value;
use temporalio_common::error::ApplicationFailure;
use temporalio_macros::activities;
use temporalio_sdk::activities::{ActivityContext, ActivityError};

use crate::workflows::{AssignRoleInput, ProvisionInput, SyncInput};
use crate::{holds_role, manages_a_site, plain_ident, Changes, REFUSED};

/// A caller error: never retried.
pub(crate) fn caller(kind: &str, message: impl Into<String>) -> ActivityError {
    ActivityError::from(
        ApplicationFailure::builder(anyhow::anyhow!(message.into()))
            .type_name(kind.to_owned())
            .non_retryable(true)
            .build(),
    )
}

/// A transient error: retried.
pub(crate) fn transient(e: impl std::fmt::Display) -> ActivityError {
    ActivityError::from(ApplicationFailure::builder(anyhow::anyhow!(e.to_string())).build())
}

/// Insert a user for a new subject (the subject arriving meanwhile is used;
/// a user name another user has is refused at once).
async fn insert_user(
    db: &sea_orm::DatabaseConnection,
    input: ProvisionInput,
) -> Result<i32, ActivityError> {
    let inserted = user::ActiveModel {
        user_name: Set(input.user_name),
        subject: Set(Some(input.subject.clone())),
        email: Set(input.email),
        first_name: Set(input.first_name),
        last_name: Set(input.last_name),
        disabled: Set(false),
        ..Default::default()
    }
    .insert(db)
    .await;
    match inserted {
        Ok(u) => Ok(u.id),
        Err(e) if matches!(e.sql_err(), Some(SqlErr::UniqueConstraintViolation(_))) => {
            // the subject arrived meanwhile (use it), or the user name is
            // another user's: retrying cannot help
            let found = user::Entity::find()
                .filter(user::Column::Subject.eq(input.subject.as_str()))
                .one(db)
                .await
                .map_err(transient)?;
            match found {
                Some(u) => Ok(u.id),
                None => {
                    tracing::warn!(subject = %input.subject, "parton-workflows: the user name is taken");
                    Err(caller("Parton.Conflict", "the user name is already taken"))
                }
            }
        }
        Err(e) => Err(transient(e)),
    }
}

/// What linking a new subject by email came to.
enum Linked {
    /// Linked to this user.
    User(i32),
    /// No user has the email: a new user is made.
    NoMatch,
    /// Some user has it but may not be linked (the reason, for the log).
    Refused(&'static str),
}

/// Link `input.subject` to the one user whose email is `input.email`
/// (trimmed, case-insensitive), under [`crate::EmailLinking`]'s rules, in one
/// transaction (the user's row locked; its subject set only while still
/// empty).
async fn link_by_email(
    db: &sea_orm::DatabaseConnection,
    spicedb: Option<&SpiceDbSlice>,
    input: &ProvisionInput,
) -> Result<Linked, ActivityError> {
    use sea_orm::{ConnectionTrait, DbBackend, Statement};
    let Some(policy) = &input.link else {
        return Ok(Linked::NoMatch);
    };
    let email = input
        .email
        .as_deref()
        .unwrap_or_default()
        .trim()
        .to_lowercase();
    let pg = |sql: &str, v: Vec<sea_orm::Value>| {
        Statement::from_sql_and_values(DbBackend::Postgres, sql, v)
    };
    let txn = db.begin().await.map_err(transient)?;
    let rows = txn
        .query_all_raw(pg(
            "SELECT id, disabled, subject IS NOT NULL AS linked FROM users \
             WHERE lower(btrim(email)) = $1 ORDER BY id FOR UPDATE",
            vec![email.into()],
        ))
        .await
        .map_err(transient)?;
    let refused = |why| Ok(Linked::Refused(why));
    let (id, disabled, linked): (i32, bool, bool) = match rows.as_slice() {
        [] => return Ok(Linked::NoMatch),
        [r] => (
            r.try_get("", "id").map_err(transient)?,
            r.try_get("", "disabled").map_err(transient)?,
            r.try_get("", "linked").map_err(transient)?,
        ),
        _ => return refused("the email is more than one user's"),
    };
    if !input.email_verified {
        return refused("the provider did not verify the email");
    }
    if linked {
        return refused("the user is linked to another subject");
    }
    if disabled {
        return refused("the user is disabled");
    }
    if holds_role(&txn, id, &policy.exclude_roles, &policy.membership_table)
        .await
        .map_err(transient)?
    {
        return refused(
            "the user holds a role excluded from automatic linking (link it explicitly)",
        );
    }
    if policy.exclude_site_managers {
        if let Some(spicedb) = spicedb {
            if manages_a_site(spicedb, id).await? {
                return refused("the user manages a site (link it explicitly)");
            }
        }
    }
    if !policy.with_password {
        let t = &policy.password_table;
        if !plain_ident(t) {
            return refused("the password table is not a plain identifier");
        }
        let exists = txn
            .query_one_raw(pg(
                "SELECT to_regclass($1) IS NOT NULL AS e",
                vec![format!("public.{t}").into()],
            ))
            .await
            .map_err(transient)?
            .and_then(|r| r.try_get::<bool>("", "e").ok())
            .unwrap_or(false);
        if exists {
            let has = txn
                .query_one_raw(pg(
                    &format!("SELECT EXISTS (SELECT 1 FROM \"{t}\" WHERE user_id = $1) AS e"),
                    vec![id.into()],
                ))
                .await
                .map_err(transient)?
                .and_then(|r| r.try_get::<bool>("", "e").ok())
                .unwrap_or(true);
            if has {
                return refused("the user has a local password");
            }
        }
    }
    let n = txn
        .execute_raw(pg(
            "UPDATE users SET subject = $2 WHERE id = $1 AND subject IS NULL",
            vec![id.into(), input.subject.clone().into()],
        ))
        .await
        .map_err(transient)?
        .rows_affected();
    if n != 1 {
        return refused("the user was linked meanwhile");
    }
    txn.commit().await.map_err(transient)?;
    tracing::info!(subject = %input.subject, user = id, "parton-workflows: linked a login to an existing user by verified email");
    Ok(Linked::User(id))
}

/// The core activities.
pub struct CoreActivities {
    loaf: Loaf,
}

impl CoreActivities {
    pub fn new(loaf: Loaf) -> Self {
        CoreActivities { loaf }
    }
}

#[activities]
impl CoreActivities {
    /// Refuse anything but a context signed for the system.
    #[activity(name = "parton.authorize")]
    pub async fn authorize(
        self: Arc<Self>,
        _ctx: ActivityContext,
        context: Value,
    ) -> Result<(), ActivityError> {
        let slice = self
            .loaf
            .get::<TemporalizeSlice>()
            .ok_or_else(|| transient("the temporalize slice is not loaded"))?;
        match slice.signer().verify(&context) {
            Ok(c) if c.system => Ok(()),
            Ok(_) => Err(caller("Parton.Forbidden", "core mutations are system-only")),
            Err(e) => {
                tracing::warn!(reason = %e, "parton-workflows: refused an untrusted context");
                Err(caller(
                    "Parton.Forbidden",
                    "the caller's context is not trusted",
                ))
            }
        }
    }

    /// The rows the changes imply, ahead of SpiceDB (none without a
    /// materializer).
    #[activity(name = "parton.provisional")]
    pub async fn provisional(
        self: Arc<Self>,
        _ctx: ActivityContext,
        changes: Changes,
    ) -> Result<(), ActivityError> {
        let updates = changes.updates()?;
        let Some(m) = self.loaf.get::<MaterializerSlice>() else {
            return Ok(());
        };
        let db = SeaOrmSlice::from_loaf(&self.loaf).map_err(transient)?;
        let txn = db.begin().await.map_err(transient)?;
        m.provisional(&txn, &updates).await.map_err(transient)?;
        txn.commit().await.map_err(transient)
    }

    /// Write the changes to SpiceDB; returns the revision.
    #[activity(name = "parton.spicedbWrite")]
    pub async fn spicedb_write(
        self: Arc<Self>,
        _ctx: ActivityContext,
        changes: Changes,
    ) -> Result<String, ActivityError> {
        let updates = changes.updates()?;
        if updates.is_empty() {
            // nothing for SpiceDB (a row-owned role was written as a row)
            return Ok(String::new());
        }
        let authz = self
            .loaf
            .get::<SpiceDbSlice>()
            .ok_or_else(|| transient("the spicedb slice is not loaded"))?
            .authz()
            .map_err(transient)?;
        let token = authz.write(&updates).await.map_err(transient)?;
        // a role change applies to the user's next request, on every replica
        let db = SeaOrmSlice::from_loaf(&self.loaf).map_err(transient)?;
        parton_spicedb::record_role_writes(&db, &updates, &token)
            .await
            .map_err(transient)?;
        Ok(token)
    }

    /// The changes that give `user` exactly `role` on `site`.
    #[activity(name = "parton.planRole")]
    pub async fn plan_role(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: AssignRoleInput,
    ) -> Result<Changes, ActivityError> {
        let db = SeaOrmSlice::from_loaf(&self.loaf).map_err(transient)?;
        let site_id =
            i32::try_from(input.site_id).map_err(|_| caller("Parton.Validation", "bad site id"))?;
        let rows = site_role::Entity::find()
            .filter(site_role::Column::SiteId.eq(site_id))
            .all(&db)
            .await
            .map_err(transient)?;
        let target = match input.role_id {
            Some(r) => Some(
                rows.iter()
                    .find(|sr| i64::from(sr.role_id) == r)
                    .ok_or_else(|| {
                        caller(
                            "Parton.Validation",
                            format!("role {r} is not mapped to site {}", input.site_id),
                        )
                    })?
                    .id,
            ),
            None => None,
        };
        // row-owned membership (parton_spicedb::membership): the row, as
        // the system, in one transaction; its copy follows it to SpiceDB
        if let Some(m) = parton_spicedb::membership::row_membership(&self.loaf) {
            let txn = db.begin().await.map_err(transient)?;
            m.assign(&txn, input.user_id, input.site_id, target.map(i64::from))
                .await
                .map_err(transient)?;
            txn.commit().await.map_err(transient)?;
            return Ok(Changes::default());
        }
        let user = Subject::user(input.user_id);
        let rel =
            |sr: i32| Rel::new(Object::new("site_role", sr), "member", user.clone()).to_string();
        let mut changes = Changes::default();
        for sr in &rows {
            if Some(sr.id) == target {
                changes.touch.push(rel(sr.id));
            } else {
                changes.delete.push(rel(sr.id));
            }
        }
        Ok(changes)
    }

    /// Create or update a user by subject; returns the user id.
    #[activity(name = "parton.provisionUser")]
    pub async fn provision_user(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: ProvisionInput,
    ) -> Result<i64, ActivityError> {
        if input.subject.is_empty() || input.user_name.is_empty() {
            return Err(caller(
                "Parton.Validation",
                "a subject and a user name are required",
            ));
        }
        let db = SeaOrmSlice::from_loaf(&self.loaf).map_err(transient)?;
        let found = user::Entity::find()
            .filter(user::Column::Subject.eq(input.subject.as_str()))
            .one(&db)
            .await
            .map_err(transient)?;
        let id = match found {
            Some(u) => {
                let id = u.id;
                let mut am: user::ActiveModel = u.into();
                am.email = Set(input.email);
                am.first_name = Set(input.first_name);
                am.last_name = Set(input.last_name);
                am.update(&db).await.map_err(transient)?;
                id
            }
            None if input.link.is_some()
                && input.email.as_deref().is_some_and(|e| !e.trim().is_empty()) =>
            {
                let spicedb = self.loaf.get::<SpiceDbSlice>();
                match link_by_email(&db, spicedb.as_deref(), &input).await? {
                    Linked::User(id) => id,
                    Linked::Refused(why) => {
                        tracing::warn!(subject = %input.subject, reason = why, "parton-workflows: refused to provision a login");
                        return Err(caller("Parton.Refused", REFUSED));
                    }
                    Linked::NoMatch => insert_user(&db, input).await?,
                }
            }
            None => insert_user(&db, input).await?,
        };
        Ok(id.into())
    }

    /// Copy a row's structural relationship to SpiceDB; returns how many
    /// relationships changed.
    #[activity(name = "parton.syncStructure")]
    pub async fn sync_structure(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: SyncInput,
    ) -> Result<usize, ActivityError> {
        let db = SeaOrmSlice::from_loaf(&self.loaf).map_err(transient)?;
        let authz = self
            .loaf
            .get::<SpiceDbSlice>()
            .ok_or_else(|| transient("the spicedb slice is not loaded"))?
            .authz()
            .map_err(transient)?;
        let materializer = self.loaf.get::<MaterializerSlice>();
        match parton_spicedb::structure::sync(
            &db,
            &authz,
            materializer.as_deref(),
            &input.spec,
            input.id,
        )
        .await
        {
            Ok(updates) => Ok(updates.len()),
            Err(SyncError::Invalid(m)) => Err(caller("Parton.Validation", m)),
            Err(e) => Err(transient(e)),
        }
    }
}

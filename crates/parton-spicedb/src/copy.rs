//! Relationships copied from rows.
//!
//! A [`RelationCopy`] mirrors a table into one SpiceDB relation:
//! `<resource_type>:<row.resource_column>#<relation>@<subject_type>:<subject>`,
//! where the subject id is another column of the row
//! (`user_clients(user_id, client_id)` →
//! `client:<client_id>#member@user:<user_id>`) or one fixed object
//! (`clients` → `client:<id>#platform@platform:main`).
//!
//! The rows are the truth: a copy **owns** every relationship
//! `<resource_type>#<relation>` whose subject is a `<subject_type>` (with the
//! subject relation, if any). [`RelationCopy::sync_all`] makes SpiceDB match
//! the table (deleting the relationships no row implies, touching the
//! missing ones); [`RelationCopy::sync_resource`] does the same for one
//! resource object, after a change to its rows. Both take a per-copy
//! advisory lock, read the committed rows, write the deletes' provisional
//! rows (with a materializer) and SpiceDB, then commit, so they can be
//! retried and syncs of one copy never interleave; the touches'
//! provisional rows follow under the lock the copies' triggers take, for
//! the rows that still imply them. Postgres only.
//!
//! **Following the rows at run time.** [`install_triggers`] puts a row
//! trigger on each copy's table that queues the old and new resource id of
//! every write in [`QUEUE_TABLE`], in the writing transaction (so no writer
//! can skip it and a rolled-back write queues nothing); a [`CopyFollower`]
//! drains the queue ([`drain`]: sync each queued resource, remove the rows
//! only once SpiceDB took the change, else retry with backoff). With a
//! materializer the sync writes provisional rows, so row-level security
//! follows as soon as the queue is drained. `parton-authz` does both for
//! a file's `copies`.

use std::collections::BTreeSet;

use sea_orm::{
    ConnectionTrait, DatabaseConnection, DbBackend, Statement, TransactionSession, TransactionTrait,
};
use serde::{Deserialize, Serialize};

use parton_sea_orm::ddl::{
    lock_timeout_sql, retry_lock_timeout, DdlObject, StartupDdl, DDL_LOCK_TIMEOUT,
};

use crate::client::{Authz, Consistency, Filter, Object, Rel, Subject, Update};
use crate::materialize::MaterializerSlice;
use crate::rls::{condition, object_id};
use crate::structure::SyncError;

/// Where a copied relationship's subject id comes from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubjectSource {
    /// A column of the row.
    Column(String),
    /// One fixed object id, the same for every row.
    Fixed(String),
}

/// One table mirrored into one relation. See the [module docs](self).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelationCopy {
    pub table: String,
    /// The column holding the resource object's id.
    pub resource_column: String,
    pub resource_type: String,
    pub relation: String,
    pub subject_type: String,
    pub subject: SubjectSource,
    /// A subject set's relation (`role#member`), if the subject is a set.
    pub subject_relation: Option<String>,
    /// Only rows where this SQL boolean holds (trusted SQL, never input).
    pub filter: Option<String>,
}

/// SpiceDB's relationship write limit is 1000 updates; stay well under it.
const CHUNK: usize = 500;

fn plain(s: &str) -> Result<(), SyncError> {
    let ok = !s.is_empty()
        && s.len() <= 63
        && s.chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        && !s.starts_with(|c: char| c.is_ascii_digit());
    if ok {
        Ok(())
    } else {
        Err(SyncError::Invalid(format!(
            "`{s}` is not a plain identifier"
        )))
    }
}

impl RelationCopy {
    /// `<resource_type>:<row.resource_column>#<relation>@<subject_type>:<row.subject_column>`.
    pub fn new(
        table: &str,
        resource_column: &str,
        resource_type: &str,
        relation: &str,
        subject_type: &str,
        subject_column: &str,
    ) -> Self {
        RelationCopy {
            table: table.into(),
            resource_column: resource_column.into(),
            resource_type: resource_type.into(),
            relation: relation.into(),
            subject_type: subject_type.into(),
            subject: SubjectSource::Column(subject_column.into()),
            subject_relation: None,
            filter: None,
        }
    }

    /// Every row's resource relates to the one object `subject_type:id`.
    pub fn fixed(
        table: &str,
        resource_column: &str,
        resource_type: &str,
        relation: &str,
        subject_type: &str,
        id: &str,
    ) -> Self {
        RelationCopy {
            subject: SubjectSource::Fixed(id.into()),
            ..Self::new(
                table,
                resource_column,
                resource_type,
                relation,
                subject_type,
                resource_column,
            )
        }
    }

    /// The subject is the set `<subject_type>:<id>#<relation>`.
    pub fn subject_relation(mut self, relation: &str) -> Self {
        self.subject_relation = Some(relation.into());
        self
    }

    /// Only rows where `sql` holds (trusted SQL).
    pub fn filter(mut self, sql: &str) -> Self {
        self.filter = Some(sql.into());
        self
    }

    /// Check the identifiers and the filter.
    pub fn check(&self) -> Result<(), SyncError> {
        for s in [
            &self.table,
            &self.resource_column,
            &self.resource_type,
            &self.relation,
            &self.subject_type,
        ] {
            plain(s)?;
        }
        match &self.subject {
            SubjectSource::Column(c) => plain(c)?,
            SubjectSource::Fixed(id) => {
                object_id(id).map_err(|e| SyncError::Invalid(e.0))?;
            }
        }
        if let Some(r) = &self.subject_relation {
            plain(r)?;
        }
        if let Some(f) = &self.filter {
            condition(f).map_err(|e| SyncError::Invalid(e.0))?;
        }
        Ok(())
    }

    /// `client#member@user`: what this copy owns.
    pub fn owns(&self) -> String {
        match &self.subject_relation {
            Some(r) => format!(
                "{}#{}@{}#{r}",
                self.resource_type, self.relation, self.subject_type
            ),
            None => format!(
                "{}#{}@{}",
                self.resource_type, self.relation, self.subject_type
            ),
        }
    }

    /// Whether `rel` is one this copy owns.
    pub fn owns_rel(&self, rel: &Rel) -> bool {
        rel.resource.ty == self.resource_type
            && rel.relation == self.relation
            && rel.subject.object.ty == self.subject_type
            && rel.subject.relation == self.subject_relation
    }

    /// The subject column a removal is revoked by in the writing
    /// transaction (a plain subject from a column: a user), if any.
    pub fn revoke_column(&self) -> Option<&str> {
        match (&self.subject, &self.subject_relation) {
            (SubjectSource::Column(c), None) => Some(c),
            _ => None,
        }
    }

    pub(crate) fn rel(&self, resource: String, subject: String) -> Rel {
        Rel::new(
            Object::new(self.resource_type.clone(), resource),
            self.relation.clone(),
            Subject {
                object: Object::new(self.subject_type.clone(), subject),
                relation: self.subject_relation.clone(),
            },
        )
    }

    /// The relationships the committed rows imply (for one resource id, or
    /// all).
    pub async fn expected<C: ConnectionTrait>(
        &self,
        db: &C,
        resource: Option<&str>,
    ) -> Result<BTreeSet<Rel>, SyncError> {
        self.check()?;
        let failed = |e: &dyn std::fmt::Display| SyncError::Failed(e.to_string());
        let t = &self.table;
        let rc = &self.resource_column;
        let subject = match &self.subject {
            SubjectSource::Column(c) => format!("\"{t}\".\"{c}\"::text"),
            SubjectSource::Fixed(_) => "NULL::text".into(),
        };
        let mut wheres = vec![format!("\"{t}\".\"{rc}\" IS NOT NULL")];
        if let SubjectSource::Column(c) = &self.subject {
            wheres.push(format!("\"{t}\".\"{c}\" IS NOT NULL"));
        }
        if let Some(f) = &self.filter {
            wheres.push(format!("({f})"));
        }
        let mut values = Vec::new();
        if let Some(id) = resource {
            wheres.push(format!("\"{t}\".\"{rc}\"::text = $1"));
            values.push(id.into());
        }
        let sql = format!(
            "SELECT DISTINCT \"{t}\".\"{rc}\"::text AS r, {subject} AS s FROM \"{t}\" WHERE {}",
            wheres.join(" AND ")
        );
        let rows = db
            .query_all_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                sql,
                values,
            ))
            .await
            .map_err(|e| failed(&e))?;
        let mut out = BTreeSet::new();
        for row in rows {
            let r: String = row.try_get("", "r").map_err(|e| failed(&e))?;
            let s = match &self.subject {
                SubjectSource::Column(_) => {
                    row.try_get::<String>("", "s").map_err(|e| failed(&e))?
                }
                SubjectSource::Fixed(id) => id.clone(),
            };
            out.insert(self.rel(r, s));
        }
        Ok(out)
    }

    /// The relationships the committed rows give one subject (its id).
    pub async fn expected_for_subject<C: ConnectionTrait>(
        &self,
        db: &C,
        subject: &str,
    ) -> Result<BTreeSet<Rel>, SyncError> {
        self.check()?;
        let SubjectSource::Column(c) = &self.subject else {
            return Ok(BTreeSet::new());
        };
        let failed = |e: &dyn std::fmt::Display| SyncError::Failed(e.to_string());
        let t = &self.table;
        let rc = &self.resource_column;
        let mut wheres = vec![
            format!("\"{t}\".\"{rc}\" IS NOT NULL"),
            format!("\"{t}\".\"{c}\"::text = $1"),
        ];
        if let Some(f) = &self.filter {
            wheres.push(format!("({f})"));
        }
        let sql = format!(
            "SELECT DISTINCT \"{t}\".\"{rc}\"::text AS r FROM \"{t}\" WHERE {}",
            wheres.join(" AND ")
        );
        let rows = db
            .query_all_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                sql,
                [subject.into()],
            ))
            .await
            .map_err(|e| failed(&e))?;
        let mut out = BTreeSet::new();
        for row in rows {
            let r: String = row.try_get("", "r").map_err(|e| failed(&e))?;
            out.insert(self.rel(r, subject.to_string()));
        }
        Ok(out)
    }

    /// The relationships the committed rows give any of `subjects` (their
    /// ids), in one query.
    pub async fn expected_for_subjects<C: ConnectionTrait>(
        &self,
        db: &C,
        subjects: &[String],
    ) -> Result<BTreeSet<Rel>, SyncError> {
        self.check()?;
        let SubjectSource::Column(c) = &self.subject else {
            return Ok(BTreeSet::new());
        };
        if subjects.is_empty() {
            return Ok(BTreeSet::new());
        }
        let failed = |e: &dyn std::fmt::Display| SyncError::Failed(e.to_string());
        let t = &self.table;
        let rc = &self.resource_column;
        let mut wheres = vec![
            format!("\"{t}\".\"{rc}\" IS NOT NULL"),
            format!("\"{t}\".\"{c}\"::text = ANY($1)"),
        ];
        if let Some(f) = &self.filter {
            wheres.push(format!("({f})"));
        }
        let sql = format!(
            "SELECT DISTINCT \"{t}\".\"{rc}\"::text AS r, \"{t}\".\"{c}\"::text AS s FROM \"{t}\" WHERE {}",
            wheres.join(" AND ")
        );
        let rows = db
            .query_all_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                sql,
                [subjects.to_vec().into()],
            ))
            .await
            .map_err(|e| failed(&e))?;
        let mut out = BTreeSet::new();
        for row in rows {
            let r: String = row.try_get("", "r").map_err(|e| failed(&e))?;
            let s: String = row.try_get("", "s").map_err(|e| failed(&e))?;
            out.insert(self.rel(r, s));
        }
        Ok(out)
    }

    /// The ids of this copy's pending removals (`authz_copy_pending`) that a
    /// committed row implies again, in one query (none for a copy whose
    /// subject is not a column: its triggers leave none).
    pub(crate) async fn implied_pending_ids<C: ConnectionTrait>(
        &self,
        db: &C,
    ) -> Result<Vec<i64>, SyncError> {
        self.check()?;
        let Some(c) = self.revoke_column() else {
            return Ok(vec![]);
        };
        let failed = |e: &dyn std::fmt::Display| SyncError::Failed(e.to_string());
        let t = &self.table;
        let rc = &self.resource_column;
        let filter = match &self.filter {
            Some(f) => format!(" AND ({f})"),
            None => String::new(),
        };
        let sql = format!(
            "SELECT p.id FROM authz_copy_pending p WHERE p.copy = $1 AND EXISTS (\
               SELECT 1 FROM \"{t}\" WHERE \"{t}\".\"{rc}\"::text = p.resource \
               AND \"{t}\".\"{c}\"::text = p.subject{filter})"
        );
        let rows = db
            .query_all_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                sql,
                [self.owns().into()],
            ))
            .await
            .map_err(|e| failed(&e))?;
        rows.iter()
            .map(|r| r.try_get::<i64>("", "id").map_err(|e| failed(&e)))
            .collect()
    }

    /// The relationships SpiceDB has that this copy owns (for one resource
    /// id, or all).
    pub async fn current(
        &self,
        authz: &Authz,
        resource: Option<&str>,
    ) -> Result<BTreeSet<Rel>, SyncError> {
        let mut filter = match resource {
            Some(id) => Filter::resource(&Object::new(self.resource_type.clone(), id)),
            None => Filter::resource_type(self.resource_type.clone()),
        }
        .relation(self.relation.clone());
        filter = filter.subject(self.subject_type.clone(), None);
        let (rels, _) = authz
            .read(&filter, Consistency::Full)
            .await
            .map_err(|e| SyncError::Failed(e.to_string()))?;
        Ok(rels.into_iter().filter(|r| self.owns_rel(r)).collect())
    }

    /// What a sync would write: deletes first, then touches.
    pub async fn plan<C: ConnectionTrait>(
        &self,
        db: &C,
        authz: &Authz,
        resource: Option<&str>,
    ) -> Result<Vec<Update>, SyncError> {
        let want = self.expected(db, resource).await?;
        let have = self.current(authz, resource).await?;
        Ok(diff(&have, &want))
    }

    /// Make SpiceDB match every row; returns the updates written.
    pub async fn sync_all(
        &self,
        db: &DatabaseConnection,
        authz: &Authz,
        materializer: Option<&MaterializerSlice>,
    ) -> Result<Vec<Update>, SyncError> {
        self.sync(db, authz, materializer, None).await
    }

    /// Make SpiceDB match the rows of resource `id` (after they changed).
    pub async fn sync_resource(
        &self,
        db: &DatabaseConnection,
        authz: &Authz,
        materializer: Option<&MaterializerSlice>,
        id: &str,
    ) -> Result<Vec<Update>, SyncError> {
        self.sync(db, authz, materializer, Some(id)).await
    }

    async fn sync(
        &self,
        db: &DatabaseConnection,
        authz: &Authz,
        materializer: Option<&MaterializerSlice>,
        resource: Option<&str>,
    ) -> Result<Vec<Update>, SyncError> {
        self.check()?;
        if db.get_database_backend() != DbBackend::Postgres {
            return Err(SyncError::Invalid("needs Postgres".into()));
        }
        let failed = |e: &dyn std::fmt::Display| SyncError::Failed(e.to_string());
        let txn = db.begin().await.map_err(|e| failed(&e))?;
        txn.execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT pg_advisory_xact_lock(hashtext($1))",
            [format!("parton.copy.{}.{}", self.table, self.owns()).into()],
        ))
        .await
        .map_err(|e| failed(&e))?;
        // the removals the triggers left pending, read before the rows (a
        // row's delete commits with its pending row, so the read below sees it)
        let pending = unapplied_pending(&txn, &self.owns(), resource).await?;
        let want = self.expected(&txn, resource).await?;
        let have = self.current(authz, resource).await?;
        let updates = diff(&have, &want);
        // the pending removals this sync leaves SpiceDB without (it deletes
        // them now, or they were never there): marked applied. With a
        // materializer, a fence relationship goes in the same SpiceDB write
        // as the last of the updates (or alone), at the same revision: the
        // materializer clears a marked removal only once a batch that
        // includes that fence has been applied, so a batch from before this
        // write (an older removal of the same relationship) never clears it.
        // No later sync of the copy can write the relationship again: they
        // run one at a time and read the rows after this one.
        let applied: Vec<i64> = pending
            .iter()
            .filter(|(_, r, s)| !want.contains(&self.rel(r.clone(), s.clone())))
            .map(|(id, _, _)| *id)
            .collect();
        if updates.is_empty() && applied.is_empty() {
            txn.rollback().await.ok();
            return Ok(updates);
        }
        // the deletes' provisional rows now (a revoke never gives anything);
        // the touches' only after the commit, under the lock the copies'
        // triggers take, for the rows that still imply them
        // (`provisional_touches`)
        let (deletes, touches): (Vec<Update>, Vec<Update>) = updates
            .iter()
            .cloned()
            .partition(|u| matches!(u, Update::Delete(_)));
        if let Some(m) = materializer {
            m.provisional(&txn, &deletes)
                .await
                .map_err(|e| failed(&e))?;
        }
        let fence = match (materializer, applied.is_empty()) {
            (Some(_), false) => Some(crate::materialize::new_fence_id()),
            _ => None,
        };
        let mut writes: Vec<Vec<Update>> = updates.chunks(CHUNK).map(<[Update]>::to_vec).collect();
        if let Some(f) = &fence {
            let touch = Update::Touch(crate::materialize::fence_rel(f));
            match writes.last_mut() {
                Some(last) => last.push(touch),
                None => writes.push(vec![touch]),
            }
        }
        let mut last = None;
        for chunk in &writes {
            let token = authz.write(chunk).await.map_err(|e| failed(&e))?;
            crate::roles::record_role_writes(&txn, chunk, &token)
                .await
                .map_err(|e| failed(&e))?;
            last = Some(token);
        }
        if !applied.is_empty() {
            txn.execute_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                "UPDATE authz_copy_pending SET applied_at = now(), applied_token = $2, \
                 applied_fence = $3 WHERE id = ANY($1) AND applied_at IS NULL",
                [applied.into(), last.into(), fence.into()],
            ))
            .await
            .map_err(|e| failed(&e))?;
        }
        txn.commit().await.map_err(|e| failed(&e))?;
        if let Some(m) = materializer {
            if let Err(e) = self.provisional_touches(db, m, resource, &touches).await {
                // best effort: the materializer applies the touches from
                // SpiceDB's change stream
                tracing::warn!(copy = %self.owns(), error = %e,
                    "copies: the provisional rows of a sync's touches");
            }
        }
        Ok(updates)
    }

    /// The provisional rows of a sync's touches, in a transaction of their
    /// own after the sync's commit: under the checkpoint row's lock, which
    /// a copy's trigger takes (`FOR SHARE`) before it revokes a removal and
    /// holds until its commit, so a removal in flight commits first and the
    /// next one revokes after this; then only the touches the committed rows
    /// still imply. Written in the sync's own transaction (before its
    /// SpiceDB write, from the rows it read first), a touch whose row a
    /// removal deleted meanwhile came back after the removal's commit had
    /// revoked it (the insert waits on the removal's deletes, then inserts
    /// once it commits) and stayed until a batch held the removal again.
    async fn provisional_touches(
        &self,
        db: &DatabaseConnection,
        m: &MaterializerSlice,
        resource: Option<&str>,
        touches: &[Update],
    ) -> Result<(), SyncError> {
        if touches.is_empty() {
            return Ok(());
        }
        let failed = |e: &dyn std::fmt::Display| SyncError::Failed(e.to_string());
        let txn = db.begin().await.map_err(|e| failed(&e))?;
        txn.execute_unprepared(
            "DO $$ BEGIN IF to_regclass('public.authz_checkpoint') IS NOT NULL THEN \
               PERFORM 1 FROM public.authz_checkpoint WHERE id = 1 FOR UPDATE; \
             END IF; END $$",
        )
        .await
        .map_err(|e| failed(&e))?;
        let still = self.expected(&txn, resource).await?;
        let touches: Vec<Update> = touches
            .iter()
            .filter(|u| still.contains(u.rel()))
            .cloned()
            .collect();
        if touches.is_empty() {
            txn.rollback().await.ok();
            return Ok(());
        }
        m.provisional(&txn, &touches)
            .await
            .map_err(|e| failed(&e))?;
        txn.commit().await.map_err(|e| failed(&e))
    }
}

/// The queue the copy triggers write to (see [`install_triggers`]).
pub const QUEUE_TABLE: &str = "authz_copy_queue";

/// What a copy's trigger leaves for the materializer: a removal it
/// revoked in the writing transaction, until SpiceDB and the materialized
/// tables agree with the rows (see [`install_triggers`]).
pub const PENDING_TABLE: &str = "authz_copy_pending";

/// The version of the copy DDL (the trigger function, the revoke and add
/// functions, and the rule format they read). [`ensure_queue_ddl`]
/// installs the functions only over an older version (recorded in
/// `authz_copy_ddl`), never over a newer one and never again over the same
/// one, so processes of two versions running at once (a rolling deploy)
/// never replace each other's functions back and forth. The functions read
/// only the revoke rules of this version (`authz_revoke_rules.version`).
pub const COPY_DDL_VERSION: i32 = 4;

/// The tables (idempotent, every version).
const QUEUE_TABLES: &str = r#"
CREATE TABLE IF NOT EXISTS authz_copy_ddl (
  id int PRIMARY KEY CHECK (id = 1),
  version int NOT NULL
);
REVOKE ALL ON authz_copy_ddl FROM PUBLIC;
CREATE TABLE IF NOT EXISTS authz_copy_queue (
  id bigserial PRIMARY KEY,
  copy text NOT NULL,
  resource text NOT NULL,
  queued_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS authz_copy_queue_copy ON authz_copy_queue (copy, id);
REVOKE ALL ON authz_copy_queue FROM PUBLIC;
CREATE TABLE IF NOT EXISTS authz_copy_pending (
  id bigserial PRIMARY KEY,
  copy text NOT NULL,
  resource text NOT NULL,
  subject text NOT NULL,
  queued_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE authz_copy_pending ADD COLUMN IF NOT EXISTS applied_at timestamptz;
ALTER TABLE authz_copy_pending ADD COLUMN IF NOT EXISTS applied_token text;
ALTER TABLE authz_copy_pending ADD COLUMN IF NOT EXISTS applied_fence text;
CREATE INDEX IF NOT EXISTS authz_copy_pending_key ON authz_copy_pending (copy, resource);
REVOKE ALL ON authz_copy_pending FROM PUBLIC;
CREATE TABLE IF NOT EXISTS authz_revoke_rule_sets (
  digest text PRIMARY KEY,
  version int NOT NULL,
  seen_at timestamptz NOT NULL DEFAULT now()
);
REVOKE ALL ON authz_revoke_rule_sets FROM PUBLIC;
CREATE TABLE IF NOT EXISTS authz_revoke_rules (
  digest text NOT NULL REFERENCES authz_revoke_rule_sets (digest) ON DELETE CASCADE,
  version int NOT NULL,
  resource_type text NOT NULL,
  relation text NOT NULL,
  user_type text NOT NULL,
  fallback_like text[] NOT NULL,
  seed_perms text[] NOT NULL,
  direct_perms text[] NOT NULL,
  arrow_names text[] NOT NULL,
  PRIMARY KEY (digest, resource_type, relation, user_type)
);
CREATE INDEX IF NOT EXISTS authz_revoke_rules_rel ON authz_revoke_rules (resource_type, relation, user_type);
REVOKE ALL ON authz_revoke_rules FROM PUBLIC;
"#;

/// The functions of [`COPY_DDL_VERSION`] (installed by [`ensure_queue_ddl`]
/// over an older version only).
///
/// - `parton_authz_revoke(type, id, relation, user_type, user)`: the user
///   loses `<type>:<id>#<relation>` in the materialized tables, precisely:
///   its direct grants on the object; the sets that can derive from the
///   removed relationship (that object's own sets, then every set granted
///   through one of them, transitively, that the user is in: the edges are
///   `authz_grant` rows) and, for set kinds whose membership the grants
///   cannot follow (`fallback_like`: a relation with nested subject sets, a
///   permission through the hierarchy, one not materialized), every set of
///   the kind the user is in; of those it keeps the ones the remaining
///   grants still give the user (a least fixpoint over the same edges), and
///   leaves every other set alone. `false` without rules (no materializer).
/// - `parton_authz_add(type, id, relation, user_type, user, at)`: the
///   opposite, provisional (`provisional_at = at`): the user joins the set
///   and every set granted through it, transitively.
/// - `parton_copy_enqueue()`: the copies' row trigger (see
///   [`install_triggers`]).
const QUEUE_FUNCTIONS: &str = r#"
DROP TABLE IF EXISTS authz_revoke_rule;
CREATE OR REPLACE FUNCTION parton_authz_revoke(rt text, o text, rel text, ut text, u text) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public AS $f$
DECLARE fb text[]; sp text[]; dp text[]; an text[]; cl text[]; kept text[] := '{}'; more text[];
BEGIN
  IF to_regclass('public.authz_member') IS NULL OR to_regclass('public.authz_grant') IS NULL THEN
    RETURN false;
  END IF;
  PERFORM 1 FROM public.authz_revoke_rules
    WHERE version = {V} AND resource_type = rt AND relation = rel AND user_type = ut;
  IF NOT FOUND THEN RETURN false; END IF;
  fb := ARRAY(SELECT DISTINCT x FROM public.authz_revoke_rules r, unnest(r.fallback_like) x
    WHERE r.version = {V} AND r.resource_type = rt AND r.relation = rel AND r.user_type = ut);
  sp := ARRAY(SELECT DISTINCT x FROM public.authz_revoke_rules r, unnest(r.seed_perms) x
    WHERE r.version = {V} AND r.resource_type = rt AND r.relation = rel AND r.user_type = ut);
  dp := ARRAY(SELECT DISTINCT x FROM public.authz_revoke_rules r, unnest(r.direct_perms) x
    WHERE r.version = {V} AND r.resource_type = rt AND r.relation = rel AND r.user_type = ut);
  an := ARRAY(SELECT DISTINCT x FROM public.authz_revoke_rules r, unnest(r.arrow_names) x
    WHERE r.version = {V} AND r.resource_type = rt AND r.relation = rel AND r.user_type = ut);
  -- the grants the relationship gave the user on the object
  DELETE FROM public.authz_grant WHERE resource_type = rt AND resource_id = o
    AND ((set_id = ut || ':' || u AND permission = ANY (dp))
      OR set_id = ANY (ARRAY(SELECT ut || ':' || u || '#' || x FROM unnest(an) x)));
  -- the sets that can derive from it: the object's own, those of kinds the
  -- grants cannot follow, and every set (the user is in) granted through one
  WITH RECURSIVE c(s) AS (
      SELECT x FROM (
        SELECT rt || ':' || o || '#' || rel
        UNION SELECT rt || ':' || o || '#' || p FROM unnest(sp) p
        UNION SELECT m.set_id FROM public.authz_member m
          WHERE m.user_id = u AND m.set_id LIKE ANY (fb)
      ) seeds(x)
    UNION
      SELECT g.resource_type || ':' || g.resource_id || '#' || g.permission
      FROM public.authz_grant g JOIN c ON g.set_id = c.s
      WHERE EXISTS (SELECT 1 FROM public.authz_member m WHERE m.user_id = u
        AND m.set_id = g.resource_type || ':' || g.resource_id || '#' || g.permission)
  )
  SELECT ARRAY(SELECT s FROM c) INTO cl;
  -- of those, what the remaining grants still give the user
  LOOP
    more := ARRAY(
      SELECT q.x FROM (
        SELECT x, split_part(x, ':', 1) AS t, substring(x from '#([^#]*)$') AS p FROM unnest(cl) x
      ) q
      WHERE q.p IS NOT NULL AND NOT (q.x = ANY (kept)) AND EXISTS (
        SELECT 1 FROM public.authz_grant g
        WHERE g.resource_type = q.t
          AND g.resource_id = substr(q.x, length(q.t) + 2, length(q.x) - length(q.t) - length(q.p) - 2)
          AND g.permission = q.p
          AND (g.set_id IN (ut || ':' || u, '*')
            OR (EXISTS (SELECT 1 FROM public.authz_member m WHERE m.set_id = g.set_id AND m.user_id = u)
                AND (NOT (g.set_id = ANY (cl)) OR g.set_id = ANY (kept))))));
    EXIT WHEN cardinality(more) = 0;
    kept := kept || more;
  END LOOP;
  DELETE FROM public.authz_member WHERE user_id = u AND set_id = ANY (cl) AND NOT (set_id = ANY (kept));
  RETURN true;
END
$f$;
REVOKE ALL ON FUNCTION parton_authz_revoke(text, text, text, text, text) FROM PUBLIC;
CREATE OR REPLACE FUNCTION parton_authz_add(rt text, o text, rel text, ut text, u text, at bigint) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public AS $f$
DECLARE dp text[];
BEGIN
  IF to_regclass('public.authz_member') IS NULL OR to_regclass('public.authz_grant') IS NULL THEN
    RETURN false;
  END IF;
  PERFORM 1 FROM public.authz_revoke_rules
    WHERE version = {V} AND resource_type = rt AND relation = rel AND user_type = ut;
  IF NOT FOUND THEN RETURN false; END IF;
  dp := ARRAY(SELECT DISTINCT x FROM public.authz_revoke_rules r, unnest(r.direct_perms) x
    WHERE r.version = {V} AND r.resource_type = rt AND r.relation = rel AND r.user_type = ut);
  INSERT INTO public.authz_member (set_id, user_id, provisional_at) VALUES
    (rt || ':' || o || '#' || rel, u, at), (ut || ':' || u, u, at)
    ON CONFLICT DO NOTHING;
  INSERT INTO public.authz_grant (resource_type, resource_id, permission, set_id, provisional_at)
    SELECT rt, o, p, ut || ':' || u, at FROM unnest(dp) p
    ON CONFLICT DO NOTHING;
  -- every set granted through one the user is now in (that a grant uses)
  WITH RECURSIVE c(s) AS (
      SELECT x FROM (
        SELECT rt || ':' || o || '#' || rel
        UNION SELECT rt || ':' || o || '#' || p FROM unnest(dp) p
      ) seeds(x)
    UNION
      SELECT g.resource_type || ':' || g.resource_id || '#' || g.permission
      FROM public.authz_grant g JOIN c ON g.set_id = c.s
      WHERE EXISTS (SELECT 1 FROM public.authz_grant g2
        WHERE g2.set_id = g.resource_type || ':' || g.resource_id || '#' || g.permission)
  )
  INSERT INTO public.authz_member (set_id, user_id, provisional_at)
    SELECT c.s, u, at FROM c WHERE EXISTS (SELECT 1 FROM public.authz_grant g3 WHERE g3.set_id = c.s)
    ON CONFLICT DO NOTHING;
  RETURN true;
END
$f$;
REVOKE ALL ON FUNCTION parton_authz_add(text, text, text, text, text, bigint) FROM PUBLIC;
CREATE OR REPLACE FUNCTION parton_authz_revoke_object(rt text, o text, rel text, st text, s text) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public AS $f$
DECLARE ut text; fb text[]; sp text[]; an text[]; subs text[]; us text[];
BEGIN
  IF to_regclass('public.authz_member') IS NULL OR to_regclass('public.authz_grant') IS NULL THEN
    RETURN false;
  END IF;
  -- the rules are the relation's (written for the user type); none for a
  -- user subject (parton_authz_revoke's)
  SELECT r.user_type INTO ut FROM public.authz_revoke_rules r
    WHERE r.version = {V} AND r.resource_type = rt AND r.relation = rel AND r.user_type <> st LIMIT 1;
  IF ut IS NULL THEN RETURN false; END IF;
  fb := ARRAY(SELECT DISTINCT x FROM public.authz_revoke_rules r, unnest(r.fallback_like) x
    WHERE r.version = {V} AND r.resource_type = rt AND r.relation = rel AND r.user_type = ut);
  sp := ARRAY(SELECT DISTINCT x FROM public.authz_revoke_rules r, unnest(r.seed_perms) x
    WHERE r.version = {V} AND r.resource_type = rt AND r.relation = rel AND r.user_type = ut);
  an := ARRAY(SELECT DISTINCT x FROM public.authz_revoke_rules r, unnest(r.arrow_names) x
    WHERE r.version = {V} AND r.resource_type = rt AND r.relation = rel AND r.user_type = ut);
  -- the object's sets the relationship granted through (`rel->name`)
  subs := ARRAY(SELECT st || ':' || s || '#' || x FROM unnest(an) x);
  -- who they reached, then the object's grants through them go
  us := ARRAY(SELECT DISTINCT m.user_id FROM public.authz_member m WHERE m.set_id = ANY (subs));
  DELETE FROM public.authz_grant WHERE resource_type = rt AND resource_id = o AND set_id = ANY (subs);
  -- nobody is in the object's sets the relation feeds and no kind needs the
  -- fallback: nothing derived from it through them (a deleted document's
  -- own sets, usually), so no walk per user
  IF cardinality(fb) = 0 AND NOT EXISTS (SELECT 1 FROM public.authz_member m
      WHERE m.set_id = ANY (ARRAY(SELECT rt || ':' || o || '#' || x FROM unnest(sp || rel) x))) THEN
    RETURN true;
  END IF;
  -- each of them leaves what can derive from it, as parton_authz_revoke
  -- takes a user out (the same walk over the grants, the same fallback,
  -- the same least fixpoint of what the remaining grants still give),
  -- all of them in one statement: c(u, x) is each user's sets that can
  -- derive from it, k(u, x) those of them the user keeps
  WITH RECURSIVE c(u, x) AS (
      SELECT us.u, seeds.y FROM unnest(us) AS us(u), LATERAL (
          SELECT rt || ':' || o || '#' || rel
          UNION SELECT rt || ':' || o || '#' || p FROM unnest(sp) p
          UNION SELECT m.set_id FROM public.authz_member m
            WHERE m.user_id = us.u AND m.set_id LIKE ANY (fb)
        ) seeds(y)
    UNION
      SELECT c.u, g.resource_type || ':' || g.resource_id || '#' || g.permission
      FROM public.authz_grant g JOIN c ON g.set_id = c.x
      WHERE EXISTS (SELECT 1 FROM public.authz_member m WHERE m.user_id = c.u
        AND m.set_id = g.resource_type || ':' || g.resource_id || '#' || g.permission)
  ),
  q(u, x, t, id, p) AS (
    SELECT c.u, c.x, z.t, substr(c.x, length(z.t) + 2, length(c.x) - length(z.t) - length(z.p) - 2), z.p
    FROM c, LATERAL (SELECT split_part(c.x, ':', 1) AS t, substring(c.x from '#([^#]*)$') AS p) z
    WHERE z.p IS NOT NULL
  ),
  k(u, x) AS (
      SELECT q.u, q.x FROM q
      WHERE EXISTS (
        SELECT 1 FROM public.authz_grant g
        WHERE g.resource_type = q.t AND g.resource_id = q.id AND g.permission = q.p
          AND (g.set_id IN (ut || ':' || q.u, '*')
            OR (EXISTS (SELECT 1 FROM public.authz_member m WHERE m.set_id = g.set_id AND m.user_id = q.u)
                AND NOT EXISTS (SELECT 1 FROM c c2 WHERE c2.u = q.u AND c2.x = g.set_id))))
    UNION
      SELECT q.u, q.x FROM q
      JOIN public.authz_grant g ON g.resource_type = q.t AND g.resource_id = q.id AND g.permission = q.p
      JOIN k ON k.u = q.u AND k.x = g.set_id
      WHERE EXISTS (SELECT 1 FROM public.authz_member m WHERE m.set_id = g.set_id AND m.user_id = q.u)
  )
  DELETE FROM public.authz_member m USING c
  WHERE m.user_id = c.u AND m.set_id = c.x
    AND NOT EXISTS (SELECT 1 FROM k WHERE k.u = c.u AND k.x = c.x);
  RETURN true;
END
$f$;
REVOKE ALL ON FUNCTION parton_authz_revoke_object(text, text, text, text, text) FROM PUBLIC;
CREATE OR REPLACE FUNCTION parton_copy_enqueue() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public AS $f$
DECLARE o text; n text; os text; ns text; removed boolean; had boolean;
BEGIN
  -- parton-copy-ddl {V}
  IF TG_OP <> 'INSERT' THEN o := to_jsonb(OLD) ->> TG_ARGV[1]; END IF;
  IF TG_OP <> 'DELETE' THEN n := to_jsonb(NEW) ->> TG_ARGV[1]; END IF;
  IF o IS NOT NULL THEN
    INSERT INTO public.authz_copy_queue (copy, resource) VALUES (TG_ARGV[0], o);
  END IF;
  IF n IS NOT NULL AND n IS DISTINCT FROM o THEN
    INSERT INTO public.authz_copy_queue (copy, resource) VALUES (TG_ARGV[0], n);
  END IF;
  -- a removal fails closed in this transaction: of a user's relationship,
  -- the user leaves the sets that derive from it (parton_authz_revoke); of
  -- an object's (a client, a location), every user it gave anything
  -- through the relationship leaves those sets
  -- (parton_authz_revoke_object); the materializer keeps it so
  -- (authz_copy_pending) until SpiceDB agrees
  IF TG_NARGS >= 7 AND TG_ARGV[5] <> '' AND TG_OP <> 'INSERT' AND o IS NOT NULL
     AND to_regclass('public.authz_checkpoint') IS NOT NULL THEN
    os := to_jsonb(OLD) ->> TG_ARGV[5];
    IF TG_OP <> 'DELETE' THEN ns := to_jsonb(NEW) ->> TG_ARGV[5]; END IF;
    removed := TG_OP = 'DELETE' OR o IS DISTINCT FROM n OR os IS DISTINCT FROM ns;
    had := true;
    IF TG_ARGV[6] = 'filtered' AND TG_NARGS >= 8 AND TG_ARGV[7] <> '' THEN
      -- a filtered copy: the old row held the relationship only if it
      -- passed the filter, and an update keeps it unless the new row fails
      -- (the row as its table, so the filter's columns read as in the
      -- copy's own query, qualified by the table name or not)
      EXECUTE format('SELECT EXISTS (SELECT 1 FROM (SELECT ($1::%s).*) AS %I WHERE %s)',
        TG_RELID::regclass, TG_TABLE_NAME, TG_ARGV[7]) INTO had USING OLD;
      IF had AND NOT removed THEN
        EXECUTE format('SELECT NOT EXISTS (SELECT 1 FROM (SELECT ($1::%s).*) AS %I WHERE %s)',
          TG_RELID::regclass, TG_TABLE_NAME, TG_ARGV[7]) INTO removed USING NEW;
      END IF;
    ELSIF TG_ARGV[6] = 'filtered' THEN
      removed := true;
    END IF;
    IF os IS NOT NULL AND had AND removed THEN
      -- after any materializer batch in flight has committed, and before
      -- the next one reads what is pending (it locks this row for update)
      PERFORM 1 FROM public.authz_checkpoint WHERE id = 1 FOR SHARE;
      IF public.parton_authz_revoke(TG_ARGV[2], o, TG_ARGV[3], TG_ARGV[4], os)
         OR public.parton_authz_revoke_object(TG_ARGV[2], o, TG_ARGV[3], TG_ARGV[4], os) THEN
        INSERT INTO public.authz_copy_pending (copy, resource, subject) VALUES (TG_ARGV[0], o, os);
      END IF;
    END IF;
  END IF;
  -- a user's relationship is visible at once (provisional, after any
  -- revoke above): the user joins its set, gets its direct grants and joins
  -- the sets granted through them, until the materializer confirms them
  -- from SpiceDB (or drops them). An object's waits for SpiceDB (fails
  -- closed).
  IF TG_NARGS >= 7 AND TG_ARGV[5] <> '' AND TG_ARGV[6] = 'plain' AND TG_OP <> 'DELETE' AND n IS NOT NULL
     AND to_regclass('public.authz_checkpoint') IS NOT NULL THEN
    ns := to_jsonb(NEW) ->> TG_ARGV[5];
    IF ns IS NOT NULL THEN
      PERFORM 1 FROM public.authz_checkpoint WHERE id = 1 FOR SHARE;
      PERFORM public.parton_authz_add(TG_ARGV[2], n, TG_ARGV[3], TG_ARGV[4], ns,
        extract(epoch FROM clock_timestamp())::bigint);
    END IF;
  END IF;
  RETURN NULL;
END
$f$;
REVOKE ALL ON FUNCTION parton_copy_enqueue() FROM PUBLIC;
"#;

/// The set forms of `parton_authz_revoke` / `parton_authz_add` (the
/// materializer's: it re-revokes held removals and writes provisional rows
/// with one call per batch, not one per relationship). Same rules (this
/// version's), same rows: `parton_authz_revoke_set(types, ids, relations,
/// user_type, users)` takes each user out of what their relationship can
/// derive, all at once (several removals of one user walk their union, so
/// it revokes at least what the calls one by one would); it returns the
/// 1-based positions that have no rules (the caller revokes those the
/// coarse way). `parton_authz_add_set(..., at)` is the provisional
/// addition. Installed on every start (`CREATE OR REPLACE`, under the DDL
/// lock): only this version's code calls them, and a version that changes
/// them names them anew.
const SET_FUNCTIONS: &str = r#"
CREATE OR REPLACE FUNCTION parton_authz_revoke_set(rts text[], os text[], rels text[], ut text, us text[]) RETURNS int[]
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp AS $f$
DECLARE missing int[]; n bigint;
BEGIN
  IF to_regclass('public.authz_member') IS NULL OR to_regclass('public.authz_grant') IS NULL THEN
    RETURN ARRAY(SELECT generate_subscripts(rts, 1));
  END IF;
  DROP TABLE IF EXISTS pg_temp.parton_rv_rule, pg_temp.parton_rv_in, pg_temp.parton_rv_c,
    pg_temp.parton_rv_g;
  CREATE TEMP TABLE parton_rv_rule ON COMMIT DROP AS
    SELECT k.rt, k.rel,
      ARRAY(SELECT DISTINCT x FROM public.authz_revoke_rules r, unnest(r.fallback_like) x
        WHERE r.version = {V} AND r.resource_type = k.rt AND r.relation = k.rel AND r.user_type = ut) AS fb,
      ARRAY(SELECT DISTINCT x FROM public.authz_revoke_rules r, unnest(r.seed_perms) x
        WHERE r.version = {V} AND r.resource_type = k.rt AND r.relation = k.rel AND r.user_type = ut) AS sp,
      ARRAY(SELECT DISTINCT x FROM public.authz_revoke_rules r, unnest(r.direct_perms) x
        WHERE r.version = {V} AND r.resource_type = k.rt AND r.relation = k.rel AND r.user_type = ut) AS dp,
      ARRAY(SELECT DISTINCT x FROM public.authz_revoke_rules r, unnest(r.arrow_names) x
        WHERE r.version = {V} AND r.resource_type = k.rt AND r.relation = k.rel AND r.user_type = ut) AS an
    FROM (SELECT DISTINCT t.rt, t.rel FROM unnest(rts, rels) AS t(rt, rel)) k
    WHERE EXISTS (SELECT 1 FROM public.authz_revoke_rules r
      WHERE r.version = {V} AND r.resource_type = k.rt AND r.relation = k.rel AND r.user_type = ut);
  CREATE TEMP TABLE parton_rv_in ON COMMIT DROP AS
    SELECT i.rt, i.o, i.rel, i.u, k.fb, k.sp, k.dp, k.an
    FROM unnest(rts, os, rels, us) AS i(rt, o, rel, u) JOIN pg_temp.parton_rv_rule k USING (rt, rel);
  missing := ARRAY(SELECT i.n::int FROM unnest(rts, rels) WITH ORDINALITY AS i(rt, rel, n)
    WHERE NOT EXISTS (SELECT 1 FROM pg_temp.parton_rv_rule k WHERE k.rt = i.rt AND k.rel = i.rel));
  ANALYZE pg_temp.parton_rv_in;
  -- the grants each relationship gave its user on its object, by key (an
  -- object's grants can be one per user: never scanned per removal)
  CREATE TEMP TABLE parton_rv_g ON COMMIT DROP AS
    SELECT DISTINCT i.rt, i.o, d.p, ut || ':' || i.u AS s
    FROM pg_temp.parton_rv_in i, unnest(i.dp) AS d(p);
  ANALYZE pg_temp.parton_rv_g;
  DELETE FROM public.authz_grant g USING pg_temp.parton_rv_g k
    WHERE g.resource_type = k.rt AND g.resource_id = k.o AND g.permission = k.p AND g.set_id = k.s;
  DELETE FROM public.authz_grant g
    USING (SELECT DISTINCT i.rt, i.o, ut || ':' || i.u || '#' || x AS s
           FROM pg_temp.parton_rv_in i, unnest(i.an) AS x) k
    WHERE g.set_id = k.s AND g.resource_type = k.rt AND g.resource_id = k.o;
  -- per user, the sets that can derive from their removals: the objects'
  -- own, those of kinds the grants cannot follow, and every set (the user
  -- is in) granted through one
  CREATE TEMP TABLE parton_rv_c ON COMMIT DROP AS
  WITH RECURSIVE c(u, s) AS (
      SELECT seeds.u, seeds.s FROM (
        SELECT i.u, i.rt || ':' || i.o || '#' || i.rel AS s FROM pg_temp.parton_rv_in i
        UNION SELECT i.u, i.rt || ':' || i.o || '#' || p FROM pg_temp.parton_rv_in i, unnest(i.sp) p
        UNION SELECT m.user_id, m.set_id FROM pg_temp.parton_rv_in i
          JOIN public.authz_member m ON m.user_id = i.u AND m.set_id LIKE ANY (i.fb)
      ) seeds(u, s)
    UNION
      SELECT c.u, g.resource_type || ':' || g.resource_id || '#' || g.permission
      FROM c JOIN public.authz_grant g ON g.set_id = c.s
      WHERE EXISTS (SELECT 1 FROM public.authz_member m WHERE m.user_id = c.u
        AND m.set_id = g.resource_type || ':' || g.resource_id || '#' || g.permission)
  )
  SELECT q.u, q.s, q.t, substr(q.s, length(q.t) + 2, length(q.s) - length(q.t) - length(q.p) - 2) AS id,
    q.p, false AS kept
  FROM (SELECT DISTINCT c.u, c.s, split_part(c.s, ':', 1) AS t, substring(c.s from '#([^#]*)$') AS p FROM c) q
  WHERE q.p IS NOT NULL;
  CREATE INDEX ON pg_temp.parton_rv_c (u, s);
  ANALYZE pg_temp.parton_rv_c;
  -- of those, what the remaining grants still give each user
  LOOP
    UPDATE pg_temp.parton_rv_c q SET kept = true
    WHERE NOT q.kept AND EXISTS (
      SELECT 1 FROM public.authz_grant g
      WHERE g.resource_type = q.t AND g.resource_id = q.id AND g.permission = q.p
        AND (g.set_id IN (ut || ':' || q.u, '*')
          OR (EXISTS (SELECT 1 FROM public.authz_member m WHERE m.set_id = g.set_id AND m.user_id = q.u)
              AND NOT EXISTS (SELECT 1 FROM pg_temp.parton_rv_c c2
                WHERE c2.u = q.u AND c2.s = g.set_id AND NOT c2.kept))));
    GET DIAGNOSTICS n = ROW_COUNT;
    EXIT WHEN n = 0;
  END LOOP;
  DELETE FROM public.authz_member m USING pg_temp.parton_rv_c c
    WHERE m.user_id = c.u AND m.set_id = c.s AND NOT c.kept;
  RETURN missing;
END
$f$;
REVOKE ALL ON FUNCTION parton_authz_revoke_set(text[], text[], text[], text, text[]) FROM PUBLIC;
CREATE OR REPLACE FUNCTION parton_authz_add_set(rts text[], os text[], rels text[], ut text, us text[], at bigint) RETURNS int[]
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp AS $f$
DECLARE missing int[];
BEGIN
  IF to_regclass('public.authz_member') IS NULL OR to_regclass('public.authz_grant') IS NULL THEN
    RETURN ARRAY(SELECT generate_subscripts(rts, 1));
  END IF;
  DROP TABLE IF EXISTS pg_temp.parton_ad_in;
  CREATE TEMP TABLE parton_ad_in ON COMMIT DROP AS
    SELECT i.rt, i.o, i.rel, i.u, k.dp
    FROM unnest(rts, os, rels, us) AS i(rt, o, rel, u)
    JOIN (SELECT DISTINCT t.rt, t.rel,
            ARRAY(SELECT DISTINCT x FROM public.authz_revoke_rules r, unnest(r.direct_perms) x
              WHERE r.version = {V} AND r.resource_type = t.rt AND r.relation = t.rel AND r.user_type = ut) AS dp
          FROM unnest(rts, rels) AS t(rt, rel)
          WHERE EXISTS (SELECT 1 FROM public.authz_revoke_rules r
            WHERE r.version = {V} AND r.resource_type = t.rt AND r.relation = t.rel AND r.user_type = ut)) k
      USING (rt, rel);
  missing := ARRAY(SELECT i.n::int FROM unnest(rts, rels) WITH ORDINALITY AS i(rt, rel, n)
    WHERE NOT EXISTS (SELECT 1 FROM public.authz_revoke_rules r
      WHERE r.version = {V} AND r.resource_type = i.rt AND r.relation = i.rel AND r.user_type = ut));
  INSERT INTO public.authz_member (set_id, user_id, provisional_at)
    SELECT DISTINCT x.s, x.u, at FROM (
      SELECT i.rt || ':' || i.o || '#' || i.rel AS s, i.u FROM pg_temp.parton_ad_in i
      UNION SELECT ut || ':' || i.u, i.u FROM pg_temp.parton_ad_in i) x
    ON CONFLICT DO NOTHING;
  INSERT INTO public.authz_grant (resource_type, resource_id, permission, set_id, provisional_at)
    SELECT DISTINCT i.rt, i.o, p, ut || ':' || i.u, at FROM pg_temp.parton_ad_in i, unnest(i.dp) p
    ON CONFLICT DO NOTHING;
  -- every set granted through one each user is now in (that a grant uses)
  WITH RECURSIVE c(u, s) AS (
      SELECT seeds.u, seeds.s FROM (
        SELECT i.u, i.rt || ':' || i.o || '#' || i.rel AS s FROM pg_temp.parton_ad_in i
        UNION SELECT i.u, i.rt || ':' || i.o || '#' || p FROM pg_temp.parton_ad_in i, unnest(i.dp) p
      ) seeds(u, s)
    UNION
      SELECT c.u, g.resource_type || ':' || g.resource_id || '#' || g.permission
      FROM c JOIN public.authz_grant g ON g.set_id = c.s
      WHERE EXISTS (SELECT 1 FROM public.authz_grant g2
        WHERE g2.set_id = g.resource_type || ':' || g.resource_id || '#' || g.permission)
  )
  INSERT INTO public.authz_member (set_id, user_id, provisional_at)
    SELECT DISTINCT c.s, c.u, at FROM c WHERE EXISTS (SELECT 1 FROM public.authz_grant g3 WHERE g3.set_id = c.s)
    ON CONFLICT DO NOTHING;
  RETURN missing;
END
$f$;
REVOKE ALL ON FUNCTION parton_authz_add_set(text[], text[], text[], text, text[], bigint) FROM PUBLIC;
"#;

/// [`QUEUE_FUNCTIONS`] for this version.
fn queue_functions() -> String {
    QUEUE_FUNCTIONS.replace("{V}", &COPY_DDL_VERSION.to_string())
}

/// [`SET_FUNCTIONS`] for this version.
fn set_functions() -> String {
    SET_FUNCTIONS.replace("{V}", &COPY_DDL_VERSION.to_string())
}

/// Install the copy tables (idempotent) and, unless a version at least as
/// new is installed already, the functions of [`COPY_DDL_VERSION`], in one
/// transaction (a savepoint inside `db`'s) under an advisory lock (concurrent
/// `CREATE OR REPLACE` collide). Returns whether the functions were
/// (re)installed. Shared with the materializer, which writes the revoke rules
/// on `READY` (it alone knows which sets a relation feeds). Postgres only.
///
/// A start where nothing changed (this version recorded, its functions
/// installed and each carrying this build's marker and its own fingerprint:
/// [`queue_ddl`]) reads the catalog only: no lock on the queue tables, which the copies'
/// triggers write in requests. Otherwise it runs under a lock timeout
/// ([`parton_sea_orm::ddl::DDL_LOCK_TIMEOUT`]), retried, then fails (the
/// start fails: security DDL). A function changed out of band (body or
/// grants) is reinstalled here and by [`repair_queue_functions`].
pub async fn ensure_queue_ddl<C: ConnectionTrait + TransactionTrait>(
    db: &C,
) -> Result<bool, sea_orm::DbErr> {
    if queue_ddl_current(db).await? {
        return Ok(false);
    }
    retry_lock_timeout(|| async {
        let txn = db.begin().await?;
        match queue_ddl_in(&txn).await {
            Ok(installed) => {
                txn.commit().await?;
                Ok(installed)
            }
            Err(e) => {
                txn.rollback().await.ok();
                Err(e)
            }
        }
    })
    .await
}

/// The copy functions of this build as one [`StartupDdl`] (never run as
/// such: [`ensure_queue_ddl`] installs them by version): its marker and the
/// functions' fingerprints (their definitions and grants) say whether what
/// is installed is exactly this build's, so a function replaced or granted
/// out of band is put back.
fn queue_ddl() -> StartupDdl {
    StartupDdl::new(
        "authz.copy",
        format!("{QUEUE_TABLES}{}{}", queue_functions(), set_functions()),
        COPY_FUNCTIONS
            .iter()
            .map(|f| DdlObject::function(*f))
            .collect(),
    )
}

/// Every function of [`QUEUE_FUNCTIONS`] and [`SET_FUNCTIONS`].
const COPY_FUNCTIONS: [&str; 6] = [
    "parton_authz_revoke(text, text, text, text, text)",
    "parton_authz_add(text, text, text, text, text, bigint)",
    "parton_authz_revoke_object(text, text, text, text, text)",
    "parton_copy_enqueue()",
    "parton_authz_revoke_set(text[], text[], text[], text, text[])",
    "parton_authz_add_set(text[], text[], text[], text, text[], bigint)",
];

/// Whether [`ensure_queue_ddl`] has nothing to do (catalog reads only).
async fn queue_ddl_current<C: ConnectionTrait>(db: &C) -> Result<bool, sea_orm::DbErr> {
    let row = db
        .query_one_raw(Statement::from_string(
            DbBackend::Postgres,
            "SELECT to_regclass('public.authz_copy_ddl') IS NOT NULL AS t",
        ))
        .await?;
    let table = row
        .as_ref()
        .and_then(|r| r.try_get::<bool>("", "t").ok())
        .unwrap_or(false);
    if !(table && queue_ddl().state(db).await?.0) {
        return Ok(false);
    }
    let have: Option<i32> = db
        .query_one_raw(Statement::from_string(
            DbBackend::Postgres,
            "SELECT version FROM authz_copy_ddl WHERE id = 1",
        ))
        .await?
        .and_then(|r| r.try_get::<i32>("", "version").ok());
    Ok(have == Some(COPY_DDL_VERSION) && functions_are_mine(db).await?)
}

async fn queue_ddl_in<T: ConnectionTrait>(txn: &T) -> Result<bool, sea_orm::DbErr> {
    txn.execute_unprepared(&lock_timeout_sql(DDL_LOCK_TIMEOUT))
        .await?;
    txn.execute_unprepared("SELECT pg_advisory_xact_lock(hashtext('parton.copy.ddl'))")
        .await?;
    txn.execute_unprepared(QUEUE_TABLES).await?;
    let have: Option<i32> = txn
        .query_one_raw(Statement::from_string(
            DbBackend::Postgres,
            "SELECT version FROM authz_copy_ddl WHERE id = 1",
        ))
        .await?
        .and_then(|r| r.try_get::<i32>("", "version").ok());
    let install = have.is_none_or(|v| v < COPY_DDL_VERSION);
    // this version's functions, changed out of band (a body or a grant)
    let drifted = have == Some(COPY_DDL_VERSION)
        && functions_are_mine(txn).await?
        && !queue_ddl().state(txn).await?.0;
    if install {
        txn.execute_unprepared(&queue_functions()).await?;
        txn.execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "INSERT INTO authz_copy_ddl (id, version) VALUES (1, $1) \
             ON CONFLICT (id) DO UPDATE SET version = EXCLUDED.version",
            [COPY_DDL_VERSION.into()],
        ))
        .await?;
    } else if have == Some(COPY_DDL_VERSION) && !functions_are_mine(txn).await? {
        // a process from before the version table (v1 replaced the functions
        // unconditionally) started again after the upgrade: put these back
        tracing::error!(
            mine = COPY_DDL_VERSION,
            "copies: an older version's functions replaced these (an old process started after the upgrade); reinstalled"
        );
        txn.execute_unprepared(&queue_functions()).await?;
    } else if drifted {
        tracing::error!(
            mine = COPY_DDL_VERSION,
            "copies: the copy functions were changed out of band; reinstalled"
        );
        txn.execute_unprepared(&queue_functions()).await?;
    } else if have.is_some_and(|v| v > COPY_DDL_VERSION) {
        tracing::info!(
            installed = have,
            mine = COPY_DDL_VERSION,
            "copies: a newer version's functions are installed; left as they are"
        );
    }
    txn.execute_unprepared(&set_functions()).await?;
    if have.is_none_or(|v| v <= COPY_DDL_VERSION) {
        // this build's functions: marked with their fingerprints
        queue_ddl().mark(txn).await?;
    }
    Ok(install)
}

/// The marker [`QUEUE_FUNCTIONS`]' trigger function carries.
fn ddl_marker() -> String {
    format!("-- parton-copy-ddl {COPY_DDL_VERSION}\n")
}

/// Whether the installed trigger function is this version's (it carries
/// the version's marker; one from before the version table does not).
async fn functions_are_mine<C: ConnectionTrait>(db: &C) -> Result<bool, sea_orm::DbErr> {
    let src: Option<String> = db
        .query_one_raw(Statement::from_string(
            DbBackend::Postgres,
            "SELECT prosrc FROM pg_proc WHERE proname = 'parton_copy_enqueue' \
             AND pronamespace = 'public'::regnamespace",
        ))
        .await?
        .and_then(|r| r.try_get::<String>("", "prosrc").ok());
    Ok(src.is_some_and(|s| s.contains(&ddl_marker())))
}

/// Put this version's copy functions back if a process of a version from
/// before the version table (which replaced them on every start, with no
/// version check) replaced them after the upgrade, or one was changed out
/// of band (its definition or grants no longer match its fingerprint).
/// Only while this version is the one recorded; cheap (catalog reads) when
/// nothing changed. The materializer runs it on every sweep.
pub async fn repair_queue_functions<C: ConnectionTrait + TransactionTrait>(
    db: &C,
) -> Result<bool, sea_orm::DbErr> {
    if db.get_database_backend() != DbBackend::Postgres
        || (functions_are_mine(db).await? && queue_functions_intact(db).await?)
    {
        return Ok(false);
    }
    let txn = db.begin().await?;
    txn.execute_unprepared("SELECT pg_advisory_xact_lock(hashtext('parton.copy.ddl'))")
        .await?;
    let have: Option<i32> = txn
        .query_one_raw(Statement::from_string(
            DbBackend::Postgres,
            "SELECT version FROM authz_copy_ddl WHERE id = 1",
        ))
        .await?
        .and_then(|r| r.try_get::<i32>("", "version").ok());
    let repair = have == Some(COPY_DDL_VERSION)
        && !(functions_are_mine(&txn).await? && queue_functions_intact(&txn).await?);
    if repair {
        tracing::error!(
            mine = COPY_DDL_VERSION,
            "copies: the copy functions were replaced (an old process started after the upgrade, \
             or a change out of band); reinstalled"
        );
        txn.execute_unprepared(&queue_functions()).await?;
        txn.execute_unprepared(&set_functions()).await?;
        queue_ddl().mark(&txn).await?;
    }
    txn.commit().await?;
    Ok(repair)
}

/// Whether the copy functions match the fingerprints they were marked with
/// (unmarked, as before the marks: taken as intact, the version check
/// decides).
async fn queue_functions_intact<C: ConnectionTrait>(db: &C) -> Result<bool, sea_orm::DbErr> {
    let ddl = queue_ddl();
    if ddl.state(db).await?.0 {
        return Ok(true);
    }
    // marked by another build (another marker) or never: not ours to judge
    let marker = ddl.marker();
    let row = db
        .query_one_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT count(*) FILTER (WHERE starts_with(coalesce(obj_description(to_regprocedure(f), 'pg_proc'), ''), $2))::bigint AS n \
             FROM unnest($1::text[]) f",
            [
                COPY_FUNCTIONS
                    .iter()
                    .map(|s| s.to_string())
                    .collect::<Vec<_>>()
                    .into(),
                marker.into(),
            ],
        ))
        .await?;
    let marked = row
        .and_then(|r| r.try_get::<i64>("", "n").ok())
        .unwrap_or(0);
    Ok(marked == 0)
}

/// The pending removals of copy `key` (for one resource, or all) no sync
/// has applied yet: `(id, resource, subject)`. Read before the rows are, so
/// each row's delete is visible to that read (they commit together).
async fn unapplied_pending<C: ConnectionTrait>(
    db: &C,
    key: &str,
    resource: Option<&str>,
) -> Result<Vec<(i64, String, String)>, SyncError> {
    let failed = |e: &dyn std::fmt::Display| SyncError::Failed(e.to_string());
    let exists = db
        .query_one_raw(Statement::from_string(
            DbBackend::Postgres,
            "SELECT to_regclass('public.authz_copy_pending') IS NOT NULL AS e",
        ))
        .await
        .map_err(|e| failed(&e))?
        .and_then(|r| r.try_get::<bool>("", "e").ok())
        .unwrap_or(false);
    if !exists {
        return Ok(vec![]);
    }
    let rows = db
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT id, resource, subject FROM authz_copy_pending \
             WHERE copy = $1 AND applied_at IS NULL AND ($2::text IS NULL OR resource = $2) \
             ORDER BY id",
            [key.into(), resource.map(str::to_string).into()],
        ))
        .await
        .map_err(|e| failed(&e))?;
    rows.iter()
        .map(|r| {
            Ok((
                r.try_get("", "id").map_err(|e| failed(&e))?,
                r.try_get("", "resource").map_err(|e| failed(&e))?,
                r.try_get("", "subject").map_err(|e| failed(&e))?,
            ))
        })
        .collect()
}

/// FNV-1a: a short stable name for a copy's trigger.
fn short_hash(s: &str) -> String {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in s.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    format!("{:012x}", h & 0xffff_ffff_ffff)
}

/// `source` as a trigger name part (`[a-z0-9_]`, at most 20 characters).
fn source_part(source: &str) -> String {
    source
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .take(20)
        .collect()
}

/// The trigger a copy gets for `source`.
pub fn trigger_name(source: &str, copy: &RelationCopy) -> String {
    format!(
        "parton_copy_{}_{}",
        source_part(source),
        short_hash(&format!("{}:{}", copy.table, copy.owns()))
    )
}

/// Make every write to a copy's table queue its resource: a row trigger
/// (`AFTER INSERT OR UPDATE OR DELETE`, so any writer: GraphQL, temporalize,
/// a workflow, plain SQL) adds the old and the new resource id to
/// [`QUEUE_TABLE`] in the writing transaction, and a [`CopyFollower`]
/// syncs them. Idempotent; the triggers `source` installed earlier for
/// copies no longer listed are dropped (with their queued rows). Postgres
/// only (a no-op elsewhere).
pub async fn install_triggers<C>(
    db: &C,
    source: &str,
    copies: &[RelationCopy],
) -> Result<(), SyncError>
where
    C: ConnectionTrait + TransactionTrait + Clone + Send + Sync + 'static,
{
    if db.get_database_backend() != DbBackend::Postgres {
        return Ok(());
    }
    let failed = |e: &dyn std::fmt::Display| SyncError::Failed(e.to_string());
    for c in copies {
        c.check()?;
    }
    ensure_queue_ddl(db).await.map_err(|e| failed(&e))?;
    let prefix = format!("parton_copy_{}_", source_part(source));
    let want: BTreeSet<(String, String)> = copies
        .iter()
        .map(|c| (c.table.clone(), trigger_name(source, c)))
        .collect();
    let have = db
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT c.relname AS t, g.tgname AS n, encode(g.tgargs, 'escape') AS a \
             FROM pg_trigger g JOIN pg_class c ON c.oid = g.tgrelid \
             WHERE NOT g.tgisinternal AND starts_with(g.tgname, $1)",
            [prefix.into()],
        ))
        .await
        .map_err(|e| failed(&e))?;
    for row in have {
        let t: String = row.try_get("", "t").map_err(|e| failed(&e))?;
        let n: String = row.try_get("", "n").map_err(|e| failed(&e))?;
        if want.contains(&(t.clone(), n.clone())) {
            continue;
        }
        // the copy key is the trigger's first argument
        let args: String = row.try_get("", "a").unwrap_or_default();
        let key = args.split("\\000").next().unwrap_or_default().to_string();
        // a trigger no copy has any more (rare): under a lock timeout
        retry_lock_timeout(|| async {
            let txn = db.begin().await?;
            let out = async {
                txn.execute_unprepared(&lock_timeout_sql(DDL_LOCK_TIMEOUT))
                    .await?;
                txn.execute_unprepared(&format!("DROP TRIGGER IF EXISTS \"{n}\" ON \"{t}\""))
                    .await
            }
            .await;
            match out {
                Ok(_) => txn.commit().await,
                Err(e) => {
                    txn.rollback().await.ok();
                    Err(e)
                }
            }
        })
        .await
        .map_err(|e| failed(&e))?;
        if !key.is_empty() {
            db.execute_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                "DELETE FROM authz_copy_queue WHERE copy = $1",
                [key.into()],
            ))
            .await
            .map_err(|e| failed(&e))?;
        }
    }
    for c in copies {
        let n = trigger_name(source, c);
        // identifiers checked by `check`; the copy key and column are plain.
        // Skipped when the trigger carries this text's marker (a start
        // where the copy did not change takes no lock on its table)
        let ddl = format!(
            "DROP TRIGGER IF EXISTS \"{n}\" ON \"{t}\"; \
             CREATE TRIGGER \"{n}\" AFTER INSERT OR UPDATE OR DELETE ON \"{t}\" \
             FOR EACH ROW EXECUTE FUNCTION parton_copy_enqueue('{key}', '{col}', '{rt}', '{rel}', '{st}', '{sc}', '{f}', '{ft}')",
            t = c.table,
            key = c.owns(),
            col = c.resource_column,
            rt = c.resource_type,
            rel = c.relation,
            st = c.subject_type,
            sc = c.revoke_column().unwrap_or_default(),
            f = if c.filter.is_some() { "filtered" } else { "plain" },
            ft = c.filter.as_deref().unwrap_or_default().replace('\'', "''"),
        );
        // security DDL: an old trigger (other arguments, a filter added
        // or dropped, disabled out of band) can leave a removal unrevoked,
        // so a start that cannot apply it fails (or, allowed, is unhealthy
        // until a background retry applies it: `parton_sea_orm::ddl`)
        StartupDdl::new(
            format!("copy.{n}"),
            ddl,
            vec![DdlObject::trigger(c.table.clone(), n.clone())],
        )
        .ensure_at_start(db)
        .await
        .map_err(|e| failed(&e))?;
    }
    Ok(())
}

/// Sync what the triggers queued for `copies`: up to `limit` queue rows are
/// taken (`SKIP LOCKED`, so several instances share the work), each
/// distinct resource is synced ([`RelationCopy::sync_resource`]), and the
/// rows are removed only if every sync succeeded (else they stay for the
/// next try). Returns how many resources were synced; `Ok(0)` when the
/// queue does not exist yet.
pub async fn drain(
    db: &DatabaseConnection,
    authz: &Authz,
    materializer: Option<&MaterializerSlice>,
    copies: &[RelationCopy],
    limit: u64,
) -> Result<usize, SyncError> {
    if db.get_database_backend() != DbBackend::Postgres || copies.is_empty() {
        return Ok(0);
    }
    let failed = |e: &dyn std::fmt::Display| SyncError::Failed(e.to_string());
    let exists = db
        .query_one_raw(Statement::from_string(
            DbBackend::Postgres,
            "SELECT to_regclass('public.authz_copy_queue') IS NOT NULL AS e",
        ))
        .await
        .map_err(|e| failed(&e))?
        .and_then(|r| r.try_get::<bool>("", "e").ok())
        .unwrap_or(false);
    if !exists {
        return Ok(0);
    }
    let keys: Vec<String> = copies.iter().map(RelationCopy::owns).collect();
    let txn = db.begin().await.map_err(|e| failed(&e))?;
    let rows = txn
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "DELETE FROM authz_copy_queue WHERE id IN (\
               SELECT id FROM authz_copy_queue WHERE copy = ANY($1) \
               ORDER BY id LIMIT $2 FOR UPDATE SKIP LOCKED) \
             RETURNING copy, resource",
            [keys.into(), (limit as i64).into()],
        ))
        .await
        .map_err(|e| failed(&e))?;
    let mut todo = BTreeSet::new();
    for r in rows {
        let c: String = r.try_get("", "copy").map_err(|e| failed(&e))?;
        let id: String = r.try_get("", "resource").map_err(|e| failed(&e))?;
        todo.insert((c, id));
    }
    for (key, id) in &todo {
        let Some(copy) = copies.iter().find(|c| &c.owns() == key) else {
            continue;
        };
        if let Err(e) = copy.sync_resource(db, authz, materializer, id).await {
            txn.rollback().await.ok();
            return Err(e);
        }
    }
    txn.commit().await.map_err(|e| failed(&e))?;
    Ok(todo.len())
}

/// Follows the copy queue: drains it ([`drain`]) every `every` (default
/// 250 ms), backing off after a failure (up to 30 s), until stopped, and
/// once more when stopped, so what the process wrote is in SpiceDB when it
/// ends (a command that writes a row and exits within a poll). Run one per
/// app (several instances share the queue safely).
pub struct CopyFollower {
    copies: Vec<RelationCopy>,
    every: std::time::Duration,
    stop: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    task: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl CopyFollower {
    pub fn new(copies: Vec<RelationCopy>) -> Self {
        CopyFollower {
            copies,
            every: std::time::Duration::from_millis(250),
            stop: Default::default(),
            task: Default::default(),
        }
    }

    /// How often the queue is polled.
    pub fn every(mut self, d: std::time::Duration) -> Self {
        self.every = d;
        self
    }

    /// Start following (a no-op without copies or off Postgres).
    pub fn start(
        &self,
        db: DatabaseConnection,
        authz: Authz,
        materializer: Option<std::sync::Arc<MaterializerSlice>>,
    ) {
        if self.copies.is_empty() || db.get_database_backend() != DbBackend::Postgres {
            return;
        }
        let (tx, mut rx) = tokio::sync::oneshot::channel::<()>();
        let copies = self.copies.clone();
        let every = self.every;
        let task = tokio::spawn(async move {
            let mut wait = every;
            loop {
                let stopping = tokio::select! {
                    _ = &mut rx => true,
                    _ = tokio::time::sleep(wait) => false,
                };
                // before the materializer is ready, its stream picks the
                // changes up
                let m = materializer.as_deref().filter(|m| m.is_ready());
                if stopping {
                    // what is queued now goes out before the process ends
                    // (bounded by `stop`'s wait); a failure leaves it
                    // queued for another instance or the next start
                    loop {
                        match drain(&db, &authz, m, &copies, 500).await {
                            Ok(n) if n > 0 => {}
                            Ok(_) => break,
                            Err(e) => {
                                tracing::warn!(error = %e,
                                    "copies: syncing queued rows at shutdown failed; they stay queued");
                                break;
                            }
                        }
                    }
                    return;
                }
                match drain(&db, &authz, m, &copies, 500).await {
                    // more may be waiting: go again at once
                    Ok(n) if n > 0 => wait = std::time::Duration::ZERO,
                    Ok(_) => wait = every,
                    Err(e) => {
                        tracing::warn!(error = %e, "copies: syncing queued rows failed; retrying");
                        wait = (wait.max(every) * 2).min(std::time::Duration::from_secs(30));
                    }
                }
            }
        });
        *self.stop.lock().unwrap_or_else(|e| e.into_inner()) = Some(tx);
        *self.task.lock().unwrap_or_else(|e| e.into_inner()) = Some(task);
    }

    /// Stop following, after a last drain of what is queued (waits up to
    /// 10 s for it).
    pub async fn stop(&self) {
        let stop = self.stop.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(s) = stop {
            let _ = s.send(());
        }
        let task = self.task.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(t) = task {
            let _ = tokio::time::timeout(std::time::Duration::from_secs(10), t).await;
        }
    }
}

/// Updates that turn `have` into `want`: deletes first, then touches.
pub fn diff(have: &BTreeSet<Rel>, want: &BTreeSet<Rel>) -> Vec<Update> {
    have.difference(want)
        .cloned()
        .map(Update::Delete)
        .chain(want.difference(have).cloned().map(Update::Touch))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copies_are_checked_and_own_one_relation() {
        let c = RelationCopy::new(
            "user_clients",
            "client_id",
            "client",
            "member",
            "user",
            "user_id",
        );
        assert!(c.check().is_ok());
        assert_eq!(c.owns(), "client#member@user");
        assert!(c.owns_rel(&"client:1#member@user:2".parse().unwrap()));
        assert!(!c.owns_rel(&"client:1#member@role:2#member".parse().unwrap()));
        assert!(!c.owns_rel(&"client:1#staff@user:2".parse().unwrap()));
        let f = RelationCopy::fixed("clients", "id", "client", "platform", "platform", "main");
        assert!(f.check().is_ok());
        let bad = RelationCopy::fixed("clients", "id", "client", "platform", "platform", "x'; --");
        assert!(bad.check().is_err());
        let bad = c.clone().filter("a; drop table x");
        assert!(bad.check().is_err());
    }

    #[test]
    fn trigger_names_are_short_stable_and_per_source() {
        let c = RelationCopy::new(
            "user_clients",
            "client_id",
            "client",
            "member",
            "user",
            "user_id",
        );
        let n = trigger_name("authz", &c);
        assert!(n.starts_with("parton_copy_authz_") && n.len() <= 63, "{n}");
        assert_eq!(n, trigger_name("authz", &c.clone()));
        assert_ne!(n, trigger_name("other file", &c));
        assert!(trigger_name("other file", &c).starts_with("parton_copy_other_file_"));
        let f = RelationCopy::fixed(
            "user_clients",
            "client_id",
            "client",
            "platform",
            "platform",
            "main",
        );
        assert_ne!(n, trigger_name("authz", &f));
    }

    #[test]
    fn the_functions_read_only_their_versions_rules() {
        let v = format!("version = {COPY_DDL_VERSION} ");
        let functions = queue_functions();
        let reads = functions.matches("FROM public.authz_revoke_rules").count();
        assert!(reads > 0);
        assert_eq!(
            functions.matches(&v).count(),
            reads,
            "every read of the rules filters on {v}"
        );
        assert_eq!(crate::materialize::REVOKE_RULES_VERSION, COPY_DDL_VERSION);
        // the trigger function carries its version's marker (an old
        // process's replacement is recognised and repaired)
        assert!(functions.contains(&ddl_marker()));
    }

    #[test]
    fn diffs_delete_before_they_touch() {
        let set = |xs: &[&str]| xs.iter().map(|s| s.parse::<Rel>().unwrap()).collect();
        let have = set(&["client:1#member@user:1", "client:1#member@user:2"]);
        let want = set(&["client:1#member@user:2", "client:1#member@user:3"]);
        let d = diff(&have, &want);
        assert_eq!(
            d,
            vec![
                Update::Delete("client:1#member@user:1".parse().unwrap()),
                Update::Touch("client:1#member@user:3".parse().unwrap()),
            ]
        );
    }
}

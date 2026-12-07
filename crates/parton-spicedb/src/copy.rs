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
//! advisory lock, read the committed rows, write the provisional rows the
//! change implies (with a materializer) and SpiceDB, then commit, so they
//! can be retried and syncs of one copy never interleave. Postgres only.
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

use sea_orm::{ConnectionTrait, DatabaseConnection, DbBackend, Statement, TransactionTrait};
use serde::{Deserialize, Serialize};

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
        let updates = self.plan(&txn, authz, resource).await?;
        if updates.is_empty() {
            txn.rollback().await.ok();
            return Ok(updates);
        }
        if let Some(m) = materializer {
            m.provisional(&txn, &updates)
                .await
                .map_err(|e| failed(&e))?;
        }
        for chunk in updates.chunks(CHUNK) {
            let token = authz.write(chunk).await.map_err(|e| failed(&e))?;
            crate::roles::record_role_writes(&txn, chunk, &token)
                .await
                .map_err(|e| failed(&e))?;
        }
        txn.commit().await.map_err(|e| failed(&e))?;
        Ok(updates)
    }
}

/// The queue the copy triggers write to (see [`install_triggers`]).
pub const QUEUE_TABLE: &str = "authz_copy_queue";

/// What a copy's trigger leaves for the materializer: a removal it
/// revoked in the writing transaction, until SpiceDB and the materialized
/// tables agree with the rows (see [`install_triggers`]).
pub const PENDING_TABLE: &str = "authz_copy_pending";

/// The queue, the pending removals, the revoke rules and the trigger
/// function (idempotent). Shared with the materializer, which fills
/// `authz_revoke_rule` on `READY` (it alone knows which sets a relation
/// feeds).
pub(crate) const QUEUE_DDL: &str = r#"
SELECT pg_advisory_xact_lock(hashtext('parton.copy.ddl'));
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
REVOKE ALL ON authz_copy_pending FROM PUBLIC;
CREATE TABLE IF NOT EXISTS authz_revoke_rule (
  resource_type text NOT NULL,
  relation text NOT NULL,
  user_type text NOT NULL,
  member_like text[] NOT NULL,
  direct_perms text[] NOT NULL,
  arrow_names text[] NOT NULL,
  PRIMARY KEY (resource_type, relation)
);
REVOKE ALL ON authz_revoke_rule FROM PUBLIC;
CREATE OR REPLACE FUNCTION parton_copy_enqueue() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public AS $f$
DECLARE o text; n text; os text; ns text; r record; removed boolean;
BEGIN
  IF TG_OP <> 'INSERT' THEN o := to_jsonb(OLD) ->> TG_ARGV[1]; END IF;
  IF TG_OP <> 'DELETE' THEN n := to_jsonb(NEW) ->> TG_ARGV[1]; END IF;
  IF o IS NOT NULL THEN
    INSERT INTO public.authz_copy_queue (copy, resource) VALUES (TG_ARGV[0], o);
  END IF;
  IF n IS NOT NULL AND n IS DISTINCT FROM o THEN
    INSERT INTO public.authz_copy_queue (copy, resource) VALUES (TG_ARGV[0], n);
  END IF;
  -- a removal of a user's relationship fails closed in this transaction:
  -- the user leaves the sets it feeds and loses its direct grants, and
  -- the materializer keeps it so (authz_copy_pending) until SpiceDB agrees
  IF TG_NARGS >= 7 AND TG_ARGV[5] <> '' AND TG_OP <> 'INSERT' AND o IS NOT NULL THEN
    os := to_jsonb(OLD) ->> TG_ARGV[5];
    IF TG_OP <> 'DELETE' THEN ns := to_jsonb(NEW) ->> TG_ARGV[5]; END IF;
    removed := TG_OP = 'DELETE' OR o IS DISTINCT FROM n OR os IS DISTINCT FROM ns
      OR TG_ARGV[6] = 'filtered';
    IF os IS NOT NULL AND removed THEN
      SELECT * INTO r FROM public.authz_revoke_rule
        WHERE resource_type = TG_ARGV[2] AND relation = TG_ARGV[3] AND user_type = TG_ARGV[4];
      IF FOUND AND to_regclass('public.authz_member') IS NOT NULL THEN
        -- after any materializer batch in flight has committed, and before
        -- the next one reads what is pending (it locks this row for update)
        PERFORM 1 FROM public.authz_checkpoint WHERE id = 1 FOR SHARE;
        INSERT INTO public.authz_copy_pending (copy, resource, subject) VALUES (TG_ARGV[0], o, os);
        DELETE FROM public.authz_member WHERE user_id = os
          AND (set_id = TG_ARGV[2] || ':' || o || '#' || TG_ARGV[3] OR set_id LIKE ANY (r.member_like));
        DELETE FROM public.authz_grant WHERE resource_type = TG_ARGV[2] AND resource_id = o
          AND ((set_id = TG_ARGV[4] || ':' || os AND permission = ANY (r.direct_perms))
            OR set_id = ANY (ARRAY(SELECT TG_ARGV[4] || ':' || os || '#' || x FROM unnest(r.arrow_names) x)));
      END IF;
    END IF;
  END IF;
  -- the row's relationship is visible at once (provisional, after any
  -- revoke above): the user joins its set and gets its direct grants until
  -- the materializer confirms them from SpiceDB (or drops them)
  IF TG_NARGS >= 7 AND TG_ARGV[5] <> '' AND TG_ARGV[6] = 'plain' AND TG_OP <> 'DELETE' AND n IS NOT NULL THEN
    ns := to_jsonb(NEW) ->> TG_ARGV[5];
    IF ns IS NOT NULL THEN
      SELECT * INTO r FROM public.authz_revoke_rule
        WHERE resource_type = TG_ARGV[2] AND relation = TG_ARGV[3] AND user_type = TG_ARGV[4];
      IF FOUND AND to_regclass('public.authz_member') IS NOT NULL THEN
        PERFORM 1 FROM public.authz_checkpoint WHERE id = 1 FOR SHARE;
        INSERT INTO public.authz_member (set_id, user_id, provisional_at) VALUES
          (TG_ARGV[2] || ':' || n || '#' || TG_ARGV[3], ns, extract(epoch FROM clock_timestamp())::bigint),
          (TG_ARGV[4] || ':' || ns, ns, extract(epoch FROM clock_timestamp())::bigint)
          ON CONFLICT DO NOTHING;
        INSERT INTO public.authz_grant (resource_type, resource_id, permission, set_id, provisional_at)
          SELECT TG_ARGV[2], n, p, TG_ARGV[4] || ':' || ns, extract(epoch FROM clock_timestamp())::bigint
          FROM unnest(r.direct_perms) p
          ON CONFLICT DO NOTHING;
      END IF;
    END IF;
  END IF;
  RETURN NULL;
END
$f$;
REVOKE ALL ON FUNCTION parton_copy_enqueue() FROM PUBLIC;
"#;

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
pub async fn install_triggers<C: ConnectionTrait>(
    db: &C,
    source: &str,
    copies: &[RelationCopy],
) -> Result<(), SyncError> {
    if db.get_database_backend() != DbBackend::Postgres {
        return Ok(());
    }
    let failed = |e: &dyn std::fmt::Display| SyncError::Failed(e.to_string());
    for c in copies {
        c.check()?;
    }
    // one string: one implicit transaction, under the advisory lock its
    // first statement takes (concurrent `CREATE OR REPLACE` collide)
    db.execute_unprepared(QUEUE_DDL)
        .await
        .map_err(|e| failed(&e))?;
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
        db.execute_unprepared(&format!("DROP TRIGGER IF EXISTS \"{n}\" ON \"{t}\""))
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
        // identifiers checked by `check`; the copy key and column are plain
        db.execute_unprepared(&format!(
            "DROP TRIGGER IF EXISTS \"{n}\" ON \"{t}\"; \
             CREATE TRIGGER \"{n}\" AFTER INSERT OR UPDATE OR DELETE ON \"{t}\" \
             FOR EACH ROW EXECUTE FUNCTION parton_copy_enqueue('{key}', '{col}', '{rt}', '{rel}', '{st}', '{sc}', '{f}')",
            t = c.table,
            key = c.owns(),
            col = c.resource_column,
            rt = c.resource_type,
            rel = c.relation,
            st = c.subject_type,
            sc = c.revoke_column().unwrap_or_default(),
            f = if c.filter.is_some() { "filtered" } else { "plain" },
        ))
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
/// 250 ms), backing off after a failure (up to 30 s), until stopped. Run
/// one per app (several instances share the queue safely).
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
                tokio::select! {
                    _ = &mut rx => return,
                    _ = tokio::time::sleep(wait) => {}
                }
                // before the materializer is ready, its stream picks the
                // changes up
                let m = materializer.as_deref().filter(|m| m.is_ready());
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

    /// Stop following (waits up to 10 s for a drain in progress).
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

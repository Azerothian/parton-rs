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

    fn rel(&self, resource: String, subject: String) -> Rel {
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
            authz.write(chunk).await.map_err(|e| failed(&e))?;
        }
        txn.commit().await.map_err(|e| failed(&e))?;
        Ok(updates)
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

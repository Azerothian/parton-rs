//! Structure is owned by the row, and SpiceDB gets a copy.
//!
//! A structural relationship (`item:<id>#parent@item:<p>`, `#site`) follows a
//! column of the row. [`sync`] copies the row's current value to SpiceDB:
//! it locks the row (`SELECT ... FOR UPDATE`, so it waits for a transaction
//! still changing it and serializes with other syncs of the same row), reads
//! what SpiceDB has, and writes the difference (deleting any other subject)
//! before releasing the lock. It is idempotent and reads the committed row,
//! so it can be retried until SpiceDB takes it, and syncs of one row write
//! SpiceDB in lock order: the last one copies the latest value, whatever
//! order the moves happened in. `parton-workflows` runs it as a workflow so
//! Temporal retries it (`syncStructureWorkflow`).

use sea_orm::{ConnectionTrait, DatabaseConnection, DbBackend, Statement, TransactionTrait};
use serde::{Deserialize, Serialize};

use crate::client::{Authz, Consistency, Filter, Object, Rel, Subject, Update};
use crate::materialize::MaterializerSlice;

/// Which column of which table a relationship copies:
/// `<resource_type>:<row id>#<relation>@<subject_type>:<column value>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StructureSpec {
    pub table: String,
    pub id_column: String,
    pub column: String,
    pub resource_type: String,
    pub relation: String,
    pub subject_type: String,
}

impl StructureSpec {
    /// `item:<id>#parent@item:<items.parent_id>`.
    pub fn item_parent() -> Self {
        StructureSpec {
            table: "items".into(),
            id_column: "id".into(),
            column: "parent_id".into(),
            resource_type: "item".into(),
            relation: "parent".into(),
            subject_type: "item".into(),
        }
    }

    fn check(&self) -> Result<(), String> {
        let plain = |s: &str| {
            !s.is_empty()
                && s.len() <= 63
                && s.chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
                && !s.starts_with(|c: char| c.is_ascii_digit())
        };
        for s in [
            &self.table,
            &self.id_column,
            &self.column,
            &self.resource_type,
            &self.relation,
            &self.subject_type,
        ] {
            if !plain(s) {
                return Err(format!("`{s}` is not a plain identifier"));
            }
        }
        Ok(())
    }
}

/// Why a sync failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncError {
    /// A bad spec (never worth retrying).
    Invalid(String),
    /// The database or SpiceDB failed (retry).
    Failed(String),
}

impl std::fmt::Display for SyncError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SyncError::Invalid(m) => write!(f, "structure sync: {m}"),
            SyncError::Failed(m) => write!(f, "structure sync failed: {m}"),
        }
    }
}

impl std::error::Error for SyncError {}

/// Copy row `id`'s structural relationship to SpiceDB (see the
/// [module docs](self)); with a materializer, the rows the change implies are
/// written provisionally in the same transaction. Returns the updates
/// written (none when SpiceDB already agreed). Postgres only.
pub async fn sync(
    db: &DatabaseConnection,
    authz: &Authz,
    materializer: Option<&MaterializerSlice>,
    spec: &StructureSpec,
    id: i64,
) -> Result<Vec<Update>, SyncError> {
    spec.check().map_err(SyncError::Invalid)?;
    if db.get_database_backend() != DbBackend::Postgres {
        return Err(SyncError::Invalid("needs Postgres".into()));
    }
    let failed = |e: &dyn std::fmt::Display| SyncError::Failed(e.to_string());
    let txn = db.begin().await.map_err(|e| failed(&e))?;
    let row = txn
        .query_one_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            format!(
                "SELECT \"{}\"::text AS v FROM \"{}\" WHERE \"{}\" = $1 FOR UPDATE",
                spec.column, spec.table, spec.id_column
            ),
            [id.into()],
        ))
        .await
        .map_err(|e| failed(&e))?;
    // a missing row or a null column: no relationship
    let want: Option<String> =
        row.and_then(|r| r.try_get::<Option<String>>("", "v").ok().flatten());
    let resource = Object::new(spec.resource_type.clone(), id);
    let (have, _) = authz
        .read(
            &Filter::resource(&resource).relation(spec.relation.clone()),
            Consistency::Full,
        )
        .await
        .map_err(|e| failed(&e))?;
    let target = want.as_ref().map(|v| Subject {
        object: Object::new(spec.subject_type.clone(), v),
        relation: None,
    });
    let mut updates: Vec<Update> = have
        .iter()
        .filter(|r| Some(&r.subject) != target.as_ref())
        .cloned()
        .map(Update::Delete)
        .collect();
    if let Some(t) = &target {
        if !have.iter().any(|r| &r.subject == t) {
            updates.push(Update::Touch(Rel::new(
                resource.clone(),
                spec.relation.clone(),
                t.clone(),
            )));
        }
    }
    if updates.is_empty() {
        txn.rollback().await.ok();
        return Ok(updates);
    }
    if let Some(m) = materializer {
        m.provisional(&txn, &updates)
            .await
            .map_err(|e| failed(&e))?;
    }
    authz.write(&updates).await.map_err(|e| failed(&e))?;
    txn.commit().await.map_err(|e| failed(&e))?;
    Ok(updates)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn specs_are_plain_identifiers() {
        assert!(StructureSpec::item_parent().check().is_ok());
        let bad = StructureSpec {
            table: "items; drop table x".into(),
            ..StructureSpec::item_parent()
        };
        assert!(bad.check().is_err());
    }
}

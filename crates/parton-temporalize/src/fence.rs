//! The write fence: a truthful answer for a claimed write that timed out.
//!
//! A write a request hands to Temporal (parton-workflows' claimed models)
//! is bounded by the call timeout: the workflow's execution timeout closes
//! it on the server, its activity is bounded by what is left, and
//! temporalize never commits within its margin of the activity's deadline.
//! One case is left: a commit already under way at the deadline can still
//! land after the caller was told it timed out. So such a write runs under
//! a workflow id starting [`WRITE_FENCE_PREFIX`], and the engine's commit
//! fence records it in its own transaction (`parton_write_committed`:
//! `committed`, with its result and the transaction's user) just before it
//! commits. A caller whose write timed out takes the same key as
//! `abandoned` ([`take`]): a commit still in flight makes it wait (up to
//! [`FENCE_WAIT`]), a committed write is answered with its result, and once
//! the caller holds the key no late commit of that write can succeed (its
//! own record is refused, and it rolls back), so "nothing was saved" is
//! true. If the wait runs out the outcome is unknown.
//!
//! The table (`parton_write_fences`) is owner only; the request role
//! reaches it only through `parton_write_committed` (security definer,
//! which takes only a fenced workflow id). A committed record older than a
//! day is removed a few at a time by later writes.

use gqlize::ormize::adapter::Stmt;
use gqlize::ormize::OrmError;
use parton_sea_orm::SeaOrmSlice;
use sandwich::Loaf;
use sea_orm::sea_query::Value as SqlValue;
use sea_orm::{ConnectionTrait, DbBackend, Statement, TransactionTrait};
use serde_json::Value;
use temporalize::{Failure, FenceCall};

/// The prefix of a fenced write's workflow id.
pub const WRITE_FENCE_PREFIX: &str = "parton-write-";

/// How long a caller whose write timed out waits for a commit still in
/// flight to finish.
pub const FENCE_WAIT: std::time::Duration = std::time::Duration::from_secs(15);

/// What the fence of a write that timed out says.
#[derive(Debug, Clone, PartialEq)]
pub enum Fenced {
    /// It committed; its result.
    Committed(Value),
    /// It did not, and now never will: nothing was saved.
    Abandoned,
    /// Not known: the wait for a commit in flight ran out, the database
    /// failed, or the record is not this caller's.
    Unknown,
}

/// What the fence of a refused record says (the caller took the key).
const ABANDONED: &str = "parton_write_fence: abandoned";

/// The fence's table and function, idempotent (run as the owner, under an
/// advisory lock so processes starting together do not race). `app_role`:
/// the request role allowed to record a write.
pub(crate) fn ddl(app_role: Option<&str>) -> Vec<String> {
    let mut s = vec![
        "SELECT pg_advisory_xact_lock(hashtext('parton_write_fences'))".to_string(),
        "CREATE TABLE IF NOT EXISTS parton_write_fences (
            workflow_id text PRIMARY KEY,
            state text NOT NULL CHECK (state IN ('committed', 'abandoned')),
            result jsonb,
            user_id bigint,
            at timestamptz NOT NULL DEFAULT now()
        )"
        .to_string(),
        "CREATE INDEX IF NOT EXISTS parton_write_fences_at ON parton_write_fences (at)".to_string(),
        "REVOKE ALL ON parton_write_fences FROM PUBLIC".to_string(),
        format!(
            "CREATE OR REPLACE FUNCTION parton_write_committed(p_workflow text, p_result jsonb)
             RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp AS $fn$
             BEGIN
               IF p_workflow IS NULL OR left(p_workflow, {len}) <> '{WRITE_FENCE_PREFIX}' THEN
                 RAISE EXCEPTION 'parton_write_committed: not a fenced write';
               END IF;
               DELETE FROM parton_write_fences WHERE workflow_id IN (
                 SELECT workflow_id FROM parton_write_fences
                  WHERE at < now() - interval '1 day' ORDER BY at LIMIT 8 FOR UPDATE SKIP LOCKED);
               INSERT INTO parton_write_fences (workflow_id, state, result, user_id)
               VALUES (p_workflow, 'committed', p_result,
                       nullif(current_setting('app.user_id', true), '')::bigint)
               ON CONFLICT (workflow_id) DO NOTHING;
               IF NOT FOUND THEN
                 RAISE EXCEPTION '{ABANDONED}';
               END IF;
             END
             $fn$",
            len = WRITE_FENCE_PREFIX.len()
        ),
        "REVOKE ALL ON FUNCTION parton_write_committed(text, jsonb) FROM PUBLIC".to_string(),
    ];
    if let Some(role) = app_role {
        let role = role.replace('"', "\"\"");
        s.push(format!(
            "DO $do$ BEGIN
               IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{lit}') THEN
                 GRANT EXECUTE ON FUNCTION parton_write_committed(text, jsonb) TO \"{role}\";
               END IF;
             END $do$",
            lit = role.replace('\'', "''")
        ));
    }
    s
}

/// Install the fence (see [`ddl`]) on the system connection.
pub(crate) async fn install(
    db: &sea_orm::DatabaseConnection,
    app_role: Option<&str>,
) -> Result<(), sea_orm::DbErr> {
    let txn = db.begin().await?;
    for s in ddl(app_role) {
        txn.execute_unprepared(&s).await?;
    }
    txn.commit().await
}

/// The engine's commit fence: a fenced write records itself in its own
/// transaction; any other call passes. A record the caller has already
/// abandoned refuses the commit as out of time.
pub(crate) async fn record(c: FenceCall<'_>) -> Result<(), Failure> {
    let Some(id) = c
        .origin
        .workflow_id
        .as_deref()
        .filter(|id| id.starts_with(WRITE_FENCE_PREFIX))
    else {
        return Ok(());
    };
    let stmt = Stmt::new(
        "SELECT parton_write_committed($1, $2::jsonb)",
        vec![
            SqlValue::String(Some(id.to_string())),
            SqlValue::String(Some(c.result.to_string())),
        ],
    );
    match c.connection.execute(stmt).await {
        Ok(_) => Ok(()),
        Err(OrmError { message, .. }) if message.contains(ABANDONED) => {
            tracing::warn!(
                workflow_id = id,
                "temporalize: a write's caller gave up on it before it committed; rolled back"
            );
            Err(Failure::out_of_time())
        }
        Err(e) => Err(Failure::transient(e.message)),
    }
}

/// After a fenced write `workflow_id` timed out: take its key as
/// `abandoned` (waiting up to [`FENCE_WAIT`] for a commit in flight), then
/// read what the key says. `caller`: the user the write ran as (none: the
/// system); a record for anyone else is not this write's.
pub async fn take(loaf: &Loaf, workflow_id: &str, caller: Option<i64>) -> Fenced {
    let Ok(db) = SeaOrmSlice::from_loaf(loaf) else {
        return Fenced::Unknown;
    };
    let read = async {
        let txn = db.begin().await?;
        txn.execute_unprepared(&format!(
            "SET LOCAL lock_timeout = '{}ms'",
            FENCE_WAIT.as_millis()
        ))
        .await?;
        txn.execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "INSERT INTO parton_write_fences (workflow_id, state) VALUES ($1, 'abandoned') \
             ON CONFLICT (workflow_id) DO NOTHING",
            vec![workflow_id.into()],
        ))
        .await?;
        let row = txn
            .query_one_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                "SELECT state, result, user_id FROM parton_write_fences WHERE workflow_id = $1",
                vec![workflow_id.into()],
            ))
            .await?;
        txn.commit().await?;
        Ok::<_, sea_orm::DbErr>(row)
    };
    match read.await {
        Ok(Some(row)) => match row.try_get::<String>("", "state").as_deref() {
            Ok("committed")
                if row.try_get::<Option<i64>>("", "user_id").ok().flatten() != caller =>
            {
                tracing::error!(
                    workflow_id,
                    "temporalize: a write fence recorded for another caller; outcome unknown"
                );
                Fenced::Unknown
            }
            Ok("committed") => Fenced::Committed(
                row.try_get::<Option<Value>>("", "result")
                    .ok()
                    .flatten()
                    .unwrap_or(Value::Null),
            ),
            Ok("abandoned") => Fenced::Abandoned,
            _ => Fenced::Unknown,
        },
        Ok(None) => Fenced::Unknown,
        Err(e) => {
            tracing::warn!(error = %e, workflow_id, "temporalize: a write's fence could not be taken");
            Fenced::Unknown
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_fence_takes_only_fenced_ids_and_grants_the_request_role() {
        let all = ddl(Some("parton_app")).join("\n");
        assert!(all.contains("left(p_workflow, 13) <> 'parton-write-'"));
        assert!(all.contains("TO \"parton_app\""));
        assert!(!ddl(None).join("\n").contains("GRANT"));
    }
}

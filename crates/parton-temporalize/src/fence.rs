//! The write fence: a truthful answer for a claimed write or a named
//! function that timed out.
//!
//! A write a request hands to Temporal (parton-workflows' claimed models, or
//! a named function: see below)
//! is bounded by the call timeout: the workflow's execution timeout closes
//! it on the server, its activity is bounded by what is left, and
//! temporalize never commits within its margin of the activity's deadline.
//! Two cases are left: a commit already under way at the deadline can
//! still land after the caller was told it timed out, and a caller that
//! lost track of its workflow (starting it or waiting for it failed in the
//! transport: temporalize's `ClientError::lost`) knows nothing of what it
//! did, while its activity may commit. So such a write runs under a
//! workflow id starting [`WRITE_FENCE_PREFIX`], and the engine's commit
//! fence records it in its own transaction (`parton_write_committed`:
//! `committed`, with its result and the transaction's user) just before it
//! commits. A caller whose write failed in any way but a refusal (timed
//! out, lost, or the workflow's own failure, which an earlier attempt's
//! commit may still beat) takes the same key as `abandoned` ([`take`]): a commit still in flight makes it wait (up to
//! [`FENCE_WAIT`]), a committed write is answered with its result, and once
//! the caller holds the key no late commit of that write can succeed (its
//! own record is refused, and it rolls back), so "nothing was saved" is
//! true. If the wait runs out the outcome is unknown.
//!
//! **Named functions** use the same fence. temporalize runs the engine's
//! commit fence in the transaction of every call that writes, a
//! `Function::write` included (`Function::read` never: it has nothing to
//! commit), with the call's `Origin::workflow_id`. So a caller that starts a
//! function under a fenced id gets the same truthful answers:
//!
//! ```ignore
//! let id = format!("{WRITE_FENCE_PREFIX}{name}-{}", uuid::Uuid::new_v4());
//! match tz.call_function_as(&loaf, &caller, name, input, None, Some(id.clone())).await {
//!     Ok(v) => Ok(v),
//!     Err(e) if e.refused() => Err(e),               // refused: nothing ran
//!     Err(e) => match fence::take(&loaf, &id, caller_user_id).await {
//!         Fenced::Committed(v) => Ok(v),             // it did commit: done
//!         Fenced::Abandoned => Err(e),               // nothing was saved, ever
//!         Fenced::Unknown => Err(outcome_unknown()), // never "nothing was saved"
//!     },
//! }
//! ```
//!
//! The record is written in the function's own transaction (as its caller,
//! under row-level security: `parton_write_committed` is security definer)
//! with the function's answer as `result`, so `Committed` carries what the
//! call would have answered. The id must be unique per call (a retry of
//! the *same* call keeps its id; a new call never reuses one). The fence
//! runs after the handler returned, so it is always the transaction's last
//! statement before the commit. `tests/fence_ddl.rs`
//! (`a_fenced_function_write_is_answered_from_its_fence`) proves the three
//! answers against Postgres and Temporal.
//!
//! **Recording early.** A function with an effect outside its transaction
//! (a write to another service) that must follow the fence records it
//! itself, before that effect, with [`record_now`] (in its transaction, the
//! same record; the engine's record after the handler then only sets the
//! final result). From then a caller that gives up waits for the call's
//! commit (or rollback) instead of taking the key, so the effect is never
//! made for a call its caller was already told saved nothing. The effect
//! itself is the function's to account for: a call that made it and then
//! did not commit is not "nothing was saved". [`abandoned`] says, inside a
//! transaction of the function's own (on the owner's connection), whether
//! the caller has already taken the key, so the function can record that it
//! is about to make the effect only while its caller still waits (under a
//! lock of its own that the caller's check of that record also takes).
//!
//! The table (`parton_write_fences`) is owner only; every role reaches it
//! only through `parton_write_committed` (security definer, which takes
//! only a fenced workflow id and records the transaction's own user). A committed record older than a
//! day is removed a few at a time by later writes.

use gqlize::ormize::adapter::Stmt;
use gqlize::ormize::OrmError;
use parton_sea_orm::ddl::{DdlObject, StartupDdl};
use parton_sea_orm::SeaOrmSlice;
use sandwich::Loaf;
use sea_orm::sea_query::Value as SqlValue;
use sea_orm::{ConnectionTrait, DbBackend, Statement, TransactionTrait};
use serde_json::Value;
use temporalize::{Failure, FenceCall, FunctionCx};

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

/// The transaction-local setting that names the fenced write this
/// transaction already recorded ([`record_now`]).
const RECORDED: &str = "parton.write_fence";

/// The fence's table and function, idempotent (run as the owner). Run only
/// through [`startup_ddl`]: the `lock_timeout` and the advisory lock that
/// keeps processes starting together from racing come from `StartupDdl`
/// (`parton_sea_orm::ddl`), not from this text.
pub(crate) fn ddl() -> Vec<String> {
    vec![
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
               -- recorded earlier in this transaction (record_now): the
               -- final result only
               IF current_setting('{RECORDED}', true) = p_workflow THEN
                 UPDATE parton_write_fences SET result = p_result
                  WHERE workflow_id = p_workflow AND state = 'committed';
                 IF NOT FOUND THEN
                   RAISE EXCEPTION '{ABANDONED}';
                 END IF;
                 RETURN;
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
        // any role may record a fenced write it runs (the request role is
        // created by the app, maybe after this): the function takes only a
        // fenced id and records the caller's own user
        "GRANT EXECUTE ON FUNCTION parton_write_committed(text, jsonb) TO PUBLIC".to_string(),
    ]
}

/// The fence (see [`ddl`]) as startup DDL of the security class: its table
/// (grants), index and function carry the marker and their fingerprints.
///
/// A part each: the table (owned by the system, granted to nobody else, no
/// column grants), its index, and the function (executable by `PUBLIC`).
pub fn startup_ddl() -> StartupDdl {
    let d = ddl();
    StartupDdl::new(
        "temporalize.fence",
        format!("{};\n{}", d[0], d[2]),
        vec![DdlObject::table("parton_write_fences")],
    )
    .then(
        d[1].clone(),
        vec![DdlObject::index("parton_write_fences_at")],
    )
    .then(
        format!("{};\n{}", d[3], d[4]),
        vec![DdlObject::function("parton_write_committed(text, jsonb)").grant("PUBLIC", "EXECUTE")],
    )
}

/// Install the fence on the system connection with
/// [`StartupDdl::ensure_at_start`]: skipped when current (no lock on
/// `parton_write_fences`, which fenced writes use), else under a lock
/// timeout (the `lock_timeout` and the advisory lock come from
/// `StartupDdl`), retried; a fence that stays out of date refuses the start
/// (or, with `PARTON_DDL_ALLOW_STALE`, makes it unhealthy until a
/// background retry applies it).
pub(crate) async fn install(db: &sea_orm::DatabaseConnection) -> Result<(), sea_orm::DbErr> {
    startup_ddl().ensure_at_start(db).await.map(|_| ())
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
    record_in(c.connection, id, c.result).await
}

/// Records fenced write `id` with `result` on `connection` (its
/// transaction); a record its caller already took refuses the commit as out
/// of time.
async fn record_in(
    connection: &dyn gqlize::ormize::adapter::Connection,
    id: &str,
    result: &Value,
) -> Result<(), Failure> {
    let stmt = Stmt::new(
        "SELECT parton_write_committed($1, $2::jsonb)",
        vec![
            SqlValue::String(Some(id.to_string())),
            SqlValue::String(Some(result.to_string())),
        ],
    );
    match connection.execute(stmt).await {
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

/// A named function's fence, recorded now in its transaction (see
/// "Recording early" in the [module docs](self)) with `result` (the engine's
/// record after the handler sets the final one): from here a caller that
/// gives up waits for this call's commit. Call it just before an effect
/// outside the transaction that must follow the fence. Not a fenced call
/// (no workflow, or an id without [`WRITE_FENCE_PREFIX`]): nothing to do.
/// An `Err` (the caller already took the key: out of time) must fail the
/// call, which rolls back.
pub async fn record_now(cx: &FunctionCx<'_>, result: &Value) -> Result<(), Failure> {
    let Some(id) = cx
        .origin()
        .workflow_id
        .as_deref()
        .filter(|id| id.starts_with(WRITE_FENCE_PREFIX))
    else {
        return Ok(());
    };
    let txn =
        cx.scope().txn.clone().ok_or_else(|| {
            Failure::transient("temporalize: a fenced write without a transaction")
        })?;
    record_in(txn.connection(), id, result).await?;
    txn.connection()
        .execute(Stmt::new(
            format!("SELECT set_config('{RECORDED}', $1, true)"),
            vec![SqlValue::String(Some(id.to_string()))],
        ))
        .await
        .map(|_| ())
        .map_err(|e| Failure::transient(e.message))
}

/// Whether the caller of fenced write `workflow_id` has given up on it
/// (taken its key, [`take`]): read on `connection`, the owner's (the table
/// is owner only), typically in a transaction of the function's own that
/// records, only while this is `false`, that it is about to make an effect
/// outside its transaction. See "Recording early" in the
/// [module docs](self).
pub async fn abandoned<C: ConnectionTrait>(
    connection: &C,
    workflow_id: &str,
) -> Result<bool, sea_orm::DbErr> {
    Ok(connection
        .query_one_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT 1 AS x FROM parton_write_fences WHERE workflow_id = $1 AND state = 'abandoned'",
            vec![workflow_id.into()],
        ))
        .await?
        .is_some())
}

/// After a fenced write `workflow_id` timed out or failed (not refused):
/// take its key as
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
    fn the_fence_takes_only_fenced_ids() {
        let all = ddl().join("\n");
        assert!(all.contains("left(p_workflow, 13) <> 'parton-write-'"));
        assert!(all.contains("REVOKE ALL ON parton_write_fences FROM PUBLIC"));
        assert!(all.contains("current_setting('parton.write_fence', true) = p_workflow"));
    }
}

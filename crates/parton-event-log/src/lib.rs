//! # parton-event-log
//!
//! The TS `event-logs` module: for each listed table, an append-only
//! `<table>_log (id, at, operation, row_data, user_id)` written by an
//! `AFTER INSERT OR UPDATE OR DELETE` trigger, with `app.user_id` (the
//! request's user under row-level security; `NULL` for the system).
//!
//! - The trigger function is `SECURITY DEFINER`, so the request role needs no
//!   privilege on the log, and is granted none: requests cannot read it.
//! - Updating or deleting a log row is refused by a trigger.
//! - One shape, whatever the boot mode, created idempotently on `DB_READY`.
//!   Postgres only (elsewhere the slice does nothing).
//!
//! Fixed from the TS: it refused every non-system save
//! (`event-logs.ts:347`), its table shape depended on reset vs sync, and it
//! built SQL by interpolating names.

use std::collections::HashSet;
use std::sync::Arc;

use futures::stream::{self, StreamExt, TryStreamExt};

use parton_sea_orm::ddl::{DdlObject, StartupDdl};
use parton_sea_orm::{Db, DB_READY};
use sandwich::{slice, Error, ResultExt};
use sea_orm::DbBackend;

/// The slice.
#[derive(Debug, Default)]
pub struct EventLogSlice {
    tables: Vec<String>,
}

fn ident(s: &str) -> Result<&str, Error> {
    if parton_shared::is_plain_ident_max(s, 59) {
        Ok(s)
    } else {
        Err(Error::msg(format!(
            "event log: `{s}` is not a plain table name"
        )))
    }
}

/// The DDL for `table`'s log table and functions (idempotent; the
/// triggers are parts of their own in [`startup_ddl`]).
pub fn ddl(table: &str) -> Result<String, Error> {
    let t = ident(table)?;
    Ok(format!(
        "CREATE TABLE IF NOT EXISTS \"{t}_log\" (\
           id bigserial PRIMARY KEY, \
           at timestamptz NOT NULL DEFAULT now(), \
           operation text NOT NULL, \
           row_data jsonb NOT NULL, \
           user_id text);\n\
         REVOKE ALL ON \"{t}_log\" FROM PUBLIC;\n\
         CREATE OR REPLACE FUNCTION \"{t}_log_write\"() RETURNS trigger LANGUAGE plpgsql \
           SECURITY DEFINER SET search_path = pg_catalog, public AS $$ BEGIN \
           INSERT INTO \"{t}_log\" (operation, row_data, user_id) VALUES (TG_OP, \
             to_jsonb(CASE WHEN TG_OP = 'DELETE' THEN OLD ELSE NEW END), \
             NULLIF(current_setting('app.user_id', true), '')); \
           RETURN NULL; END $$;\n\
         CREATE OR REPLACE FUNCTION \"{t}_log_append_only\"() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
           RAISE EXCEPTION '{t}_log is append-only'; END $$;\n\
         REVOKE ALL ON FUNCTION \"{t}_log_write\"() FROM PUBLIC;\n\
         REVOKE ALL ON FUNCTION \"{t}_log_append_only\"() FROM PUBLIC;\n"
    ))
}

/// The trigger that logs `t`'s writes (`CREATE OR REPLACE TRIGGER`: it
/// holds up writers while it waits, never readers).
fn write_trigger(t: &str) -> String {
    format!(
        "CREATE OR REPLACE TRIGGER \"{t}_log_write\" AFTER INSERT OR UPDATE OR DELETE ON \"{t}\" \
           FOR EACH ROW EXECUTE FUNCTION \"{t}_log_write\"();"
    )
}

/// The trigger that keeps `t`'s log append-only.
fn append_only_trigger(t: &str) -> String {
    format!(
        "CREATE OR REPLACE TRIGGER \"{t}_log_append_only\" BEFORE UPDATE OR DELETE ON \"{t}_log\" \
           FOR EACH ROW EXECUTE FUNCTION \"{t}_log_append_only\"();"
    )
}

/// [`ddl`] as startup DDL (its functions and triggers carry its marker), of
/// the maintenance class: a log whose triggers cannot be had at a start
/// keeps the installed version and is retried in the background (see
/// `parton_sea_orm::ddl`).
pub fn startup_ddl(table: &str) -> Result<StartupDdl, Error> {
    let t = ident(table)?;
    Ok(StartupDdl::new(
        format!("event-log.{t}"),
        ddl(t)?,
        vec![
            DdlObject::function(format!("\"{t}_log_write\"()")),
            DdlObject::function(format!("\"{t}_log_append_only\"()")),
        ],
    )
    .then(
        write_trigger(t),
        vec![DdlObject::trigger(t, format!("{t}_log_write"))],
    )
    .then(
        append_only_trigger(t),
        vec![DdlObject::trigger(
            format!("{t}_log"),
            format!("{t}_log_append_only"),
        )],
    )
    .maintenance())
}

#[slice(name = "event-log", depends(parton_sea_orm::SeaOrmSlice))]
impl EventLogSlice {
    pub fn new() -> Self {
        Self::default()
    }

    /// Log `table`.
    pub fn table(mut self, table: impl Into<String>) -> Self {
        self.tables.push(table.into());
        self
    }

    /// Create the logs and triggers (after the tables exist: list slices that
    /// create tables in `DB_READY` before this one).
    #[on(DB_READY)]
    async fn ready(self: Arc<Self>, db: Db) -> Result<(), Error> {
        if db.get_database_backend() != DbBackend::Postgres {
            return Ok(());
        }
        let mut seen = HashSet::with_capacity(self.tables.len());
        let mut ddls = Vec::with_capacity(self.tables.len());
        for t in &self.tables {
            if seen.insert(t.as_str()) {
                ddls.push(startup_ddl(t)?);
            }
        }
        // skipped when the log's triggers and functions are current
        // (no lock on the logged table), else under a lock timeout; an
        // out-of-date log that cannot be had keeps the installed
        // version and is retried in the background (logged, listed in
        // `parton_sea_orm::ddl::deferred`). Bounded concurrency avoids
        // starving small connection pools while overlapping catalog checks
        // and lock waits across tables.
        let conn = &*db;
        stream::iter(ddls)
            .map(|ddl| async move { ddl.ensure_at_start(conn).await.handler_err() })
            .buffer_unordered(4)
            .try_for_each(|_| async { Ok(()) })
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn names_are_checked() {
        assert!(super::ddl("items").is_ok());
        assert!(super::ddl("items; drop table x").is_err());
    }
}

//! Startup DDL on tables requests use, without queueing them (Postgres).
//!
//! `DROP TRIGGER`, `ALTER TABLE` and `CREATE INDEX IF NOT EXISTS` take
//! table locks (`ACCESS EXCLUSIVE`, `SHARE`) before they find there is
//! nothing to do; a process that runs them on every start waits behind any
//! long transaction on the table, and every request on the table then
//! queues behind it (a rolling deploy stalls logins). A [`StartupDdl`]
//! instead:
//!
//! - skips the DDL when every object it makes already carries its marker (a
//!   comment `parton-ddl <name> <digest of the SQL>`), reading the catalog
//!   only, so a start where nothing changed takes no lock on the tables;
//! - otherwise runs it in a transaction with `SET LOCAL lock_timeout`
//!   ([`DDL_LOCK_TIMEOUT`]) under an advisory lock of its name (re-checking
//!   the markers once it has it: another process may have just done it),
//!   comments the objects, and retries a lock timeout
//!   ([`DDL_ATTEMPTS`] in all); if it never gets the lock it returns
//!   [`DdlOutcome::Deferred`] when every object exists (an older version of
//!   them keeps working; the caller warns, the next start tries again), or
//!   the error when one is missing.

use std::time::Duration;

use sea_orm::{ConnectionTrait, DbBackend, DbErr, Statement, TransactionSession, TransactionTrait};

/// How long a startup DDL statement waits for a lock before it gives up.
pub const DDL_LOCK_TIMEOUT: Duration = Duration::from_secs(2);

/// Tries in all (a lock timeout is retried after a short pause).
pub const DDL_ATTEMPTS: u32 = 3;

/// An object a [`StartupDdl`] makes: it carries the DDL's marker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DdlObject {
    /// A trigger `name` on `table` (plain identifiers, unquoted).
    Trigger { table: String, name: String },
    /// A function by signature, as `regprocedure` reads it:
    /// `auth_local_revoke_resets()`, `f(text[], text)`.
    Function(String),
    /// An index by name.
    Index(String),
}

impl DdlObject {
    pub fn trigger(table: impl Into<String>, name: impl Into<String>) -> Self {
        DdlObject::Trigger {
            table: table.into(),
            name: name.into(),
        }
    }

    pub fn function(signature: impl Into<String>) -> Self {
        DdlObject::Function(signature.into())
    }

    pub fn index(name: impl Into<String>) -> Self {
        DdlObject::Index(name.into())
    }

    /// `(exists, comment)` of the object.
    fn probe(&self) -> Statement {
        let (sql, values): (&str, Vec<sea_orm::Value>) = match self {
            DdlObject::Trigger { table, name } => (
                "SELECT count(*) > 0 AS e, max(obj_description(t.oid, 'pg_trigger')) AS d \
                 FROM pg_trigger t WHERE t.tgname = $1 AND t.tgrelid = to_regclass(quote_ident($2))",
                vec![name.clone().into(), table.clone().into()],
            ),
            DdlObject::Function(sig) => (
                "SELECT to_regprocedure($1) IS NOT NULL AS e, \
                 obj_description(to_regprocedure($1), 'pg_proc') AS d",
                vec![sig.clone().into()],
            ),
            DdlObject::Index(name) => (
                "SELECT to_regclass(quote_ident($1)) IS NOT NULL AS e, \
                 obj_description(to_regclass(quote_ident($1)), 'pg_class') AS d",
                vec![name.clone().into()],
            ),
        };
        Statement::from_sql_and_values(DbBackend::Postgres, sql, values)
    }

    /// `COMMENT ON ... IS '<marker>'`.
    fn comment(&self, marker: &str) -> String {
        let m = marker.replace('\'', "''");
        match self {
            DdlObject::Trigger { table, name } => {
                format!("COMMENT ON TRIGGER \"{name}\" ON \"{table}\" IS '{m}'")
            }
            DdlObject::Function(sig) => format!("COMMENT ON FUNCTION {sig} IS '{m}'"),
            DdlObject::Index(name) => format!("COMMENT ON INDEX \"{name}\" IS '{m}'"),
        }
    }
}

/// What [`StartupDdl::ensure`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DdlOutcome {
    /// Every object already carried the marker: nothing ran.
    Current,
    /// The DDL ran (and the objects carry the marker now).
    Applied,
    /// The lock was not had in [`DDL_ATTEMPTS`] tries; every object exists
    /// (an older version of some): left as it is until a later start.
    Deferred(String),
}

/// DDL a process runs on every start. See the [module docs](self).
#[derive(Debug, Clone)]
pub struct StartupDdl {
    name: String,
    sql: String,
    objects: Vec<DdlObject>,
    lock_timeout: Duration,
    attempts: u32,
}

impl StartupDdl {
    /// `sql` (any number of statements) makes `objects`; `name` keys its
    /// advisory lock and its marker.
    pub fn new(name: impl Into<String>, sql: impl Into<String>, objects: Vec<DdlObject>) -> Self {
        StartupDdl {
            name: name.into(),
            sql: sql.into(),
            objects,
            lock_timeout: DDL_LOCK_TIMEOUT,
            attempts: DDL_ATTEMPTS,
        }
    }

    /// The wait for a lock per try (default [`DDL_LOCK_TIMEOUT`]).
    pub fn lock_timeout(mut self, t: Duration) -> Self {
        self.lock_timeout = t;
        self
    }

    /// Tries in all (default [`DDL_ATTEMPTS`]; at least one).
    pub fn attempts(mut self, n: u32) -> Self {
        self.attempts = n.max(1);
        self
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn sql(&self) -> &str {
        &self.sql
    }

    pub fn objects(&self) -> &[DdlObject] {
        &self.objects
    }

    /// The same DDL with other text (a test's "another build").
    pub fn with_sql(mut self, sql: impl Into<String>) -> Self {
        self.sql = sql.into();
        self
    }

    /// The comment the objects carry: the name and a digest of the SQL.
    pub fn marker(&self) -> String {
        format!("parton-ddl {} {:016x}", self.name, fnv1a(&self.sql))
    }

    /// `(every object carries the marker, every object exists)`.
    pub async fn state<C: ConnectionTrait>(&self, db: &C) -> Result<(bool, bool), DbErr> {
        let marker = self.marker();
        let (mut current, mut present) = (true, true);
        for o in &self.objects {
            let row = db.query_one_raw(o.probe()).await?;
            let exists = row
                .as_ref()
                .and_then(|r| r.try_get::<bool>("", "e").ok())
                .unwrap_or(false);
            let comment = row.and_then(|r| r.try_get::<Option<String>>("", "d").ok().flatten());
            present &= exists;
            current &= exists && comment.as_deref() == Some(marker.as_str());
        }
        Ok((current, present))
    }

    /// Run the DDL unless it is current (see the [module docs](self)).
    pub async fn ensure<C: ConnectionTrait + TransactionTrait>(
        &self,
        db: &C,
    ) -> Result<DdlOutcome, DbErr> {
        if self.state(db).await?.0 {
            return Ok(DdlOutcome::Current);
        }
        let mut attempt = 1;
        loop {
            match self.apply_once(db).await {
                Err(e) if is_lock_timeout(&e) => {
                    if attempt >= self.attempts {
                        return if self.state(db).await?.1 {
                            Ok(DdlOutcome::Deferred(e.to_string()))
                        } else {
                            Err(e)
                        };
                    }
                    attempt += 1;
                    retry_pause(attempt).await;
                }
                other => return other,
            }
        }
    }

    async fn apply_once<C: ConnectionTrait + TransactionTrait>(
        &self,
        db: &C,
    ) -> Result<DdlOutcome, DbErr> {
        let txn = db.begin().await?;
        match self.apply_in(&txn).await {
            Ok(outcome) => {
                txn.commit().await?;
                Ok(outcome)
            }
            Err(e) => {
                txn.rollback().await.ok();
                Err(e)
            }
        }
    }

    async fn apply_in<T: ConnectionTrait>(&self, txn: &T) -> Result<DdlOutcome, DbErr> {
        txn.execute_unprepared(&lock_timeout_sql(self.lock_timeout))
            .await?;
        txn.execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT pg_advisory_xact_lock(hashtext($1))",
            [format!("parton.ddl.{}", self.name).into()],
        ))
        .await?;
        if self.state(txn).await?.0 {
            return Ok(DdlOutcome::Current);
        }
        txn.execute_unprepared(&self.sql).await?;
        let marker = self.marker();
        for o in &self.objects {
            txn.execute_unprepared(&o.comment(&marker)).await?;
        }
        Ok(DdlOutcome::Applied)
    }
}

/// `SET LOCAL lock_timeout = '<ms>ms'`.
pub fn lock_timeout_sql(t: Duration) -> String {
    format!("SET LOCAL lock_timeout = '{}ms'", t.as_millis().max(1))
}

/// Whether `e` is Postgres giving up on a lock (`lock_timeout`, SQLSTATE
/// 55P03).
pub fn is_lock_timeout(e: &DbErr) -> bool {
    is_lock_timeout_message(&e.to_string())
}

/// [`is_lock_timeout`] on an error's text (an error that wraps a `DbErr`).
pub fn is_lock_timeout_message(s: &str) -> bool {
    s.contains("55P03") || s.contains("lock timeout") || s.contains("could not obtain lock")
}

/// Run `f` again (up to [`DDL_ATTEMPTS`] tries in all) while it fails with
/// a lock timeout; `f` sets its own `lock_timeout` ([`lock_timeout_sql`])
/// in a transaction of its own.
pub async fn retry_lock_timeout<T, F, Fut>(mut f: F) -> Result<T, DbErr>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, DbErr>>,
{
    let mut attempt = 1;
    loop {
        match f().await {
            Err(e) if is_lock_timeout(&e) && attempt < DDL_ATTEMPTS => {
                attempt += 1;
                retry_pause(attempt).await;
            }
            other => return other,
        }
    }
}

/// The pause before try `attempt` (2, 3, ...) of DDL that hit a lock
/// timeout.
pub async fn retry_pause(attempt: u32) {
    tokio::time::sleep(Duration::from_millis(250 * u64::from(attempt))).await;
}

/// A digest that is the same in every build (FNV-1a, 64 bits).
fn fnv1a(s: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in s.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_marker_follows_the_sql() {
        let a = StartupDdl::new("x", "SELECT 1", vec![]);
        let b = StartupDdl::new("x", "SELECT 2", vec![]);
        assert_ne!(a.marker(), b.marker());
        assert_eq!(
            a.marker(),
            StartupDdl::new("x", "SELECT 1", vec![]).marker()
        );
        // stable across builds
        assert_eq!(fnv1a(""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(fnv1a("a"), 0xaf63_dc4c_8601_ec8c);
    }

    #[test]
    fn comments_name_the_object() {
        assert_eq!(
            DdlObject::trigger("users", "t").comment("m'"),
            "COMMENT ON TRIGGER \"t\" ON \"users\" IS 'm'''"
        );
        assert_eq!(
            DdlObject::function("f(text[])").comment("m"),
            "COMMENT ON FUNCTION f(text[]) IS 'm'"
        );
    }

    #[test]
    fn lock_timeouts_are_recognised() {
        let e = DbErr::Custom(
            "error returned from database: canceling statement due to lock timeout".into(),
        );
        assert!(is_lock_timeout(&e));
        assert!(!is_lock_timeout(&DbErr::Custom("syntax error".into())));
    }
}

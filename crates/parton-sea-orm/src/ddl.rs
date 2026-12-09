//! Startup DDL on tables requests use, without queueing them (Postgres).
//!
//! `DROP TRIGGER`, `ALTER TABLE` and `CREATE INDEX IF NOT EXISTS` take
//! table locks (`ACCESS EXCLUSIVE`, `SHARE`) before they find there is
//! nothing to do; a process that runs them on every start waits behind any
//! long transaction on the table, and every request on the table then
//! queues behind it (a rolling deploy stalls logins). A [`StartupDdl`]
//! instead:
//!
//! - **skips** the DDL when every object it makes is current, reading the
//!   catalog only, so a start where nothing changed takes no lock on the
//!   tables. An object is current when its comment is the DDL's marker
//!   (`parton-ddl <name> <sha256 of the SQL>`) followed by a fingerprint of
//!   the object as the DDL left it (a sha256 of `pg_get_triggerdef` and
//!   `tgenabled` for a trigger, of `pg_get_functiondef` and the ACL for a
//!   function, of `pg_get_indexdef` and `indisvalid` for an index, of the
//!   ACL and row-security flags for a table). So a trigger disabled out of
//!   band (`ALTER TABLE … DISABLE TRIGGER`), a function body or grant
//!   replaced out of band, or another build's SQL all make it run again.
//!   (A Postgres major upgrade that prints a definition differently makes
//!   it run once more; harmless.)
//! - otherwise **runs** it in a transaction with `SET LOCAL lock_timeout`
//!   ([`DDL_LOCK_TIMEOUT`]) under an advisory lock of its name (re-checking
//!   once it has it: another process may have just done it), comments the
//!   objects with marker and fingerprint, and retries a lock timeout
//!   ([`DDL_ATTEMPTS`] in all). [`StartupDdl::ensure`] then returns
//!   [`DdlOutcome::Deferred`] when every object exists (an older version of
//!   them is installed), or the error when one is missing.
//!
//! # Deferral: security DDL fails closed
//!
//! Every [`StartupDdl`] is classified ([`DdlClass`]). **Security** DDL (the
//! default: triggers and functions that revoke, fence or copy access) must
//! never run stale: an old copy trigger can leave a removal unrevoked.
//! [`StartupDdl::ensure_at_start`], which every caller in parton uses:
//!
//! - retries a security DDL that cannot have its locks with backoff (0.5 s
//!   doubling to 5 s) for [`StartupDdl::deadline`] (default
//!   [`DDL_DEADLINE`], 30 s; [`DEADLINE_ENV`] `PARTON_DDL_DEADLINE` sets
//!   it), then **fails** (start is refused: the orchestrator restarts the
//!   process, which tries again; the old processes, whose code matches the
//!   installed version, keep serving);
//! - unless [`ALLOW_STALE_ENV`] (`PARTON_DDL_ALLOW_STALE=1`, or
//!   [`StartupDdl::allow_stale`]) says otherwise: then the process starts
//!   with the old version installed, **reports unhealthy** (`/healthz`:
//!   [`SeaOrmSlice`](crate::SeaOrmSlice) answers the `healthz:check` chain
//!   with `false` while any security DDL is deferred, so a load balancer
//!   sends it no requests) and retries in the background (1 s doubling to
//!   60 s) until it is applied, when it turns healthy;
//! - [`set_deadline`] / [`set_allow_stale`] set both for the whole process
//!   in code (before the environment);
//! - **maintenance** DDL ([`DdlClass::Maintenance`]: indexes, the event
//!   log's triggers) is deferred after its attempts, logged, retried in the
//!   background the same way, and does not affect health.
//!
//! Fail closed is the default because it is the simplest state that is
//! always safe: no code ever runs against an older version of its security
//! DDL, and nothing has to know which code paths depend on which version.
//! Whatever is deferred is listed by [`deferred`], counted on the metrics
//! endpoint (`parton_ddl_deferred{name,security}` and
//! `parton_ddl_deferred_security`, registered by `SeaOrmSlice` when the jam
//! has `parton-metrics`) and logged (`warn`, `error` for security).
//!
//! A background retry waits up to its lock timeout per try, so a request on
//! the table may wait as long behind it once per retry.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime};

use sea_orm::{ConnectionTrait, DbBackend, DbErr, Statement, TransactionSession, TransactionTrait};
use sha2::{Digest, Sha256};

/// How long a startup DDL statement waits for a lock before it gives up.
pub const DDL_LOCK_TIMEOUT: Duration = Duration::from_secs(2);

/// Tries in all (a lock timeout is retried after a short pause).
pub const DDL_ATTEMPTS: u32 = 3;

/// How long [`StartupDdl::ensure_at_start`] keeps retrying a security DDL
/// whose tables stay locked before start fails (unless [`ALLOW_STALE_ENV`]).
pub const DDL_DEADLINE: Duration = Duration::from_secs(30);

/// Sets [`DDL_DEADLINE`] (`30`, `30s`, `500ms`, `2m`).
pub const DEADLINE_ENV: &str = "PARTON_DDL_DEADLINE";

/// `1` / `true`: start although a security DDL could not be applied
/// (unhealthy until the background retry applies it).
pub const ALLOW_STALE_ENV: &str = "PARTON_DDL_ALLOW_STALE";

/// The process's deadline, set by [`set_deadline`] (ms; 0: unset).
static DEADLINE_MS: AtomicU64 = AtomicU64::new(0);
/// The process's allow-stale, set by [`set_allow_stale`] (0 unset, 1 no, 2 yes).
static ALLOW_STALE: AtomicU8 = AtomicU8::new(0);

/// The deadline of every [`StartupDdl`] in this process that does not set
/// its own ([`StartupDdl::deadline`]); before [`DEADLINE_ENV`]. `None`
/// unsets it.
pub fn set_deadline(d: Option<Duration>) {
    let ms = d.map_or(0, |d| {
        u64::try_from(d.as_millis()).unwrap_or(u64::MAX).max(1)
    });
    DEADLINE_MS.store(ms, Ordering::SeqCst);
}

/// Allow-stale for every [`StartupDdl`] in this process that does not set
/// its own ([`StartupDdl::allow_stale`]); before [`ALLOW_STALE_ENV`].
/// `None` unsets it.
pub fn set_allow_stale(allow: Option<bool>) {
    ALLOW_STALE.store(
        match allow {
            None => 0,
            Some(false) => 1,
            Some(true) => 2,
        },
        Ordering::SeqCst,
    );
}

/// Whether running an older version of a DDL is a security problem. See the
/// [module docs](self).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DdlClass {
    /// Never run stale: start fails (or, allowed, is unhealthy) until it is
    /// applied. The default.
    Security,
    /// May run stale for a while: deferred, retried in the background.
    Maintenance,
}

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
    /// A table by name (its grants and row-security flags).
    Table(String),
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

    pub fn table(name: impl Into<String>) -> Self {
        DdlObject::Table(name.into())
    }

    /// `(e: exists, d: comment, f: fingerprint)` of the object.
    fn probe(&self) -> Statement {
        let fp = |x: &str| format!("left(encode(sha256(convert_to({x}, 'UTF8')), 'hex'), 32)");
        let (sql, values): (String, Vec<sea_orm::Value>) = match self {
            DdlObject::Trigger { table, name } => (
                format!(
                    "SELECT count(*) > 0 AS e, max(obj_description(t.oid, 'pg_trigger')) AS d, \
                     max({}) AS f \
                     FROM pg_trigger t WHERE t.tgname = $1 AND t.tgrelid = to_regclass(quote_ident($2))",
                    fp("pg_get_triggerdef(t.oid) || ' ' || t.tgenabled::text")
                ),
                vec![name.clone().into(), table.clone().into()],
            ),
            DdlObject::Function(sig) => (
                format!(
                    "SELECT p.oid IS NOT NULL AS e, obj_description(p.oid, 'pg_proc') AS d, \
                     CASE WHEN p.oid IS NULL THEN NULL ELSE {} END AS f \
                     FROM (SELECT to_regprocedure($1)::oid AS oid) x \
                     LEFT JOIN pg_proc p ON p.oid = x.oid",
                    fp("pg_get_functiondef(p.oid) || ' ' || coalesce(p.proacl::text, '')")
                ),
                vec![sig.clone().into()],
            ),
            DdlObject::Index(name) => (
                format!(
                    "SELECT i.indexrelid IS NOT NULL AS e, \
                     obj_description(i.indexrelid, 'pg_class') AS d, \
                     CASE WHEN i.indexrelid IS NULL THEN NULL ELSE {} END AS f \
                     FROM (SELECT to_regclass(quote_ident($1))::oid AS oid) x \
                     LEFT JOIN pg_index i ON i.indexrelid = x.oid",
                    fp("pg_get_indexdef(i.indexrelid) || ' ' || i.indisvalid::text")
                ),
                vec![name.clone().into()],
            ),
            DdlObject::Table(name) => (
                format!(
                    "SELECT c.oid IS NOT NULL AS e, obj_description(c.oid, 'pg_class') AS d, \
                     CASE WHEN c.oid IS NULL THEN NULL ELSE {} END AS f \
                     FROM (SELECT to_regclass(quote_ident($1))::oid AS oid) x \
                     LEFT JOIN pg_class c ON c.oid = x.oid",
                    fp("coalesce(c.relacl::text, '') || ' ' || c.relrowsecurity::text || ' ' || c.relforcerowsecurity::text")
                ),
                vec![name.clone().into()],
            ),
        };
        Statement::from_sql_and_values(DbBackend::Postgres, sql, values)
    }

    /// `(exists, comment, fingerprint)`.
    async fn read<C: ConnectionTrait>(
        &self,
        db: &C,
    ) -> Result<(bool, Option<String>, Option<String>), DbErr> {
        let row = db.query_one_raw(self.probe()).await?;
        let exists = row
            .as_ref()
            .and_then(|r| r.try_get::<bool>("", "e").ok())
            .unwrap_or(false);
        let comment = row
            .as_ref()
            .and_then(|r| r.try_get::<Option<String>>("", "d").ok().flatten());
        let fingerprint = row.and_then(|r| r.try_get::<Option<String>>("", "f").ok().flatten());
        Ok((exists, comment, fingerprint))
    }

    /// `COMMENT ON ... IS '<text>'`.
    fn comment(&self, text: &str) -> String {
        let m = text.replace('\'', "''");
        match self {
            DdlObject::Trigger { table, name } => {
                format!("COMMENT ON TRIGGER \"{name}\" ON \"{table}\" IS '{m}'")
            }
            DdlObject::Function(sig) => format!("COMMENT ON FUNCTION {sig} IS '{m}'"),
            DdlObject::Index(name) => format!("COMMENT ON INDEX \"{name}\" IS '{m}'"),
            DdlObject::Table(name) => format!("COMMENT ON TABLE \"{name}\" IS '{m}'"),
        }
    }
}

/// What [`StartupDdl::ensure`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DdlOutcome {
    /// Every object was current: nothing ran.
    Current,
    /// The DDL ran (and the objects carry the marker now).
    Applied,
    /// The lock was not had in time; every object exists (an older version
    /// of some): left as it is for now (see the [module docs](self)).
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
    class: DdlClass,
    deadline: Option<Duration>,
    allow_stale: Option<bool>,
}

impl StartupDdl {
    /// `sql` (any number of statements) makes `objects`; `name` keys its
    /// advisory lock and its marker. [`DdlClass::Security`] unless
    /// [`StartupDdl::maintenance`].
    pub fn new(name: impl Into<String>, sql: impl Into<String>, objects: Vec<DdlObject>) -> Self {
        StartupDdl {
            name: name.into(),
            sql: sql.into(),
            objects,
            lock_timeout: DDL_LOCK_TIMEOUT,
            attempts: DDL_ATTEMPTS,
            class: DdlClass::Security,
            deadline: None,
            allow_stale: None,
        }
    }

    /// The wait for a lock per try (default [`DDL_LOCK_TIMEOUT`]).
    pub fn lock_timeout(mut self, t: Duration) -> Self {
        self.lock_timeout = t;
        self
    }

    /// Tries in all per [`StartupDdl::ensure`] (default [`DDL_ATTEMPTS`];
    /// at least one).
    pub fn attempts(mut self, n: u32) -> Self {
        self.attempts = n.max(1);
        self
    }

    /// Mark it [`DdlClass::Maintenance`]: it may run stale for a while.
    pub fn maintenance(mut self) -> Self {
        self.class = DdlClass::Maintenance;
        self
    }

    /// How long [`StartupDdl::ensure_at_start`] retries a security DDL
    /// (default: [`DEADLINE_ENV`], else [`DDL_DEADLINE`]).
    pub fn deadline(mut self, d: Duration) -> Self {
        self.deadline = Some(d);
        self
    }

    /// Start although a security DDL stayed deferred (default:
    /// [`ALLOW_STALE_ENV`]); unhealthy until applied.
    pub fn allow_stale(mut self, allow: bool) -> Self {
        self.allow_stale = Some(allow);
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

    pub fn class(&self) -> DdlClass {
        self.class
    }

    /// The same DDL with other text (a test's "another build").
    pub fn with_sql(mut self, sql: impl Into<String>) -> Self {
        self.sql = sql.into();
        self
    }

    /// The first part of the objects' comment: the name and a sha256 of the
    /// SQL (128 bits, hex).
    pub fn marker(&self) -> String {
        format!("parton-ddl {} {}", self.name, sha256_hex(&self.sql, 32))
    }

    /// `(every object is current, every object exists)`.
    pub async fn state<C: ConnectionTrait>(&self, db: &C) -> Result<(bool, bool), DbErr> {
        let marker = self.marker();
        let (mut current, mut present) = (true, true);
        for o in &self.objects {
            let (exists, comment, fingerprint) = o.read(db).await?;
            present &= exists;
            current &= exists
                && fingerprint
                    .is_some_and(|f| comment.as_deref() == Some(&format!("{marker} {f}")));
        }
        Ok((current, present))
    }

    /// Comment every object with the marker and its fingerprint as it is
    /// now (in `db`'s transaction, after the SQL ran).
    pub async fn mark<C: ConnectionTrait>(&self, db: &C) -> Result<(), DbErr> {
        let marker = self.marker();
        for o in &self.objects {
            let (_, _, fingerprint) = o.read(db).await?;
            let f = fingerprint.unwrap_or_default();
            db.execute_unprepared(&o.comment(&format!("{marker} {f}")))
                .await?;
        }
        Ok(())
    }

    /// Run the DDL unless it is current, trying [`StartupDdl::attempts`]
    /// times (see the [module docs](self)). The building block of
    /// [`StartupDdl::ensure_at_start`], which a start should use.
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

    /// [`StartupDdl::ensure`] with the deferral policy of its class (see the
    /// [module docs](self)): a security DDL is retried until its deadline,
    /// then fails unless stale is allowed; whatever stays deferred is listed
    /// in [`deferred`] and retried in the background until applied.
    pub async fn ensure_at_start<C>(&self, db: &C) -> Result<DdlOutcome, DbErr>
    where
        C: ConnectionTrait + TransactionTrait + Clone + Send + Sync + 'static,
    {
        let security = self.class == DdlClass::Security;
        let deadline = self.deadline_value();
        let started = Instant::now();
        let mut pause = Duration::from_millis(500);
        let reason = loop {
            let out = self.ensure(db).await;
            let reason = match out {
                Ok(DdlOutcome::Deferred(e)) => e,
                Err(e) if security && is_lock_timeout(&e) => {
                    // an object is missing: retried too, never deferred
                    if started.elapsed() + pause >= deadline {
                        return Err(e);
                    }
                    e.to_string()
                }
                Ok(done) => {
                    forget(&self.name);
                    return Ok(done);
                }
                Err(e) => return Err(e),
            };
            if !security || started.elapsed() + pause >= deadline {
                break reason;
            }
            tracing::info!(ddl = %self.name, error = %reason, "startup DDL: tables locked; retrying");
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(Duration::from_secs(5));
        };
        if security && !self.allow_stale_value() {
            forget(&self.name);
            tracing::error!(ddl = %self.name, error = %reason, "startup DDL: a security DDL is out of date and its tables stayed locked; start refused");
            return Err(DbErr::Custom(format!(
                "startup DDL `{}` (security) is out of date and its tables stayed locked for \
                 {deadline:?}: start refused ({ALLOW_STALE_ENV}=1 starts anyway, unhealthy, \
                 retrying in the background; {DEADLINE_ENV} sets how long to retry): {reason}",
                self.name
            )));
        }
        remember(&self.name, security, &reason);
        if security {
            tracing::error!(ddl = %self.name, error = %reason, "startup DDL: a security DDL is out of date and its tables stayed locked; started unhealthy ({ALLOW_STALE_ENV}), retrying in the background");
        } else {
            tracing::warn!(ddl = %self.name, error = %reason, "startup DDL: out of date and its tables stayed locked; the installed version is kept, retrying in the background");
        }
        let ddl = self.clone();
        let db = db.clone();
        tokio::spawn(async move { ddl.retry_in_background(db).await });
        Ok(DdlOutcome::Deferred(reason))
    }

    async fn retry_in_background<C: ConnectionTrait + TransactionTrait>(self, db: C) {
        let mut pause = Duration::from_secs(1);
        loop {
            tokio::time::sleep(pause).await;
            if !is_deferred(&self.name) {
                return;
            }
            match self.ensure(&db).await {
                Ok(DdlOutcome::Deferred(_)) => {}
                Ok(_) => {
                    forget(&self.name);
                    tracing::info!(ddl = %self.name, "startup DDL: applied in the background");
                    return;
                }
                Err(e) if is_closed(&e) => {
                    forget(&self.name);
                    return;
                }
                Err(e) => {
                    tracing::warn!(ddl = %self.name, error = %e, "startup DDL: a background retry failed")
                }
            }
            pause = (pause * 2).min(Duration::from_secs(60));
        }
    }

    fn deadline_value(&self) -> Duration {
        self.deadline.unwrap_or_else(|| {
            let ms = DEADLINE_MS.load(Ordering::SeqCst);
            if ms > 0 {
                return Duration::from_millis(ms);
            }
            std::env::var(DEADLINE_ENV)
                .ok()
                .and_then(|v| crate::parse_duration(&v))
                .unwrap_or(DDL_DEADLINE)
        })
    }

    fn allow_stale_value(&self) -> bool {
        self.allow_stale.unwrap_or_else(|| {
            match ALLOW_STALE.load(Ordering::SeqCst) {
                1 => return false,
                2 => return true,
                _ => {}
            }
            std::env::var(ALLOW_STALE_ENV).is_ok_and(|v| {
                matches!(
                    v.trim().to_ascii_lowercase().as_str(),
                    "1" | "true" | "yes" | "on"
                )
            })
        })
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
        self.mark(txn).await?;
        Ok(DdlOutcome::Applied)
    }
}

/// A startup DDL left out of date ([`deferred`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeferredDdl {
    pub name: String,
    /// [`DdlClass::Security`]: the process reports unhealthy.
    pub security: bool,
    /// Why (the last lock timeout).
    pub error: String,
    pub since: SystemTime,
}

static DEFERRED: Mutex<BTreeMap<String, DeferredDdl>> = Mutex::new(BTreeMap::new());

fn registry() -> std::sync::MutexGuard<'static, BTreeMap<String, DeferredDdl>> {
    DEFERRED.lock().unwrap_or_else(|e| e.into_inner())
}

pub(crate) fn remember(name: &str, security: bool, error: &str) {
    registry()
        .entry(name.to_string())
        .and_modify(|d| d.error = error.to_string())
        .or_insert_with(|| DeferredDdl {
            name: name.to_string(),
            security,
            error: error.to_string(),
            since: SystemTime::now(),
        });
}

pub(crate) fn forget(name: &str) {
    registry().remove(name);
}

fn is_deferred(name: &str) -> bool {
    registry().contains_key(name)
}

/// Every startup DDL this process left out of date and is retrying in the
/// background, by name.
pub fn deferred() -> Vec<DeferredDdl> {
    registry().values().cloned().collect()
}

/// The names of the deferred [`DdlClass::Security`] DDL: the process is
/// unhealthy while there are any.
pub fn deferred_security() -> Vec<String> {
    registry()
        .values()
        .filter(|d| d.security)
        .map(|d| d.name.clone())
        .collect()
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

/// The pool was closed (the process is stopping).
fn is_closed(e: &DbErr) -> bool {
    let s = e.to_string();
    s.contains("closed pool") || s.contains("PoolClosed") || s.contains("pool closed")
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

/// The first `n` hex digits of the sha256 of `s`.
pub fn sha256_hex(s: &str, n: usize) -> String {
    let mut out: String = Sha256::digest(s.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    out.truncate(n);
    out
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
        // stable across builds: sha256
        assert_eq!(sha256_hex("", 16), "e3b0c44298fc1c14");
        assert_eq!(
            StartupDdl::new("x", "", vec![]).marker(),
            "parton-ddl x e3b0c44298fc1c149afbf4c8996fb924"
        );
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
        assert_eq!(
            DdlObject::table("t").comment("m"),
            "COMMENT ON TABLE \"t\" IS 'm'"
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

    #[test]
    fn security_is_the_default_class() {
        assert_eq!(StartupDdl::new("x", "", vec![]).class(), DdlClass::Security);
        assert_eq!(
            StartupDdl::new("x", "", vec![]).maintenance().class(),
            DdlClass::Maintenance
        );
        assert!(StartupDdl::new("x", "", vec![])
            .allow_stale(true)
            .allow_stale_value());
        assert_eq!(
            StartupDdl::new("x", "", vec![])
                .deadline(Duration::from_secs(3))
                .deadline_value(),
            Duration::from_secs(3)
        );
    }

    #[test]
    fn the_registry_lists_and_forgets() {
        remember("test.registry", true, "locked");
        assert!(deferred_security().contains(&"test.registry".to_string()));
        assert!(deferred()
            .iter()
            .any(|d| d.name == "test.registry" && d.security));
        forget("test.registry");
        assert!(!deferred().iter().any(|d| d.name == "test.registry"));
    }
}

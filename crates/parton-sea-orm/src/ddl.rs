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
//!   tables. An object is current when its comment is its part's marker
//!   (`parton-ddl <name> v<version>/<compatible from> <sha256 of the part's
//!   SQL>`) followed by a fingerprint of the object **as it is expected to
//!   be**: its definition (`pg_get_triggerdef`, `pg_get_functiondef`,
//!   `pg_get_indexdef` and `indisvalid`, a table's row-security flags) and
//!   its expected state: a trigger enabled (`tgenabled = 'O'`); a function
//!   or table owned by the expected owner ([`DdlObject::owner`], else the
//!   role the system connects as) with exactly the expected grants
//!   ([`DdlObject::grant`], [`DdlObject::column_grant`]; none by default,
//!   for every grantee, `PUBLIC` included, and every column of a table).
//!   The check compares the object as it is now with that, so a trigger
//!   disabled out of band, a function body replaced, a grant made to any
//!   role (on the object or one of its columns) or an owner changed all
//!   make it run again, and the run **puts the expected state back**: it
//!   enables the trigger, gives the object back to its owner and revokes
//!   every privilege not expected (then checks: whatever it could not put
//!   back fails the run, so a security DDL fails the start).
//!   (A Postgres major upgrade that prints a definition differently makes
//!   it run once more; harmless.)
//! - otherwise **runs** it in a transaction with `SET LOCAL lock_timeout`
//!   ([`DDL_LOCK_TIMEOUT`], 500 ms) under an advisory lock of its name
//!   (re-checking once it has it: another process may have just done it).
//!   A DDL comes in **parts** ([`StartupDdl::then`]), each current or not
//!   by **its own SQL's digest** (whatever version wrote it): only the
//!   parts whose objects are not current run, so a function changed alone
//!   (`CREATE OR REPLACE FUNCTION`: no table lock) is replaced while its
//!   table is locked, and the trigger that calls it is not replaced, even
//!   when the version is bumped with it (only its comment takes the new
//!   version: below). After each part that runs, the catalog is read again,
//!   so a later part whose object an earlier one dropped runs too. Triggers are made with `CREATE OR
//!   REPLACE TRIGGER` (Postgres 14 or later), which takes `SHARE ROW
//!   EXCLUSIVE` (it waits for writers and holds them up, never readers)
//!   rather than `DROP TRIGGER`'s `ACCESS EXCLUSIVE` (constraint triggers
//!   cannot be replaced: they still drop and create).
//!
//! # Versions: never a downgrade
//!
//! Each [`StartupDdl`] has a monotonic version ([`StartupDdl::version`],
//! 1 by default; bump it with every change of its SQL) and the oldest
//! version whose code may still run against it
//! ([`StartupDdl::compatible_from`], by default the version itself). Both
//! are written in the marker of each part a start runs, and a start that
//! runs any part re-marks every other part with them too (keeping each
//! part's digest and fingerprint: only the comment changes, `COMMENT`
//! taking `SHARE UPDATE EXCLUSIVE`, which waits for no reader or writer),
//! so the installed version is the same on every object: a newer version
//! that only adds a part (raising `compatible from`) is seen by an older
//! build on the parts it knows. The installed version is the newest
//! marker's; a version (or `compatible from`) changed without any SQL
//! changes nothing installed: change them with the SQL they describe. A
//! start that finds a **newer** version installed never replaces it: when its own
//! version is at least the installed one's `compatible from` it starts and
//! leaves it ([`DdlOutcome::Newer`]); otherwise a security DDL **refuses
//! the start** (fail closed: an old build's code must not run against DDL
//! it does not know), and a process already started with it deferred
//! (below) that finds it at a background retry stays deferred (unhealthy,
//! workers held, logged at `error`: replace it with a newer build); a
//! maintenance one is left as it is (logged). A deliberate rollback sets
//! [`ALLOW_DOWNGRADE_ENV`] (`PARTON_DDL_ALLOW_DOWNGRADE=1`, for every
//! startup DDL of the process) to install the older version: newer
//! processes still running keep serving against it until they are
//! replaced or restarted (a restart puts their version back). Whatever
//! installed an older version, the newer build puts its own back at its
//! next start. Two builds with the same version but other SQL reinstall
//! their own at their starts (logged: bump the version).
//!
//! DDL whose text comes from **configuration** rather than the build (the
//! row policies of `parton-authz`'s file, `parton-spicedb`'s copy
//! triggers, whose arguments come from the copies) has no version: the
//! last start to apply it wins. A rollout must not mix processes whose
//! configuration differs (each start would put its own back); finish one
//! before changing the file.
//!
//! # Deferral: security DDL fails closed
//!
//! Every [`StartupDdl`] is classified ([`DdlClass`]). **Security** DDL (the
//! default: triggers and functions that revoke, fence or copy access) must
//! never run stale: an old copy trigger can leave a removal unrevoked.
//! [`StartupDdl::ensure_at_start`], which every caller in parton uses (and
//! [`run_at_start`] for DDL that is not a set of objects, such as the row
//! policies):
//!
//! - retries a security DDL that cannot have its locks with jittered
//!   backoff (0.5 s doubling to 5 s, each pause up to half as long again)
//!   for [`StartupDdl::deadline`] (default [`DDL_DEADLINE`], 30 s;
//!   [`DEADLINE_ENV`] `PARTON_DDL_DEADLINE` sets it), then **fails** (start
//!   is refused: the orchestrator restarts the process, which tries again;
//!   the old processes, whose code matches the installed version, keep
//!   serving);
//! - unless [`ALLOW_STALE_ENV`] (`PARTON_DDL_ALLOW_STALE=1`, or
//!   [`StartupDdl::allow_stale`]) says otherwise: then the process starts
//!   with the old version installed, **reports unhealthy** (`/healthz`:
//!   [`SeaOrmSlice`](crate::SeaOrmSlice) answers the `healthz:check` chain
//!   with `false` while any security DDL is deferred, so a load balancer
//!   sends it no requests), **holds its Temporal workers** (it answers
//!   `parton-temporal`'s `temporal:hold` chain with the deferred names: the
//!   workers start polling only once nothing is deferred) and retries in
//!   the background (1 s doubling to 60 s, jittered; each failure updates
//!   [`DeferredDdl::error`] and is logged) until it is applied, when it
//!   turns healthy;
//! - [`set_deadline`] / [`set_allow_stale`] set both for the whole process
//!   (before the environment), [`scoped`] for one call (a slice's start or
//!   a test; before the process's);
//! - **maintenance** DDL ([`DdlClass::Maintenance`]: indexes, the event
//!   log's triggers) is deferred after its attempts, logged, retried in the
//!   background the same way, and affects neither health nor workers.
//!
//! Fail closed is the default because it is the simplest state that is
//! always safe: no code ever runs against an older version of its security
//! DDL, and nothing has to know which code paths depend on which version.
//! Whatever is deferred is listed by [`deferred`], counted on the metrics
//! endpoint (`parton_ddl_deferred{name,security}` and
//! `parton_ddl_deferred_security`, registered by `SeaOrmSlice` when the jam
//! has `parton-metrics`) and logged (`warn`, `error` for security).
//!
//! # What a retry costs the tables
//!
//! A try that waits for a lock holds up whoever comes after it on that
//! table for at most its lock timeout (500 ms): `ACCESS EXCLUSIVE` (a
//! constraint trigger's drop, `ALTER TABLE`) readers and writers,
//! `SHARE ROW EXCLUSIVE` (`CREATE OR REPLACE TRIGGER`) writers only. Then
//! it gives up, everyone queued behind it goes on, and it pauses (never
//! shorter than the lock timeout: each pause is at least 500 ms and at
//! least the lock timeout, jittered upwards so replicas restarting
//! together do not line up) before the next try. So while a start
//! retries, a request waits at most one lock timeout at a time, and the
//! table is held up at most half the time; a restart
//! loop repeats that, which is why the deadline is bounded and the logs and
//! the error name the table to look at.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime};

use sea_orm::{ConnectionTrait, DbBackend, DbErr, Statement, TransactionSession, TransactionTrait};

use sandwich::config::{Env, FromEnv};

use crate::config::{DdlConfig, PositiveDuration};
use sha2::{Digest, Sha256};

/// How long a startup DDL statement waits for a lock per try before it
/// gives up (whoever queues behind it waits at most this long).
pub const DDL_LOCK_TIMEOUT: Duration = Duration::from_millis(500);

/// Tries in all for [`StartupDdl::ensure`] and maintenance DDL at a start.
pub const DDL_ATTEMPTS: u32 = 3;

/// How long [`StartupDdl::ensure_at_start`] keeps retrying a security DDL
/// whose tables stay locked before start fails (unless [`ALLOW_STALE_ENV`]).
pub const DDL_DEADLINE: Duration = Duration::from_secs(30);

/// Sets [`DDL_DEADLINE`] (`30`, `30s`, `500ms`, `2m`, `1h`). Read, with
/// [`ALLOW_STALE_ENV`] and [`ALLOW_DOWNGRADE_ENV`], as the
/// [`DdlConfig`] section from the **process** environment ([`env_config`];
/// a jam's `with_env` is checked at load but never applied): a value that
/// is not a duration above zero (or, for those two, a boolean: `1`/`0`,
/// `true`/`false`, `yes`/`no`, `on`/`off`) is an error, never the default.
pub const DEADLINE_ENV: &str = "PARTON_DDL_DEADLINE";

/// `1` / `true`: start although a security DDL could not be applied
/// (unhealthy, Temporal workers held, until the background retry applies
/// it).
pub const ALLOW_STALE_ENV: &str = "PARTON_DDL_ALLOW_STALE";

/// `1` / `true`: install this build's version of a startup DDL over a newer
/// one (a deliberate rollback). See the [module docs](self).
pub const ALLOW_DOWNGRADE_ENV: &str = "PARTON_DDL_ALLOW_DOWNGRADE";

/// The process's deadline, set by [`set_deadline`] (ms; 0: unset).
static DEADLINE_MS: AtomicU64 = AtomicU64::new(0);
/// The process's allow-stale, set by [`set_allow_stale`] (0 unset, 1 no, 2 yes).
static ALLOW_STALE: AtomicU8 = AtomicU8::new(0);

/// The deadline of every [`StartupDdl`] in this process that does not set
/// its own ([`StartupDdl::deadline`]) and runs outside a [`scoped`] one;
/// before [`DEADLINE_ENV`]. `None` unsets it.
pub fn set_deadline(d: Option<Duration>) {
    let ms = d.map_or(0, |d| {
        u64::try_from(d.as_millis()).unwrap_or(u64::MAX).max(1)
    });
    DEADLINE_MS.store(ms, Ordering::SeqCst);
}

/// Allow-stale for every [`StartupDdl`] in this process that does not set
/// its own ([`StartupDdl::allow_stale`]) and runs outside a [`scoped`] one;
/// before [`ALLOW_STALE_ENV`]. `None` unsets it.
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

/// The deadline and allow-stale of the startup DDL run inside [`scoped`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DdlSettings {
    pub deadline: Option<Duration>,
    pub allow_stale: Option<bool>,
}

impl DdlSettings {
    pub fn deadline(mut self, d: Duration) -> Self {
        self.deadline = Some(d);
        self
    }

    pub fn allow_stale(mut self, allow: bool) -> Self {
        self.allow_stale = Some(allow);
        self
    }
}

tokio::task_local! {
    static SCOPED: DdlSettings;
}

/// Run `f` with `settings` for every startup DDL it runs in this task (not
/// in tasks it spawns), before the process's ([`set_deadline`]) and the
/// environment's; a DDL's own ([`StartupDdl::deadline`]) still wins.
///
/// Nested: what the inner settings leave unset comes from the outer ones.
pub async fn scoped<F: Future>(settings: DdlSettings, f: F) -> F::Output {
    let outer = scoped_settings();
    let merged = DdlSettings {
        deadline: settings.deadline.or(outer.deadline),
        allow_stale: settings.allow_stale.or(outer.allow_stale),
    };
    SCOPED.scope(merged, f).await
}

fn scoped_settings() -> DdlSettings {
    SCOPED.try_with(|s| *s).unwrap_or_default()
}

/// The environment level of the settings: [`DdlConfig`] read from the
/// **process** environment, never a jam's (see [`DdlConfig`]: one jam's
/// settings must never reach another jam's startup DDL). A bad value is an
/// error, never the default.
pub fn env_config() -> Result<DdlConfig, DbErr> {
    DdlConfig::from_env(&Env::process())
        .map_err(|e| DbErr::Custom(format!("startup DDL settings: {e}")))
}

fn resolve_deadline(own: Option<Duration>) -> Result<Duration, DbErr> {
    if let Some(d) = own.or(scoped_settings().deadline) {
        return Ok(d);
    }
    let ms = DEADLINE_MS.load(Ordering::SeqCst);
    if ms > 0 {
        return Ok(Duration::from_millis(ms));
    }
    Ok(env_config()?
        .deadline
        .map_or(DDL_DEADLINE, PositiveDuration::get))
}

fn resolve_allow_stale(own: Option<bool>) -> Result<bool, DbErr> {
    if let Some(a) = own.or(scoped_settings().allow_stale) {
        return Ok(a);
    }
    match ALLOW_STALE.load(Ordering::SeqCst) {
        1 => return Ok(false),
        2 => return Ok(true),
        _ => {}
    }
    Ok(env_config()?.allow_stale)
}

/// Whether running an older version of a DDL is a security problem. See the
/// [module docs](self).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DdlClass {
    /// Never run stale: start fails (or, allowed, is unhealthy and holds its
    /// Temporal workers) until it is applied. The default.
    Security,
    /// May run stale for a while: deferred, retried in the background.
    Maintenance,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Kind {
    Trigger { table: String, name: String },
    Function(String),
    Index(String),
    Table(String),
}

/// An object a [`StartupDdl`] makes: it carries the DDL's marker, and its
/// expected state (enabled; owner and grants) is put back by every run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DdlObject {
    kind: Kind,
    /// `(grantee, privilege)`: `PUBLIC` or a role name (unquoted).
    grants: BTreeSet<(String, String)>,
    /// `(column, grantee, privilege)`.
    columns: BTreeSet<(String, String, String)>,
    owner: Option<String>,
}

/// What the catalog says of an object.
#[derive(Debug, Default)]
struct Observed {
    exists: bool,
    comment: Option<String>,
    /// The definition's part of the fingerprint.
    def: Option<String>,
    owner: Option<String>,
    acl: String,
    cols: String,
    enabled: Option<String>,
}

impl DdlObject {
    fn of(kind: Kind) -> Self {
        DdlObject {
            kind,
            grants: BTreeSet::new(),
            columns: BTreeSet::new(),
            owner: None,
        }
    }

    /// A trigger `name` on `table` (plain identifiers, unquoted): expected
    /// enabled.
    pub fn trigger(table: impl Into<String>, name: impl Into<String>) -> Self {
        Self::of(Kind::Trigger {
            table: table.into(),
            name: name.into(),
        })
    }

    /// A function by signature, as `regprocedure` reads it:
    /// `auth_local_revoke_resets()`, `f(text[], text)`. Expected: the owner
    /// and no grant but [`DdlObject::grant`]'s (not even `PUBLIC`'s default
    /// `EXECUTE`; a trigger function needs none).
    pub fn function(signature: impl Into<String>) -> Self {
        Self::of(Kind::Function(signature.into()))
    }

    /// An index by name.
    pub fn index(name: impl Into<String>) -> Self {
        Self::of(Kind::Index(name.into()))
    }

    /// A table by name: its row-security flags, owner and grants (on it and
    /// on each of its columns: none but [`DdlObject::grant`]'s and
    /// [`DdlObject::column_grant`]'s).
    pub fn table(name: impl Into<String>) -> Self {
        Self::of(Kind::Table(name.into()))
    }

    /// Expect `grantee` (`PUBLIC` or a role name, unquoted) to have
    /// `privilege` (`EXECUTE`, `SELECT`, ...) on the function or table.
    pub fn grant(mut self, grantee: impl Into<String>, privilege: impl Into<String>) -> Self {
        self.grants
            .insert((grantee.into(), privilege.into().to_ascii_uppercase()));
        self
    }

    /// Expect `grantee` to have `privilege` on the table's `column`.
    pub fn column_grant(
        mut self,
        column: impl Into<String>,
        grantee: impl Into<String>,
        privilege: impl Into<String>,
    ) -> Self {
        self.columns.insert((
            column.into(),
            grantee.into(),
            privilege.into().to_ascii_uppercase(),
        ));
        self
    }

    /// Expect the function or table to be owned by `role` (default: the
    /// role that runs the DDL, `current_user`).
    pub fn owner(mut self, role: impl Into<String>) -> Self {
        self.owner = Some(role.into());
        self
    }

    /// A readable name (`function f()`, `trigger t on users`).
    pub fn describe(&self) -> String {
        match &self.kind {
            Kind::Trigger { table, name } => format!("trigger {name} on {table}"),
            Kind::Function(sig) => format!("function {sig}"),
            Kind::Index(name) => format!("index {name}"),
            Kind::Table(name) => format!("table {name}"),
        }
    }

    /// `(e: exists, d: comment, f: definition, o: owner, a: grants, c:
    /// column grants, n: enabled)` of the object.
    fn probe(&self) -> Statement {
        let fp = |x: &str| format!("left(encode(sha256(convert_to({x}, 'UTF8')), 'hex'), 32)");
        // `grantee=PRIV` (`*`: with grant option), every grantee but the
        // owner, sorted byte-wise
        let acl = |acl: &str, kind: char, owner: &str| {
            format!(
                "coalesce((SELECT string_agg(x.v, ',' ORDER BY x.v COLLATE \"C\") FROM (\
                 SELECT (CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE pg_get_userbyid(a.grantee) END) \
                 || '=' || a.privilege_type || CASE WHEN a.is_grantable THEN '*' ELSE '' END AS v \
                 FROM aclexplode(coalesce({acl}, acldefault('{kind}', {owner}))) a \
                 WHERE a.grantee <> {owner}) x), '')"
            )
        };
        let (sql, values): (String, Vec<sea_orm::Value>) = match &self.kind {
            Kind::Trigger { table, name } => (
                format!(
                    "SELECT count(*) > 0 AS e, max(obj_description(t.oid, 'pg_trigger')) AS d, \
                     max({}) AS f, NULL::text AS o, '' AS a, '' AS c, max(t.tgenabled::text) AS n \
                     FROM pg_trigger t WHERE t.tgname = $1 AND t.tgrelid = to_regclass(quote_ident($2))",
                    fp("pg_get_triggerdef(t.oid)")
                ),
                vec![name.clone().into(), table.clone().into()],
            ),
            Kind::Function(sig) => (
                format!(
                    "SELECT p.oid IS NOT NULL AS e, obj_description(p.oid, 'pg_proc') AS d, \
                     CASE WHEN p.oid IS NULL THEN NULL ELSE {} END AS f, \
                     pg_get_userbyid(p.proowner)::text AS o, \
                     CASE WHEN p.oid IS NULL THEN '' ELSE {} END AS a, '' AS c, NULL::text AS n \
                     FROM (SELECT to_regprocedure($1)::oid AS oid) x \
                     LEFT JOIN pg_proc p ON p.oid = x.oid",
                    fp("pg_get_functiondef(p.oid)"),
                    acl("p.proacl", 'f', "p.proowner")
                ),
                vec![sig.clone().into()],
            ),
            Kind::Index(name) => (
                format!(
                    "SELECT i.indexrelid IS NOT NULL AS e, \
                     obj_description(i.indexrelid, 'pg_class') AS d, \
                     CASE WHEN i.indexrelid IS NULL THEN NULL ELSE {} END AS f, \
                     NULL::text AS o, '' AS a, '' AS c, NULL::text AS n \
                     FROM (SELECT to_regclass(quote_ident($1))::oid AS oid) x \
                     LEFT JOIN pg_index i ON i.indexrelid = x.oid",
                    fp("pg_get_indexdef(i.indexrelid) || ' ' || i.indisvalid::text")
                ),
                vec![name.clone().into()],
            ),
            Kind::Table(name) => (
                format!(
                    "SELECT c.oid IS NOT NULL AS e, obj_description(c.oid, 'pg_class') AS d, \
                     CASE WHEN c.oid IS NULL THEN NULL ELSE {} END AS f, \
                     pg_get_userbyid(c.relowner)::text AS o, \
                     CASE WHEN c.oid IS NULL THEN '' ELSE {} END AS a, \
                     CASE WHEN c.oid IS NULL THEN '' ELSE coalesce((SELECT string_agg(x.v, ',' ORDER BY x.v COLLATE \"C\") FROM (\
                       SELECT t.attname || ':' || (CASE WHEN g.grantee = 0 THEN 'PUBLIC' ELSE pg_get_userbyid(g.grantee) END) \
                       || '=' || g.privilege_type || CASE WHEN g.is_grantable THEN '*' ELSE '' END AS v \
                       FROM pg_attribute t, aclexplode(t.attacl) g \
                       WHERE t.attrelid = c.oid AND t.attnum > 0 AND NOT t.attisdropped \
                       AND t.attacl IS NOT NULL AND g.grantee <> c.relowner) x), '') END AS c, \
                     NULL::text AS n \
                     FROM (SELECT to_regclass(quote_ident($1))::oid AS oid) x \
                     LEFT JOIN pg_class c ON c.oid = x.oid",
                    fp("c.relrowsecurity::text || ' ' || c.relforcerowsecurity::text"),
                    acl("c.relacl", 'r', "c.relowner")
                ),
                vec![name.clone().into()],
            ),
        };
        Statement::from_sql_and_values(DbBackend::Postgres, sql, values)
    }

    async fn observe<C: ConnectionTrait>(&self, db: &C) -> Result<Observed, DbErr> {
        let Some(r) = db.query_one_raw(self.probe()).await? else {
            return Ok(Observed::default());
        };
        let text = |c: &str| r.try_get::<Option<String>>("", c).ok().flatten();
        Ok(Observed {
            exists: r.try_get::<bool>("", "e").unwrap_or(false),
            comment: text("d"),
            def: text("f"),
            owner: text("o"),
            acl: text("a").unwrap_or_default(),
            cols: text("c").unwrap_or_default(),
            enabled: text("n"),
        })
    }

    /// The state part of the fingerprint as it is.
    fn observed_state(&self, o: &Observed) -> String {
        match &self.kind {
            Kind::Trigger { .. } => format!("enabled={}", o.enabled.as_deref().unwrap_or("")),
            Kind::Index(_) => String::new(),
            Kind::Function(_) => {
                format!("owner={};acl={}", o.owner.as_deref().unwrap_or(""), o.acl)
            }
            Kind::Table(_) => format!(
                "owner={};acl={};cols={}",
                o.owner.as_deref().unwrap_or(""),
                o.acl,
                o.cols
            ),
        }
    }

    /// The state part of the fingerprint as it should be (`owner`: the
    /// default owner).
    fn expected_state(&self, owner: &str) -> String {
        let owner = self.owner.as_deref().unwrap_or(owner);
        let sorted = |v: Vec<String>| {
            let mut v = v;
            v.sort();
            v.join(",")
        };
        let acl = sorted(
            self.grants
                .iter()
                .filter(|(g, _)| g != owner)
                .map(|(g, p)| format!("{g}={p}"))
                .collect(),
        );
        match &self.kind {
            Kind::Trigger { .. } => "enabled=O".into(),
            Kind::Index(_) => String::new(),
            Kind::Function(_) => format!("owner={owner};acl={acl}"),
            Kind::Table(_) => format!(
                "owner={owner};acl={acl};cols={}",
                sorted(
                    self.columns
                        .iter()
                        .filter(|(_, g, _)| g != owner)
                        .map(|(c, g, p)| format!("{c}:{g}={p}"))
                        .collect()
                )
            ),
        }
    }

    /// `COMMENT ON ... IS '<text>'`.
    fn comment(&self, text: &str) -> String {
        let m = text.replace('\'', "''");
        match &self.kind {
            Kind::Trigger { table, name } => {
                format!("COMMENT ON TRIGGER \"{name}\" ON \"{table}\" IS '{m}'")
            }
            Kind::Function(sig) => format!("COMMENT ON FUNCTION {sig} IS '{m}'"),
            Kind::Index(name) => format!("COMMENT ON INDEX \"{name}\" IS '{m}'"),
            Kind::Table(name) => format!("COMMENT ON TABLE \"{name}\" IS '{m}'"),
        }
    }

    /// Put the expected state back (after the part's SQL ran): enable a
    /// trigger; give a function or table back to its owner and take every
    /// privilege not expected from every grantee (on the table's columns
    /// too), then grant what is expected and missing.
    async fn enforce<C: ConnectionTrait>(&self, db: &C, default_owner: &str) -> Result<(), DbErr> {
        let owner = self.owner.as_deref().unwrap_or(default_owner).to_string();
        let o = self.observe(db).await?;
        if !o.exists {
            return Ok(());
        }
        let q = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
        let (on, alter) = match &self.kind {
            Kind::Trigger { table, name } => {
                if o.enabled.as_deref() != Some("O") {
                    db.execute_unprepared(&format!(
                        "ALTER TABLE {} ENABLE TRIGGER {}",
                        q(table),
                        q(name)
                    ))
                    .await?;
                }
                return Ok(());
            }
            Kind::Index(_) => return Ok(()),
            Kind::Function(sig) => (format!("FUNCTION {sig}"), format!("ALTER FUNCTION {sig}")),
            Kind::Table(t) => (format!("TABLE {}", q(t)), format!("ALTER TABLE {}", q(t))),
        };
        if o.owner.as_deref() != Some(owner.as_str()) {
            tracing::error!(object = %self.describe(), found = ?o.owner, expected = %owner, "startup DDL: the owner was changed out of band; given back");
            db.execute_unprepared(&format!("{alter} OWNER TO {}", q(&owner)))
                .await?;
        }
        let grantee = |g: &str| {
            if g == "PUBLIC" {
                "PUBLIC".to_string()
            } else {
                q(g)
            }
        };
        let entries = |s: &str| -> Vec<(String, String, bool)> {
            s.split(',')
                .filter(|e| !e.is_empty())
                .filter_map(|e| {
                    let (g, p) = e.rsplit_once('=')?;
                    let (p, opt) = match p.strip_suffix('*') {
                        Some(p) => (p, true),
                        None => (p, false),
                    };
                    Some((g.to_string(), p.to_string(), opt))
                })
                .collect()
        };
        // read again: the owner change rewrote the grants
        let o = self.observe(db).await?;
        let mut have = BTreeSet::new();
        for (g, p, opt) in entries(&o.acl) {
            let want = self.grants.contains(&(g.clone(), p.clone()));
            if !want {
                tracing::error!(object = %self.describe(), grantee = %g, privilege = %p, "startup DDL: a grant not expected (made out of band); revoked");
                db.execute_unprepared(&format!("REVOKE {p} ON {on} FROM {} CASCADE", grantee(&g)))
                    .await?;
            } else if opt {
                db.execute_unprepared(&format!(
                    "REVOKE GRANT OPTION FOR {p} ON {on} FROM {} CASCADE",
                    grantee(&g)
                ))
                .await?;
            }
            have.insert((g, p));
        }
        for (g, p) in &self.grants {
            if g != &owner && !have.contains(&(g.clone(), p.clone())) {
                db.execute_unprepared(&format!("GRANT {p} ON {on} TO {}", grantee(g)))
                    .await?;
            }
        }
        if let Kind::Table(t) = &self.kind {
            let mut have = BTreeSet::new();
            for (cg, p, opt) in entries(&o.cols) {
                let Some((col, g)) = cg.split_once(':') else {
                    continue;
                };
                let key = (col.to_string(), g.to_string(), p.clone());
                if !self.columns.contains(&key) {
                    tracing::error!(object = %self.describe(), column = %col, grantee = %g, privilege = %p, "startup DDL: a column grant not expected (made out of band); revoked");
                    db.execute_unprepared(&format!(
                        "REVOKE {p} ({}) ON TABLE {} FROM {} CASCADE",
                        q(col),
                        q(t),
                        grantee(g)
                    ))
                    .await?;
                } else if opt {
                    db.execute_unprepared(&format!(
                        "REVOKE GRANT OPTION FOR {p} ({}) ON TABLE {} FROM {} CASCADE",
                        q(col),
                        q(t),
                        grantee(g)
                    ))
                    .await?;
                }
                have.insert(key);
            }
            for (col, g, p) in &self.columns {
                if g != &owner && !have.contains(&(col.clone(), g.clone(), p.clone())) {
                    db.execute_unprepared(&format!(
                        "GRANT {p} ({}) ON TABLE {} TO {}",
                        q(col),
                        q(t),
                        grantee(g)
                    ))
                    .await?;
                }
            }
        }
        Ok(())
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
    /// A newer version is installed: left as it is. `compatible`: this
    /// build's version is at least the installed one's `compatible from`
    /// (else a security DDL refuses the start).
    Newer { installed: u32, compatible: bool },
}

/// What is installed, against this build's DDL ([`StartupDdl::status`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DdlStatus {
    /// Every object carries this build's marker and is as expected.
    Current,
    /// A newer version is installed (`compatible_from`: the oldest version
    /// it lets run).
    Newer {
        installed: u32,
        compatible_from: u32,
    },
    /// Some object is missing.
    Missing,
    /// An older version (or one from before versions, `0`) is installed.
    Older { installed: u32 },
    /// The same version from another build (other SQL).
    OtherBuild,
    /// This build's, changed out of band (a definition, the enabled state,
    /// the owner or a grant).
    Drifted,
}

/// One part of a [`StartupDdl`]: SQL that makes its objects.
#[derive(Debug, Clone)]
struct Part {
    sql: String,
    objects: Vec<DdlObject>,
}

/// DDL a process runs on every start. See the [module docs](self).
#[derive(Debug, Clone)]
pub struct StartupDdl {
    name: String,
    parts: Vec<Part>,
    version: u32,
    compatible_from: Option<u32>,
    lock_timeout: Duration,
    attempts: u32,
    class: DdlClass,
    deadline: Option<Duration>,
    allow_stale: Option<bool>,
    allow_downgrade: Option<bool>,
}

impl StartupDdl {
    /// `sql` (any number of statements) makes `objects`; `name` keys its
    /// advisory lock and its marker. [`DdlClass::Security`] unless
    /// [`StartupDdl::maintenance`]; version 1 unless
    /// [`StartupDdl::version`].
    pub fn new(name: impl Into<String>, sql: impl Into<String>, objects: Vec<DdlObject>) -> Self {
        StartupDdl {
            name: name.into(),
            parts: vec![Part {
                sql: sql.into(),
                objects,
            }],
            version: 1,
            compatible_from: None,
            lock_timeout: DDL_LOCK_TIMEOUT,
            attempts: DDL_ATTEMPTS,
            class: DdlClass::Security,
            deadline: None,
            allow_stale: None,
            allow_downgrade: None,
        }
    }

    /// Another part: `sql` makes `objects`, and runs only when one of them
    /// is not current (see the [module docs](self)).
    pub fn then(mut self, sql: impl Into<String>, objects: Vec<DdlObject>) -> Self {
        self.parts.push(Part {
            sql: sql.into(),
            objects,
        });
        self
    }

    /// The version (monotonic: bump it with every change of the SQL).
    pub fn version(mut self, v: u32) -> Self {
        self.version = v;
        self
    }

    /// The oldest version whose code may run with this one installed
    /// (default: this version only).
    pub fn compatible_from(mut self, v: u32) -> Self {
        self.compatible_from = Some(v);
        self
    }

    /// Install over a newer version (default: [`ALLOW_DOWNGRADE_ENV`]).
    pub fn allow_downgrade(mut self, allow: bool) -> Self {
        self.allow_downgrade = Some(allow);
        self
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
    /// (default: [`scoped`], [`set_deadline`], [`DEADLINE_ENV`], else
    /// [`DDL_DEADLINE`]).
    pub fn deadline(mut self, d: Duration) -> Self {
        self.deadline = Some(d);
        self
    }

    /// Start although a security DDL stayed deferred (default: [`scoped`],
    /// [`set_allow_stale`], [`ALLOW_STALE_ENV`]); unhealthy until applied.
    pub fn allow_stale(mut self, allow: bool) -> Self {
        self.allow_stale = Some(allow);
        self
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Every part's SQL, in order.
    pub fn sql(&self) -> String {
        self.parts
            .iter()
            .map(|p| p.sql.as_str())
            .collect::<Vec<_>>()
            .join(";\n")
    }

    /// Every object, in order.
    pub fn objects(&self) -> Vec<DdlObject> {
        self.parts
            .iter()
            .flat_map(|p| p.objects.iter().cloned())
            .collect()
    }

    pub fn class(&self) -> DdlClass {
        self.class
    }

    pub fn get_version(&self) -> u32 {
        self.version
    }

    fn compatible_from_value(&self) -> u32 {
        self.compatible_from
            .unwrap_or(self.version)
            .min(self.version)
    }

    /// The same DDL with other text, as one part (a test's "another
    /// build").
    pub fn with_sql(mut self, sql: impl Into<String>) -> Self {
        let objects = self.objects();
        self.parts = vec![Part {
            sql: sql.into(),
            objects,
        }];
        self
    }

    /// The marker of a part with `sql`.
    fn part_marker(&self, sql: &str) -> String {
        format!(
            "parton-ddl {} v{}/{} {}",
            self.name,
            self.version,
            self.compatible_from_value(),
            sha256_hex(sql, 32)
        )
    }

    /// The first part of the comment of each object, in order: the name,
    /// version, compatible-from version and a sha256 of its part's SQL
    /// (128 bits, hex).
    pub fn markers(&self) -> Vec<String> {
        self.parts
            .iter()
            .flat_map(|p| {
                let m = self.part_marker(&p.sql);
                p.objects.iter().map(move |_| m.clone())
            })
            .collect()
    }

    /// The first object's marker.
    pub fn marker(&self) -> String {
        self.markers().into_iter().next().unwrap_or_default()
    }

    /// `(version, compatible from)` of a comment of this DDL's (`0, 0`: a
    /// marker from before versions); `None`: not this DDL's.
    fn parse_marker(&self, comment: &str) -> Option<(u32, u32)> {
        let rest = comment
            .strip_prefix("parton-ddl ")?
            .strip_prefix(self.name.as_str())?
            .strip_prefix(' ')?;
        let first = rest.split(' ').next()?;
        match first.strip_prefix('v') {
            Some(v) => {
                let (a, b) = v.split_once('/')?;
                Some((a.parse().ok()?, b.parse().ok()?))
            }
            None => Some((0, 0)),
        }
    }

    /// What follows the version in a comment of this DDL's: `<sha256 of
    /// the part's SQL> <fingerprint>` (the version is for compatibility
    /// only: a part is current whatever version wrote it).
    fn marker_body<'a>(&self, comment: &'a str) -> Option<&'a str> {
        let rest = comment
            .strip_prefix("parton-ddl ")?
            .strip_prefix(self.name.as_str())?
            .strip_prefix(' ')?;
        Some(match rest.split_once(' ') {
            Some((v, body)) if v.starts_with('v') && v.contains('/') => body,
            _ => rest,
        })
    }

    fn downgrade_allowed(&self) -> Result<bool, DbErr> {
        match self.allow_downgrade {
            Some(a) => Ok(a),
            None => Ok(env_config()?.allow_downgrade),
        }
    }

    /// Each object (in part order) with whether it is current, and the
    /// status of the whole.
    async fn inspect<C: ConnectionTrait>(&self, db: &C) -> Result<(Vec<bool>, DdlStatus), DbErr> {
        let owner = current_user(db).await?;
        let mut current = Vec::new();
        let (mut missing, mut older, mut other, mut drifted) = (false, None::<u32>, false, false);
        let mut newest: Option<(u32, u32)> = None;
        for p in &self.parts {
            // a part is current by its own SQL's digest, whatever version
            // wrote it: a version bump reruns only the parts it changed
            let digest = sha256_hex(&p.sql, 32);
            for o in &p.objects {
                let seen = o.observe(db).await?;
                let parsed = seen.comment.as_deref().and_then(|c| self.parse_marker(c));
                if let Some(v) = parsed {
                    if newest.is_none_or(|n| v.0 > n.0) {
                        newest = Some(v);
                    }
                }
                let body = seen.comment.as_deref().and_then(|c| self.marker_body(c));
                let want = seen
                    .def
                    .as_deref()
                    .map(|d| format!("{digest} {}", fingerprint(d, &o.expected_state(&owner))));
                let is = seen
                    .def
                    .as_deref()
                    .map(|d| format!("{digest} {}", fingerprint(d, &o.observed_state(&seen))));
                let ok = seen.exists && want.is_some() && want == is && body == want.as_deref();
                current.push(ok);
                if ok {
                    continue;
                }
                if !seen.exists {
                    missing = true;
                } else if body.is_some_and(|b| b.starts_with(&format!("{digest} "))) {
                    // this part's SQL, changed out of band since
                    drifted = true;
                } else {
                    match parsed {
                        Some((v, _)) if v < self.version => {
                            older = Some(older.map_or(v, |o| o.min(v)));
                        }
                        None => older = Some(0),
                        Some(_) => other = true,
                    }
                }
            }
        }
        let status = match newest {
            Some((v, from)) if v > self.version && !self.downgrade_allowed()? => DdlStatus::Newer {
                installed: v,
                compatible_from: from,
            },
            _ if current.iter().all(|c| *c) => DdlStatus::Current,
            _ if missing => DdlStatus::Missing,
            _ if older.is_some() => DdlStatus::Older {
                installed: older.unwrap_or(0),
            },
            _ if other => DdlStatus::OtherBuild,
            _ if drifted => DdlStatus::Drifted,
            // a newer one, downgrade allowed
            _ => DdlStatus::Older {
                installed: newest.map_or(0, |n| n.0),
            },
        };
        Ok((current, status))
    }

    /// What is installed against this build's DDL (catalog reads only).
    pub async fn status<C: ConnectionTrait>(&self, db: &C) -> Result<DdlStatus, DbErr> {
        Ok(self.inspect(db).await?.1)
    }

    /// `(every object is current, every object exists)`.
    pub async fn state<C: ConnectionTrait>(&self, db: &C) -> Result<(bool, bool), DbErr> {
        let (current, status) = self.inspect(db).await?;
        let present = status != DdlStatus::Missing;
        Ok((current.iter().all(|c| *c), present))
    }

    /// Comment every object with its marker and the fingerprint it is
    /// expected to have (in `db`'s transaction, after the SQL ran). A test
    /// uses it to fake another build's install.
    pub async fn mark<C: ConnectionTrait>(&self, db: &C) -> Result<(), DbErr> {
        let all: Vec<usize> = (0..self.parts.len()).collect();
        self.mark_parts(db, &all).await
    }

    async fn mark_parts<C: ConnectionTrait>(&self, db: &C, parts: &[usize]) -> Result<(), DbErr> {
        let owner = current_user(db).await?;
        for &i in parts {
            let p = &self.parts[i];
            let marker = self.part_marker(&p.sql);
            for o in &p.objects {
                let seen = o.observe(db).await?;
                let f = fingerprint(
                    seen.def.as_deref().unwrap_or_default(),
                    &o.expected_state(&owner),
                );
                db.execute_unprepared(&o.comment(&format!("{marker} {f}")))
                    .await?;
            }
        }
        Ok(())
    }

    /// Re-comment the objects of `parts` (current: they did not run) whose
    /// marker is another version's, with this version's marker and the
    /// body (digest and fingerprint) they have.
    async fn remark_version<C: ConnectionTrait>(
        &self,
        db: &C,
        parts: &[usize],
    ) -> Result<(), DbErr> {
        for &i in parts {
            let p = &self.parts[i];
            let marker = self.part_marker(&p.sql);
            for o in &p.objects {
                let seen = o.observe(db).await?;
                let Some(comment) = seen.comment.as_deref() else {
                    continue;
                };
                if comment.starts_with(&format!("{marker} ")) {
                    continue;
                }
                // `<digest> <fingerprint>`: the marker carries the digest
                let Some((_, fp)) = self.marker_body(comment).and_then(|b| b.split_once(' '))
                else {
                    continue;
                };
                db.execute_unprepared(&o.comment(&format!("{marker} {fp}")))
                    .await?;
            }
        }
        Ok(())
    }

    /// Run the DDL unless it is current or newer, trying
    /// [`StartupDdl::attempts`] times (see the [module docs](self)). The
    /// building block of [`StartupDdl::ensure_at_start`], which a start
    /// should use.
    pub async fn ensure<C: ConnectionTrait + TransactionTrait>(
        &self,
        db: &C,
    ) -> Result<DdlOutcome, DbErr> {
        let mut attempt = 1;
        loop {
            match self.try_once(db).await {
                Err(e) if is_lock_timeout(&e) => {
                    if attempt >= self.attempts {
                        return if self.state(db).await?.1 {
                            Ok(DdlOutcome::Deferred(e.to_string()))
                        } else {
                            Err(e)
                        };
                    }
                    attempt += 1;
                    tokio::time::sleep(backoff(attempt - 1, self.lock_timeout)).await;
                }
                other => return other,
            }
        }
    }

    /// One try: nothing when current (catalog reads only) or newer, else
    /// one transaction.
    async fn try_once<C: ConnectionTrait + TransactionTrait>(
        &self,
        db: &C,
    ) -> Result<DdlOutcome, DbErr> {
        match self.status(db).await? {
            DdlStatus::Current => return Ok(DdlOutcome::Current),
            DdlStatus::Newer {
                installed,
                compatible_from,
            } => return Ok(self.newer(installed, compatible_from)),
            _ => {}
        }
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

    fn newer(&self, installed: u32, compatible_from: u32) -> DdlOutcome {
        DdlOutcome::Newer {
            installed,
            compatible: self.version >= compatible_from,
        }
    }

    /// A newer version this build cannot run with is installed.
    fn incompatible(&self, installed: u32) -> DbErr {
        DbErr::Custom(format!(
            "startup DDL `{}` (security): version {installed} is installed, newer than this \
             build's {} and not compatible with it: an older build must not run against it \
             (replace this process with a build of version {installed} or newer; \
             {ALLOW_DOWNGRADE_ENV}=1 installs this build's version for a rollback)",
            self.name, self.version
        ))
    }

    /// [`StartupDdl::ensure`] with the deferral policy of its class (see the
    /// [module docs](self)): a security DDL is retried until its deadline,
    /// then fails unless stale is allowed; whatever stays deferred is listed
    /// in [`deferred`] and retried in the background until applied. A newer
    /// incompatible version refuses the start of a security DDL.
    pub async fn ensure_at_start<C>(&self, db: &C) -> Result<DdlOutcome, DbErr>
    where
        C: ConnectionTrait + TransactionTrait + Clone + Send + Sync + 'static,
    {
        let security = self.class == DdlClass::Security;
        let ddl = self.clone();
        let conn = db.clone();
        // a newer version this build cannot run with is a failure, at the
        // start and in a background retry alike (a held process stays
        // held: it must be replaced by a newer build)
        let once = move || {
            let (ddl, conn) = (ddl.clone(), conn.clone());
            async move {
                match ddl.try_once(&conn).await? {
                    DdlOutcome::Newer {
                        installed,
                        compatible: false,
                    } if security => Err(ddl.incompatible(installed)),
                    out => Ok(out),
                }
            }
        };
        let deadline = resolve_deadline(self.deadline)?;
        let allow_stale = resolve_allow_stale(self.allow_stale)?;
        let tried = retry_until(
            &self.name,
            security,
            deadline,
            self.attempts,
            self.lock_timeout,
            &once,
        )
        .await
        .inspect_err(|e| {
            forget(&self.name);
            tracing::error!(ddl = %self.name, error = %e, "startup DDL: start refused");
        })?;
        let reason = match tried {
            Tried::Done(DdlOutcome::Newer {
                installed,
                compatible,
            }) => {
                forget(&self.name);
                if compatible {
                    tracing::info!(ddl = %self.name, installed, mine = self.version, "startup DDL: a newer compatible version is installed; left as it is");
                } else {
                    tracing::warn!(ddl = %self.name, installed, mine = self.version, "startup DDL: a newer version is installed; left as it is");
                }
                return Ok(DdlOutcome::Newer {
                    installed,
                    compatible,
                });
            }
            Tried::Done(done) => {
                forget(&self.name);
                return Ok(done);
            }
            Tried::Exhausted(e) => e,
        };
        let present = self.state(db).await?.1;
        if !present {
            // an object is missing: nothing older to run with
            forget(&self.name);
            return Err(reason);
        }
        let reason = reason.to_string();
        if security && !allow_stale {
            forget(&self.name);
            return Err(refused(&self.name, deadline, &reason));
        }
        defer(&self.name, security, &reason, once);
        Ok(DdlOutcome::Deferred(reason))
    }

    /// Run the parts whose objects are not current, put the expected state
    /// back, mark them, and check.
    async fn apply_in<T: ConnectionTrait>(&self, txn: &T) -> Result<DdlOutcome, DbErr> {
        txn.execute_unprepared(&lock_timeout_sql(self.lock_timeout))
            .await?;
        txn.execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT pg_advisory_xact_lock(hashtext($1))",
            [format!("parton.ddl.{}", self.name).into()],
        ))
        .await?;
        let (current, status) = self.inspect(txn).await?;
        match status {
            DdlStatus::Current => return Ok(DdlOutcome::Current),
            DdlStatus::Newer {
                installed,
                compatible_from,
            } => return Ok(self.newer(installed, compatible_from)),
            DdlStatus::Drifted => {
                tracing::error!(ddl = %self.name, "startup DDL: changed out of band (a definition, a disabled trigger, an owner or a grant); put back")
            }
            DdlStatus::OtherBuild => {
                tracing::warn!(ddl = %self.name, version = self.version, "startup DDL: another text of the same version is installed (another build's, or another configuration's); installing this one (a build that changes the SQL should bump the version)")
            }
            DdlStatus::Older { installed } => {
                tracing::info!(ddl = %self.name, installed, mine = self.version, "startup DDL: installing")
            }
            DdlStatus::Missing => tracing::info!(ddl = %self.name, "startup DDL: installing"),
        }
        let mut current = current;
        let mut i = 0;
        let mut run = Vec::new();
        for (n, p) in self.parts.iter().enumerate() {
            let stale = current[i..i + p.objects.len()].iter().any(|c| !c);
            i += p.objects.len();
            if stale {
                txn.execute_unprepared(&p.sql).await?;
                run.push(n);
                if n + 1 < self.parts.len() {
                    // look again: this part may have dropped an object of a
                    // later one (a `DROP ... CASCADE`), which then runs too
                    current = self.inspect(txn).await?.0;
                }
            }
        }
        let owner = current_user(txn).await?;
        for &n in &run {
            for o in &self.parts[n].objects {
                o.enforce(txn, &owner).await?;
            }
        }
        self.mark_parts(txn, &run).await?;
        // the parts that did not run carry this version too (their digests
        // and fingerprints kept: they are current), so the installed
        // version is this one everywhere: an older build that knows only
        // those parts must not find them current under its own version
        // when this one added a part it does not know (`COMMENT` takes
        // only `SHARE UPDATE EXCLUSIVE`: it waits for no reader or writer)
        let kept: Vec<usize> = (0..self.parts.len()).filter(|n| !run.contains(n)).collect();
        self.remark_version(txn, &kept).await?;
        // whatever could not be put back fails the run
        let (now, _) = self.inspect(txn).await?;
        let objects = self.objects();
        let left: Vec<String> = now
            .iter()
            .zip(&objects)
            .filter(|(c, _)| !**c)
            .map(|(_, o)| o.describe())
            .collect();
        if !left.is_empty() {
            return Err(DbErr::Custom(format!(
                "startup DDL `{}`: could not put back the expected state of {} (the owner or \
                 grants changed out of band, by a role this one cannot revoke from?)",
                self.name,
                left.join(", ")
            )));
        }
        Ok(DdlOutcome::Applied)
    }
}

async fn current_user<C: ConnectionTrait>(db: &C) -> Result<String, DbErr> {
    db.query_one_raw(Statement::from_string(
        DbBackend::Postgres,
        "SELECT current_user::text AS u",
    ))
    .await?
    .and_then(|r| r.try_get::<String>("", "u").ok())
    .ok_or_else(|| DbErr::Custom("startup DDL: no current_user".into()))
}

fn fingerprint(def: &str, state: &str) -> String {
    sha256_hex(&format!("{def} {state}"), 32)
}

/// The outcome of [`retry_until`].
enum Tried<T> {
    Done(T),
    /// Its tables stayed locked: the last lock timeout.
    Exhausted(DbErr),
}

/// Try `f` until it does not time out on a lock: a security DDL until
/// `deadline`, a maintenance one `attempts` times, with jittered backoff.
async fn retry_until<T, F, Fut>(
    name: &str,
    security: bool,
    deadline: Duration,
    attempts: u32,
    lock_timeout: Duration,
    f: &F,
) -> Result<Tried<T>, DbErr>
where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<T, DbErr>>,
{
    let started = Instant::now();
    let mut attempt = 0;
    loop {
        attempt += 1;
        match f().await {
            Ok(v) => return Ok(Tried::Done(v)),
            Err(e) if is_lock_timeout(&e) => {
                let pause = backoff(attempt, lock_timeout);
                let more = if security {
                    started.elapsed() + pause < deadline
                } else {
                    attempt < attempts.max(1)
                };
                if !more {
                    return Ok(Tried::Exhausted(e));
                }
                tracing::info!(ddl = %name, error = %e, pause = ?pause, "startup DDL: tables locked; retrying");
                tokio::time::sleep(pause).await;
            }
            Err(e) => return Err(e),
        }
    }
}

/// The pause after try `attempt` (1, 2, ...): `lock_timeout` (at least
/// 500 ms) doubling to 5 s, each up to half as long again (jitter, so
/// replicas starting together do not line up). Never shorter than the lock
/// timeout: a table is held up at most half the time.
fn backoff(attempt: u32, lock_timeout: Duration) -> Duration {
    let base = lock_timeout.max(Duration::from_millis(500));
    let full = base
        .saturating_mul(1u32 << attempt.saturating_sub(1).min(8))
        .min(Duration::from_secs(5).max(base));
    jittered(full)
}

/// Sleep for one jittered backoff pause after lock-timeout attempt `attempt`
/// (1, 2, ...), using [`DDL_LOCK_TIMEOUT`].
pub async fn retry_pause(attempt: u32) {
    tokio::time::sleep(backoff(attempt, DDL_LOCK_TIMEOUT)).await;
}

/// Between all of `d` and half as long again.
fn jittered(d: Duration) -> Duration {
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|t| t.subsec_nanos())
        .unwrap_or(0);
    let mut h = Sha256::new();
    h.update(nanos.to_le_bytes());
    h.update(std::process::id().to_le_bytes());
    let b = h.finalize();
    let frac = f64::from(u16::from_le_bytes([b[0], b[1]])) / f64::from(u16::MAX);
    d.mul_f64(1.0 + frac / 2.0)
}

fn refused(name: &str, deadline: Duration, reason: &str) -> DbErr {
    tracing::error!(ddl = %name, error = %reason, "startup DDL: a security DDL is out of date and its tables stayed locked; start refused");
    DbErr::Custom(format!(
        "startup DDL `{name}` (security) is out of date and its tables stayed locked for \
         {deadline:?}: start refused ({ALLOW_STALE_ENV}=1 starts anyway, unhealthy and with \
         its Temporal workers held, retrying in the background; {DEADLINE_ENV} sets how long \
         to retry): {reason}"
    ))
}

/// List `name` as deferred and retry `f` in the background (1 s doubling
/// to 60 s, jittered) until it succeeds.
fn defer<T, F, Fut>(name: &str, security: bool, reason: &str, f: F)
where
    T: Send + 'static,
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<T, DbErr>> + Send + 'static,
{
    remember(name, security, reason);
    if security {
        tracing::error!(ddl = %name, error = %reason, "startup DDL: a security DDL is out of date and its tables stayed locked; started unhealthy ({ALLOW_STALE_ENV}), Temporal workers held, retrying in the background");
    } else {
        tracing::warn!(ddl = %name, error = %reason, "startup DDL: out of date and its tables stayed locked; the installed version is kept, retrying in the background");
    }
    let name = name.to_string();
    tokio::spawn(async move {
        let mut pause = Duration::from_secs(1);
        loop {
            tokio::time::sleep(jittered(pause)).await;
            if !is_deferred(&name) {
                return;
            }
            match f().await {
                Ok(_) => {
                    forget(&name);
                    tracing::info!(ddl = %name, "startup DDL: applied in the background");
                    return;
                }
                Err(e) if is_closed(&e) => {
                    forget(&name);
                    return;
                }
                Err(e) => {
                    // still deferred (a security DDL: unhealthy, workers
                    // held), with the latest reason
                    remember(&name, security, &e.to_string());
                    if security {
                        tracing::error!(ddl = %name, error = %e, "startup DDL: a background retry failed; still unhealthy with its Temporal workers held")
                    } else {
                        tracing::warn!(ddl = %name, error = %e, "startup DDL: a background retry failed")
                    }
                }
            }
            pause = (pause * 2).min(Duration::from_secs(60));
        }
    });
}

/// DDL that is not a set of objects (row policies, a trigger to drop) under
/// the same policy as [`StartupDdl::ensure_at_start`]: `f` makes one try in
/// a transaction of its own (setting [`lock_timeout_sql`]) and is skipped
/// by the caller when there is nothing to do; while the try times out on a
/// lock, it is retried with jittered backoff (a security DDL until its
/// deadline, a maintenance one [`DDL_ATTEMPTS`] times); then a security DDL
/// fails (the start is refused) unless stale is allowed, and whatever
/// stays out of date (the old version is in place) is listed in
/// [`deferred`] and retried in the background. Returns
/// [`DdlOutcome::Applied`] or [`DdlOutcome::Deferred`].
pub async fn run_at_start<F, Fut>(
    name: impl Into<String>,
    class: DdlClass,
    f: F,
) -> Result<DdlOutcome, DbErr>
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), DbErr>> + Send + 'static,
{
    let name = name.into();
    let security = class == DdlClass::Security;
    let deadline = resolve_deadline(None)?;
    let allow_stale = resolve_allow_stale(None)?;
    match retry_until(
        &name,
        security,
        deadline,
        DDL_ATTEMPTS,
        DDL_LOCK_TIMEOUT,
        &f,
    )
    .await?
    {
        Tried::Done(()) => {
            forget(&name);
            Ok(DdlOutcome::Applied)
        }
        Tried::Exhausted(e) => {
            let reason = e.to_string();
            if security && !allow_stale {
                forget(&name);
                return Err(refused(&name, deadline, &reason));
            }
            defer(&name, security, &reason, f);
            Ok(DdlOutcome::Deferred(reason))
        }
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
/// unhealthy, and holds its Temporal workers, while there are any.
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
    if matches!(
        e,
        DbErr::ConnectionAcquire(sea_orm::ConnAcquireErr::ConnectionClosed)
    ) {
        return true;
    }
    let s = e.to_string();
    s.contains("closed pool") || s.contains("PoolClosed") || s.contains("pool closed")
}

/// The first `n` hex digits of the sha256 of `s`.
pub fn sha256_hex(s: &str, n: usize) -> String {
    parton_shared::sha256_hex_prefix(s, n)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_marker_follows_the_sql_and_the_version() {
        let a = StartupDdl::new("x", "SELECT 1", vec![]);
        let b = StartupDdl::new("x", "SELECT 2", vec![]);
        assert_ne!(a.part_marker("SELECT 1"), b.part_marker("SELECT 2"));
        // stable across builds: sha256
        assert_eq!(sha256_hex("", 16), "e3b0c44298fc1c14");
        assert_eq!(
            StartupDdl::new("x", "", vec![DdlObject::index("i")]).marker(),
            "parton-ddl x v1/1 e3b0c44298fc1c149afbf4c8996fb924"
        );
        assert_eq!(
            StartupDdl::new("x", "", vec![DdlObject::index("i")])
                .version(3)
                .compatible_from(2)
                .marker(),
            "parton-ddl x v3/2 e3b0c44298fc1c149afbf4c8996fb924"
        );
        // each part its own SQL's
        let two = StartupDdl::new("x", "A", vec![DdlObject::index("a")])
            .then("B", vec![DdlObject::index("b"), DdlObject::index("c")]);
        let m = two.markers();
        assert_eq!(m.len(), 3);
        assert_ne!(m[0], m[1]);
        assert_eq!(m[1], m[2]);
    }

    #[test]
    fn markers_parse_by_name_and_version() {
        let d = StartupDdl::new("copy.x", "", vec![]);
        assert_eq!(d.parse_marker("parton-ddl copy.x v4/2 abc f"), Some((4, 2)));
        assert_eq!(d.parse_marker("parton-ddl copy.x abc f"), Some((0, 0)));
        assert_eq!(d.parse_marker("parton-ddl copy.xy v4/2 abc f"), None);
        assert_eq!(d.parse_marker("something else"), None);
    }

    #[test]
    fn the_expected_state_lists_grants_sorted() {
        let f = DdlObject::function("f()")
            .grant("zed", "execute")
            .grant("PUBLIC", "EXECUTE");
        assert_eq!(
            f.expected_state("owner"),
            "owner=owner;acl=PUBLIC=EXECUTE,zed=EXECUTE"
        );
        let t = DdlObject::table("t").column_grant("a", "r", "select");
        assert_eq!(t.expected_state("o"), "owner=o;acl=;cols=a:r=SELECT");
        assert_eq!(
            DdlObject::table("t").owner("x").expected_state("o"),
            "owner=x;acl=;cols="
        );
        assert_eq!(
            DdlObject::trigger("t", "n").expected_state("o"),
            "enabled=O"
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
    fn a_closed_pool_ends_the_background_retry() {
        assert!(is_closed(&DbErr::ConnectionAcquire(
            sea_orm::ConnAcquireErr::ConnectionClosed
        )));
        assert!(!is_closed(&DbErr::ConnectionAcquire(
            sea_orm::ConnAcquireErr::Timeout
        )));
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
    fn backoff_is_jittered_and_bounded() {
        for attempt in 1..12 {
            let b = backoff(attempt, DDL_LOCK_TIMEOUT);
            let full = Duration::from_millis(500)
                .saturating_mul(1 << (attempt - 1).min(8))
                .min(Duration::from_secs(5));
            assert!(b >= full && b <= full * 3 / 2, "{attempt}: {b:?}");
            // never shorter than the lock timeout: a table that a try
            // holds up is free at least as long as it was held
            assert!(b >= DDL_LOCK_TIMEOUT);
            assert!(backoff(attempt, Duration::from_secs(2)) >= Duration::from_secs(2));
        }
    }

    #[test]
    fn a_part_is_current_by_its_own_digest_whatever_version_wrote_it() {
        let d = StartupDdl::new("x", "", vec![]).version(3);
        assert_eq!(d.marker_body("parton-ddl x v1/1 abc fp"), Some("abc fp"));
        assert_eq!(d.marker_body("parton-ddl x v3/2 abc fp"), Some("abc fp"));
        // from before versions
        assert_eq!(d.marker_body("parton-ddl x abc fp"), Some("abc fp"));
        assert_eq!(d.marker_body("parton-ddl y v3/2 abc fp"), None);
    }

    #[tokio::test]
    async fn settings_resolve_own_then_scoped() {
        let d = StartupDdl::new("x", "", vec![]);
        assert_eq!(d.class(), DdlClass::Security);
        assert_eq!(d.clone().maintenance().class(), DdlClass::Maintenance);
        assert!(resolve_allow_stale(Some(true)).unwrap());
        assert_eq!(
            resolve_deadline(Some(Duration::from_secs(3))).unwrap(),
            Duration::from_secs(3)
        );
        let s = DdlSettings::default()
            .deadline(Duration::from_millis(1234))
            .allow_stale(true);
        scoped(s, async {
            assert_eq!(resolve_deadline(None).unwrap(), Duration::from_millis(1234));
            assert!(resolve_allow_stale(None).unwrap());
            assert!(!resolve_allow_stale(Some(false)).unwrap());
            // nested: unset inner settings inherit
            scoped(DdlSettings::default().allow_stale(false), async {
                assert_eq!(resolve_deadline(None).unwrap(), Duration::from_millis(1234));
                assert!(!resolve_allow_stale(None).unwrap());
            })
            .await;
        })
        .await;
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

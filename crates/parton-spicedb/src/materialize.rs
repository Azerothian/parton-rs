//! `MaterializerSlice`: SpiceDB's permissions, copied into Postgres for
//! row-level security.
//!
//! Policies cannot call SpiceDB, so the policy reads two tables this slice
//! keeps in step with SpiceDB's change stream:
//!
//! - `authz_grant(resource_type, resource_id, permission, set_id)`: which
//!   *sets* hold a permission on an object. A direct relation's subject is a
//!   set (`user:7`, `*`, `role:3#member`); an arrow (`site->view`) is the
//!   related object's set (`site:2#view`). Arrows through the hierarchy
//!   relation are not materialized: the policy checks the row's ancestors.
//! - `authz_member(set_id, user_id)`: who is in each set, flattened by
//!   SpiceDB (`LookupSubjects`).
//!
//! A site-wide change therefore rewrites one set's members, not a row per
//! object. One instance applies changes at a time (a lease in
//! `authz_checkpoint`); the others stand by.
//!
//! **Provisional rows.** An application transaction that changes grants
//! writes the rows those changes imply ([`MaterializerSlice::provisional`]),
//! marked with the time, so the change is visible at once; the grant itself
//! goes to SpiceDB (a workflow). A recompute keeps fresh provisional rows (it
//! may be reading an older revision than the write); the truth confirms them,
//! and rows still provisional after [`MaterializerSlice::provisional_ttl`] are
//! recomputed from SpiceDB and dropped unless it grants them.
//! Removals fail closed: on Postgres the user leaves exactly the sets that
//! can derive from the removed relationship (`parton_authz_revoke`, following
//! the grants; set kinds the grants cannot follow are revoked whole), else
//! every set the removed one feeds; an object's relationship (a client, a
//! location as the subject) takes its grants through the object's sets and
//! every user in them out the same way (`parton_authz_revoke_object`); the
//! materializer restores what SpiceDB still grants.
//!
//! **One revision at a time.** Every batch the materializer writes moves
//! (or checks) `authz_checkpoint.revision` under a row lock: a rebuild holds
//! the lock while it reads SpiceDB, and a change batch (or a sweep) commits
//! only if the checkpoint is still the revision its reads followed. A batch
//! read before a rebuild (or before another instance took over) is
//! dropped, and the stream restarts from the checkpoint, so materialized
//! state never goes back to an older revision.
//!
//! **Waiting for it.** [`MaterializerSlice::wait_materialized`] returns
//! once the tables include every change up to a revision: it writes a
//! fence relationship (type [`FENCE_TYPE`], declared on `SPICEDB_SCHEMA`)
//! and waits until a batch at or past it has been applied (`authz_fence`).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::stream::{StreamExt, TryStreamExt};
use parton_sea_orm::ddl::{DdlObject, StartupDdl};
use parton_sea_orm::{SeaOrmSlice, DB_SCHEMA};
use sandwich::{events, slice, Error, Loaf};
use sea_orm::sea_query::{ExprTrait, OnConflict, Query};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseConnection, EntityTrait, QueryFilter, QuerySelect,
    SchemaBuilder, Set, TransactionTrait,
};
use tokio::sync::{oneshot, watch};

use crate::client::{Authz, AuthzError, Consistency, Filter, Object, Rel, Subject, Update};
use crate::copy::RelationCopy;
use crate::feed::{Feed, FeedOptions, Probe, WatchLoss, WatchStats};
use crate::model::{AuthzSchema, Decomposition, Definition, SubjectType};
use crate::slice::{SpiceDbSlice, SPICEDB_SCHEMA};
use crate::store::{
    authz_checkpoint, authz_fence, authz_grant, authz_member, authz_role_token, now_secs,
};

/// The SpiceDB type of the materializer's fences
/// (`parton_fence:<id>#seen@parton_fence:<id>`). [`MaterializerSlice`] adds
/// `definition parton_fence { relation seen: parton_fence }` to the schema;
/// an app that writes its schema itself (`SpiceDbSlice::write_schema(false)`)
/// must include it to use [`MaterializerSlice::wait_materialized`].
pub const FENCE_TYPE: &str = "parton_fence";
const FENCE_RELATION: &str = "seen";

/// Fence rows (and fence relationships a waiter left behind) older than
/// this are removed.
const FENCE_TTL: i64 = 3600;

/// A test hook: each change batch waits here after reading SpiceDB, before
/// it commits ([`MaterializerSlice::gate_applies`]).
type GateMsg = (oneshot::Sender<()>, oneshot::Receiver<()>);

/// The set everyone (anonymous included) is in.
pub const EVERYONE: &str = "*";

/// The set id a subject stands for, when it can grant a user anything.
pub fn subject_set(subject: &Subject, user_type: &str) -> Option<String> {
    match &subject.relation {
        Some(r) => Some(format!("{}:{}#{r}", subject.object.ty, subject.object.id)),
        None if subject.object.ty == user_type && subject.object.id == "*" => {
            Some(EVERYONE.to_string())
        }
        None if subject.object.ty == user_type => {
            Some(format!("{user_type}:{}", subject.object.id))
        }
        None => None,
    }
}

/// What the materializer knows about the schema.
struct Plan {
    targets: BTreeMap<String, Vec<String>>,
    decomps: HashMap<(String, String), Decomposition>,
    /// `(type, name)` of every set kind a grant can reference, with the
    /// `(type, relation)` pairs its members depend on.
    kinds: BTreeMap<(String, String), BTreeSet<(String, String)>>,
    types: Vec<String>,
    user_type: String,
}

impl Plan {
    fn new(
        schema: &AuthzSchema,
        targets: &[(String, Vec<String>)],
        user_type: &str,
    ) -> Result<Self, Error> {
        let mut decomps = HashMap::new();
        let mut kinds = BTreeMap::new();
        for (ty, perms) in targets {
            for p in perms {
                let d = schema.decompose(ty, p).map_err(Error::handler)?;
                for r in &d.direct {
                    for s in schema.relation_subjects(ty, r).unwrap_or_default() {
                        if let SubjectType::Set(y, n) = s {
                            kinds.insert((y, n), BTreeSet::new());
                        }
                    }
                }
                for (a, q) in &d.arrows {
                    for s in schema.relation_subjects(ty, a).unwrap_or_default() {
                        if let SubjectType::Type(y) = s {
                            kinds.insert((y, q.clone()), BTreeSet::new());
                        }
                    }
                }
                decomps.insert((ty.clone(), p.clone()), d);
            }
        }
        for ((y, n), deps) in kinds.iter_mut() {
            *deps = schema.depends_on(y, n).map_err(Error::handler)?;
        }
        Ok(Plan {
            targets: targets.iter().cloned().collect(),
            decomps,
            kinds,
            types: schema.types(),
            user_type: user_type.to_string(),
        })
    }

    /// `(permission, set)` for one object, from its relationships.
    fn grants(&self, ty: &str, rels: &[Rel]) -> BTreeSet<(String, String)> {
        let mut out = BTreeSet::new();
        for p in self.targets.get(ty).into_iter().flatten() {
            let Some(d) = self.decomps.get(&(ty.to_string(), p.clone())) else {
                continue;
            };
            for rel in rels {
                if d.direct.contains(&rel.relation) {
                    if let Some(set) = subject_set(&rel.subject, &self.user_type) {
                        out.insert((p.clone(), set));
                    }
                }
                for (a, q) in &d.arrows {
                    if a == &rel.relation && rel.subject.relation.is_none() {
                        out.insert((
                            p.clone(),
                            format!("{}:{}#{q}", rel.subject.object.ty, rel.subject.object.id),
                        ));
                    }
                }
            }
        }
        out
    }

    /// The materialized permissions of `ty` that `relation` feeds (directly
    /// or by an arrow through it): a removal's precise revoke starts at
    /// their sets on the object (see [`RevokeRule::seed_perms`]).
    fn seed_perms(&self, ty: &str, relation: &str) -> Vec<String> {
        self.targets
            .get(ty)
            .into_iter()
            .flatten()
            .filter(|p| {
                self.decomps
                    .get(&(ty.to_string(), (*p).clone()))
                    .is_some_and(|dc| {
                        dc.direct.contains(relation)
                            || dc.arrows.iter().any(|(a, _)| a.as_str() == relation)
                    })
            })
            .cloned()
            .collect()
    }

    /// The set kinds whose members a change to `(type, relation)` can move.
    fn kinds_touched_by(&self, changed: &BTreeSet<(String, String)>) -> Vec<(String, String)> {
        self.kinds
            .iter()
            .filter(|(_, deps)| deps.iter().any(|d| changed.contains(d)))
            .map(|(k, _)| k.clone())
            .collect()
    }

    fn parse_set(&self, set: &str) -> Option<(Object, String)> {
        let (obj, name) = set.split_once('#')?;
        let (ty, id) = obj.split_once(':')?;
        Some((Object::new(ty, id), name.to_string()))
    }

    async fn members(
        &self,
        authz: &Authz,
        set: &str,
        c: &Consistency,
    ) -> Result<Vec<String>, AuthzError> {
        if set == EVERYONE {
            return Ok(vec![EVERYONE.to_string()]);
        }
        if let Some(id) = set.strip_prefix(&format!("{}:", self.user_type)) {
            if !id.contains('#') {
                return Ok(vec![id.to_string()]);
            }
        }
        match self.parse_set(set) {
            Some((obj, name)) => {
                authz
                    .lookup_subjects(&obj, &name, &self.user_type, c.clone())
                    .await
            }
            None => Ok(vec![]),
        }
    }
}

fn db_err(e: impl std::fmt::Display) -> Error {
    Error::msg(format!("materializer: {e}"))
}

/// Grants and members to write for some objects and sets.
#[derive(Default)]
struct Delta {
    resources: BTreeSet<(String, String)>,
    grants: Vec<(String, String, String, String)>,
    sets: BTreeSet<String>,
    members: Vec<(String, String)>,
}

/// What to recompute: some objects' grants, the sets of some kinds that
/// grants reference, some sets, read at `consistency`; with `revision`, the
/// checkpoint moves there. It commits only while the checkpoint is still
/// `expect` (the revision the reads follow), and records `fences`.
struct Work {
    resources: BTreeSet<(String, String)>,
    kinds: Vec<(String, String)>,
    sets: BTreeSet<String>,
    consistency: Consistency,
    revision: Option<String>,
    expect: Option<String>,
    fences: Vec<String>,
    /// Which pending removals it may clear.
    clearing: Clearing,
}

/// What became of a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Applied,
    /// The checkpoint moved while it was read (a rebuild, another
    /// instance): dropped, nothing written.
    Stale,
}

/// Lets change batches through one at a time (a test hook; see
/// [`MaterializerSlice::gate_applies`]). Dropping it opens the gate.
#[doc(hidden)]
pub struct ApplyGate {
    rx: tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<GateMsg>>,
}

impl ApplyGate {
    /// Wait (up to `timeout`) for the next change batch to reach the gate,
    /// having read SpiceDB; it stays there until released.
    pub async fn hold(&self, timeout: Duration) -> Option<HeldBatch> {
        let mut rx = self.rx.lock().await;
        let (go, done) = tokio::time::timeout(timeout, rx.recv()).await.ok()??;
        Some(HeldBatch { go, done })
    }
}

/// A change batch held at an [`ApplyGate`].
#[doc(hidden)]
pub struct HeldBatch {
    go: oneshot::Sender<()>,
    done: oneshot::Receiver<()>,
}

impl HeldBatch {
    /// Let it go on, and wait until it has committed or been dropped.
    pub async fn release(self) {
        let _ = self.go.send(());
        let _ = self.done.await;
    }
}

/// The slice. See the [module docs](self).
pub struct MaterializerSlice {
    targets: Vec<(String, Vec<String>)>,
    user_type: String,
    lease: Duration,
    provisional_ttl: Duration,
    /// How long the change stream may be silent, a probe included.
    watch_liveness: Duration,
    /// Change stream restarts, by cause.
    watch_stats: Arc<Mutex<WatchStats>>,
    /// The last probe's fence id (the next probe deletes it).
    last_probe: Arc<Mutex<Option<String>>>,
    /// Messages the change stream may read ahead of the batches.
    watch_capacity: usize,
    /// How often the sweep looks for fence relationships left behind.
    fence_scan: Duration,
    /// When the sweep last did.
    fence_scanned: Mutex<Option<tokio::time::Instant>>,
    instance: String,
    plan: Mutex<Option<Arc<Plan>>>,
    stop: Mutex<Option<oneshot::Sender<()>>>,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    applied: watch::Sender<u64>,
    gate: Mutex<Option<tokio::sync::mpsc::UnboundedSender<GateMsg>>>,
    /// The copies whose removals the materializer keeps revoked until
    /// SpiceDB agrees with their rows ([`MaterializerSlice::follow_rows`]).
    row_copies: Mutex<Vec<RelationCopy>>,
    /// This process's revoke rule set (`authz_revoke_rule_sets.digest`).
    rules_digest: Mutex<Option<String>>,
    /// What the recent batches spent on pending removals (a test hook).
    batches: Mutex<std::collections::VecDeque<BatchStats>>,
    /// Set once `public.authz_copy_pending` has been observed on this slice's
    /// database so subsequent batches/sweeps skip the `to_regclass` round trip.
    copy_pending_seen: AtomicBool,
}

/// What one batch (a rebuild, a change batch, a sweep) spent on the pending
/// removals ([`MaterializerSlice::batch_log`], a test hook): the SQL
/// statements and SpiceDB reads it made for them, how many it found held
/// (SpiceDB still has the relationship, no row implies it), how many of
/// those it revoked again (only the ones whose user the batch wrote a grant
/// or a membership for: nothing else can have brought them back), how many
/// it cleared, and how long the batch took.
#[doc(hidden)]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BatchStats {
    /// Counts the batches of this process.
    pub seq: u64,
    pub kind: &'static str,
    /// The statements the batch sent for them (round trips: a function
    /// call is one, whatever it runs inside; `put_back_rounds` counts the
    /// put-back's own loop).
    pub statements: usize,
    pub spicedb_reads: usize,
    pub held: usize,
    pub revoked_again: usize,
    pub cleared: usize,
    pub elapsed: Duration,
    /// Of `elapsed`, the time the pending removals' own SQL took (whether
    /// the copies are followed, the removals rows imply again, reading
    /// `authz_copy_pending`).
    pub pending_sql_time: Duration,
    /// Of `elapsed`, the time spent reading SpiceDB for held removals.
    pub spicedb_read_time: Duration,
    /// Of `elapsed`, the time revoking the held removals again (the
    /// revoke-set, what the rows still give put back, clearing pending
    /// rows).
    pub revoke_time: Duration,
    /// Of `revoke_time`, putting back the memberships the batch left out
    /// that another grant still gives (`parton_authz_put_back`).
    pub put_back_time: Duration,
    /// The rounds of `parton_authz_put_back`'s loop (to its fixpoint: each
    /// round one `INSERT`, and one `DELETE` before the next), inside its
    /// one statement in `statements`; 0 when it was not called.
    pub put_back_rounds: usize,
}

impl BatchStats {
    /// Everything the batch spent on the pending removals.
    pub fn pending_time(&self) -> Duration {
        self.pending_sql_time + self.spicedb_read_time + self.revoke_time
    }
}

/// Times a part of a batch spent on the pending removals: what it does not
/// spend reading SpiceDB or revoking (each timed where it happens) is SQL.
struct PendingClock {
    started: tokio::time::Instant,
    spicedb: Duration,
    revoke: Duration,
}

impl PendingClock {
    fn start(cost: &BatchStats) -> Self {
        Self {
            started: tokio::time::Instant::now(),
            spicedb: cost.spicedb_read_time,
            revoke: cost.revoke_time,
        }
    }

    fn stop(self, cost: &mut BatchStats) {
        let other = (cost.spicedb_read_time - self.spicedb) + (cost.revoke_time - self.revoke);
        cost.pending_sql_time += self.started.elapsed().saturating_sub(other);
    }
}

/// The revoke rules' format version (`authz_revoke_rules.version`): the
/// copy functions of [`crate::copy::COPY_DDL_VERSION`] read only these.
pub const REVOKE_RULES_VERSION: i32 = crate::copy::COPY_DDL_VERSION;

/// How long a rule set no running process has written or refreshed is kept
/// (another schema's, from before a deploy).
pub const RULE_SET_TTL_HOURS: i64 = 24;

/// Drop the revoke rule sets other than `keep` (this process's) that no
/// process has written or refreshed for [`RULE_SET_TTL_HOURS`] as of `now`
/// (unix seconds; `None`: the database's clock); returns how many. The
/// sweep runs it; `now` lets a test move the clock.
#[doc(hidden)]
pub async fn drop_stale_rule_sets<C: ConnectionTrait>(
    db: &C,
    keep: &str,
    now: Option<i64>,
) -> Result<u64, sea_orm::DbErr> {
    if db.get_database_backend() != sea_orm::DbBackend::Postgres {
        return Ok(0);
    }
    let done = db
        .execute_raw(sea_orm::Statement::from_sql_and_values(
            sea_orm::DbBackend::Postgres,
            format!(
                "DELETE FROM authz_revoke_rule_sets WHERE digest <> $1 \
                 AND seen_at < coalesce(to_timestamp($2::bigint), now()) \
                   - interval '{RULE_SET_TTL_HOURS} hours'"
            ),
            [keep.into(), now.into()],
        ))
        .await?;
    Ok(done.rows_affected())
}

/// A row of `authz_revoke_rules`: how a removal of `<type>#<relation>@user`
/// is revoked (and an addition given) at its commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevokeRule {
    pub resource_type: String,
    pub relation: String,
    /// Set kinds (`type:%#name`) the removal can reach that the grants
    /// cannot follow precisely: the user leaves every such set it is in.
    pub fallback_like: Vec<String>,
    /// Materialized permissions of the object that the relation feeds
    /// (directly or by an arrow through it): their sets on the object are
    /// where the precise walk starts.
    pub seed_perms: Vec<String>,
    /// Materialized permissions the relation grants directly.
    pub direct_perms: Vec<String>,
    /// Arrows through the relation (`relation->name`): the `name`s.
    pub arrow_names: Vec<String>,
}

/// A removal a copy's trigger revoked (`authz_copy_pending` rows `ids`).
struct PendingRemoval {
    ids: Vec<i64>,
    rel: Rel,
}

/// A row of `authz_copy_pending`.
struct PendingRow {
    id: i64,
    copy: String,
    resource: String,
    subject: String,
    /// A sync marked it applied (SpiceDB without it).
    marked: bool,
    fence: Option<String>,
    /// Its fence has been applied (`authz_fence`).
    seen: bool,
}

/// How many batches [`MaterializerSlice::batch_log`] keeps.
#[doc(hidden)]
pub const BATCH_LOG: usize = 1024;

/// Pending removals over more objects of one relation than this are
/// checked against SpiceDB with one read of the relation, not one per
/// object.
const READ_RELATION_AT: usize = 16;

/// Which pending rows a batch reads: every one (a rebuild), or those it
/// may clear (`ids`, and with `clearable` the marked ones whose fence is
/// applied or among `fences`) and those of `subjects` (the users it wrote
/// rows for); never those in `except` (read already).
#[derive(Default)]
struct PendingSelect<'a> {
    all: bool,
    ids: Vec<i64>,
    clearable: bool,
    fences: Vec<String>,
    subjects: &'a [String],
    /// Every row of these copies (those whose subject is an object: a
    /// batch can give back what they revoked through any of their users).
    copies: &'a [String],
    except: &'a [i64],
}

/// Read pending rows (one statement). The table must exist.
async fn read_pending<C: ConnectionTrait>(
    db: &C,
    sel: &PendingSelect<'_>,
    cost: &mut BatchStats,
) -> Result<Vec<PendingRow>, Error> {
    if !sel.all
        && sel.ids.is_empty()
        && !sel.clearable
        && sel.subjects.is_empty()
        && sel.copies.is_empty()
    {
        return Ok(vec![]);
    }
    cost.statements += 1;
    // the object copies' rows only when asked for (the statement is the
    // same as without them otherwise)
    let copies = if sel.copies.is_empty() {
        ""
    } else {
        "OR p.copy = ANY($7) "
    };
    let mut values: Vec<sea_orm::Value> = vec![
        sel.all.into(),
        sel.ids.clone().into(),
        sel.clearable.into(),
        sel.fences.clone().into(),
        sel.subjects.to_vec().into(),
        sel.except.to_vec().into(),
    ];
    if !sel.copies.is_empty() {
        values.push(sel.copies.to_vec().into());
    }
    let rows = db
        .query_all_raw(sea_orm::Statement::from_sql_and_values(
            sea_orm::DbBackend::Postgres,
            format!(
                "SELECT p.id, p.copy, p.resource, p.subject, \
                   p.applied_at IS NOT NULL AS marked, p.applied_fence AS fence, \
                   EXISTS (SELECT 1 FROM authz_fence f WHERE f.id = p.applied_fence) AS seen \
                 FROM authz_copy_pending p \
                 WHERE ($1 OR p.id = ANY($2) OR p.subject = ANY($5) {copies}\
                   OR ($3 AND p.applied_at IS NOT NULL AND (p.applied_fence = ANY($4) \
                     OR EXISTS (SELECT 1 FROM authz_fence f WHERE f.id = p.applied_fence)))) \
                   AND NOT (p.id = ANY($6)) \
                 ORDER BY p.id"
            ),
            values,
        ))
        .await
        .map_err(db_err)?;
    rows.into_iter()
        .map(|r| {
            Ok(PendingRow {
                id: r.try_get("", "id").map_err(db_err)?,
                copy: r.try_get("", "copy").map_err(db_err)?,
                resource: r.try_get("", "resource").map_err(db_err)?,
                subject: r.try_get("", "subject").map_err(db_err)?,
                marked: r.try_get("", "marked").map_err(db_err)?,
                fence: r.try_get("", "fence").map_err(db_err)?,
                seen: r.try_get("", "seen").map_err(db_err)?,
            })
        })
        .collect()
}

/// The users a batch writes a grant or a membership for: a held removal's
/// revoke can be undone by nothing else (the batch only deletes otherwise).
fn touched_users(user_type: &str, delta: &Delta) -> BTreeSet<String> {
    let prefix = format!("{user_type}:");
    let mut out: BTreeSet<String> = delta
        .members
        .iter()
        .filter(|(_, u)| u != EVERYONE)
        .map(|(_, u)| u.clone())
        .collect();
    for (_, _, _, set) in &delta.grants {
        if let Some(rest) = set.strip_prefix(&prefix) {
            let id = rest.split('#').next().unwrap_or(rest);
            out.insert(id.to_string());
        }
    }
    out
}

/// Which pending removals a batch may clear (besides those a row implies
/// again): only one the copy's sync marked applied (SpiceDB without it,
/// written by the sync or never there) and that the batch's revision
/// provably includes. ZedTokens cannot be compared, so "includes" is a
/// fence: the sync writes one (`applied_fence`) in the same SpiceDB write
/// as its deletes, and a batch includes the sync once that fence has been
/// applied (recorded in `authz_fence`, by this batch or an earlier one).
/// A change batch from before the sync (an older removal of the same
/// relationship, say) has not seen the fence, so it clears nothing.
enum Clearing {
    /// The marks read before the batch's revision was taken (a rebuild,
    /// which moves the checkpoint to that revision).
    MarkedIds(BTreeSet<i64>),
    /// A change batch (with the fences it carries) or a sweep (none): the
    /// marked removals whose fence is applied.
    Fenced(BTreeSet<String>),
}

#[slice(name = "spicedb-materializer", depends(SeaOrmSlice, SpiceDbSlice))]
impl MaterializerSlice {
    pub fn new() -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or_default();
        MaterializerSlice {
            targets: Vec::new(),
            user_type: "user".into(),
            lease: Duration::from_secs(30),
            provisional_ttl: Duration::from_secs(600),
            watch_liveness: Duration::from_secs(60),
            watch_stats: Arc::default(),
            last_probe: Arc::default(),
            watch_capacity: WATCH_CAPACITY,
            fence_scan: FENCE_SCAN,
            fence_scanned: Mutex::new(None),
            instance: format!("{}-{nanos:x}", std::process::id()),
            plan: Mutex::new(None),
            stop: Mutex::new(None),
            task: Mutex::new(None),
            applied: watch::channel(0).0,
            gate: Mutex::new(None),
            row_copies: Mutex::new(Vec::new()),
            rules_digest: Mutex::new(None),
            batches: Mutex::new(std::collections::VecDeque::new()),
            copy_pending_seen: AtomicBool::new(false),
        }
    }

    /// The rows own these copies' relations: a removal their triggers
    /// revoked in the writing transaction (`authz_copy_pending`, see
    /// `copy::install_triggers`) stays revoked through every recompute,
    /// rebuild and sweep while SpiceDB still has the relationship and no
    /// row implies it, however long SpiceDB takes (the copy follower
    /// retries until it accepts); it is cleared once SpiceDB agrees (or a
    /// row implies it again), and the sets it fed are recomputed. Calls add
    /// up, one copy per relation owned (a later one replaces it);
    /// `parton-authz` registers its file's copies once an apply succeeded.
    pub fn follow_rows(&self, copies: &[RelationCopy]) {
        let mut have = self.row_copies.lock().unwrap_or_else(|e| e.into_inner());
        for c in copies {
            // one per relation owned (a file applied again replaces it)
            match have.iter_mut().find(|h| h.owns() == c.owns()) {
                Some(h) => *h = c.clone(),
                None => have.push(c.clone()),
            }
        }
    }

    /// The followed copies whose subject is an object (no user, no subject
    /// relation): their removals are revoked through every user the object
    /// reached (`parton_authz_revoke_object`).
    fn object_copies(&self, user_type: &str) -> Vec<String> {
        self.row_copies()
            .iter()
            .filter(|c| c.revoke_column().is_some() && c.subject_type != user_type)
            .map(RelationCopy::owns)
            .collect()
    }

    /// Of the [`MaterializerSlice::object_copies`], those with pending
    /// removals (one statement, only when there are such copies): a batch
    /// reads their rows; none, nothing more to read.
    async fn object_pending<C: ConnectionTrait>(
        &self,
        db: &C,
        user_type: &str,
        cost: &mut BatchStats,
    ) -> Result<Vec<String>, Error> {
        let copies = self.object_copies(user_type);
        if copies.is_empty() {
            return Ok(copies);
        }
        cost.statements += 1;
        let rows = db
            .query_all_raw(sea_orm::Statement::from_sql_and_values(
                sea_orm::DbBackend::Postgres,
                "SELECT DISTINCT copy FROM authz_copy_pending WHERE copy = ANY($1)",
                [copies.into()],
            ))
            .await
            .map_err(db_err)?;
        rows.iter()
            .map(|r| r.try_get::<String>("", "copy").map_err(db_err))
            .collect()
    }

    fn row_copies(&self) -> Vec<RelationCopy> {
        self.row_copies
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Whether this process keeps copies' removals held, and their table
    /// is there (Postgres).
    async fn following<C: ConnectionTrait>(
        &self,
        db: &C,
        cost: &mut BatchStats,
    ) -> Result<bool, Error> {
        if self.row_copies().is_empty() || db.get_database_backend() != sea_orm::DbBackend::Postgres
        {
            return Ok(false);
        }
        cost.statements += 1;
        Ok(db
            .query_one_raw(sea_orm::Statement::from_string(
                sea_orm::DbBackend::Postgres,
                "SELECT to_regclass('public.authz_copy_pending') IS NOT NULL AS e",
            ))
            .await
            .map_err(db_err)?
            .and_then(|r| r.try_get::<bool>("", "e").ok())
            .unwrap_or(false))
    }

    /// The pending removals a committed row implies again (one query per
    /// registered copy).
    async fn implied_pending<C: ConnectionTrait>(
        &self,
        db: &C,
        cost: &mut BatchStats,
    ) -> Result<BTreeSet<i64>, Error> {
        let mut out = BTreeSet::new();
        for copy in self.row_copies() {
            if copy.revoke_column().is_none() {
                continue;
            }
            cost.statements += 1;
            out.extend(
                copy.implied_pending_ids(db)
                    .await
                    .map_err(|e| Error::msg(format!("materializer: {e}")))?,
            );
        }
        Ok(out)
    }

    /// Classify pending rows (see [`PendingSelect`] for which are read)
    /// into those to keep revoked (SpiceDB at `c` still has the
    /// relationship and no committed row implies it: `implied`) and those
    /// to clear (a row implies it again, or [`Clearing`] allows it and
    /// SpiceDB at `c` no longer has it). The rest wait. Rows of copies not
    /// registered here are left alone. SpiceDB is read once per object, or
    /// once per relation when the rows span more than
    /// [`READ_RELATION_AT`] objects of it.
    async fn classify(
        &self,
        authz: &Authz,
        c: &Consistency,
        rows: Vec<PendingRow>,
        implied: &BTreeSet<i64>,
        clearing: &Clearing,
        cost: &mut BatchStats,
    ) -> Result<(Vec<PendingRemoval>, Vec<PendingRemoval>), Error> {
        let copies = self.row_copies();
        // copy -> (resource, subject) -> rows
        let mut grouped: BTreeMap<String, BTreeMap<(String, String), Vec<PendingRow>>> =
            BTreeMap::new();
        for r in rows {
            grouped
                .entry(r.copy.clone())
                .or_default()
                .entry((r.resource.clone(), r.subject.clone()))
                .or_default()
                .push(r);
        }
        let (mut keep, mut clear) = (Vec::new(), Vec::new());
        for (key, rels) in grouped {
            let Some(copy) = copies.iter().find(|c| c.owns() == key) else {
                continue;
            };
            let is_implied = |rows: &[PendingRow]| rows.iter().any(|r| implied.contains(&r.id));
            // SpiceDB's relationships of the copy's relation, for the objects
            // whose rows do not imply them
            let objects: BTreeSet<&String> = rels
                .iter()
                .filter(|(_, rows)| !is_implied(rows))
                .map(|((res, _), _)| res)
                .collect();
            let mut has: BTreeSet<Rel> = BTreeSet::new();
            let read = |filter: Filter| {
                let c = c.clone();
                async move { authz.read(&filter, c).await.map_err(Error::handler) }
            };
            if objects.len() > READ_RELATION_AT {
                cost.spicedb_reads += 1;
                let filter = Filter::resource_type(copy.resource_type.clone())
                    .relation(copy.relation.clone())
                    .subject(copy.subject_type.clone(), None);
                let t = tokio::time::Instant::now();
                let found = read(filter).await;
                cost.spicedb_read_time += t.elapsed();
                let (found, _) = found?;
                has.extend(
                    found
                        .into_iter()
                        .filter(|r| copy.owns_rel(r) && objects.contains(&r.resource.id)),
                );
            } else {
                for res in &objects {
                    cost.spicedb_reads += 1;
                    let obj = Object::new(copy.resource_type.clone(), (*res).clone());
                    let filter = Filter::resource(&obj)
                        .relation(copy.relation.clone())
                        .subject(copy.subject_type.clone(), None);
                    let t = tokio::time::Instant::now();
                    let found = read(filter).await;
                    cost.spicedb_read_time += t.elapsed();
                    let (found, _) = found?;
                    has.extend(found.into_iter().filter(|r| copy.owns_rel(r)));
                }
            }
            for ((resource, subject), rows) in rels {
                let rel = copy.rel(resource, subject);
                if is_implied(&rows) {
                    let ids = rows.iter().map(|e| e.id).collect();
                    clear.push(PendingRemoval { ids, rel });
                    continue;
                }
                if has.contains(&rel) {
                    let ids = rows.iter().map(|e| e.id).collect();
                    keep.push(PendingRemoval { ids, rel });
                    continue;
                }
                let ids: Vec<i64> = rows
                    .iter()
                    .filter(|e| {
                        e.marked
                            && match clearing {
                                Clearing::MarkedIds(ids) => ids.contains(&e.id),
                                Clearing::Fenced(fences) => {
                                    e.seen || e.fence.as_ref().is_some_and(|f| fences.contains(f))
                                }
                            }
                    })
                    .map(|e| e.id)
                    .collect();
                if !ids.is_empty() {
                    clear.push(PendingRemoval { ids, rel });
                }
            }
        }
        Ok((keep, clear))
    }

    /// In a batch's transaction, after its rows are written: revoke again
    /// the held removals in `keep` (one set-based revoke for all of them),
    /// put back what the rows still give their users, and drop the pending
    /// rows `clear` (one statement each).
    async fn hold_removals<C: ConnectionTrait>(
        &self,
        txn: &C,
        keep: &[PendingRemoval],
        clear: &[i64],
        cost: &mut BatchStats,
    ) -> Result<(), Error> {
        let t = tokio::time::Instant::now();
        let done = self.hold_removals_timed(txn, keep, clear, cost).await;
        cost.revoke_time += t.elapsed();
        done
    }

    async fn hold_removals_timed<C: ConnectionTrait>(
        &self,
        txn: &C,
        keep: &[PendingRemoval],
        clear: &[i64],
        cost: &mut BatchStats,
    ) -> Result<(), Error> {
        let mut revoked: Vec<Update> = keep.iter().map(|p| Update::Delete(p.rel.clone())).collect();
        if !revoked.is_empty() {
            // a revoke may take the user out of a set the rows still give
            // them some other way (off Postgres every set of the kinds the
            // relation feeds): what the rows give them is put back
            // (provisional, after the deletes), so a role changed rather
            // than removed keeps its new membership
            let mut again = BTreeSet::new();
            for copy in self.row_copies() {
                let subjects: BTreeSet<String> = keep
                    .iter()
                    .filter(|p| copy.owns_rel(&p.rel))
                    .map(|p| p.rel.subject.object.id.clone())
                    .collect();
                if subjects.is_empty() {
                    continue;
                }
                cost.statements += 1;
                let subjects: Vec<String> = subjects.into_iter().collect();
                again.extend(
                    copy.expected_for_subjects(txn, &subjects)
                        .await
                        .map_err(|e| Error::msg(format!("materializer: {e}")))?,
                );
            }
            revoked.extend(again.into_iter().map(Update::Touch));
            cost.statements += self.write_provisional(txn, &revoked).await?;
        }
        if !clear.is_empty() {
            cost.statements += 1;
            txn.execute_raw(sea_orm::Statement::from_sql_and_values(
                sea_orm::DbBackend::Postgres,
                "DELETE FROM authz_copy_pending WHERE id = ANY($1)",
                [clear.to_vec().into()],
            ))
            .await
            .map_err(db_err)?;
        }
        Ok(())
    }

    fn record(&self, mut cost: BatchStats, started: tokio::time::Instant) {
        cost.elapsed = started.elapsed();
        tracing::debug!(?cost, "materializer: batch");
        let mut log = self.batches.lock().unwrap_or_else(|e| e.into_inner());
        cost.seq = log.back().map_or(1, |b| b.seq + 1);
        if log.len() >= BATCH_LOG {
            log.pop_front();
        }
        log.push_back(cost);
    }

    /// What the last [`BATCH_LOG`] batches spent on the pending removals,
    /// oldest first (a test hook; see [`BatchStats`]).
    #[doc(hidden)]
    pub fn batch_log(&self) -> Vec<BatchStats> {
        self.batches
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned()
            .collect()
    }
    /// The revoke rules the copies' triggers apply in the writing
    /// transaction (and [`MaterializerSlice::provisional`] on Postgres), for
    /// every relation of the schema (see [`RevokeRule`] and
    /// `copy::QUEUE_FUNCTIONS`). A set kind the relation feeds is followed
    /// precisely when the grants hold its edges: a materialized permission
    /// with no hierarchy arrow (its sets' members are the union of its
    /// grants' sets), or the relation itself when its subjects are no
    /// subject sets (the removed object's set only). Every other kind is a
    /// fallback: the user leaves each set of it they are in.
    pub fn revoke_rules(&self, schema: &AuthzSchema) -> Result<Vec<RevokeRule>, Error> {
        let plan = self.plan()?;
        Ok(Self::rules_for(&plan, schema))
    }

    fn rules_for(plan: &Plan, schema: &AuthzSchema) -> Vec<RevokeRule> {
        let mut out = Vec::new();
        for d in schema.definitions() {
            for (r, _) in &d.relations {
                let changed = BTreeSet::from([(d.name.clone(), r.clone())]);
                let mut fallback: Vec<String> = plan
                    .kinds_touched_by(&changed)
                    .into_iter()
                    .filter(|(y, n)| {
                        let target = plan
                            .decomps
                            .get(&(y.clone(), n.clone()))
                            .is_some_and(|dc| dc.hierarchical.is_empty());
                        let own_flat = y == &d.name
                            && n == r
                            && schema
                                .relation_subjects(y, n)
                                .unwrap_or_default()
                                .iter()
                                .all(|s| !matches!(s, SubjectType::Set(..)));
                        !(target || own_flat)
                    })
                    .map(|(y, n)| format!("{y}:%#{n}"))
                    .collect();
                fallback.sort();
                fallback.dedup();
                let mut direct = Vec::new();
                let mut arrows = Vec::new();
                for p in plan.targets.get(&d.name).into_iter().flatten() {
                    if let Some(dc) = plan.decomps.get(&(d.name.clone(), p.clone())) {
                        if dc.direct.contains(r) {
                            direct.push(p.clone());
                        }
                        for (a, q) in &dc.arrows {
                            if a == r && !arrows.contains(q) {
                                arrows.push(q.clone());
                            }
                        }
                    }
                }
                let seeds = plan.seed_perms(&d.name, r);
                out.push(RevokeRule {
                    resource_type: d.name.clone(),
                    relation: r.clone(),
                    fallback_like: fallback,
                    seed_perms: seeds,
                    direct_perms: direct,
                    arrow_names: arrows,
                });
            }
        }
        out
    }

    /// A stable name for a rule set (its contents and the user type).
    fn rules_digest(user_type: &str, rules: &[RevokeRule]) -> String {
        let mut text = format!("v{REVOKE_RULES_VERSION};{user_type}");
        for r in rules {
            text.push_str(&format!(
                ";{}#{}|{}|{}|{}|{}",
                r.resource_type,
                r.relation,
                r.fallback_like.join(","),
                r.seed_perms.join(","),
                r.direct_perms.join(","),
                r.arrow_names.join(",")
            ));
        }
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for b in text.bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        format!("{h:016x}")
    }

    /// Write this process's rule set unless it is there already (then only
    /// its `seen_at` moves), so every process's start is idempotent and two
    /// versions of the schema running at once (a rolling deploy) both stay
    /// in force (the functions read their union: they revoke at least what
    /// either would), with no rewrite back and forth. Sets no process has
    /// written or refreshed for a day are dropped by the sweep.
    async fn write_rules<C: ConnectionTrait>(
        &self,
        txn: &C,
        digest: &str,
        rules: &[RevokeRule],
    ) -> Result<(), Error> {
        let pg = |sql: &str, v: Vec<sea_orm::Value>| {
            sea_orm::Statement::from_sql_and_values(sea_orm::DbBackend::Postgres, sql, v)
        };
        txn.execute_raw(pg(
            "INSERT INTO authz_revoke_rule_sets (digest, version) VALUES ($1, $2) \
                 ON CONFLICT (digest) DO UPDATE SET seen_at = now()",
            vec![digest.into(), REVOKE_RULES_VERSION.into()],
        ))
        .await
        .map_err(db_err)?;
        let have = txn
            .query_one_raw(pg(
                "SELECT count(*)::bigint AS n FROM authz_revoke_rules WHERE digest = $1",
                vec![digest.into()],
            ))
            .await
            .map_err(db_err)?
            .and_then(|r| r.try_get::<i64>("", "n").ok())
            .unwrap_or(0);
        if have as usize == rules.len() {
            return Ok(());
        }
        txn.execute_raw(pg(
            "DELETE FROM authz_revoke_rules WHERE digest = $1",
            vec![digest.into()],
        ))
        .await
        .map_err(db_err)?;
        for r in rules {
            txn.execute_raw(pg(
                "INSERT INTO authz_revoke_rules (digest, version, resource_type, relation, user_type, \
                 fallback_like, seed_perms, direct_perms, arrow_names) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
                vec![
                    digest.into(),
                    REVOKE_RULES_VERSION.into(),
                    r.resource_type.clone().into(),
                    r.relation.clone().into(),
                    self.user_type.clone().into(),
                    r.fallback_like.clone().into(),
                    r.seed_perms.clone().into(),
                    r.direct_perms.clone().into(),
                    r.arrow_names.clone().into(),
                ],
            ))
            .await
            .map_err(db_err)?;
        }
        Ok(())
    }

    /// Materialize `permissions` of `ty` (the ones RLS policies check).
    /// Calls for the same type add up.
    pub fn materialize(mut self, ty: &str, permissions: &[&str]) -> Self {
        let i = match self.targets.iter().position(|(t, _)| t == ty) {
            Some(i) => i,
            None => {
                self.targets.push((ty.to_string(), Vec::new()));
                self.targets.len() - 1
            }
        };
        for p in permissions {
            if !self.targets[i].1.iter().any(|x| x == p) {
                self.targets[i].1.push(p.to_string());
            }
        }
        self
    }

    /// Whether `READY` has compiled the plan ([`MaterializerSlice::provisional`]
    /// and [`MaterializerSlice::rebuild`] need it).
    pub fn is_ready(&self) -> bool {
        self.plan
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
    }

    /// The `(type, permissions)` materialized.
    pub fn targets(&self) -> &[(String, Vec<String>)] {
        &self.targets
    }

    /// The type whose ids are user ids (default `user`).
    pub fn user_type(mut self, ty: impl Into<String>) -> Self {
        self.user_type = ty.into();
        self
    }

    /// How long a lease lasts without renewal (default 30 s).
    pub fn lease(mut self, d: Duration) -> Self {
        self.lease = d;
        self
    }

    /// How long a provisional row may wait for SpiceDB before it is
    /// recomputed (default 10 minutes).
    pub fn provisional_ttl(mut self, d: Duration) -> Self {
        self.provisional_ttl = d;
        self
    }

    /// How long the change stream may go without a message before it is
    /// restarted (default 60 s): after half of it, a probe (a fence
    /// relationship) is written, whose change must come back through the
    /// stream; nothing within the other half, and the stream is taken for
    /// dead (a connection that drops packets without closing, a server
    /// that stopped sending) and restarted from the checkpoint.
    pub fn watch_liveness(mut self, d: Duration) -> Self {
        self.watch_liveness = d;
        self
    }

    /// How many messages the change stream may read ahead of the batches
    /// (default 1024): past that the materializer is too far behind, and
    /// the stream is dropped and restarted from what was applied
    /// (`WatchStats::overflows`). At least 1.
    pub fn watch_capacity(mut self, n: usize) -> Self {
        self.watch_capacity = n.max(1);
        self
    }

    /// How often the sweep reads SpiceDB's fence relationships to remove
    /// those older than the fence TTL (an hour) that no row tracks: a
    /// probe whose change never came back (the stream was dead) and that
    /// the next probe could not delete, or one left by a process that
    /// stopped (default 5 minutes; the first sweep always does).
    pub fn fence_scan(mut self, d: Duration) -> Self {
        self.fence_scan = d;
        self
    }

    /// How many times the change stream was restarted, and why (an error,
    /// an end, a stall, the materializer too far behind), and the probes
    /// written while it was quiet. Each restart is also logged at `warn`.
    pub fn watch_stats(&self) -> WatchStats {
        self.watch_stats
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Counts the batches applied (a rebuild, a change batch, a sweep).
    pub fn applied(&self) -> watch::Receiver<u64> {
        self.applied.subscribe()
    }

    /// Hold every change batch after it has read SpiceDB and before it
    /// commits, until [`HeldBatch::release`] lets it go (a test hook:
    /// it makes the race between a batch and a rebuild deterministic).
    #[doc(hidden)]
    pub fn gate_applies(&self) -> ApplyGate {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        *self.gate.lock().unwrap_or_else(|e| e.into_inner()) = Some(tx);
        ApplyGate {
            rx: tokio::sync::Mutex::new(rx),
        }
    }

    /// Wait at the gate, if one is set; the returned sender, dropped, tells
    /// the gate the batch is done.
    async fn at_gate(&self) -> Option<oneshot::Sender<()>> {
        let tx = self
            .gate
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()?;
        let (go_tx, go_rx) = oneshot::channel();
        let (done_tx, done_rx) = oneshot::channel();
        if tx.send((go_tx, done_rx)).is_err() {
            *self.gate.lock().unwrap_or_else(|e| e.into_inner()) = None;
            return None;
        }
        let _ = go_rx.await;
        Some(done_tx)
    }

    /// Return once the materialized tables include every SpiceDB change up
    /// to `revision` (a ZedToken, such as a write's), or fail after
    /// `timeout`. Any revision SpiceDB returned before this call is covered:
    /// ZedTokens cannot be compared, so unless the checkpoint is `revision`
    /// itself, a fence relationship is written now (at a later revision) and
    /// this waits until a rebuild or a change batch at or past it has
    /// committed, in this process or the instance holding the lease. With
    /// `None`, waits for everything committed to SpiceDB before the call.
    /// Needs a running materializer (the lease holder) and Postgres or
    /// SQLite tables of this slice.
    pub async fn wait_materialized(
        &self,
        db: &DatabaseConnection,
        authz: &Authz,
        revision: Option<&str>,
        timeout: Duration,
    ) -> Result<(), Error> {
        let deadline = tokio::time::Instant::now() + timeout;
        if let Some(r) = revision {
            let at = authz_checkpoint::Entity::find_by_id(1)
                .one(db)
                .await
                .map_err(db_err)?
                .and_then(|c| c.revision);
            if at.as_deref() == Some(r) {
                return Ok(());
            }
        }
        let id = new_fence_id();
        let fence = fence_rel(&id);
        authz
            .write(&[Update::Touch(fence.clone())])
            .await
            .map_err(Error::handler)?;
        let mut applied = self.applied.subscribe();
        let seen = loop {
            let found = authz_fence::Entity::find_by_id(id.clone())
                .one(db)
                .await
                .map_err(db_err)?
                .is_some();
            if found {
                break true;
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break false;
            }
            // a batch in this process wakes us; another instance's, the poll
            let _ = tokio::time::timeout(
                (deadline - now).min(Duration::from_millis(100)),
                applied.changed(),
            )
            .await;
        };
        // best effort: a fence left behind is removed by a later rebuild or
        // sweep
        if let Err(e) = authz.write(&[Update::Delete(fence)]).await {
            tracing::debug!(error = %e, "materializer: removing a fence");
        }
        let _ = authz_fence::Entity::delete_by_id(id).exec(db).await;
        if seen {
            Ok(())
        } else {
            Err(Error::msg(format!(
                "materializer: not caught up with SpiceDB within {timeout:?}"
            )))
        }
    }

    fn plan(&self) -> Result<Arc<Plan>, Error> {
        self.plan
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| Error::NotReady("the materializer".into()))
    }

    /// Rebuild both tables from SpiceDB now (fully consistent) and move the
    /// checkpoint there; returns that revision. It holds the checkpoint's
    /// row lock while it reads, so a change batch read at an older revision
    /// cannot commit after it: the batch is dropped and the stream restarts
    /// from this revision (in whichever instance holds the lease).
    pub async fn rebuild(&self, db: &DatabaseConnection, authz: &Authz) -> Result<String, Error> {
        let started = tokio::time::Instant::now();
        let mut cost = BatchStats {
            kind: "rebuild",
            ..Default::default()
        };
        let plan = self.plan()?;
        let txn = db.begin().await.map_err(db_err)?;
        lock_checkpoint(&txn).await?;
        // the pending removals a sync has applied, read before the revision
        // is taken: that revision includes what they did
        let clearing = Clearing::MarkedIds(marked_pending(&txn, &self.copy_pending_seen).await?);
        // one revision for every read: a check always returns one (a read of
        // nothing does not)
        let token = match plan
            .targets
            .iter()
            .find_map(|(t, ps)| Some((t, ps.first()?)))
        {
            Some((ty, p)) => authz
                .revision(
                    &Object::new(ty.clone(), "parton_revision_probe"),
                    p,
                    &Subject::user("parton_revision_probe"),
                )
                .await
                .map_err(Error::handler)?,
            None => authz
                .revision(
                    &Object::new(FENCE_TYPE, "parton_revision_probe"),
                    FENCE_RELATION,
                    &Subject {
                        object: Object::new(FENCE_TYPE, "parton_revision_probe"),
                        relation: None,
                    },
                )
                .await
                .map_err(Error::handler)?,
        };
        let c = Consistency::AtExact(token.clone());
        let target_types: Vec<String> = plan.targets.keys().cloned().collect();
        let type_grants: Vec<Vec<(String, String, String, String)>> =
            futures::stream::iter(target_types)
                .map(|ty| {
                    let c = c.clone();
                    let plan = &plan;
                    async move {
                        let (rels, _) = authz
                            .read(&Filter::resource_type(ty.clone()), c)
                            .await
                            .map_err(Error::handler)?;
                        let mut by_id: BTreeMap<String, Vec<Rel>> = BTreeMap::new();
                        for r in rels {
                            by_id.entry(r.resource.id.clone()).or_default().push(r);
                        }
                        let mut out = Vec::new();
                        for (id, rels) in by_id {
                            for (p, set) in plan.grants(&ty, &rels) {
                                out.push((ty.clone(), id.clone(), p, set));
                            }
                        }
                        Ok::<_, Error>(out)
                    }
                })
                .buffer_unordered(8)
                .try_collect()
                .await?;
        let grants: Vec<_> = type_grants.into_iter().flatten().collect();
        let sets: BTreeSet<String> = grants.iter().map(|g| g.3.clone()).collect();
        let sets_vec: Vec<String> = sets.iter().cloned().collect();
        let set_members: Vec<Vec<(String, String)>> = futures::stream::iter(sets_vec)
            .map(|s| {
                let c = c.clone();
                let plan = &plan;
                async move {
                    let us = plan.members(authz, &s, &c).await.map_err(Error::handler)?;
                    Ok::<_, Error>(us.into_iter().map(|u| (s.clone(), u)).collect())
                }
            })
            .buffer_unordered(8)
            .try_collect()
            .await?;
        let members: Vec<_> = set_members.into_iter().flatten().collect();
        // the fences written up to here are covered (a schema without the
        // fence type has none)
        let fences = match authz
            .read(&Filter::resource_type(FENCE_TYPE), c.clone())
            .await
        {
            Ok((rels, _)) => rels.into_iter().map(|r| r.resource.id).collect(),
            Err(e) => {
                tracing::debug!(error = %e, "materializer: reading fences");
                Vec::new()
            }
        };
        let cutoff = now_secs() - self.provisional_ttl.as_secs() as i64;
        // keep fresh provisional rows: their writes may not have reached
        // SpiceDB yet
        let stale = authz_grant::Column::ProvisionalAt
            .is_null()
            .or(authz_grant::Column::ProvisionalAt.lt(cutoff));
        authz_grant::Entity::delete_many()
            .filter(stale)
            .exec(&txn)
            .await
            .map_err(db_err)?;
        let stale = authz_member::Column::ProvisionalAt
            .is_null()
            .or(authz_member::Column::ProvisionalAt.lt(cutoff));
        authz_member::Entity::delete_many()
            .filter(stale)
            .exec(&txn)
            .await
            .map_err(db_err)?;
        insert_grants(&txn, &grants, None).await?;
        insert_members(&txn, &members, None).await?;
        // what the rows removed and SpiceDB still has stays revoked: every
        // held removal (this rewrote everything), the rows read under the
        // lock (no removal commits meanwhile)
        let clock = PendingClock::start(&cost);
        if self.following(&txn, &mut cost).await? {
            let implied = self.implied_pending(&txn, &mut cost).await?;
            let rows = read_pending(
                &txn,
                &PendingSelect {
                    all: true,
                    ..Default::default()
                },
                &mut cost,
            )
            .await?;
            let (keep, clear) = self
                .classify(authz, &c, rows, &implied, &clearing, &mut cost)
                .await?;
            cost.held = keep.len();
            cost.revoked_again = keep.len();
            let clear: Vec<i64> = clear.iter().flat_map(|p| p.ids.iter().copied()).collect();
            cost.cleared = clear.len();
            self.hold_removals(&txn, &keep, &clear, &mut cost).await?;
        }
        clock.stop(&mut cost);
        let left_behind = record_fences(&txn, &fences).await?;
        self.checkpoint(&txn, Some(token.clone())).await?;
        txn.commit().await.map_err(db_err)?;
        self.applied.send_modify(|n| *n += 1);
        if !left_behind.is_empty() {
            let gone: Vec<Update> = left_behind
                .iter()
                .map(|id| Update::Delete(fence_rel(id)))
                .collect();
            if let Err(e) = authz.write(&gone).await {
                tracing::debug!(error = %e, "materializer: removing old fences");
            }
        }
        tracing::info!(
            grants = grants.len(),
            sets = sets.len(),
            "materializer: rebuilt"
        );
        self.record(cost, started);
        Ok(token)
    }

    /// Recompute some objects' grants and some sets' members at `c`, then
    /// (with `revision`) move the checkpoint.
    async fn recompute(
        &self,
        db: &DatabaseConnection,
        authz: &Authz,
        work: Work,
    ) -> Result<Outcome, Error> {
        let Work {
            mut resources,
            mut kinds,
            mut sets,
            consistency: c,
            revision,
            expect,
            fences,
            clearing,
        } = work;
        let started = tokio::time::Instant::now();
        let mut cost = BatchStats {
            kind: if revision.is_some() {
                "change"
            } else {
                "sweep"
            },
            ..Default::default()
        };
        let plan = self.plan()?;
        // the pending removals this batch may clear (read once: a row
        // implies them again, or a sync marked them and the batch includes
        // its fence) and, of those, the held ones
        let clock = PendingClock::start(&cost);
        let following = self.following(db, &mut cost).await?;
        let mut read_ids: Vec<i64> = Vec::new();
        let (mut held, clear, implied) = if following {
            let implied = self.implied_pending(db, &mut cost).await?;
            let mut sel = PendingSelect {
                ids: implied.iter().copied().collect(),
                clearable: true,
                ..Default::default()
            };
            match &clearing {
                Clearing::MarkedIds(ids) => sel.ids.extend(ids.iter().copied()),
                Clearing::Fenced(f) => sel.fences = f.iter().cloned().collect(),
            }
            let rows = read_pending(db, &sel, &mut cost).await?;
            read_ids.extend(rows.iter().map(|r| r.id));
            let (held, clear) = self
                .classify(authz, &c, rows, &implied, &clearing, &mut cost)
                .await?;
            (held, clear, implied)
        } else {
            (vec![], vec![], BTreeSet::new())
        };
        clock.stop(&mut cost);
        // what their triggers revoked is recomputed here, then they are
        // cleared
        let mut clearable = Vec::new();
        for p in &clear {
            clearable.extend(p.ids.iter().copied());
            let r = &p.rel;
            if plan.targets.contains_key(&r.resource.ty) {
                resources.insert((r.resource.ty.clone(), r.resource.id.clone()));
            }
            let changed = BTreeSet::from([(r.resource.ty.clone(), r.relation.clone())]);
            for k in plan.kinds_touched_by(&changed) {
                if !kinds.contains(&k) {
                    kinds.push(k);
                }
            }
            sets.insert(format!(
                "{}:{}#{}",
                r.resource.ty, r.resource.id, r.relation
            ));
        }
        let mut delta = Delta {
            resources: resources.clone(),
            ..Default::default()
        };
        let resources_vec: Vec<(String, String)> = resources.iter().cloned().collect();
        let resource_grants: Vec<Vec<(String, String, String, String)>> =
            futures::stream::iter(resources_vec)
                .map(|(ty, id)| {
                    let c = c.clone();
                    let plan = &plan;
                    async move {
                        let obj = Object::new(ty.clone(), id.clone());
                        let (rels, _) = authz
                            .read(&Filter::resource(&obj), c)
                            .await
                            .map_err(Error::handler)?;
                        let mut out = Vec::new();
                        for (p, set) in plan.grants(&ty, &rels) {
                            out.push((ty.clone(), id.clone(), p, set));
                        }
                        Ok::<_, Error>(out)
                    }
                })
                .buffer_unordered(8)
                .try_collect()
                .await?;
        delta.grants = resource_grants.into_iter().flatten().collect();
        // sets of the touched kinds that grants reference
        if !kinds.is_empty() {
            if db.get_database_backend() == sea_orm::DbBackend::Postgres {
                let patterns: Vec<String> =
                    kinds.iter().map(|(y, n)| format!("{y}:%#{n}")).collect();
                let rows = db
                    .query_all_raw(sea_orm::Statement::from_sql_and_values(
                        sea_orm::DbBackend::Postgres,
                        "SELECT DISTINCT set_id FROM authz_grant WHERE set_id LIKE ANY($1)",
                        [patterns.into()],
                    ))
                    .await
                    .map_err(db_err)?;
                for r in rows {
                    if let Ok(s) = r.try_get::<String>("", "set_id") {
                        sets.insert(s);
                    }
                }
            } else {
                for (y, n) in &kinds {
                    let found: Vec<String> = authz_grant::Entity::find()
                        .select_only()
                        .column(authz_grant::Column::SetId)
                        .filter(authz_grant::Column::SetId.like(format!("{y}:%#{n}")))
                        .distinct()
                        .into_tuple()
                        .all(db)
                        .await
                        .map_err(db_err)?;
                    sets.extend(found);
                }
            }
        }
        // sets new grants reference that have no members yet
        let new_sets: BTreeSet<String> = delta.grants.iter().map(|g| g.3.clone()).collect();
        if !new_sets.is_empty() {
            // one query, however many (a grant per user: one set each)
            let mut known: BTreeSet<String> = BTreeSet::new();
            let all: Vec<String> = new_sets.iter().cloned().collect();
            for chunk in all.chunks(10_000) {
                let found: Vec<String> = authz_member::Entity::find()
                    .select_only()
                    .column(authz_member::Column::SetId)
                    .filter(authz_member::Column::SetId.is_in(chunk.iter().cloned()))
                    .filter(authz_member::Column::ProvisionalAt.is_null())
                    .distinct()
                    .into_tuple()
                    .all(db)
                    .await
                    .map_err(db_err)?;
                known.extend(found);
            }
            sets.extend(new_sets.into_iter().filter(|s| !known.contains(s)));
        }
        let sets_vec: Vec<String> = sets.iter().cloned().collect();
        let set_members: Vec<Vec<(String, String)>> = futures::stream::iter(sets_vec)
            .map(|s| {
                let c = c.clone();
                let plan = &plan;
                async move {
                    let us = plan.members(authz, &s, &c).await.map_err(Error::handler)?;
                    Ok::<_, Error>(us.into_iter().map(|u| (s.clone(), u)).collect())
                }
            })
            .buffer_unordered(8)
            .try_collect()
            .await?;
        delta.members = set_members.into_iter().flatten().collect();
        delta.sets = sets;
        // the held removals this batch can undo: those of the users it
        // writes a grant or a membership for (a batch that writes none of
        // theirs does no work for them, however many are held)
        let touched: Vec<String> = touched_users(&plan.user_type, &delta).into_iter().collect();
        // an object's held removal can be undone by any grant or membership
        // the batch writes (its users, its object's grants)
        let objects = if following && !(delta.grants.is_empty() && delta.members.is_empty()) {
            self.object_pending(db, &plan.user_type, &mut cost).await?
        } else {
            Vec::new()
        };
        let clock = PendingClock::start(&cost);
        if following && !(touched.is_empty() && objects.is_empty()) {
            let rows = read_pending(
                db,
                &PendingSelect {
                    subjects: &touched,
                    copies: &objects,
                    except: &read_ids,
                    ..Default::default()
                },
                &mut cost,
            )
            .await?;
            read_ids.extend(rows.iter().map(|r| r.id));
            let (more, _) = self
                .classify(authz, &c, rows, &implied, &clearing, &mut cost)
                .await?;
            held.extend(more);
        }
        clock.stop(&mut cost);
        // a change batch held here by a test sees the race a slow batch has
        // with a rebuild
        let _done = if revision.is_some() {
            self.at_gate().await
        } else {
            None
        };
        let txn = db.begin().await.map_err(db_err)?;
        // only on top of the revision these reads followed: a rebuild (or
        // another instance) that committed meanwhile wrote newer state
        if lock_checkpoint(&txn).await? != expect {
            txn.rollback().await.ok();
            return Ok(Outcome::Stale);
        }
        // a removal the rows made that SpiceDB has not taken yet stays
        // revoked: what was just read from SpiceDB may still grant it. The
        // removals committed since the reads above (the copy trigger waits
        // for this lock, so none commits from here on): of the touched
        // users, and of the object copies (any user), held if SpiceDB at
        // `c` has them (implied or not: revoking one a row implies again is
        // put back below)
        let clock = PendingClock::start(&cost);
        let mut keep: Vec<PendingRemoval> = Vec::new();
        if following {
            // every object copy's rows read again: a removal that committed
            // since the reads above (a location hidden while this batch read
            // SpiceDB, which still lists it) is revoked through any user, so
            // a batch that writes anything holds it too. All the object
            // copies, not first those with pending rows: one statement, and
            // a copy with none adds no row
            let objects = if delta.grants.is_empty() && delta.members.is_empty() {
                objects
            } else {
                self.object_copies(&plan.user_type)
            };
            if !(touched.is_empty() && objects.is_empty()) {
                let rows = read_pending(
                    &txn,
                    &PendingSelect {
                        subjects: &touched,
                        copies: &objects,
                        except: &read_ids,
                        ..Default::default()
                    },
                    &mut cost,
                )
                .await?;
                let (more, _) = self
                    .classify(authz, &c, rows, &BTreeSet::new(), &clearing, &mut cost)
                    .await?;
                held.extend(more);
            }
            cost.held = held.len();
            let touched: BTreeSet<&String> = touched.iter().collect();
            keep = held
                .into_iter()
                .filter(|p| {
                    p.rel.subject.object.ty != plan.user_type
                        || touched.contains(&p.rel.subject.object.id)
                })
                .collect();
        }
        clock.stop(&mut cost);
        // the memberships the held removals' revoke would take out at once
        // are not written: their objects' own sets and the sets of the
        // permissions the relation feeds there (those another grant still
        // gives the user are put back before the revoke, which decides)
        let held_out = held_memberships(&plan, &keep);
        let (members, left_out): (Vec<_>, Vec<_>) = std::mem::take(&mut delta.members)
            .into_iter()
            .partition(|m| !held_out.contains_key(m));
        // a fresh provisional row may be newer than the revision read here:
        // keep it until the truth confirms it, or the sweep drops it
        let cutoff = now_secs() - self.provisional_ttl.as_secs() as i64;
        if txn.get_database_backend() == sea_orm::DbBackend::Postgres {
            if !delta.resources.is_empty() {
                let res_vec: Vec<&(String, String)> = delta.resources.iter().collect();
                for chunk in res_vec.chunks(10_000) {
                    let types: Vec<String> = chunk.iter().map(|(ty, _)| ty.clone()).collect();
                    let ids: Vec<String> = chunk.iter().map(|(_, id)| id.clone()).collect();
                    txn.execute_raw(sea_orm::Statement::from_sql_and_values(
                        sea_orm::DbBackend::Postgres,
                        "DELETE FROM authz_grant g \
                         USING unnest($1::text[], $2::text[]) AS t(rt, ri) \
                         WHERE g.resource_type = t.rt AND g.resource_id = t.ri \
                           AND (g.provisional_at IS NULL OR g.provisional_at < $3)",
                        [types.into(), ids.into(), cutoff.into()],
                    ))
                    .await
                    .map_err(db_err)?;
                }
            }
            insert_grants(&txn, &delta.grants, None).await?;
            if !delta.sets.is_empty() {
                let sets_vec: Vec<String> = delta.sets.iter().cloned().collect();
                for chunk in sets_vec.chunks(10_000) {
                    txn.execute_raw(sea_orm::Statement::from_sql_and_values(
                        sea_orm::DbBackend::Postgres,
                        "DELETE FROM authz_member \
                         WHERE set_id = ANY($1) \
                           AND (provisional_at IS NULL OR provisional_at < $2)",
                        [chunk.to_vec().into(), cutoff.into()],
                    ))
                    .await
                    .map_err(db_err)?;
                }
            }
        } else {
            for (ty, id) in &delta.resources {
                authz_grant::Entity::delete_many()
                    .filter(authz_grant::Column::ResourceType.eq(ty.as_str()))
                    .filter(authz_grant::Column::ResourceId.eq(id.as_str()))
                    .filter(
                        authz_grant::Column::ProvisionalAt
                            .is_null()
                            .or(authz_grant::Column::ProvisionalAt.lt(cutoff)),
                    )
                    .exec(&txn)
                    .await
                    .map_err(db_err)?;
            }
            insert_grants(&txn, &delta.grants, None).await?;
            for s in &delta.sets {
                authz_member::Entity::delete_many()
                    .filter(authz_member::Column::SetId.eq(s.as_str()))
                    .filter(
                        authz_member::Column::ProvisionalAt
                            .is_null()
                            .or(authz_member::Column::ProvisionalAt.lt(cutoff)),
                    )
                    .exec(&txn)
                    .await
                    .map_err(db_err)?;
            }
        }
        insert_members(&txn, &members, None).await?;
        // members of sets nothing references any more
        if !delta.resources.is_empty() {
            authz_member::Entity::delete_many()
                .filter(
                    authz_member::Column::SetId.not_in_subquery(
                        Query::select()
                            .distinct()
                            .column(authz_grant::Column::SetId)
                            .from(authz_grant::Entity)
                            .to_owned(),
                    ),
                )
                .exec(&txn)
                .await
                .map_err(db_err)?;
        } else if !delta.sets.is_empty() {
            // Only the sets touched by this batch could have newly-inserted
            // unreferenced members (e.g. from clearing a pending removal or
            // sweeping provisional members without touching grants).
            if txn.get_database_backend() == sea_orm::DbBackend::Postgres {
                let sets_vec: Vec<String> = delta.sets.iter().cloned().collect();
                for chunk in sets_vec.chunks(10_000) {
                    txn.execute_raw(sea_orm::Statement::from_sql_and_values(
                        sea_orm::DbBackend::Postgres,
                        "DELETE FROM authz_member \
                         WHERE set_id = ANY($1) \
                           AND set_id NOT IN (SELECT DISTINCT set_id FROM authz_grant)",
                        [chunk.to_vec().into()],
                    ))
                    .await
                    .map_err(db_err)?;
                }
            } else {
                authz_member::Entity::delete_many()
                    .filter(authz_member::Column::SetId.is_in(delta.sets.iter().cloned()))
                    .filter(
                        authz_member::Column::SetId.not_in_subquery(
                            Query::select()
                                .distinct()
                                .column(authz_grant::Column::SetId)
                                .from(authz_grant::Entity)
                                .to_owned(),
                        ),
                    )
                    .exec(&txn)
                    .await
                    .map_err(db_err)?;
            }
        }
        let clock = PendingClock::start(&cost);
        if following {
            let t = tokio::time::Instant::now();
            let back = put_back_supported(&txn, &plan, &left_out, &held_out).await;
            cost.put_back_time += t.elapsed();
            cost.revoke_time += t.elapsed();
            let (sent, rounds) = back?;
            cost.statements += sent;
            cost.put_back_rounds += rounds;
            cost.revoked_again = keep.len();
            cost.cleared = clearable.len();
            self.hold_removals(&txn, &keep, &clearable, &mut cost)
                .await?;
        }
        clock.stop(&mut cost);
        let left_behind = record_fences(&txn, &fences).await?;
        if let Some(r) = revision {
            self.checkpoint(&txn, Some(r)).await?;
        }
        txn.commit().await.map_err(db_err)?;
        self.applied.send_modify(|n| *n += 1);
        self.record(cost, started);
        // fences older than the TTL (a probe seen only on a replay long
        // after it was written) get no row: remove them now, as a rebuild
        // does
        if !left_behind.is_empty() {
            let gone: Vec<Update> = left_behind
                .iter()
                .map(|id| Update::Delete(fence_rel(id)))
                .collect();
            if let Err(e) = authz.write(&gone).await {
                tracing::debug!(error = %e, "materializer: removing old fences");
            }
        }
        Ok(Outcome::Applied)
    }

    /// Apply one batch of changes from the stream, on top of `from` (the
    /// revision the stream has applied up to).
    async fn apply(
        &self,
        db: &DatabaseConnection,
        authz: &Authz,
        updates: &[Update],
        from: &str,
        through: String,
    ) -> Result<Outcome, Error> {
        let plan = self.plan()?;
        let mut resources = BTreeSet::new();
        let mut changed = BTreeSet::new();
        let mut fences = Vec::new();
        for u in updates {
            let r = u.rel();
            if r.resource.ty == FENCE_TYPE {
                if matches!(u, Update::Touch(_)) {
                    fences.push(r.resource.id.clone());
                }
                continue;
            }
            if plan.targets.contains_key(&r.resource.ty) {
                resources.insert((r.resource.ty.clone(), r.resource.id.clone()));
            }
            changed.insert((r.resource.ty.clone(), r.relation.clone()));
        }
        let kinds = plan.kinds_touched_by(&changed);
        let work = Work {
            resources,
            kinds,
            sets: BTreeSet::new(),
            consistency: Consistency::AtExact(through.clone()),
            revision: Some(through),
            expect: Some(from.to_string()),
            clearing: Clearing::Fenced(fences.iter().cloned().collect()),
            fences,
        };
        self.recompute(db, authz, work).await
    }

    /// Every [`MaterializerSlice::fence_scan`]: delete the fence
    /// relationships SpiceDB still has that were written more than the
    /// fence TTL ago. The rows' expiry below removes the relationships of
    /// the fences a batch recorded; this finds the ones no batch ever saw
    /// (a probe written while the stream was dead whose deletion by the
    /// next probe failed, a probe or waiter's fence left by a process that
    /// stopped), which only a rebuild found before. Best effort.
    async fn sweep_fence_relationships(&self, authz: &Authz) {
        let now = tokio::time::Instant::now();
        {
            let mut at = self.fence_scanned.lock().unwrap_or_else(|e| e.into_inner());
            if at.is_some_and(|t| now.duration_since(t) < self.fence_scan) {
                return;
            }
            *at = Some(now);
        }
        let rels = match authz
            .read(
                &Filter::resource_type(FENCE_TYPE),
                Consistency::MinimizeLatency,
            )
            .await
        {
            Ok((rels, _)) => rels,
            Err(e) => {
                tracing::debug!(error = %e, "materializer: reading fences to sweep");
                return;
            }
        };
        let cutoff = now_secs() - FENCE_TTL;
        let old: Vec<Update> = rels
            .into_iter()
            .filter(|r| fence_written(&r.resource.id).is_some_and(|t| t < cutoff))
            .map(Update::Delete)
            .collect();
        if old.is_empty() {
            return;
        }
        tracing::info!(
            fences = old.len(),
            "materializer: removing fence relationships no batch saw"
        );
        for chunk in old.chunks(500) {
            if let Err(e) = authz.write(chunk).await {
                tracing::debug!(error = %e, "materializer: removing old fence relationships");
                return;
            }
        }
    }

    /// Recompute what is still provisional after the TTL, and drop old
    /// fence rows and the old fence relationships no row tracks
    /// ([`MaterializerSlice::fence_scan`]).
    async fn sweep(&self, db: &DatabaseConnection, authz: &Authz) -> Result<(), Error> {
        self.sweep_fence_relationships(authz).await;
        let old: Vec<String> = authz_fence::Entity::find()
            .select_only()
            .column(authz_fence::Column::Id)
            .filter(authz_fence::Column::SeenAt.lt(now_secs() - FENCE_TTL))
            .into_tuple()
            .all(db)
            .await
            .map_err(db_err)?;
        if !old.is_empty() {
            authz_fence::Entity::delete_many()
                .filter(authz_fence::Column::Id.is_in(old.clone()))
                .exec(db)
                .await
                .map_err(db_err)?;
            // their relationships too (a copy's, a waiter's left behind):
            // best effort, a later rebuild removes what is left
            for chunk in old.chunks(500) {
                let gone: Vec<Update> = chunk
                    .iter()
                    .map(|id| Update::Delete(fence_rel(id)))
                    .collect();
                if let Err(e) = authz.write(&gone).await {
                    tracing::debug!(error = %e, "materializer: removing old fences");
                    break;
                }
            }
        }
        if !self.row_copies().is_empty() {
            crate::copy::repair_queue_functions(db)
                .await
                .map_err(db_err)?;
            self.fence_marked(db, authz).await?;
        }
        // rule sets no running process has refreshed for a day (another
        // schema's, from before a deploy)
        let mine = self
            .rules_digest
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(mine) = mine {
            drop_stale_rule_sets(db, &mine, None)
                .await
                .map_err(db_err)?;
        }
        let expect = authz_checkpoint::Entity::find_by_id(1)
            .one(db)
            .await
            .map_err(db_err)?
            .and_then(|c| c.revision);
        let cutoff = now_secs() - self.provisional_ttl.as_secs() as i64;
        let grants: Vec<(String, String)> = authz_grant::Entity::find()
            .select_only()
            .column(authz_grant::Column::ResourceType)
            .column(authz_grant::Column::ResourceId)
            .filter(authz_grant::Column::ProvisionalAt.lt(cutoff))
            .distinct()
            .into_tuple()
            .all(db)
            .await
            .map_err(db_err)?;
        let sets: Vec<String> = authz_member::Entity::find()
            .select_only()
            .column(authz_member::Column::SetId)
            .filter(authz_member::Column::ProvisionalAt.lt(cutoff))
            .distinct()
            .into_tuple()
            .all(db)
            .await
            .map_err(db_err)?;
        // pending removals are checked by every recompute, this one too
        let pending =
            !self.row_copies().is_empty() && pending_exists(db, &self.copy_pending_seen).await?;
        if grants.is_empty() && sets.is_empty() && !pending {
            return Ok(());
        }
        let work = Work {
            resources: grants.into_iter().collect(),
            kinds: vec![],
            sets: sets.into_iter().collect(),
            consistency: Consistency::Full,
            revision: None,
            expect,
            fences: vec![],
            clearing: Clearing::Fenced(BTreeSet::new()),
        };
        // a stale sweep is tried again on the next tick
        self.recompute(db, authz, work).await.map(|_| ())
    }

    /// Give a fence to the marked pending removals that have none the
    /// materializer can still see: marked by a sync without a materializer
    /// (or by an older version), or whose fence was never recorded within
    /// [`FENCE_TTL`] (applied while too old, or its row expired). The fence
    /// is written now, after the sync that marked them, so the batch that
    /// applies it includes that sync.
    async fn fence_marked(&self, db: &DatabaseConnection, authz: &Authz) -> Result<(), Error> {
        if db.get_database_backend() != sea_orm::DbBackend::Postgres
            || !pending_exists(db, &self.copy_pending_seen).await?
        {
            return Ok(());
        }
        let rows = db
            .query_all_raw(sea_orm::Statement::from_sql_and_values(
                sea_orm::DbBackend::Postgres,
                "SELECT id FROM authz_copy_pending p WHERE applied_at IS NOT NULL AND ( \
                   applied_fence IS NULL OR ( \
                     NOT EXISTS (SELECT 1 FROM authz_fence f WHERE f.id = p.applied_fence) \
                     AND (applied_fence !~ '^[0-9]+-' \
                          OR split_part(applied_fence, '-', 1)::bigint < $1)))",
                [(now_secs() - FENCE_TTL).into()],
            ))
            .await
            .map_err(db_err)?;
        let ids: Vec<i64> = rows
            .iter()
            .map(|r| r.try_get::<i64>("", "id").map_err(db_err))
            .collect::<Result<_, _>>()?;
        if ids.is_empty() {
            return Ok(());
        }
        let fence = new_fence_id();
        authz
            .write(&[Update::Touch(fence_rel(&fence))])
            .await
            .map_err(Error::handler)?;
        db.execute_raw(sea_orm::Statement::from_sql_and_values(
            sea_orm::DbBackend::Postgres,
            "UPDATE authz_copy_pending SET applied_fence = $2 WHERE id = ANY($1)",
            [ids.into(), fence.into()],
        ))
        .await
        .map_err(db_err)?;
        Ok(())
    }

    async fn checkpoint<C: ConnectionTrait>(
        &self,
        db: &C,
        revision: Option<String>,
    ) -> Result<(), Error> {
        authz_checkpoint::Entity::update_many()
            .col_expr(
                authz_checkpoint::Column::Revision,
                sea_orm::sea_query::Expr::value(revision),
            )
            .col_expr(
                authz_checkpoint::Column::HeartbeatAt,
                sea_orm::sea_query::Expr::value(now_secs()),
            )
            .filter(authz_checkpoint::Column::Id.eq(1))
            .exec(db)
            .await
            .map_err(db_err)?;
        Ok(())
    }

    /// Take or renew the lease. Returns the revision to resume from (outer
    /// `None`: another instance holds the lease).
    async fn lead(&self, db: &DatabaseConnection) -> Result<Option<Option<String>>, Error> {
        let now = now_secs();
        // this process's rule set stays in force while it runs
        let mine = self
            .rules_digest
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(mine) = mine {
            db.execute_raw(sea_orm::Statement::from_sql_and_values(
                sea_orm::DbBackend::Postgres,
                "UPDATE authz_revoke_rule_sets SET seen_at = now() \
                 WHERE digest = $1 AND seen_at < now() - interval '1 hour'",
                [mine.into()],
            ))
            .await
            .map_err(db_err)?;
        }
        let txn = db.begin().await.map_err(db_err)?;
        // locked: two instances must not both take an expired lease
        let mut q = authz_checkpoint::Entity::find_by_id(1);
        if txn.get_database_backend() == sea_orm::DbBackend::Postgres {
            q = q.lock_exclusive();
        }
        let row = q.one(&txn).await.map_err(db_err)?;
        let out = match row {
            None => {
                authz_checkpoint::Entity::insert(authz_checkpoint::ActiveModel {
                    id: Set(1),
                    revision: Set(None),
                    owner: Set(Some(self.instance.clone())),
                    heartbeat_at: Set(now),
                })
                .exec_without_returning(&txn)
                .await
                .map_err(db_err)?;
                Some(None)
            }
            Some(r) => {
                let mine = r.owner.as_deref() == Some(self.instance.as_str());
                let expired = r.heartbeat_at < now - self.lease.as_secs() as i64;
                if mine || expired || r.owner.is_none() {
                    authz_checkpoint::Entity::update_many()
                        .col_expr(
                            authz_checkpoint::Column::Owner,
                            sea_orm::sea_query::Expr::value(Some(self.instance.clone())),
                        )
                        .col_expr(
                            authz_checkpoint::Column::HeartbeatAt,
                            sea_orm::sea_query::Expr::value(now),
                        )
                        .filter(authz_checkpoint::Column::Id.eq(1))
                        .exec(&txn)
                        .await
                        .map_err(db_err)?;
                    Some(r.revision)
                } else {
                    None
                }
            }
        };
        txn.commit().await.map_err(db_err)?;
        Ok(out)
    }

    /// Lead, catch up, follow the stream; on losing the lease or an error,
    /// start over.
    ///
    /// The stream is read by a task of its own ([`Feed`]) into a bounded
    /// channel: a batch that waits behind a long transaction (a 10,000-row
    /// delete holds the checkpoint's lock) never stops it being read. Any
    /// loss (an error, an end, a stall, the consumer too far behind)
    /// restarts it from the last revision applied, after a backoff that
    /// grows while losses repeat; the stream from there replays what was
    /// missed. Messages already read are merged into one batch (a batch
    /// reads SpiceDB at the newest revision, which covers the others).
    async fn run(
        self: Arc<Self>,
        db: DatabaseConnection,
        mut authz: Authz,
        mut stop: oneshot::Receiver<()>,
    ) {
        let plan = match self.plan() {
            Ok(p) => p,
            Err(_) => return,
        };
        let renew = self.lease / 3;
        let mut backoff = Duration::ZERO;
        loop {
            if !backoff.is_zero() {
                tokio::select! {
                    _ = &mut stop => return,
                    _ = tokio::time::sleep(backoff) => {}
                }
            }
            let led = tokio::select! {
                _ = &mut stop => return,
                r = self.lead(&db) => r,
            };
            let revision = match led {
                Ok(Some(r)) => r,
                Ok(None) => {
                    tokio::select! {
                        _ = &mut stop => return,
                        _ = tokio::time::sleep(renew) => continue,
                    }
                }
                Err(e) => {
                    tracing::warn!(error = %e, "materializer: lease");
                    tokio::select! {
                        _ = &mut stop => return,
                        _ = tokio::time::sleep(Duration::from_secs(1)) => continue,
                    }
                }
            };
            let from = match revision {
                Some(r) => r,
                None => {
                    if let Err(e) = self.rebuild(&db, &authz).await {
                        tracing::warn!(error = %e, "materializer: rebuild");
                        tokio::select! {
                            _ = &mut stop => return,
                            _ = tokio::time::sleep(Duration::from_secs(1)) => continue,
                        }
                    }
                    match self.lead(&db).await {
                        Ok(Some(Some(r))) => r,
                        _ => continue,
                    }
                }
            };
            let mut cursor = from.clone();
            // opened by the feed's reader, which times it (a quiet SpiceDB
            // answers nothing, headers included, until the next change):
            // the lease, the sweep and the probe never wait for it
            let mut feed = Feed::spawn(
                authz.watch_stream(&plan.types, Some(from)),
                self.feed_options(&authz),
            );
            let mut ticker = tokio::time::interval(renew);
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = &mut stop => return,
                    _ = ticker.tick() => {
                        if !matches!(self.lead(&db).await, Ok(Some(_))) {
                            break;
                        }
                        if let Err(e) = self.sweep(&db, &authz).await {
                            tracing::warn!(error = %e, "materializer: sweep");
                        }
                    }
                    item = feed.next() => match item {
                        Ok(first) => {
                            // the stream is alive: a later loss starts
                            // the backoff over
                            backoff = Duration::ZERO;
                            let Some((updates, through)) = merge(first, &mut feed) else {
                                continue;
                            };
                            match self.apply(&db, &authz, &updates, &cursor, through.clone()).await {
                                Ok(Outcome::Applied) => cursor = through,
                                // a rebuild (or another instance) moved the
                                // checkpoint: follow on from there
                                Ok(Outcome::Stale) => {
                                    tracing::info!("materializer: the checkpoint moved; restarting the stream from it");
                                    break;
                                }
                                Err(e) => {
                                    tracing::warn!(error = %e, "materializer: apply");
                                    backoff = next_backoff(backoff);
                                    break;
                                }
                            }
                        }
                        Err(loss) => {
                            self.stream_lost(&db, &mut authz, loss, &mut backoff).await;
                            break;
                        }
                    }
                }
            }
        }
    }

    /// How the change stream is read: a probe (a fence relationship, which
    /// comes back through the stream) after half the liveness bound of
    /// silence, a stall after the other half.
    fn feed_options(&self, authz: &Authz) -> FeedOptions {
        let half = (self.watch_liveness / 2).max(Duration::from_millis(100));
        let authz = authz.clone();
        let last = self.last_probe.clone();
        let probe: Probe = Arc::new(move || {
            let authz = authz.clone();
            let last = last.clone();
            Box::pin(async move {
                // one probe relationship at a time: the new one replaces
                // the last (across restarts too)
                let id = new_fence_id();
                let mut w = vec![Update::Touch(fence_rel(&id))];
                let prev = last
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .replace(id.clone());
                if let Some(p) = prev {
                    w.push(Update::Delete(fence_rel(&p)));
                }
                authz.write(&w).await.map(|_| ())
            })
        });
        FeedOptions {
            capacity: self.watch_capacity,
            probe_after: half,
            stall: half,
            probe: Some(probe),
            stats: self.watch_stats.clone(),
        }
    }

    /// The stream was lost: say why (warn), count it, and back off. A
    /// stream that stalled (or would not open) goes on over a connection of
    /// its own, and the materializer's reads and probes with it. A cursor
    /// SpiceDB no longer has (garbage collected) rebuilds.
    async fn stream_lost(
        &self,
        db: &DatabaseConnection,
        authz: &mut Authz,
        loss: WatchLoss,
        backoff: &mut Duration,
    ) {
        *backoff = next_backoff(*backoff);
        tracing::warn!(cause = %loss, kind = loss.kind(), retry_in = ?*backoff,
            "materializer: change stream lost; restarting it from the checkpoint");
        self.watch_stats
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .lost(&loss);
        // a stalled stream's connection (or one a stream would not open
        // on) may be hung without closing: never wait for keepalive to drop
        // it (a failed one's channel reconnects by itself)
        let hung = match &loss {
            WatchLoss::Stalled(_) => true,
            WatchLoss::Error(e) => e.code == Some(tonic::Code::DeadlineExceeded),
            _ => false,
        };
        if hung {
            match authz.reconnect() {
                Ok(a) => *authz = a,
                Err(e) => tracing::warn!(error = %e, "materializer: reconnect"),
            }
        }
        if let WatchLoss::Error(e) = &loss {
            if matches!(
                e.code,
                Some(
                    tonic::Code::FailedPrecondition
                        | tonic::Code::InvalidArgument
                        | tonic::Code::OutOfRange
                )
            ) {
                if let Err(e) = self.checkpoint(db, None).await {
                    tracing::warn!(error = %e, "materializer: reset checkpoint");
                }
            }
        }
    }

    /// Write the rows `updates` imply in the caller's transaction, ahead of
    /// SpiceDB (see the [module docs](self)). A touch adds grants (and, for
    /// a user put in a set, that membership); a delete removes them and
    /// takes the user out of every set the changed one feeds. Deletes apply
    /// before touches, so the batch's end state is what is visible.
    pub async fn provisional<C: ConnectionTrait>(
        &self,
        db: &C,
        updates: &[Update],
    ) -> Result<(), Error> {
        self.write_provisional(db, updates).await.map(|_| ())
    }

    /// [`MaterializerSlice::provisional`], set-based on Postgres (a few
    /// statements for any number of updates); returns how many statements
    /// it ran.
    async fn write_provisional<C: ConnectionTrait>(
        &self,
        db: &C,
        updates: &[Update],
    ) -> Result<usize, Error> {
        let plan = self.plan()?;
        let now = now_secs();
        let pg = db.get_database_backend() == sea_orm::DbBackend::Postgres;
        let ut = plan.user_type.as_str();
        let user_of = |r: &Rel| {
            (r.subject.object.ty == ut && r.subject.relation.is_none())
                .then(|| r.subject.object.id.clone())
        };
        let grants_of = |r: &Rel| -> Vec<(String, String, String, String)> {
            plan.grants(&r.resource.ty, std::slice::from_ref(r))
                .into_iter()
                .map(|(p, set)| (r.resource.ty.clone(), r.resource.id.clone(), p, set))
                .collect()
        };
        let mut n = 0;
        // removals first: they may over-revoke, and an addition in the same
        // batch must survive them
        let dels: Vec<&Rel> = updates
            .iter()
            .filter(|u| matches!(u, Update::Delete(_)))
            .map(Update::rel)
            .collect();
        let adds: Vec<&Rel> = updates
            .iter()
            .filter(|u| matches!(u, Update::Touch(_)))
            .map(Update::rel)
            .collect();
        if !dels.is_empty() {
            let grants: Vec<_> = dels.iter().flat_map(|r| grants_of(r)).collect();
            n += delete_grants(db, &grants).await?;
            let users: Vec<(&Rel, String)> = dels
                .iter()
                .filter_map(|r| user_of(r).map(|u| (*r, u)))
                .collect();
            // precisely: the sets that derive from each (Postgres, with the
            // rules written); the rest coarsely
            let coarse: Vec<(&Rel, String)> = if pg && !users.is_empty() {
                n += 1;
                let missing = set_fn(db, "parton_authz_revoke_set", &users, ut, None).await?;
                missing
                    .into_iter()
                    .filter_map(|i| users.get(i.checked_sub(1)?).cloned())
                    .collect()
            } else {
                users
            };
            // an object's relationship (a client, a location): every user
            // it reached leaves what derives from it (Postgres, with the
            // rules written); its grants on the object went above
            if pg {
                for r in dels
                    .iter()
                    .filter(|r| r.subject.relation.is_none() && r.subject.object.ty != ut)
                {
                    n += 1;
                    db.execute_raw(sea_orm::Statement::from_sql_and_values(
                        sea_orm::DbBackend::Postgres,
                        "SELECT parton_authz_revoke_object($1, $2, $3, $4, $5)",
                        [
                            r.resource.ty.clone().into(),
                            r.resource.id.clone().into(),
                            r.relation.clone().into(),
                            r.subject.object.ty.clone().into(),
                            r.subject.object.id.clone().into(),
                        ],
                    ))
                    .await
                    .map_err(db_err)?;
                }
            }
            for (r, user) in coarse {
                let set = format!("{}:{}#{}", r.resource.ty, r.resource.id, r.relation);
                let changed = BTreeSet::from([(r.resource.ty.clone(), r.relation.clone())]);
                let mut any = authz_member::Column::SetId.eq(set.as_str());
                for (y, k) in plan.kinds_touched_by(&changed) {
                    any = any.or(authz_member::Column::SetId.like(format!("{y}:%#{k}")));
                }
                n += 1;
                authz_member::Entity::delete_many()
                    .filter(authz_member::Column::UserId.eq(user.as_str()))
                    .filter(any)
                    .exec(db)
                    .await
                    .map_err(db_err)?;
            }
        }
        if !adds.is_empty() {
            let grants: Vec<_> = adds.iter().flat_map(|r| grants_of(r)).collect();
            n += grants.len().div_ceil(500);
            insert_grants(db, &grants, Some(now)).await?;
            let users: Vec<(&Rel, String)> = adds
                .iter()
                .filter_map(|r| user_of(r).map(|u| (*r, u)))
                .collect();
            let mut members = BTreeSet::new();
            for (r, user) in &users {
                members.insert((format!("{ut}:{user}"), user.clone()));
                members.insert((
                    format!("{}:{}#{}", r.resource.ty, r.resource.id, r.relation),
                    user.clone(),
                ));
            }
            let members: Vec<(String, String)> = members.into_iter().collect();
            n += members.len().div_ceil(500);
            insert_members(db, &members, Some(now)).await?;
            // and every set granted through them (Postgres)
            if pg && !users.is_empty() {
                n += 1;
                set_fn(db, "parton_authz_add_set", &users, ut, Some(now)).await?;
            }
        }
        Ok(n)
    }

    /// [`MaterializerSlice::provisional`] from inside a request's
    /// transaction (Postgres), which runs as the request role (`SET LOCAL
    /// ROLE parton_app`, which may not write the materialized tables): the
    /// rows are written as the session's own role (the owner, who keeps
    /// them), then the request role is put back, all in `db`, so they
    /// commit or roll back with the request's own rows. For a writer that
    /// queues its SpiceDB change in its transaction and applies it after
    /// the commit: its removals fail closed at once (and its additions are
    /// visible at once) without waiting for the apply.
    pub async fn provisional_in_request<C: ConnectionTrait>(
        &self,
        db: &C,
        updates: &[Update],
    ) -> Result<(), Error> {
        if updates.is_empty() {
            return Ok(());
        }
        let role = db
            .query_one_raw(sea_orm::Statement::from_string(
                sea_orm::DbBackend::Postgres,
                "SELECT current_user::text AS r",
            ))
            .await
            .map_err(db_err)?
            .and_then(|r| r.try_get::<String>("", "r").ok())
            .ok_or_else(|| Error::msg("materializer: no current role"))?;
        db.execute_unprepared("SET LOCAL ROLE NONE")
            .await
            .map_err(db_err)?;
        let out = self.provisional(db, updates).await;
        let back = format!("SET LOCAL ROLE \"{}\"", role.replace('"', "\"\""));
        let restored = db.execute_unprepared(&back).await.map_err(db_err);
        out?;
        restored.map(|_| ())
    }

    #[on(DB_SCHEMA)]
    async fn schema(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
        Ok(b.register(authz_member::Entity)
            .register(authz_grant::Entity)
            .register(authz_checkpoint::Entity)
            .register(authz_fence::Entity)
            .register(authz_role_token::Entity))
    }

    /// The fence type [`MaterializerSlice::wait_materialized`] writes.
    #[on(SPICEDB_SCHEMA)]
    async fn spicedb_schema(self: Arc<Self>, s: AuthzSchema) -> Result<AuthzSchema, Error> {
        Ok(s.definition(Definition::new(FENCE_TYPE).relation(FENCE_RELATION, &[FENCE_TYPE])))
    }

    #[on(events::READY)]
    async fn ready(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let spicedb = loaf
            .get::<SpiceDbSlice>()
            .ok_or_else(|| Error::missing(crate::slice::NAME))?;
        let schema = spicedb.schema()?;
        let plan = Arc::new(Plan::new(&schema, &self.targets, &self.user_type)?);
        let db = SeaOrmSlice::from_loaf(&loaf)?;
        if db.get_database_backend() == sea_orm::DbBackend::Postgres {
            // the version triggers and functions: skipped when current (no
            // lock on `authz_grant` / `authz_member`), else under a lock
            // timeout (requests write those tables); security DDL (the
            // put-back): a start that cannot apply it fails (see
            // `parton_sea_orm::ddl`)
            version_ddl().ensure_at_start(&db).await.map_err(db_err)?;
            // the copy tables and functions (unless a newer version's are
            // installed), under the same policy (security DDL)
            crate::copy::ensure_queue_ddl(&db).await.map_err(db_err)?;
            // the rules they revoke a removal by (once per rule set), one
            // instance at a time
            let txn = db.begin().await.map_err(db_err)?;
            txn.execute_unprepared("SELECT pg_advisory_xact_lock(hashtext('parton.authz.ddl'))")
                .await
                .map_err(db_err)?;
            let rules = Self::rules_for(&plan, &schema);
            let digest = Self::rules_digest(&self.user_type, &rules);
            self.write_rules(&txn, &digest, &rules).await?;
            txn.commit().await.map_err(db_err)?;
            *self.rules_digest.lock().unwrap_or_else(|e| e.into_inner()) = Some(digest);
        }
        // ready once the rules are there: provisional rows use them
        *self.plan.lock().unwrap_or_else(|e| e.into_inner()) = Some(plan.clone());
        let authz = spicedb.authz()?;
        let (tx, rx) = oneshot::channel();
        *self.stop.lock().unwrap_or_else(|e| e.into_inner()) = Some(tx);
        let task = tokio::spawn(self.clone().run(db, authz, rx));
        *self.task.lock().unwrap_or_else(|e| e.into_inner()) = Some(task);
        Ok(())
    }

    /// Stops following the stream (before the database closes: this slice
    /// depends on it, so its `SHUTDOWN` runs first).
    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>) -> Result<(), Error> {
        let stop = self.stop.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(s) = stop {
            let _ = s.send(());
        }
        let task = self.task.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(t) = task {
            let _ = tokio::time::timeout(Duration::from_secs(10), t).await;
        }
        Ok(())
    }
}

impl Default for MaterializerSlice {
    fn default() -> Self {
        Self::new()
    }
}

/// Postgres DDL (run on `READY`): the member indexes, and `authz_version`, a
/// sequence moved at the commit of every transaction that writes
/// `authz_grant` or `authz_member` (the materializer's batches and
/// provisional rows alike), so caches of what RLS lets a caller see can key
/// on it ([`authz_version`]) in every process. The bump is a security
/// definer: a request's transaction that wrote provisional rows
/// ([`MaterializerSlice::provisional_in_request`]) commits as the request
/// role, which need not have the sequence. Run as [`version_ddl`], a part
/// each, so a changed function takes no table lock: the constraint
/// triggers (which `CREATE OR REPLACE TRIGGER` cannot replace: dropped and
/// created, `ACCESS EXCLUSIVE`) run only when they themselves changed.
const VERSION_INDEXES: &str =
    "CREATE INDEX IF NOT EXISTS authz_member_user ON authz_member (user_id);
CREATE INDEX IF NOT EXISTS authz_grant_set ON authz_grant (set_id);";

const VERSION_BUMP: &str = "CREATE SEQUENCE IF NOT EXISTS authz_version;
CREATE OR REPLACE FUNCTION authz_version_bump() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER
  SET search_path = pg_catalog, public AS $$ BEGIN PERFORM nextval('authz_version'); RETURN NULL; END $$;
REVOKE ALL ON FUNCTION authz_version_bump() FROM PUBLIC;";

const VERSION_GRANT_TRIGGER: &str = "DROP TRIGGER IF EXISTS authz_grant_version ON authz_grant;
CREATE CONSTRAINT TRIGGER authz_grant_version AFTER INSERT OR UPDATE OR DELETE ON authz_grant
  DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION authz_version_bump();";

const VERSION_MEMBER_TRIGGER: &str = "DROP TRIGGER IF EXISTS authz_member_version ON authz_member;
CREATE CONSTRAINT TRIGGER authz_member_version AFTER INSERT OR UPDATE OR DELETE ON authz_member
  DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION authz_version_bump();";

const PUT_BACK: &str = "CREATE OR REPLACE FUNCTION parton_authz_put_back(ss text[], us text[], ts text[], os text[], ps text[],
  skips text[], ut text) RETURNS int
LANGUAGE plpgsql SET search_path = pg_catalog, public, pg_temp AS $f$
DECLARE n int; loops int := 0;
BEGIN
  DROP TABLE IF EXISTS pg_temp.parton_pb_in;
  -- the memberships left out that a grant references and that are not
  -- written yet (neither changes below: grants are only read, and a row
  -- once written stays)
  CREATE TEMP TABLE parton_pb_in ON COMMIT DROP AS
    SELECT DISTINCT x.s, x.u, x.t, x.o, x.p, ut || ':' || x.u AS uset,
      string_to_array(x.skip, E'\n') AS skip
    FROM unnest(ss, us, ts, os, ps, skips) AS x(s, u, t, o, p, skip)
    WHERE EXISTS (SELECT 1 FROM public.authz_grant r WHERE r.set_id = x.s)
      AND NOT EXISTS (SELECT 1 FROM public.authz_member m WHERE m.set_id = x.s AND m.user_id = x.u);
  CREATE INDEX ON pg_temp.parton_pb_in (u);
  CREATE INDEX ON pg_temp.parton_pb_in (t, o, p);
  ANALYZE pg_temp.parton_pb_in;
  -- to a fixpoint: a membership written can support another
  LOOP
    loops := loops + 1;
    INSERT INTO public.authz_member (set_id, user_id, provisional_at)
      SELECT k.s, k.u, NULL FROM (
        -- granted to everyone
        SELECT x.s, x.u FROM pg_temp.parton_pb_in x
          JOIN public.authz_grant g ON g.resource_type = x.t AND g.resource_id = x.o
            AND g.permission = x.p AND g.set_id = '*'
        -- to the user directly, unless the revoke deletes that grant
        UNION SELECT x.s, x.u FROM pg_temp.parton_pb_in x
          JOIN public.authz_grant g ON g.resource_type = x.t AND g.resource_id = x.o
            AND g.permission = x.p AND g.set_id = x.uset
          WHERE NOT (x.uset = ANY (x.skip))
        -- through a set the user is in, other than those the revoke deletes
        UNION SELECT x.s, x.u FROM pg_temp.parton_pb_in x
          JOIN public.authz_member m ON m.user_id = x.u
          JOIN public.authz_grant g ON g.resource_type = x.t AND g.resource_id = x.o
            AND g.permission = x.p AND g.set_id = m.set_id
          WHERE NOT (m.set_id = ANY (x.skip))
      ) k
      ON CONFLICT (set_id, user_id) DO NOTHING;
    GET DIAGNOSTICS n = ROW_COUNT;
    EXIT WHEN n = 0;
    DELETE FROM pg_temp.parton_pb_in x USING public.authz_member m
      WHERE m.set_id = x.s AND m.user_id = x.u;
  END LOOP;
  RETURN loops;
END
$f$;
REVOKE ALL ON FUNCTION parton_authz_put_back(text[], text[], text[], text[], text[], text[], text) FROM PUBLIC;";

/// The version DDL ([`VERSION_INDEXES`] and the rest) as startup DDL, a
/// part each: skipped when its indexes, triggers and functions carry their
/// markers (a start where nothing changed takes no lock on `authz_grant` /
/// `authz_member`), else run under a lock timeout.
pub fn version_ddl() -> StartupDdl {
    StartupDdl::new(
        "authz.version",
        VERSION_INDEXES,
        vec![
            DdlObject::index("authz_member_user"),
            DdlObject::index("authz_grant_set"),
        ],
    )
    .then(
        VERSION_BUMP,
        vec![DdlObject::function("authz_version_bump()")],
    )
    .then(
        VERSION_GRANT_TRIGGER,
        vec![DdlObject::trigger("authz_grant", "authz_grant_version")],
    )
    .then(
        VERSION_MEMBER_TRIGGER,
        vec![DdlObject::trigger("authz_member", "authz_member_version")],
    )
    .then(
        PUT_BACK,
        vec![DdlObject::function(
            "parton_authz_put_back(text[], text[], text[], text[], text[], text[], text)",
        )],
    )
}

/// The materialized tables' version: it moves when a transaction that
/// changed `authz_grant` or `authz_member` commits (in any process). `None`
/// when there is no such sequence (no materializer, or not Postgres). A page
/// cached under one version is stale under another.
pub async fn authz_version<C: ConnectionTrait>(db: &C) -> Option<i64> {
    if db.get_database_backend() != sea_orm::DbBackend::Postgres {
        return None;
    }
    let row = db
        .query_one_raw(sea_orm::Statement::from_string(
            sea_orm::DbBackend::Postgres,
            "SELECT CASE WHEN is_called THEN last_value ELSE 0 END AS v FROM authz_version",
        ))
        .await
        .ok()??;
    row.try_get::<i64>("", "v").ok()
}

/// Insert grants; a confirmed insert (`provisional_at: None`) confirms an
/// existing provisional row, a provisional one leaves existing rows alone.
async fn insert_grants<C: ConnectionTrait>(
    db: &C,
    grants: &[(String, String, String, String)],
    provisional_at: Option<i64>,
) -> Result<(), Error> {
    for chunk in grants.chunks(500) {
        let rows = chunk.iter().map(|(t, i, p, s)| authz_grant::ActiveModel {
            resource_type: Set(t.clone()),
            resource_id: Set(i.clone()),
            permission: Set(p.clone()),
            set_id: Set(s.clone()),
            provisional_at: Set(provisional_at),
        });
        let mut conflict = OnConflict::columns([
            authz_grant::Column::ResourceType,
            authz_grant::Column::ResourceId,
            authz_grant::Column::Permission,
            authz_grant::Column::SetId,
        ]);
        if provisional_at.is_none() {
            conflict.update_column(authz_grant::Column::ProvisionalAt);
        } else {
            conflict.do_nothing();
        }
        authz_grant::Entity::insert_many(rows)
            .on_conflict(conflict)
            .exec_without_returning(db)
            .await
            .map_err(db_err)?;
    }
    Ok(())
}

/// The memberships a batch leaves out for the held removals in `keep` (of
/// users): for each, its object's own set (`type:id#relation`, which the
/// revoke always takes) and the sets of the permissions the relation feeds
/// on the object ([`Plan::seed_perms`], which it takes unless another grant
/// still gives them: [`put_back_supported`]), each with the grant sets the
/// revoke deletes for it (the user's own set where the relation grants the
/// permission directly, `user:<id>#<name>` for its arrows): no support.
fn held_memberships(
    plan: &Plan,
    keep: &[PendingRemoval],
) -> BTreeMap<(String, String), BTreeSet<String>> {
    let mut out: BTreeMap<(String, String), BTreeSet<String>> = BTreeMap::new();
    for p in keep {
        let r = &p.rel;
        if r.subject.object.ty != plan.user_type || r.subject.relation.is_some() {
            continue;
        }
        let user = &r.subject.object.id;
        let (ty, id) = (&r.resource.ty, &r.resource.id);
        out.entry((format!("{ty}:{id}#{}", r.relation), user.clone()))
            .or_default();
        for perm in plan.seed_perms(ty, &r.relation) {
            let skip = out
                .entry((format!("{ty}:{id}#{perm}"), user.clone()))
                .or_default();
            if let Some(dc) = plan.decomps.get(&(ty.clone(), perm.clone())) {
                if dc.direct.contains(&r.relation) {
                    skip.insert(format!("{}:{user}", plan.user_type));
                }
                for (a, q) in &dc.arrows {
                    if a == &r.relation {
                        skip.insert(format!("{}:{user}#{q}", plan.user_type));
                    }
                }
            }
        }
    }
    out
}

/// Before a batch re-revokes its held removals: write the memberships it
/// left out ([`held_memberships`]) that a grant still gives the user
/// otherwise (to everyone, to the user directly, or through a set the user
/// is in, other than the grants the revoke deletes; to a fixpoint, as the
/// revoke keeps them) and that a grant references, so the revoke sees what
/// it would have seen had they been written and decides the same; returns
/// the statements sent (one call, or none) and the rounds of the
/// function's loop. Set-based: the user's memberships (by user) against
/// the grants' keys, never every grant of a permission.
async fn put_back_supported<C: ConnectionTrait>(
    db: &C,
    plan: &Plan,
    left_out: &[(String, String)],
    held_out: &BTreeMap<(String, String), BTreeSet<String>>,
) -> Result<(usize, usize), Error> {
    let (mut sets, mut users, mut tys, mut ids, mut perms, mut skips) =
        (vec![], vec![], vec![], vec![], vec![], vec![]);
    for m in left_out {
        let Some((obj, perm)) = plan.parse_set(&m.0) else {
            continue;
        };
        let skip = held_out.get(m).cloned().unwrap_or_default();
        sets.push(m.0.clone());
        users.push(m.1.clone());
        tys.push(obj.ty);
        ids.push(obj.id);
        perms.push(perm);
        skips.push(skip.into_iter().collect::<Vec<_>>().join("\n"));
    }
    if sets.is_empty() {
        return Ok((0, 0));
    }
    // one call: the function loads them into an analyzed temp table and
    // drives each branch from it (the planner has no statistics for
    // parameter arrays, and correlated subqueries over them went quadratic)
    let rounds = db
        .query_one_raw(sea_orm::Statement::from_sql_and_values(
            sea_orm::DbBackend::Postgres,
            "SELECT parton_authz_put_back($1, $2, $3, $4, $5, $6, $7) AS rounds",
            [
                sets.into(),
                users.into(),
                tys.into(),
                ids.into(),
                perms.into(),
                skips.into(),
                plan.user_type.clone().into(),
            ],
        ))
        .await
        .map_err(db_err)?
        .and_then(|r| r.try_get::<i32>("", "rounds").ok())
        .unwrap_or_default();
    Ok((1, usize::try_from(rounds).unwrap_or_default()))
}

async fn insert_members<C: ConnectionTrait>(
    db: &C,
    members: &[(String, String)],
    provisional_at: Option<i64>,
) -> Result<(), Error> {
    for chunk in members.chunks(500) {
        let rows = chunk.iter().map(|(s, u)| authz_member::ActiveModel {
            set_id: Set(s.clone()),
            user_id: Set(u.clone()),
            provisional_at: Set(provisional_at),
        });
        let mut conflict =
            OnConflict::columns([authz_member::Column::SetId, authz_member::Column::UserId]);
        if provisional_at.is_none() {
            conflict.update_column(authz_member::Column::ProvisionalAt);
        } else {
            conflict.do_nothing();
        }
        authz_member::Entity::insert_many(rows)
            .on_conflict(conflict)
            .exec_without_returning(db)
            .await
            .map_err(db_err)?;
    }
    Ok(())
}

/// Whether `public.authz_copy_pending` exists on `db`, memoized once seen.
async fn copy_pending_table_exists<C: ConnectionTrait>(
    db: &C,
    seen: &AtomicBool,
) -> Result<bool, Error> {
    if seen.load(Ordering::Acquire) {
        return Ok(true);
    }
    let exists = db
        .query_one_raw(sea_orm::Statement::from_string(
            sea_orm::DbBackend::Postgres,
            "SELECT to_regclass('public.authz_copy_pending') IS NOT NULL AS e",
        ))
        .await
        .map_err(db_err)?
        .and_then(|r| r.try_get::<bool>("", "e").ok())
        .unwrap_or(false);
    if exists {
        seen.store(true, Ordering::Release);
    }
    Ok(exists)
}

/// Whether a copy's trigger left a removal pending (Postgres).
async fn pending_exists(db: &DatabaseConnection, seen: &AtomicBool) -> Result<bool, Error> {
    if db.get_database_backend() != sea_orm::DbBackend::Postgres {
        return Ok(false);
    }
    if !copy_pending_table_exists(db, seen).await? {
        return Ok(false);
    }
    Ok(db
        .query_one_raw(sea_orm::Statement::from_string(
            sea_orm::DbBackend::Postgres,
            "SELECT EXISTS (SELECT 1 FROM authz_copy_pending) AS e",
        ))
        .await
        .map_err(db_err)?
        .and_then(|r| r.try_get::<bool>("", "e").ok())
        .unwrap_or(false))
}

/// The pending removals a copy's sync marked applied (Postgres).
async fn marked_pending<C: ConnectionTrait>(
    db: &C,
    seen: &AtomicBool,
) -> Result<BTreeSet<i64>, Error> {
    if db.get_database_backend() != sea_orm::DbBackend::Postgres {
        return Ok(BTreeSet::new());
    }
    if !copy_pending_table_exists(db, seen).await? {
        return Ok(BTreeSet::new());
    }
    let rows = db
        .query_all_raw(sea_orm::Statement::from_string(
            sea_orm::DbBackend::Postgres,
            "SELECT id FROM authz_copy_pending WHERE applied_at IS NOT NULL",
        ))
        .await
        .map_err(db_err)?;
    rows.iter()
        .map(|r| r.try_get::<i64>("", "id").map_err(db_err))
        .collect()
}

/// `parton_authz_revoke_set` / `parton_authz_add_set` (copy.rs) for
/// users' relationships, in one call; returns the 1-based positions that
/// had no rules to apply.
async fn set_fn<C: ConnectionTrait>(
    db: &C,
    func: &str,
    rels: &[(&Rel, String)],
    user_type: &str,
    at: Option<i64>,
) -> Result<Vec<usize>, Error> {
    let (mut ts, mut os, mut rs, mut us) = (vec![], vec![], vec![], vec![]);
    for (r, u) in rels {
        ts.push(r.resource.ty.clone());
        os.push(r.resource.id.clone());
        rs.push(r.relation.clone());
        us.push(u.clone());
    }
    let mut values: Vec<sea_orm::Value> =
        vec![ts.into(), os.into(), rs.into(), user_type.into(), us.into()];
    let sql = match at {
        Some(at) => {
            values.push(at.into());
            format!("SELECT {func}($1, $2, $3, $4, $5, $6) AS missing")
        }
        None => format!("SELECT {func}($1, $2, $3, $4, $5) AS missing"),
    };
    let row = db
        .query_one_raw(sea_orm::Statement::from_sql_and_values(
            sea_orm::DbBackend::Postgres,
            sql,
            values,
        ))
        .await
        .map_err(db_err)?;
    let missing: Vec<i32> = row
        .and_then(|r| r.try_get::<Vec<i32>>("", "missing").ok())
        .unwrap_or_default();
    Ok(missing
        .into_iter()
        .filter_map(|i| usize::try_from(i).ok())
        .collect())
}

/// Delete grants (one statement on Postgres); returns how many statements.
async fn delete_grants<C: ConnectionTrait>(
    db: &C,
    grants: &[(String, String, String, String)],
) -> Result<usize, Error> {
    if grants.is_empty() {
        return Ok(0);
    }
    if db.get_database_backend() == sea_orm::DbBackend::Postgres {
        let (mut ts, mut os, mut ps, mut ss) = (vec![], vec![], vec![], vec![]);
        for (t, o, p, s) in grants {
            ts.push(t.clone());
            os.push(o.clone());
            ps.push(p.clone());
            ss.push(s.clone());
        }
        db.execute_raw(sea_orm::Statement::from_sql_and_values(
            sea_orm::DbBackend::Postgres,
            "DELETE FROM authz_grant g USING unnest($1::text[], $2::text[], $3::text[], $4::text[]) \
               AS t(rt, o, p, s) \
             WHERE g.resource_type = t.rt AND g.resource_id = t.o AND g.permission = t.p \
               AND g.set_id = t.s",
            [ts.into(), os.into(), ps.into(), ss.into()],
        ))
        .await
        .map_err(db_err)?;
        return Ok(1);
    }
    for (ty, id, p, s) in grants {
        authz_grant::Entity::delete_many()
            .filter(authz_grant::Column::ResourceType.eq(ty.as_str()))
            .filter(authz_grant::Column::ResourceId.eq(id.as_str()))
            .filter(authz_grant::Column::Permission.eq(p.as_str()))
            .filter(authz_grant::Column::SetId.eq(s.as_str()))
            .exec(db)
            .await
            .map_err(db_err)?;
    }
    Ok(grants.len())
}

/// Messages the change stream may read ahead of the batches; past that the
/// stream is dropped and restarted from what was applied (by default;
/// [`MaterializerSlice::watch_capacity`]).
const WATCH_CAPACITY: usize = 1024;

/// How often the sweep looks for old fence relationships, by default
/// ([`MaterializerSlice::fence_scan`]).
const FENCE_SCAN: Duration = Duration::from_secs(300);

/// When fence `id` (`<unix seconds>-<hex>`) was written; `None` for an id
/// of another form (`parton_revision_probe`).
fn fence_written(id: &str) -> Option<i64> {
    let (t, rest) = id.split_once('-')?;
    (!rest.is_empty()).then_some(())?;
    t.parse().ok()
}

/// Messages merged into one batch, at most, and the updates they may carry.
const MERGE_MESSAGES: usize = 64;
const MERGE_UPDATES: usize = 20_000;

/// `first` and the messages already read after it, as one batch: every
/// update, through the last revision. `None` when none has an update (a
/// checkpoint only).
fn merge(first: crate::client::Changes, feed: &mut Feed) -> Option<(Vec<Update>, String)> {
    let mut updates = first.updates;
    let mut through = first.through;
    let mut n = 1;
    while n < MERGE_MESSAGES && updates.len() < MERGE_UPDATES {
        let Some(more) = feed.try_next() else { break };
        n += 1;
        if !more.updates.is_empty() {
            updates.extend(more.updates);
            through = more.through;
        }
    }
    (!updates.is_empty()).then_some((updates, through))
}

/// The wait before restarting a lost stream: 250 ms, doubling to 15 s.
fn next_backoff(d: Duration) -> Duration {
    if d.is_zero() {
        Duration::from_millis(250)
    } else {
        (d * 2).min(Duration::from_secs(15))
    }
}

/// Lock the checkpoint row for this transaction (Postgres) and return its
/// revision.
async fn lock_checkpoint<C: ConnectionTrait>(txn: &C) -> Result<Option<String>, Error> {
    let mut q = authz_checkpoint::Entity::find_by_id(1);
    if txn.get_database_backend() == sea_orm::DbBackend::Postgres {
        q = q.lock_exclusive();
    }
    Ok(q.one(txn).await.map_err(db_err)?.and_then(|c| c.revision))
}

/// A new fence id: `<written, unix seconds>-<random hex>`.
pub(crate) fn new_fence_id() -> String {
    format!(
        "{}-{:x}",
        now_secs(),
        rand_u64() ^ (std::process::id() as u64)
    )
}

/// `parton_fence:<id>#seen@parton_fence:<id>`.
pub(crate) fn fence_rel(id: &str) -> Rel {
    Rel::new(
        Object::new(FENCE_TYPE, id),
        FENCE_RELATION,
        Subject {
            object: Object::new(FENCE_TYPE, id),
            relation: None,
        },
    )
}

/// Record fences as applied; returns the ids too old to keep (a waiter
/// that never removed its fence), for the caller to delete from SpiceDB.
async fn record_fences<C: ConnectionTrait>(db: &C, ids: &[String]) -> Result<Vec<String>, Error> {
    let now = now_secs();
    let mut old = Vec::new();
    let mut rows = Vec::new();
    for id in ids {
        let written = id
            .split('-')
            .next()
            .and_then(|t| t.parse::<i64>().ok())
            .unwrap_or(now);
        if written < now - FENCE_TTL {
            old.push(id.clone());
        } else {
            rows.push(authz_fence::ActiveModel {
                id: Set(id.clone()),
                seen_at: Set(now),
            });
        }
    }
    if !rows.is_empty() {
        authz_fence::Entity::insert_many(rows)
            .on_conflict(
                OnConflict::column(authz_fence::Column::Id)
                    .do_nothing()
                    .to_owned(),
            )
            .exec_without_returning(db)
            .await
            .map_err(db_err)?;
    }
    Ok(old)
}

/// A random-enough fence id part (no `rand` dependency).
fn rand_u64() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u128(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or_default(),
    );
    h.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `n` updates (`item:<tag>-<i>#viewer@user:<i>`) through revision
    /// `through`.
    fn changes(tag: &str, n: usize, through: &str) -> crate::client::Changes {
        crate::client::Changes {
            updates: (0..n)
                .map(|i| Update::Touch(format!("item:{tag}-{i}#viewer@user:{i}").parse().unwrap()))
                .collect(),
            through: through.into(),
        }
    }

    /// A feed holding `messages`, all read (the stream then ended).
    async fn feed(messages: Vec<crate::client::Changes>) -> Feed {
        let n = messages.len();
        let stream = futures::stream::iter(messages.into_iter().map(Ok));
        let feed = Feed::spawn(
            stream,
            FeedOptions {
                capacity: n.max(1) + 1,
                probe_after: Duration::from_secs(60),
                stall: Duration::from_secs(60),
                probe: None,
                stats: Arc::default(),
            },
        );
        // let the reader take them all
        tokio::time::sleep(Duration::from_millis(50)).await;
        feed
    }

    fn ids(updates: &[Update]) -> Vec<String> {
        updates
            .iter()
            .map(|u| u.rel().resource.id.clone())
            .collect()
    }

    #[tokio::test]
    async fn merged_batches_keep_order_and_the_right_checkpoint() {
        // updates concatenated in order; the checkpoint is the last
        // message with updates, a checkpoint-only message after it is
        // taken but moves nothing
        let mut f = feed(vec![
            changes("b", 2, "r2"),
            changes("c", 0, "r3"),
            changes("d", 1, "r4"),
            changes("e", 0, "r5"),
        ])
        .await;
        let (updates, through) = merge(changes("a", 1, "r1"), &mut f).unwrap();
        assert_eq!(ids(&updates), ["a-0", "b-0", "b-1", "d-0"]);
        assert_eq!(through, "r4");
        assert!(f.try_next().is_none(), "every message read was taken");

        // a first message with no updates: the checkpoint is a later one's
        let mut f = feed(vec![changes("b", 1, "r2"), changes("c", 0, "r3")]).await;
        let (updates, through) = merge(changes("a", 0, "r1"), &mut f).unwrap();
        assert_eq!(
            (ids(&updates), through.as_str()),
            (vec!["b-0".to_string()], "r2")
        );

        // checkpoints only: nothing to apply
        let mut f = feed(vec![changes("b", 0, "r2")]).await;
        assert!(merge(changes("a", 0, "r1"), &mut f).is_none());
        // nothing read ahead: the first alone
        let mut f = feed(vec![]).await;
        let (updates, through) = merge(changes("a", 3, "r1"), &mut f).unwrap();
        assert_eq!((updates.len(), through.as_str()), (3, "r1"));
    }

    #[tokio::test]
    async fn merged_batches_respect_their_caps() {
        // at most MERGE_MESSAGES messages (the first included): the rest
        // stay for the next batch, in order
        let more: Vec<_> = (1..MERGE_MESSAGES + 10)
            .map(|i| changes(&format!("m{i}"), 1, &format!("r{i}")))
            .collect();
        let mut f = feed(more).await;
        let (updates, through) = merge(changes("m0", 1, "r0"), &mut f).unwrap();
        assert_eq!(updates.len(), MERGE_MESSAGES);
        assert_eq!(through, format!("r{}", MERGE_MESSAGES - 1));
        let next = f.try_next().unwrap();
        assert_eq!(next.through, format!("r{MERGE_MESSAGES}"));

        // MERGE_UPDATES: no message is merged once the batch holds that
        // many (a message is never split)
        let per = MERGE_UPDATES / 4;
        let mut f = feed(
            (1..8)
                .map(|i| changes(&format!("u{i}"), per, &format!("r{i}")))
                .collect(),
        )
        .await;
        let (updates, through) = merge(changes("u0", per, "r0"), &mut f).unwrap();
        assert_eq!(updates.len(), MERGE_UPDATES);
        assert_eq!(through, "r3");
        assert_eq!(f.try_next().unwrap().through, "r4");
        // one message over the cap is a batch of its own
        let mut f = feed(vec![changes("y", 1, "r1")]).await;
        let (updates, through) = merge(changes("x", MERGE_UPDATES + 1, "r0"), &mut f).unwrap();
        assert_eq!((updates.len(), through.as_str()), (MERGE_UPDATES + 1, "r0"));
        assert_eq!(f.try_next().unwrap().through, "r1");
    }

    #[test]
    fn fence_ids_tell_when_they_were_written() {
        assert_eq!(fence_written("1700000000-ab12"), Some(1_700_000_000));
        let id = new_fence_id();
        assert!(
            fence_written(&id).is_some_and(|t| (t - now_secs()).abs() < 5),
            "{id}"
        );
        assert_eq!(fence_written("parton_revision_probe"), None);
        assert_eq!(fence_written("1700000000-"), None);
        assert_eq!(fence_written("x-1"), None);
    }

    /// SNP's shape: site roles feed the platform's staff, which every
    /// client's sets reach by an arrow; a nested group is not followable.
    fn schema() -> AuthzSchema {
        crate::roles::base_schema(AuthzSchema::new())
            .definition(
                Definition::new("platform")
                    .relation("staff_role", &["site_role#member"])
                    .permission("staff", &["staff_role"]),
            )
            .definition(
                Definition::new("client")
                    .relation("platform", &["platform"])
                    .relation("member", &["user"])
                    .permission("view", &["platform->staff"])
                    .permission("view_published", &["member", "view"]),
            )
            .definition(
                Definition::new("location")
                    .relation("client", &["client"])
                    .permission("view_published", &["client->view_published"]),
            )
            .definition(Definition::new("group").relation("member", &["user", "group#member"]))
            .definition(
                Definition::new("site")
                    .relation("viewer", &["group#member"])
                    .permission("view", &["viewer"]),
            )
    }

    fn rules() -> Vec<RevokeRule> {
        let s = schema();
        let targets = vec![
            ("platform".to_string(), vec!["staff".to_string()]),
            (
                "client".to_string(),
                vec!["view".to_string(), "view_published".to_string()],
            ),
            ("location".to_string(), vec!["view_published".to_string()]),
            ("site".to_string(), vec!["view".to_string()]),
        ];
        let plan = Plan::new(&s, &targets, "user").unwrap();
        MaterializerSlice::rules_for(&plan, &s)
    }

    fn rule(rules: &[RevokeRule], ty: &str, rel: &str) -> RevokeRule {
        rules
            .iter()
            .find(|r| r.resource_type == ty && r.relation == rel)
            .unwrap()
            .clone()
    }

    #[test]
    fn revoke_rules_follow_the_grants_where_they_can() {
        let rules = rules();
        // a client's member: precise (its own sets, then the grants'), no
        // other client's sets
        let member = rule(&rules, "client", "member");
        assert!(member.fallback_like.is_empty(), "{member:?}");
        assert_eq!(member.seed_perms, ["view_published"]);
        assert_eq!(member.direct_perms, ["view_published"]);
        // a site role's member: precise too (the platform's staff is a
        // materialized permission), so a role change touches no client set
        // the user does not reach through that role
        let sr = rule(&rules, "site_role", "member");
        assert!(sr.fallback_like.is_empty(), "{sr:?}");
        assert!(sr.seed_perms.is_empty());
        // nested groups: the grants cannot follow them
        let group = rule(&rules, "group", "member");
        assert_eq!(group.fallback_like, ["group:%#member"]);
        // an arrow through a relation seeds the permission it feeds
        let loc = rule(&rules, "location", "client");
        assert_eq!(loc.seed_perms, ["view_published"]);
        assert_eq!(loc.arrow_names, ["view_published"]);
    }

    #[test]
    fn a_rule_set_has_one_stable_digest() {
        let a = rules();
        let d = MaterializerSlice::rules_digest("user", &a);
        assert_eq!(d, MaterializerSlice::rules_digest("user", &rules()));
        assert_ne!(d, MaterializerSlice::rules_digest("person", &a));
        let mut b = a.clone();
        b[0].fallback_like.push("x:%#y".into());
        assert_ne!(d, MaterializerSlice::rules_digest("user", &b));
    }
}

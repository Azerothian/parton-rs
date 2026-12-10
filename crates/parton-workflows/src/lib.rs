//! # parton-workflows
//!
//! parton's core mutations as Temporal workflows on the workflow queue
//! (`parton_temporal::workflow_queue`, `parton.workflows`), their
//! activities on [`CORE_QUEUE`] (`parton.core`). They are
//! **system-only**: each carries a context signed by `parton-temporalize`'s
//! signer for the system ([`parton_core::PartonContext::system`]), and the
//! first activity refuses anything else (non-retryably).
//!
//! - [`GrantWorkflow`] (`grantWorkflow`): touch / delete SpiceDB
//!   relationships. The provisional rows go into Postgres first, so the change
//!   is visible to row-level security at once, then SpiceDB is written;
//!   Temporal retries that step until it succeeds (there is no outbox table).
//!   The materializer then confirms the rows from SpiceDB's change stream.
//! - [`AssignRoleWorkflow`] (`assignRoleWorkflow`): one role per user per
//!   site: the user leaves the site's other site roles
//!   (`site_role:<id>#member`) and joins the one for the role (or none).
//! - [`ProvisionUserWorkflow`] (`provisionUserWorkflow`): create or update a
//!   user from an OIDC login, by subject. [`WorkflowsSlice`] runs it on
//!   `OAUTH_LOGIN` and records the user id in the login's claims
//!   ([`PARTON_USER_ID_CLAIM`]). A new subject whose user name another user
//!   already has fails at once (`Parton.Conflict`, not retried). With
//!   [`WorkflowsSlice::link_verified_email`], a new subject whose provider
//!   asserts `email_verified: true` for an email exactly one user has
//!   (case-insensitive, trimmed) is **linked** to that user instead (its
//!   `subject` set: same id, role, memberships), if the user has no subject
//!   yet, is not disabled, holds none of [`EmailLinking::exclude_roles`]
//!   (default `admin`) and cannot `manage` a site in SpiceDB
//!   ([`EmailLinking::exclude_site_managers`]: a direct site admin holds no
//!   role row) (a privileged account is linked only explicitly, by
//!   [`link_subject`]) and (unless [`EmailLinking::with_password`]) has
//!   no local password; any other match of an existing user's email
//!   (unverified, ambiguous, disabled, excluded role, password, linked to
//!   another subject) is refused (`Parton.Refused`, saying nothing of why; the reason is
//!   logged). Never by user name alone.
//! - [`SyncStructureWorkflow`] (`syncStructureWorkflow`): copy a row's
//!   structural relationship (an item's `parent`) to SpiceDB
//!   ([`parton_spicedb::structure::sync`]): it locks the row, so started
//!   inside the transaction that changes it, it copies the committed value
//!   (or the unchanged one if that transaction rolls back); Temporal retries
//!   it until SpiceDB takes it.
//!
//! - [`WorkflowMutationsSlice`]: workflow injection as an ormize plugin: the
//!   writes of the models it claims (from GraphQL or any writer) run as
//!   temporalize's `mutateWorkflow`, with the caller's context signed.
//!
//! Start them with [`Workflows`] (a client handle), passing a system context
//! from `TemporalizeSlice::sign(&PartonContext::system(), None)`.

use std::sync::Arc;

pub mod activities;
mod mutations;
pub mod workflows;

pub use activities::CoreActivities;
pub use mutations::{
    write_activity_options, WorkflowMutations, WorkflowMutationsSlice, WRITE_ATTEMPTS,
};
pub use workflows::{
    register_workflows, AssignRoleInput, AssignRoleWorkflow, GrantInput, GrantWorkflow,
    ProvisionInput, ProvisionUserWorkflow, SyncInput, SyncStructureWorkflow,
};

use parton_axum_oauth::{AuthUser, OAUTH_LOGIN};
use parton_core::PartonContext;
use parton_spicedb::{Rel, SpiceDbSlice, StructureSpec, Subject, Update};
use parton_temporal::{TemporalSlice, WorkerOptions, TEMPORAL_QUEUES, TEMPORAL_WORKER};
use parton_temporalize::TemporalizeSlice;
use sandwich::{slice, Error, Loaf, ResultExt};
use sea_orm::SqlErr;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use temporalio_client::{Client, WorkflowGetResultOptions, WorkflowStartOptions};
use temporalio_sdk::activities::ActivityError;

/// The task queue the core activities run on (the workflows run on the
/// workflow queue).
pub const CORE_QUEUE: &str = "parton.core";

/// The claim [`WorkflowsSlice`] adds to an `OAUTH_LOGIN` user: the parton
/// user id.
pub const PARTON_USER_ID_CLAIM: &str = "parton:user_id";

/// Relationship changes, as `type:id#relation@type:id[#relation]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Changes {
    #[serde(default)]
    pub touch: Vec<String>,
    #[serde(default)]
    pub delete: Vec<String>,
}

impl Changes {
    pub(crate) fn updates(&self) -> Result<Vec<Update>, ActivityError> {
        let parse = |s: &String| {
            s.parse::<Rel>()
                .map_err(|e| activities::core::caller("Parton.Validation", e.to_string()))
        };
        let mut out = Vec::new();
        for s in &self.touch {
            out.push(Update::Touch(parse(s)?));
        }
        for s in &self.delete {
            out.push(Update::Delete(parse(s)?));
        }
        Ok(out)
    }
}

/// Linking a new OIDC subject to an existing user (one with no subject: a
/// migrated or locally created account) by the provider's verified email.
/// See the [crate docs](crate).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EmailLinking {
    /// Also link a user who has a local password (default `false`: such an
    /// account is refused, so an identity provider that lets anyone claim
    /// an address can never take over a password account).
    #[serde(default)]
    pub with_password: bool,
    /// The table whose row for a user (`user_id`) means a local password
    /// (default `user_passwords`, `parton-auth-local`'s); if it does not
    /// exist, nobody has one.
    #[serde(default = "default_password_table")]
    pub password_table: String,
    /// Never link a user who holds one of these roles (by `roles.name`):
    /// as their own `users.role_id`, or as a row of [`Self::membership_table`]
    /// on any site (the default: `admin`). Such an account is linked only
    /// by an admin, explicitly ([`link_subject`]).
    #[serde(default = "default_exclude_roles")]
    pub exclude_roles: Vec<String>,
    /// The row-owned role membership table (`user_id`, `site_role_id`;
    /// default `user_site_roles`, `parton_spicedb::membership`'s); if it
    /// does not exist, only `users.role_id` is checked.
    #[serde(default = "default_membership_table")]
    pub membership_table: String,
    /// Never link a user who can `manage` any `site` in SpiceDB (default
    /// `true`): a site admin by a direct relationship
    /// (`site:<id>#admin@user:<id>`, which the admin `grant` mutation can
    /// write) holds no role row, so [`Self::exclude_roles`] cannot see it.
    /// Checked when the schema has `site#manage` (fully consistent); a
    /// failed check refuses the link (and is retried).
    #[serde(default = "default_true")]
    pub exclude_site_managers: bool,
}

fn default_true() -> bool {
    true
}

fn default_password_table() -> String {
    "user_passwords".into()
}

fn default_exclude_roles() -> Vec<String> {
    vec!["admin".into()]
}

fn default_membership_table() -> String {
    "user_site_roles".into()
}

impl Default for EmailLinking {
    fn default() -> Self {
        EmailLinking {
            with_password: false,
            password_table: default_password_table(),
            exclude_roles: default_exclude_roles(),
            membership_table: default_membership_table(),
            exclude_site_managers: true,
        }
    }
}

impl EmailLinking {
    /// Link accounts that have a local password too.
    pub fn with_password(mut self, on: bool) -> Self {
        self.with_password = on;
        self
    }

    /// The table that holds local passwords (`user_id`).
    pub fn password_table(mut self, table: impl Into<String>) -> Self {
        self.password_table = table.into();
        self
    }

    /// The roles (by name) whose holders are never linked automatically
    /// (default `admin`; empty: none).
    pub fn exclude_roles<I, S>(mut self, roles: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.exclude_roles = roles.into_iter().map(Into::into).collect();
        self
    }

    /// The row-owned role membership table (`user_id`, `site_role_id`).
    pub fn membership_table(mut self, table: impl Into<String>) -> Self {
        self.membership_table = table.into();
        self
    }

    /// Whether a user who can `manage` a site (in SpiceDB) is never linked
    /// automatically (default `true`).
    pub fn exclude_site_managers(mut self, on: bool) -> Self {
        self.exclude_site_managers = on;
        self
    }
}

/// A plain SQL identifier (`[a-z_][a-z0-9_]*`).
pub(crate) fn plain_ident(t: &str) -> bool {
    let mut chars = t.chars();
    matches!(chars.next(), Some('a'..='z' | '_'))
        && chars.all(|c| matches!(c, 'a'..='z' | '0'..='9' | '_'))
}

/// Whether user `id` holds one of `roles` (by name): `users.role_id`, or a
/// row of `membership` (if that table exists) on any site.
pub(crate) async fn holds_role<C: sea_orm::ConnectionTrait>(
    db: &C,
    id: i32,
    roles: &[String],
    membership: &str,
) -> Result<bool, sea_orm::DbErr> {
    use sea_orm::{DbBackend, Statement};
    if roles.is_empty() {
        return Ok(false);
    }
    let pg = |sql: &str, v: Vec<sea_orm::Value>| {
        Statement::from_sql_and_values(DbBackend::Postgres, sql, v)
    };
    let names: Vec<String> = roles.to_vec();
    let own = db
        .query_one_raw(pg(
            "SELECT EXISTS (SELECT 1 FROM users u JOIN roles r ON r.id = u.role_id \
             WHERE u.id = $1 AND r.name = ANY($2)) AS e",
            vec![id.into(), names.clone().into()],
        ))
        .await?
        .and_then(|r| r.try_get::<bool>("", "e").ok())
        .unwrap_or(true);
    if own {
        return Ok(true);
    }
    // an unusable table name fails closed: the user counts as holding one
    if !plain_ident(membership) {
        return Ok(true);
    }
    let exists = db
        .query_one_raw(pg(
            "SELECT to_regclass($1) IS NOT NULL AS e",
            vec![format!("public.{membership}").into()],
        ))
        .await?
        .and_then(|r| r.try_get::<bool>("", "e").ok())
        .unwrap_or(false);
    if !exists {
        return Ok(false);
    }
    Ok(db
        .query_one_raw(pg(
            &format!(
                "SELECT EXISTS (SELECT 1 FROM \"{membership}\" m \
                 JOIN site_roles sr ON sr.id = m.site_role_id JOIN roles r ON r.id = sr.role_id \
                 WHERE m.user_id = $1 AND r.name = ANY($2)) AS e"
            ),
            vec![id.into(), names.into()],
        ))
        .await?
        .and_then(|r| r.try_get::<bool>("", "e").ok())
        .unwrap_or(true))
}

/// Whether user `id` can `manage` any `site` (SpiceDB, fully consistent),
/// when the schema has that permission.
pub(crate) async fn manages_a_site(spicedb: &SpiceDbSlice, id: i32) -> Result<bool, ActivityError> {
    use activities::core::transient;
    let Ok(schema) = spicedb.schema() else {
        return Err(transient("the SpiceDB schema is not ready"));
    };
    let has = schema
        .definitions()
        .iter()
        .any(|d| d.name == "site" && d.permissions.iter().any(|(p, _)| p == "manage"));
    if !has {
        return Ok(false);
    }
    let authz = spicedb.authz().map_err(transient)?;
    let sites = authz
        .lookup_resources(
            "site",
            "manage",
            &Subject::user(id.to_string()),
            parton_spicedb::Consistency::Full,
        )
        .await
        .map_err(transient)?;
    Ok(!sites.is_empty())
}

/// Why [`link_subject`] refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LinkError {
    /// No user has that id.
    NoUser,
    /// The user is linked to a subject already (`users.subject`).
    Linked,
    /// Another user has that subject.
    SubjectTaken,
    /// The subject is empty.
    Invalid,
    Db(String),
}

impl std::fmt::Display for LinkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LinkError::NoUser => f.write_str("there is no such user"),
            LinkError::Linked => f.write_str("the user is linked to a login already"),
            LinkError::SubjectTaken => f.write_str("another user has that login"),
            LinkError::Invalid => f.write_str("the login's subject is empty"),
            LinkError::Db(e) => write!(f, "database: {e}"),
        }
    }
}

impl std::error::Error for LinkError {}

/// An admin's explicit link: user `id` signs in from now on as the OIDC
/// subject `subject` (its `sub`), whatever [`EmailLinking`] would decide
/// (an excluded role, a local password, an unverified email): for the
/// accounts automatic linking never takes. Only a user with no subject
/// yet, and a subject no other user has; the user's row locked, its subject
/// set only while still empty. The caller (a CLI command, an admin-only
/// function) is the one checked; this checks nothing about it.
pub async fn link_subject(
    db: &sea_orm::DatabaseConnection,
    id: i32,
    subject: &str,
) -> Result<(), LinkError> {
    use sea_orm::{ConnectionTrait, DbBackend, Statement, TransactionTrait};
    let subject = subject.trim();
    if subject.is_empty() {
        return Err(LinkError::Invalid);
    }
    let pg = |sql: &str, v: Vec<sea_orm::Value>| {
        Statement::from_sql_and_values(DbBackend::Postgres, sql, v)
    };
    let dbe = |e: sea_orm::DbErr| LinkError::Db(e.to_string());
    let txn = db.begin().await.map_err(dbe)?;
    let row = txn
        .query_one_raw(pg(
            "SELECT subject FROM users WHERE id = $1 FOR UPDATE",
            vec![id.into()],
        ))
        .await
        .map_err(dbe)?
        .ok_or(LinkError::NoUser)?;
    let have: Option<String> = row.try_get("", "subject").map_err(dbe)?;
    if have.is_some() {
        return Err(LinkError::Linked);
    }
    let taken = txn
        .query_one_raw(pg(
            "SELECT 1 AS x FROM users WHERE subject = $1",
            vec![subject.into()],
        ))
        .await
        .map_err(dbe)?
        .is_some();
    if taken {
        return Err(LinkError::SubjectTaken);
    }
    let n = txn
        .execute_raw(pg(
            "UPDATE users SET subject = $2 WHERE id = $1 AND subject IS NULL",
            vec![id.into(), subject.into()],
        ))
        .await;
    match n {
        Ok(r) if r.rows_affected() == 1 => {}
        Ok(_) => return Err(LinkError::Linked),
        Err(e) if matches!(e.sql_err(), Some(SqlErr::UniqueConstraintViolation(_))) => {
            return Err(LinkError::SubjectTaken)
        }
        Err(e) => return Err(dbe(e)),
    }
    txn.commit().await.map_err(dbe)?;
    tracing::info!(
        subject,
        user = id,
        "parton-workflows: an admin linked a login to an existing user"
    );
    Ok(())
}

/// A provisioning the email-linking rules refuse (non-retryable, saying
/// nothing of why).
pub(crate) const REFUSED: &str = "the login was refused";

/// Starts the core workflows (on the workflow queue, their activities on
/// [`CORE_QUEUE`]) and waits for them.
#[derive(Clone)]
pub struct Workflows {
    client: Client,
    queue: String,
    activity_queue: String,
    timeout: std::time::Duration,
}

/// How long past its timeout a caller waits for a waited workflow's answer
/// (the server closes it at the timeout; this caps the wait when the server
/// itself does not answer).
const WAIT_GRACE: std::time::Duration = std::time::Duration::from_secs(5);

/// Wait for `f` (a waited workflow's start and result) at most `timeout`
/// plus [`WAIT_GRACE`]: past it, `parton_temporal::NO_WORKER`.
async fn capped<T>(
    timeout: std::time::Duration,
    f: impl std::future::Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    tokio::time::timeout(timeout + WAIT_GRACE, f)
        .await
        .unwrap_or_else(|_| Err(Error::msg(parton_temporal::NO_WORKER)))
}

/// A waited workflow's error: its timeout is `parton_temporal::NO_WORKER`.
fn waited_error(e: temporalio_client::errors::WorkflowGetResultError) -> Error {
    if parton_temporal::timed_out(&e) {
        Error::msg(parton_temporal::NO_WORKER)
    } else {
        Error::handler(e)
    }
}

fn unique(kind: &str) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let n = SEQ.fetch_add(1, Ordering::Relaxed);
    format!("parton-{kind}-{nanos:x}-{n:x}")
}

impl Workflows {
    pub fn new(client: Client) -> Self {
        Workflows {
            client,
            queue: parton_temporal::WORKFLOW_QUEUE.into(),
            activity_queue: CORE_QUEUE.into(),
            timeout: parton_temporal::DEFAULT_CALL_TIMEOUT,
        }
    }

    /// How long a caller waits for a workflow it starts (default the jam's
    /// call timeout, `parton_temporal::call_timeout`): its execution
    /// timeout. Past it the call fails with `parton_temporal::NO_WORKER`
    /// and the workflow never runs.
    pub fn timeout(mut self, timeout: std::time::Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// From the jam's `TemporalSlice` client, on its workflow queue.
    pub fn from_loaf(loaf: &Loaf) -> Result<Self, Error> {
        Ok(Self::new(TemporalSlice::client_from_loaf(loaf)?)
            .queue(parton_temporal::workflow_queue(loaf))
            .timeout(parton_temporal::call_timeout(loaf)))
    }

    /// The queue the workflows start on (default `parton.workflows`).
    pub fn queue(mut self, q: impl Into<String>) -> Self {
        self.queue = q.into();
        self
    }

    /// The queue their activities run on (default [`CORE_QUEUE`]).
    pub fn activity_queue(mut self, q: impl Into<String>) -> Self {
        self.activity_queue = q.into();
        self
    }

    fn aq(&self) -> Option<String> {
        Some(self.activity_queue.clone())
    }

    fn opts(&self, id: &str) -> WorkflowStartOptions {
        WorkflowStartOptions::new(self.queue.as_str(), id).build()
    }

    /// The options of a workflow a caller waits for: bounded by the
    /// timeout.
    fn waited(&self, id: &str) -> WorkflowStartOptions {
        parton_temporal::bounded_start(self.opts(id), self.timeout)
    }

    /// Apply `changes`; returns the SpiceDB revision.
    pub async fn grant(&self, context: Value, changes: Changes) -> Result<String, Error> {
        let id = unique("grant");
        capped(self.timeout, async {
            let h = self
                .client
                .start_workflow(
                    GrantWorkflow::run,
                    GrantInput {
                        context,
                        changes,
                        activity_queue: self.aq(),
                    },
                    self.waited(&id),
                )
                .await
                .handler_err()?;
            h.get_result(WorkflowGetResultOptions::default())
                .await
                .map_err(waited_error)
        })
        .await
    }

    /// Give `user_id` `role_id` (or none) on `site_id`.
    pub async fn assign_role(
        &self,
        context: Value,
        user_id: i64,
        site_id: i64,
        role_id: Option<i64>,
    ) -> Result<String, Error> {
        let id = unique("assign-role");
        let input = AssignRoleInput {
            context,
            user_id,
            site_id,
            role_id,
            activity_queue: self.aq(),
        };
        capped(self.timeout, async {
            let h = self
                .client
                .start_workflow(AssignRoleWorkflow::run, input, self.waited(&id))
                .await
                .handler_err()?;
            h.get_result(WorkflowGetResultOptions::default())
                .await
                .map_err(waited_error)
        })
        .await
    }

    /// Start copying row `id`'s structural relationship to SpiceDB, without
    /// waiting (start it inside the transaction that changes the row: the
    /// copy waits for it). Returns the workflow id.
    pub async fn start_sync_structure(
        &self,
        context: Value,
        spec: StructureSpec,
        id: i64,
    ) -> Result<String, Error> {
        let wid = unique(&format!("sync-{}-{id}", spec.resource_type));
        self.client
            .start_workflow(
                SyncStructureWorkflow::run,
                SyncInput {
                    context,
                    spec,
                    id,
                    activity_queue: self.aq(),
                },
                self.opts(&wid),
            )
            .await
            .handler_err()?;
        Ok(wid)
    }

    /// Create or update a user by subject; returns the user id. The workflow
    /// id is the subject's, so concurrent logins of one user run it once.
    pub async fn provision_user(&self, mut input: ProvisionInput) -> Result<i64, Error> {
        input.activity_queue = self.aq();
        let id = format!("parton-provision-{}", input.subject);
        capped(self.timeout, async {
            let h = self
                .client
                .start_workflow(ProvisionUserWorkflow::run, input, self.waited(&id))
                .await
                .handler_err()?;
            h.get_result(WorkflowGetResultOptions::default())
                .await
                .map_err(waited_error)
        })
        .await
    }
}

/// Registers the core workflows on the workflow queue's worker and their
/// activities on the [`CORE_QUEUE`] worker (adding it to
/// `TEMPORAL_QUEUES`), and provisions users on `OAUTH_LOGIN`.
#[derive(Debug, Default, Clone)]
pub struct WorkflowsSlice {
    link: Option<EmailLinking>,
}

impl WorkflowsSlice {
    pub fn new() -> Self {
        Self::default()
    }

    /// Link a login's new subject to an existing user by the provider's
    /// verified email (see the [crate docs](crate) and [`EmailLinking`]).
    /// Off by default.
    pub fn link_verified_email(mut self, policy: EmailLinking) -> Self {
        self.link = Some(policy);
        self
    }
}

#[slice(
    name = "parton-workflows",
    depends(TemporalizeSlice),
    allow(OAUTH_LOGIN)
)]
impl WorkflowsSlice {
    #[on(TEMPORAL_WORKER)]
    async fn worker(
        self: Arc<Self>,
        loaf: Loaf,
        mut opts: WorkerOptions,
    ) -> Result<WorkerOptions, Error> {
        if opts.task_queue == CORE_QUEUE {
            opts.register_activities(CoreActivities::new(loaf.clone()));
        }
        if opts.task_queue == parton_temporal::workflow_queue(&loaf) {
            register_workflows(&mut opts).handler_err()?;
        }
        Ok(opts)
    }

    #[on(TEMPORAL_QUEUES)]
    async fn queues(self: Arc<Self>, mut q: Vec<String>) -> Result<Vec<String>, Error> {
        q.push(CORE_QUEUE.into());
        Ok(q)
    }

    /// `grant`, `assignRole` and a login's provisioning wait on the
    /// workflow queue and the core activities.
    #[on(parton_temporal::TEMPORAL_AWAITED)]
    async fn awaited(self: Arc<Self>, mut q: Vec<String>) -> Result<Vec<String>, Error> {
        q.push(CORE_QUEUE.into());
        Ok(q)
    }

    /// Provision the user, and record its id in the login's claims.
    #[on(OAUTH_LOGIN)]
    async fn login(self: Arc<Self>, loaf: Loaf, mut user: AuthUser) -> Result<AuthUser, Error> {
        let signer = loaf
            .get::<TemporalizeSlice>()
            .ok_or_else(|| Error::missing("temporalize"))?;
        let context = signer.sign(&PartonContext::system(), None);
        let user_name = user
            .username
            .clone()
            .or_else(|| user.email.clone())
            .unwrap_or_else(|| user.subject.clone());
        let claim = |k: &str| {
            user.claims
                .get(k)
                .and_then(Value::as_str)
                .map(str::to_string)
        };
        // `true`, or the string "true" (some providers)
        let email_verified = match user.claims.get("email_verified") {
            Some(Value::Bool(b)) => *b,
            Some(Value::String(v)) => v == "true",
            _ => false,
        };
        let input = ProvisionInput {
            context,
            subject: user.subject.clone(),
            user_name,
            email: user.email.clone(),
            first_name: claim("given_name"),
            last_name: claim("family_name"),
            activity_queue: None,
            email_verified,
            link: self.link.clone(),
        };
        let id = Workflows::from_loaf(&loaf)?.provision_user(input).await?;
        if !user.claims.is_object() {
            user.claims = Value::Object(Default::default());
        }
        user.claims[PARTON_USER_ID_CLAIM] = Value::from(id);
        Ok(user)
    }
}

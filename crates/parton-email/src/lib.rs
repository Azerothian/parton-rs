//! # parton-email
//!
//! Email for parton apps (the old SNP `emails` module, on Temporal):
//!
//! - **Templates** ([`entities::email_template`]): a name, a subject and an
//!   MJML body with `{{ name }}` placeholders, rendered with
//!   [mrml](https://crates.io/crates/mrml); values are HTML-escaped (see
//!   [`render`] for the rules and why). **Attachments**
//!   ([`entities::email_template_attachment`]) go with every email of a
//!   template, as files or as inline parts (`cid:<name>`).
//! - **The queue** ([`entities::email`]): who to, which template, the data,
//!   an optional `schedule`, and `sent` / `failed`. [`EmailSlice::enqueue`]
//!   adds an email and starts its workflow.
//! - **Sending** is a Temporal workflow, `sendEmail` ([`SendEmailWorkflow`],
//!   one per email, id `<queue>-email-<id>`), on the workflow queue
//!   (`parton_temporal::workflow_queue`), its activities on [`EMAIL_QUEUE`]
//!   (polled by the process with [`EmailSlice::smtp`]): it waits
//!   until `schedule`, then runs the `parton.email.send` activity (render,
//!   SMTP through [lettre](https://crates.io/crates/lettre), mark sent),
//!   retried with backoff ([`EmailSlice::max_attempts`]); a permanent failure
//!   (a bad address, a 5xx answer, a template that does not render) or the
//!   last attempt marks the email failed. A schedule (`sweepEmails`, every
//!   5 minutes) starts the workflow of any email left unsent (enqueued while
//!   Temporal was down, or added by an admin through GraphQL).
//! - **Seeding** templates from a directory ([`EmailSlice::seed_dir`],
//!   [`seed_templates`]): `<name>.json` (`subject`, `fields`, `template`: the
//!   MJML file, `type`, `attachments`) like the old app's `data/emails`.
//!   Missing templates are added; one an admin has edited since it was
//!   seeded is never overwritten (it is logged and skipped); an unedited
//!   one follows the files.
//! - The three tables are gqlize models (`EmailTemplate`,
//!   `EmailTemplateAttachment`, `Email`) through `DATA_MODELS`, without the
//!   attachment bytes and the email's `secretData`. An email belongs to its
//!   `template` and, when it has one, its `user` (parton's `User`, or the
//!   app's description of it).
//!
//! Values that must not stay in the database (a password reset link) go in
//! [`NewEmail::secret`]: they are rendered like `data` and cleared once the
//! email is sent or has failed.
//!
//! ## Testing without an SMTP server
//!
//! [`EmailSlice::fake`] (or [`EmailSlice::transport`] with a
//! [`Transport::Recording`]) sends into a [`RecordingMailer`] instead: the
//! same rendering, message building, retry accounting and clearing of
//! secret values, with every message kept for assertions
//! ([`RecordingMailer::assert_sent`], [`RecordingMailer::assert_nothing_sent`]).
//! Without Temporal, [`deliver`] runs the `parton.email.send` activity's
//! work once and [`send_queued`] sends every queued email the way the
//! workflow would (attempts, then failed). The fake is only ever chosen by
//! that explicit call, never from the environment, and it does not replace
//! the live MailHog tests.
//!
//! The workflow's input is only the email id (and its schedule): anyone who
//! can start workflows on the namespace can at most make a queued email go
//! out early; a sent or failed email is never sent again by it.
//!
//! ## Configuration
//!
//! [`EmailSlice::new`] never reads the environment (an app with `SMTP_HOST`
//! set for something else must not start sending mail);
//! [`EmailSlice::from_env`] reads the [`EmailConfig`] section on `LOAD`:
//! SMTP from `PARTON_SMTP_HOST`, `PARTON_SMTP_PORT`, `PARTON_SMTP_SECURITY`,
//! `PARTON_SMTP_USERNAME`, `PARTON_SMTP_PASSWORD` and `PARTON_EMAIL_FROM`,
//! templates from `PARTON_EMAIL_TEMPLATES` (each also under its old name
//! without `PARTON_`). Builder calls on top win. [`SmtpConfig::from_env`]
//! reads the same variables from the process environment. Only
//! `from_env` reads (and validates) the section: a bad value fails its
//! load, while `new()` loads whatever the environment holds.
//!
//! Startup check (`parton-config`): SMTP without TLS
//! (`PARTON_SMTP_SECURITY=none`) to a host other than `localhost`,
//! `127.0.0.0/8` or `::1` is refused in production, a warning elsewhere.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use chrono::{DateTime, Utc};
use gqlize::ormize::describe;
use gqlize::Models;
use lettre::{AsyncSmtpTransport, Tokio1Executor};
use parton_data::{DataSlice, DATA_MODELS};
use parton_sea_orm::{Db, SeaOrmSlice, DB_READY, DB_SCHEMA};
use parton_temporal::{
    ScheduleSpec, TemporalSlice, WorkerOptions, TEMPORAL_QUEUES, TEMPORAL_SCHEDULES,
    TEMPORAL_WORKER,
};
use sandwich::{events, slice, Error, Loaf, ResultExt};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder,
    QuerySelect, SchemaBuilder, Set,
};
use serde_json::Value;
use temporalio_client::errors::WorkflowStartError;
use temporalio_client::WorkflowStartOptions;

pub mod activities;
mod config;
pub mod entities;
pub mod render;
mod seed;
mod smtp;
mod transport;
pub mod workflows;

pub use activities::{EmailActivities, FailInput, SendInput, SweepInput};
pub use config::{
    EmailConfig, EMAIL_FROM_VAR, EMAIL_TEMPLATES_VAR, SMTP_HOST_VAR, SMTP_PASSWORD_VAR,
    SMTP_PORT_VAR, SMTP_SECURITY_VAR, SMTP_USERNAME_VAR,
};
pub use entities::{email, email_template, email_template_attachment};
pub use seed::{seed_templates, SeedReport};
pub use smtp::{SmtpConfig, SmtpSecurity};
pub use transport::{RecordingMailer, SentAttachment, SentEmail, Transport};
pub use workflows::{register_workflows, SendEmailWorkflow, SweepEmailsWorkflow};

/// The slice name.
pub const NAME: &str = "email";

/// The task queue the email workflows and activities run on.
pub const EMAIL_QUEUE: &str = "parton.email";

/// The sweep's schedule id.
pub const SWEEP_SCHEDULE: &str = "parton-email-sweep";

/// The workflow id of email `id`'s `sendEmail` on `queue` (the queue keeps
/// two apps on one namespace apart).
pub fn workflow_id(queue: &str, id: i64) -> String {
    format!("{queue}-email-{id}")
}

/// Why an email could not be queued.
#[derive(Debug)]
pub enum EmailError {
    /// No template by that name.
    UnknownTemplate(String),
    /// The recipient is not an address.
    BadRecipient(String),
    /// The database or the slice.
    Other(Error),
}

impl std::fmt::Display for EmailError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EmailError::UnknownTemplate(t) => write!(f, "no email template named `{t}`"),
            EmailError::BadRecipient(r) => write!(f, "not an email address: {r}"),
            EmailError::Other(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for EmailError {}

impl From<EmailError> for Error {
    fn from(e: EmailError) -> Error {
        match e {
            EmailError::Other(e) => e,
            e => Error::msg(e.to_string()),
        }
    }
}

/// An email to queue.
#[derive(Debug, Clone, Default)]
pub struct NewEmail {
    pub to: String,
    pub user_id: Option<i64>,
    /// The template's name.
    pub template: String,
    pub data: Value,
    /// Rendered like `data` (and winning over it), never kept: cleared once
    /// the email is sent or has failed.
    pub secret: Option<Value>,
    /// Not before this time.
    pub schedule: Option<DateTime<Utc>>,
}

impl NewEmail {
    pub fn new(to: impl Into<String>, template: impl Into<String>) -> Self {
        NewEmail {
            to: to.into(),
            template: template.into(),
            data: Value::Object(Default::default()),
            ..Default::default()
        }
    }

    pub fn user(mut self, id: i64) -> Self {
        self.user_id = Some(id);
        self
    }

    pub fn data(mut self, data: Value) -> Self {
        self.data = data;
        self
    }

    pub fn secret(mut self, secret: Value) -> Self {
        self.secret = Some(secret);
        self
    }

    pub fn schedule(mut self, at: DateTime<Utc>) -> Self {
        self.schedule = Some(at);
        self
    }
}

/// The gqlize models of the [`entities`] (without attachment bytes and
/// secret data).
pub fn email_models(models: Models) -> Models {
    models
        .model(
            describe::<email_template::Entity>("EmailTemplate")
                .has_many(
                    "attachments",
                    email_template::Relation::EmailTemplateAttachment,
                )
                .has_many("emails", email_template::Relation::Email)
                .ignore("seededHash"),
        )
        .model(
            describe::<email_template_attachment::Entity>("EmailTemplateAttachment")
                .belongs_to(
                    "template",
                    email_template_attachment::Relation::EmailTemplate,
                )
                .writable("templateId")
                .ignore("data"),
        )
        .model(
            describe::<email::Entity>("Email")
                .belongs_to("template", email::Relation::EmailTemplate)
                .belongs_to("user", email::Relation::User)
                .writable("templateId")
                .writable("userId")
                .ignore("secretData"),
        )
}

/// Queue an email on `conn` (a connection or a transaction; the caller
/// commits). Start its workflow after the commit with [`start`]. Returns
/// the email id.
pub async fn insert<C: ConnectionTrait>(conn: &C, email: &NewEmail) -> Result<i64, EmailError> {
    email
        .to
        .parse::<lettre::message::Mailbox>()
        .map_err(|_| EmailError::BadRecipient(email.to.clone()))?;
    let template = email_template::Entity::find()
        .filter(email_template::Column::Name.eq(email.template.as_str()))
        .one(conn)
        .await
        .map_err(|e| EmailError::Other(Error::handler(e)))?
        .ok_or_else(|| EmailError::UnknownTemplate(email.template.clone()))?;
    let user_id = match email.user_id {
        Some(u) => {
            Some(i32::try_from(u).map_err(|_| EmailError::Other(Error::msg("bad user id")))?)
        }
        None => None,
    };
    let row = email::ActiveModel {
        to: Set(email.to.clone()),
        user_id: Set(user_id),
        template_id: Set(Some(template.id)),
        data: Set(email.data.clone()),
        secret_data: Set(email.secret.clone()),
        schedule: Set(email.schedule),
        sent: Set(false),
        failed: Set(false),
        attempts: Set(0),
        error: Set(None),
        sent_at: Set(None),
        created_at: Set(Utc::now()),
        ..Default::default()
    }
    .insert(conn)
    .await
    .map_err(|e| EmailError::Other(Error::handler(e)))?;
    Ok(row.id.into())
}

/// Start email `id`'s `sendEmail` workflow. `Ok(false)` when there is no
/// Temporal client (the sweep sends it later); an email whose workflow is
/// already running is left to it.
pub async fn start(loaf: &Loaf, id: i64) -> Result<bool, Error> {
    let Ok(client) = TemporalSlice::client_from_loaf(loaf) else {
        tracing::warn!(
            email = id,
            "email: Temporal is not available; the sweep will send it"
        );
        return Ok(false);
    };
    let db = SeaOrmSlice::from_loaf(loaf)?;
    let row = email::Entity::find_by_id(i32::try_from(id).map_err(|_| Error::msg("bad email id"))?)
        .one(&db)
        .await
        .handler_err()?
        .ok_or_else(|| Error::msg(format!("no email {id}")))?;
    start_with_client(
        loaf,
        &client,
        id,
        row.schedule.map(|s| s.timestamp_millis()),
    )
    .await
}

/// Start email `id`'s `sendEmail` workflow when `schedule_ms` is already known
/// (avoids re-fetching the `emails` row in `enqueue` and `sweep`).
pub(crate) async fn start_with_schedule(
    loaf: &Loaf,
    id: i64,
    schedule_ms: Option<i64>,
) -> Result<bool, Error> {
    let Ok(client) = TemporalSlice::client_from_loaf(loaf) else {
        tracing::warn!(
            email = id,
            "email: Temporal is not available; the sweep will send it"
        );
        return Ok(false);
    };
    start_with_client(loaf, &client, id, schedule_ms).await
}

pub(crate) async fn start_with_params(
    client: &parton_temporal::Client,
    wf_queue: &str,
    queue: &str,
    attempts: u32,
    id: i64,
    schedule_ms: Option<i64>,
) -> Result<bool, Error> {
    let input = SendInput {
        email_id: id,
        schedule_ms,
        max_attempts: attempts,
        activity_queue: Some(queue.to_string()),
    };
    let opts = WorkflowStartOptions::new(wf_queue, workflow_id(queue, id)).build();
    match client
        .start_workflow(SendEmailWorkflow::run, input, opts)
        .await
    {
        Ok(_) | Err(WorkflowStartError::AlreadyStarted { .. }) => Ok(true),
        Err(e) => Err(Error::handler(e)),
    }
}

pub(crate) fn workflow_params(loaf: &Loaf) -> (String, String, u32) {
    let (queue, attempts) = loaf
        .get::<EmailSlice>()
        .map(|s| (s.queue.clone(), s.max_attempts))
        .unwrap_or_else(|| (EMAIL_QUEUE.to_string(), DEFAULT_ATTEMPTS));
    let wf_queue = parton_temporal::workflow_queue(loaf);
    (wf_queue, queue, attempts)
}

async fn start_with_client(
    loaf: &Loaf,
    client: &parton_temporal::Client,
    id: i64,
    schedule_ms: Option<i64>,
) -> Result<bool, Error> {
    let (wf_queue, queue, attempts) = workflow_params(loaf);
    start_with_params(client, &wf_queue, &queue, attempts, id, schedule_ms).await
}

const DEFAULT_ATTEMPTS: u32 = 8;

/// The email slice. See the [crate docs](crate).
pub struct EmailSlice {
    /// What the builder set ([`EmailSlice::smtp`], [`EmailSlice::transport`]).
    sender: Option<Transport>,
    /// [`EmailSlice::from_env`]: read [`EmailConfig`] on `LOAD`.
    from_env: bool,
    /// The SMTP server [`EmailConfig`] named, when the builder set none.
    env_sender: OnceLock<Transport>,
    queue: String,
    seed_dir: Option<PathBuf>,
    /// `PARTON_EMAIL_TEMPLATES`, when the builder set no directory.
    env_seed_dir: OnceLock<PathBuf>,
    max_attempts: u32,
    sweep: Option<String>,
    models: bool,
    transport: Mutex<Option<AsyncSmtpTransport<Tokio1Executor>>>,
}

impl Default for EmailSlice {
    fn default() -> Self {
        Self::new()
    }
}

#[slice(name = NAME, depends(DataSlice))]
impl EmailSlice {
    /// Tables, models and the enqueue API. Add [`EmailSlice::smtp`] (and a
    /// worker on [`EMAIL_QUEUE`]) in the process that sends. Never reads the
    /// environment (an app with `SMTP_HOST` set for something else does not
    /// start sending); [`EmailSlice::from_env`] does.
    pub fn new() -> Self {
        EmailSlice {
            sender: None,
            from_env: false,
            env_sender: OnceLock::new(),
            queue: EMAIL_QUEUE.into(),
            seed_dir: None,
            env_seed_dir: OnceLock::new(),
            max_attempts: DEFAULT_ATTEMPTS,
            sweep: Some("*/5 * * * *".into()),
            models: true,
            transport: Mutex::new(None),
        }
    }

    /// [`EmailSlice::new`], configured on `LOAD` from the jam's
    /// [`EmailConfig`]: SMTP from `PARTON_SMTP_*` / `PARTON_EMAIL_FROM` when
    /// `PARTON_SMTP_HOST` is set (else no SMTP, as `new()`), templates seeded
    /// from `PARTON_EMAIL_TEMPLATES`. Builder calls on top win
    /// ([`EmailSlice::smtp`], [`EmailSlice::transport`],
    /// [`EmailSlice::seed_dir`]). A host without a From address, or a bad
    /// From address, fails the load.
    pub fn from_env() -> Self {
        EmailSlice {
            from_env: true,
            ..Self::new()
        }
    }

    /// Send through this SMTP server. Without it this process registers no
    /// email worker (another process sends).
    pub fn smtp(mut self, config: SmtpConfig) -> Self {
        self.sender = Some(Transport::Smtp(config));
        self
    }

    /// Send through `transport`: [`Transport::Smtp`] (what
    /// [`EmailSlice::smtp`] sets) or, in tests, [`Transport::Recording`].
    pub fn transport(mut self, transport: Transport) -> Self {
        self.sender = Some(transport);
        self
    }

    /// Send into a new [`RecordingMailer`] (for tests): nothing leaves the
    /// process. Get it back with [`EmailSlice::recording`], or make one and
    /// pass it to [`EmailSlice::transport`] to keep a handle.
    pub fn fake() -> Self {
        Self::new().transport(Transport::Recording(RecordingMailer::new()))
    }

    /// The [`RecordingMailer`] this slice sends into, if it is a fake.
    pub fn recording(&self) -> Option<RecordingMailer> {
        match self.sender() {
            Some(Transport::Recording(r)) => Some(r.clone()),
            _ => None,
        }
    }

    /// The activities' task queue (default [`EMAIL_QUEUE`]; the workflows
    /// run on the workflow queue).
    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = queue.into();
        self
    }

    /// Seed templates from this directory on `DB_READY` ([`seed_templates`]).
    pub fn seed_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.seed_dir = Some(dir.into());
        self
    }

    /// SMTP attempts before an email is marked failed (default 8: about
    /// 40 minutes of backoff, 10 s doubling to at most 10 minutes).
    pub fn max_attempts(mut self, n: u32) -> Self {
        self.max_attempts = n.max(1);
        self
    }

    /// The sweep's cron (default every 5 minutes); `None` turns it off.
    pub fn sweep(mut self, cron: Option<&str>) -> Self {
        self.sweep = cron.map(str::to_string);
        self
    }

    /// Leave the tables out of `DATA_MODELS` (no GraphQL models).
    pub fn without_models(mut self) -> Self {
        self.models = false;
        self
    }

    /// Queue `email` and start its workflow. Returns the email id.
    pub async fn enqueue(loaf: &Loaf, email: NewEmail) -> Result<i64, EmailError> {
        let db = SeaOrmSlice::from_loaf(loaf).map_err(EmailError::Other)?;
        let schedule_ms = email.schedule.map(|s| s.timestamp_millis());
        let id = insert(&db, &email).await?;
        if let Err(e) = start_with_schedule(loaf, id, schedule_ms).await {
            // the row is queued; the sweep picks it up
            tracing::warn!(email = id, error = %e, "email: could not start the workflow");
        }
        Ok(id)
    }

    /// The SMTP server this slice sends through: the builder's, else (after
    /// `LOAD`, with [`EmailSlice::from_env`]) the environment's. `None`
    /// without one, or with a fake transport.
    pub fn smtp_config(&self) -> Option<&SmtpConfig> {
        match self.sender() {
            Some(Transport::Smtp(c)) => Some(c),
            _ => None,
        }
    }

    /// The directory templates are seeded from on `DB_READY`, if any (the
    /// environment's only after `LOAD`).
    pub fn templates(&self) -> Option<&Path> {
        self.templates_dir().map(PathBuf::as_path)
    }

    /// The transport: the builder's, else (after `LOAD`, with
    /// [`EmailSlice::from_env`]) the one the environment named.
    fn sender(&self) -> Option<&Transport> {
        self.sender.as_ref().or_else(|| self.env_sender.get())
    }

    /// The directory templates are seeded from: the builder's, else
    /// `PARTON_EMAIL_TEMPLATES` (with [`EmailSlice::from_env`]).
    fn templates_dir(&self) -> Option<&PathBuf> {
        self.seed_dir.as_ref().or_else(|| self.env_seed_dir.get())
    }

    /// With [`EmailSlice::from_env`], take the settings the builder left
    /// unset from [`EmailConfig`]; then contribute the startup check: SMTP
    /// without TLS to a host off this machine is refused in production.
    #[on(events::LOAD)]
    async fn load(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        if self.from_env {
            let c = loaf.section::<EmailConfig>()?;
            if self.sender.is_none() {
                if let Some(smtp) = c.smtp()? {
                    let _ = self.env_sender.set(Transport::Smtp(smtp));
                }
            }
            if self.seed_dir.is_none() {
                if let Some(dir) = &c.templates {
                    let _ = self.env_seed_dir.set(dir.clone());
                }
            }
        }
        let plain = match self.sender() {
            Some(Transport::Smtp(c)) if c.security == SmtpSecurity::None => Some(c.host.clone()),
            _ => None,
        };
        parton_config::check(&loaf, NAME, move |c| {
            if let Some(host) = &plain {
                if !config::is_local_host(host) {
                    c.refuse(
                        SMTP_SECURITY_VAR,
                        format!(
                            "SMTP to `{host}` without TLS (`none`): the password and every \
                             email cross the network in plain text; use `starttls` or `tls`"
                        ),
                    );
                }
            }
        })
    }

    fn smtp_transport(&self) -> Result<AsyncSmtpTransport<Tokio1Executor>, Error> {
        let mut t = self.transport.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(t) = t.as_ref() {
            return Ok(t.clone());
        }
        let Some(Transport::Smtp(smtp)) = self.sender() else {
            return Err(Error::msg("email: no SMTP server is configured"));
        };
        let built = smtp.transport()?;
        *t = Some(built.clone());
        Ok(built)
    }

    #[on(DB_SCHEMA)]
    async fn schema(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
        Ok(b.register(email_template::Entity)
            .register(email_template_attachment::Entity)
            .register(email::Entity))
    }

    #[on(DATA_MODELS)]
    async fn data_models(self: Arc<Self>, models: Models) -> Result<Models, Error> {
        Ok(if self.models {
            email_models(models)
        } else {
            models
        })
    }

    #[on(DB_READY)]
    async fn seed(self: Arc<Self>, db: Db) -> Result<(), Error> {
        if let Some(dir) = self.templates_dir() {
            let r = seed_templates(&*db, dir).await?;
            tracing::info!(
                inserted = r.inserted.len(),
                updated = r.updated.len(),
                unchanged = r.unchanged.len(),
                kept_edited = r.kept.len(),
                dir = %dir.display(),
                "email: seeded templates"
            );
        }
        Ok(())
    }

    #[on(TEMPORAL_WORKER)]
    async fn worker(
        self: Arc<Self>,
        loaf: Loaf,
        mut opts: WorkerOptions,
    ) -> Result<WorkerOptions, Error> {
        if opts.task_queue == self.queue {
            let Some(sender) = self.sender() else {
                return Err(Error::msg(format!(
                    "email: a worker on `{}` needs `EmailSlice::smtp`",
                    self.queue
                )));
            };
            sender.sender()?;
            opts.register_activities(EmailActivities::new(loaf.clone()));
        }
        if opts.task_queue == parton_temporal::workflow_queue(&loaf) {
            register_workflows(&mut opts).handler_err()?;
        }
        Ok(opts)
    }

    /// The activities' queue, in the process that sends.
    #[on(TEMPORAL_QUEUES)]
    async fn queues(self: Arc<Self>, mut q: Vec<String>) -> Result<Vec<String>, Error> {
        if self.sender().is_some() {
            q.push(self.queue.clone());
        }
        Ok(q)
    }

    #[on(TEMPORAL_SCHEDULES)]
    async fn schedules(
        self: Arc<Self>,
        loaf: Loaf,
        mut specs: Vec<ScheduleSpec>,
    ) -> Result<Vec<ScheduleSpec>, Error> {
        if let (Some(cron), true) = (&self.sweep, self.sender().is_some()) {
            specs.push(
                ScheduleSpec::new(
                    SWEEP_SCHEDULE,
                    cron,
                    "sweepEmails",
                    parton_temporal::workflow_queue(&loaf),
                )
                .input(serde_json::json!({ "activity_queue": self.queue })),
            );
        }
        Ok(specs)
    }
}

/// Record why `row` cannot be sent; the error is not retried.
async fn record(db: &sea_orm::DatabaseConnection, row: email::Model, why: String) -> DeliveryError {
    tracing::warn!(email = row.id, error = %why, "email: cannot be sent");
    let mut am: email::ActiveModel = row.into();
    am.error = Set(Some(why.clone()));
    if let Err(e) = am.update(db).await {
        tracing::warn!(error = %e, "email: recording the failure");
    }
    DeliveryError::permanent(INVALID, why)
}

const INVALID: &str = "Parton.Email.Invalid";
const REJECTED: &str = "Parton.Email.Rejected";

/// What [`deliver`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delivery {
    /// Sent (and marked sent; its secret values cleared).
    Sent,
    /// Already sent or failed: nothing done.
    Skipped,
}

impl Delivery {
    /// `sent` / `skipped`, the `parton.email.send` activity's answer.
    pub fn as_str(self) -> &'static str {
        match self {
            Delivery::Sent => "sent",
            Delivery::Skipped => "skipped",
        }
    }
}

/// Why [`deliver`] (or [`fail`]) did not succeed. A `permanent` one is not
/// retried (a bad address, a refusal, a template that does not render).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryError {
    pub permanent: bool,
    /// The Temporal failure type of a permanent error
    /// (`Parton.Email.Invalid`, `Parton.Email.Rejected`).
    pub kind: Option<&'static str>,
    pub message: String,
}

impl DeliveryError {
    fn permanent(kind: &'static str, message: impl Into<String>) -> Self {
        DeliveryError {
            permanent: true,
            kind: Some(kind),
            message: message.into(),
        }
    }

    fn transient(e: impl std::fmt::Display) -> Self {
        DeliveryError {
            permanent: false,
            kind: None,
            message: e.to_string(),
        }
    }
}

impl std::fmt::Display for DeliveryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for DeliveryError {}

fn id32(id: i64) -> Result<i32, DeliveryError> {
    i32::try_from(id).map_err(|_| DeliveryError::permanent(INVALID, "bad email id"))
}

/// Render and send email `email_id` once through the slice's transport, then
/// mark it sent (clearing its secret values): the `parton.email.send`
/// activity's work, callable without Temporal (tests, a CLI). A failed
/// attempt is counted and its reason recorded; the email stays queued
/// (call [`fail`] to give up on it, as the workflow does after its last
/// attempt or a permanent error).
pub async fn deliver(loaf: &Loaf, email_id: i64) -> Result<Delivery, DeliveryError> {
    let db = SeaOrmSlice::from_loaf(loaf).map_err(DeliveryError::transient)?;
    let row = email::Entity::find_by_id(id32(email_id)?)
        .one(&db)
        .await
        .map_err(DeliveryError::transient)?
        .ok_or_else(|| DeliveryError::permanent(INVALID, format!("no email {email_id}")))?;
    if row.sent || row.failed {
        return Ok(Delivery::Skipped);
    }
    let (template, attachments) = match row.template_id {
        Some(t) => futures::try_join!(
            email_template::Entity::find_by_id(t).one(&db),
            email_template_attachment::Entity::find()
                .filter(email_template_attachment::Column::TemplateId.eq(t))
                .order_by_asc(email_template_attachment::Column::Id)
                .all(&db),
        )
        .map_err(DeliveryError::transient)?,
        None => (None, Vec::new()),
    };
    let Some(template) = template else {
        return Err(record(&db, row, "its template was deleted".into()).await);
    };
    let slice = loaf
        .get::<EmailSlice>()
        .ok_or_else(|| DeliveryError::transient("the email slice is not loaded"))?;
    let sender = slice
        .sender()
        .ok_or_else(|| DeliveryError::transient("no SMTP server is configured"))?;
    let from = sender.sender().map_err(DeliveryError::transient)?;

    let data = if row.secret_data.is_some() {
        let mut merged = row.data.clone();
        if let (Value::Object(d), Some(Value::Object(s))) = (&mut merged, &row.secret_data) {
            for (k, v) in s {
                d.insert(k.clone(), v.clone());
            }
        }
        merged
    } else {
        row.data.clone()
    };
    let subject = template.subject;
    let body = template.body;
    let to = row.to.clone();
    // Run MJML rendering (on cache miss) and MIME/base64 construction off the
    // async worker thread.
    let built = tokio::task::spawn_blocking(move || {
        let rendered = match render::render(&subject, &body, &data) {
            Ok(r) => r,
            Err(e) => return Err((e.to_string(), attachments)),
        };
        let msg = match smtp::message(from, &to, &rendered, &attachments) {
            Ok(m) => m,
            Err(f) => return Err((f.message, attachments)),
        };
        Ok((rendered, msg, attachments))
    })
    .await
    .map_err(|e| DeliveryError::transient(format!("email render task failed: {e}")))?;
    let (rendered, msg, attachments) = match built {
        Ok(v) => v,
        Err((err_msg, _)) => return Err(record(&db, row, err_msg).await),
    };
    let attempts = row.attempts + 1;
    let outcome = match sender {
        Transport::Smtp(_) => {
            let transport = slice.smtp_transport().map_err(DeliveryError::transient)?;
            smtp::send(&transport, msg).await
        }
        Transport::Recording(r) => r.record(email_id, &msg, &row.to, &rendered, &attachments),
    };
    match outcome {
        Ok(()) => {
            let mut am: email::ActiveModel = row.into();
            am.sent = Set(true);
            am.sent_at = Set(Some(Utc::now()));
            am.attempts = Set(attempts);
            am.error = Set(None);
            am.secret_data = Set(None);
            am.update(&db).await.map_err(DeliveryError::transient)?;
            Ok(Delivery::Sent)
        }
        Err(f) => {
            tracing::warn!(email = email_id, error = %f.message, "email: send failed");
            let mut am: email::ActiveModel = row.into();
            am.attempts = Set(attempts);
            am.error = Set(Some(f.message.clone()));
            if let Err(e) = am.update(&db).await {
                tracing::warn!(email = email_id, error = %e, "email: recording the failure");
            }
            Err(if f.permanent {
                DeliveryError::permanent(REJECTED, f.message)
            } else {
                DeliveryError::transient(f.message)
            })
        }
    }
}

/// Mark email `email_id` failed and drop its secret data (the
/// `parton.email.markFailed` activity's work). A sent or missing email is
/// left alone. The reason the last attempt recorded wins over `reason`.
pub async fn fail(loaf: &Loaf, email_id: i64, reason: String) -> Result<(), DeliveryError> {
    let db = SeaOrmSlice::from_loaf(loaf).map_err(DeliveryError::transient)?;
    let Some(row) = email::Entity::find_by_id(id32(email_id)?)
        .one(&db)
        .await
        .map_err(DeliveryError::transient)?
    else {
        return Ok(());
    };
    if row.sent {
        return Ok(());
    }
    // the activity's own reason, when it recorded one, says more
    let reason = row.error.clone().unwrap_or(reason);
    let mut am: email::ActiveModel = row.into();
    am.failed = Set(true);
    am.secret_data = Set(None);
    am.error = Set(Some(reason));
    am.update(&db).await.map_err(DeliveryError::transient)?;
    Ok(())
}

/// What [`send_queued`] did with one email.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueuedOutcome {
    Sent,
    Failed,
}

/// Send every queued email (neither sent nor failed) now, the way
/// `sendEmail` would but without Temporal and without waiting: up to the
/// slice's [`EmailSlice::max_attempts`] tries each (no backoff, `schedule`
/// ignored), then [`fail`] after a permanent error or the last attempt.
/// For tests and tools; a running app sends through the workflow. Returns
/// each email id with what happened, in id order.
pub async fn send_queued(loaf: &Loaf) -> Result<Vec<(i64, QueuedOutcome)>, Error> {
    let db = SeaOrmSlice::from_loaf(loaf)?;
    let slice = loaf
        .get::<EmailSlice>()
        .ok_or_else(|| Error::msg("email: the email slice is not loaded"))?;
    if slice.sender().is_none() {
        return Err(Error::msg(
            "email: send_queued needs a transport (`EmailSlice::smtp` or `EmailSlice::fake`)",
        ));
    }
    let max = slice.max_attempts;
    let ids: Vec<i32> = email::Entity::find()
        .select_only()
        .column(email::Column::Id)
        .filter(email::Column::Sent.eq(false))
        .filter(email::Column::Failed.eq(false))
        .order_by_asc(email::Column::Id)
        .into_tuple()
        .all(&db)
        .await
        .handler_err()?;
    let mut out = Vec::with_capacity(ids.len());
    for id in ids {
        let id = i64::from(id);
        let mut tries = 0;
        let outcome = loop {
            tries += 1;
            match deliver(loaf, id).await {
                Ok(_) => break QueuedOutcome::Sent,
                Err(e) if e.permanent || tries >= max => {
                    fail(loaf, id, e.message)
                        .await
                        .map_err(|e| Error::msg(e.to_string()))?;
                    break QueuedOutcome::Failed;
                }
                Err(_) => {}
            }
        };
        out.push((id, outcome));
    }
    Ok(out)
}

/// The path a seed file's `template` points to, relative to the file.
pub(crate) fn relative(dir: &Path, p: &str) -> PathBuf {
    dir.join(p)
}

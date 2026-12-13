//! # parton-temporalize
//!
//! [temporalize](https://github.com/Azerothian/temporalize-rs) (Temporal
//! activities and workflows over ormize) as a parton slice.
//!
//! - **`DB_READY`** builds the engine over every slice's gqlize models
//!   ([`parton_data::DATA_MODELS`]) and the SeaORM connection. Its
//!   permission gate is SpiceDB's ormize plugin
//!   ([`parton_spicedb::SpiceDbPermissions`], refreshed on `READY` from
//!   SpiceDB for every role, and again whenever SpiceDB's `model` /
//!   `model_field` relationships change, plus every
//!   [`TemporalizeSlice::refresh_every`]); rows are row-level security's.
//!   Every call runs under RLS as `parton_data::APP_ROLE` (the system as the
//!   connecting role) unless [`TemporalizeSlice::rls`] names another role or
//!   [`TemporalizeSlice::without_rls`] turns it off (temporalize activates
//!   RLS from the config alone on Postgres).
//! - **Queues.** Each model's activities run on a queue of their own,
//!   temporalize's default naming with the prefix [`QUEUE_PREFIX`]:
//!   `parton.<Model>` (`parton.User`, `parton.SiteRole`); the functions on
//!   [`FUNCTION_QUEUE`] (`parton.functions`) unless a [`Function`] names its
//!   own; the generic workflows and `functionWorkflow` on the jam's
//!   workflow queue (`parton_temporal::workflow_queue`, `parton.workflows`),
//!   each scheduling its activity on its model's or function's queue.
//!   temporalize names each model's activities `<model-service>.<op>`
//!   (`user.count`, `site-role.findAll`: [`temporalize::model_service_name`]).
//!   [`TemporalizeSlice::queue`] puts every model on one queue instead.
//! - **`TEMPORAL_QUEUES`** adds the model and function queues, and
//!   **`TEMPORAL_WORKER`** registers the workflows on the workflow queue's
//!   worker and each queue's activities on its worker: a process polls what
//!   its `parton_temporal::QueueSet` picks.
//! - **Functions.** [`TEMPORALIZE_FUNCTIONS`]: slices contribute named
//!   [`Function`]s (`<service>.<verb>`; a function runs in one transaction,
//!   as the caller, under row-level security). A caller may call one when
//!   its role is granted `function:<service>/<verb>#call` in SpiceDB
//!   (`parton_spicedb::SpiceDbPermissions::may_call`; declare it in the
//!   authorization file's `roles.<role>.functions`); the system calls any.
//!   A refusal looks like an unknown function. [`TemporalizeSlice::call_function`]
//!   calls one through Temporal for a request's caller.
//! - **After-call hooks.** [`TEMPORALIZE_AFTER`]: emitted once per call
//!   (refused ones too) after its transaction, with a [`CallRecord`]: who
//!   called (only what parton verified), what, and how it ended.
//!
//! ## Contexts and validation
//!
//! A caller's context crosses Temporal inside workflow input, which anyone
//! who can start a workflow can write. So parton sends a **signed** context
//! ([`ContextSigner::sign`], or [`TemporalizeSlice::sign`]) naming only the
//! user, the host and whether it is the system. Pass it in your workflow's
//! input and hand it to `temporalize::temporal::ModelProxy`; every activity
//! request carries it.
//!
//! On the worker, before any request runs, this slice's hook:
//!
//! 1. verifies the signature and its expiry of the request's own `context`
//!    (anything else is refused, as `TemporalizeForbidden`, without saying
//!    why). A per-model activity may be called with the model left out (the
//!    activity names it); the context never may: Temporal headers
//!    ([`Origin::headers`]) are never read for it, so a header can neither
//!    stand in for a missing context nor override a signed one;
//! 2. reloads the user (missing or disabled: refused) and rebuilds the
//!    context through [`parton_core::CONTEXT_CREATE`], so role, site and
//!    site role come from the database, never from the payload;
//! 3. names the model as registered (temporalize matches a name
//!    case-insensitively; the waterfall sees `User`, never `uSeR`);
//! 4. runs the [`TEMPORALIZE_REQUEST`] waterfall: any slice can inspect the
//!    request with the rebuilt [`PartonContext`] and where it came from
//!    ([`RequestInfo`]), rewrite it, or refuse it by returning an error
//!    (a non-retryable `TemporalizeForbidden` carrying the handler's own
//!    message).
//!
//! ```ignore
//! #[on(TEMPORALIZE_REQUEST)]
//! async fn guard(self: Arc<Self>, info: Arc<RequestInfo>, req: Request) -> Result<Request, Error> {
//!     if info.op == Op::Destroy && !info.context.override_ {
//!         return Err(Error::msg("only the system deletes"));
//!     }
//!     Ok(req)
//! }
//! ```

use std::sync::{Arc, Mutex};

use parton_clock::{Clock, SliceClock};
use parton_core::{ContextRequest, PartonContext, UserRef};
use parton_data::{user, DataSlice};
use parton_sea_orm::{SeaOrmSlice, DB_READY};
use parton_spicedb::{ChangeWatcher, SpiceDbPermissions, SpiceDbSlice};
use parton_temporal::{TemporalSlice, TEMPORAL_QUEUES};
use parton_temporal::{WorkerOptions, TEMPORAL_WORKER};
use sandwich::Signal;
use sandwich::{events, slice, Error, Event, Loaf, ResultExt};
use sea_orm::EntityTrait;
use serde_json::Value;
use temporalize::names::ActivityConfig;
use temporalize::temporal::{ClientError, TemporalizeClient};

pub use temporalize;
pub use temporalize::{
    handler, Completion, ErrorType, Failure, Function, FunctionCx, Op, Origin, Request,
    Temporalize, Validation, OUT_OF_TIME,
};

pub mod fence;
mod signer;

pub use signer::{Caller, ContextSigner, Untrusted, DEFAULT_MAX_AGE};

/// The slice name.
pub const NAME: &str = "temporalize";

/// The prefix of every model's queue (`parton.<Model>`).
pub const QUEUE_PREFIX: &str = "parton";

/// The functions' queue, unless a [`Function`] names its own.
pub const FUNCTION_QUEUE: &str = "parton.functions";

/// The queue a model's activities run on (`parton.<Model>`).
pub fn model_queue(model: &str) -> String {
    format!("{QUEUE_PREFIX}.{model}")
}

/// Waterfall on `DB_READY`, before the engine is built: add your slice's
/// named functions. Each runs in one transaction as the caller (under
/// row-level security), refused unless the caller's role is granted
/// `function:<service>/<verb>#call` (the system always may).
///
/// ```ignore
/// #[on(TEMPORALIZE_FUNCTIONS)]
/// async fn functions(self: Arc<Self>, loaf: Loaf, mut f: Vec<Function>) -> Result<Vec<Function>, Error> {
///     f.push(Function::write("notes.archive", handler(move |cx, input| Box::pin(async move {
///         cx.run(Op::Update, Request::new("Note", Value::Null).where_(json!({"id": {"eq": input["id"]}}))
///             .input(json!({"archived": true}))).await
///     }))));
///     Ok(f)
/// }
/// ```
pub const TEMPORALIZE_FUNCTIONS: Event<Vec<Function>> = Event::new("temporalize:functions");

/// Emitted after every call (a model operation's or a function's
/// activity), refused ones too, once its transaction has committed or
/// rolled back: an audit trail, compensation, metrics. A handler's error is
/// logged; it never changes the call's answer.
pub const TEMPORALIZE_AFTER: Signal<CallRecord> = Signal::new("temporalize:after");

/// What [`TEMPORALIZE_AFTER`] handlers are told about a call.
#[derive(Debug, Clone)]
pub struct CallRecord {
    pub op: Op,
    /// The function's name, for [`Op::Function`].
    pub function: Option<String>,
    /// The model (as registered when known), for a model operation.
    pub model: String,
    /// The caller's context as parton rebuilt it, when the call passed
    /// verification (and the [`TEMPORALIZE_REQUEST`] waterfall); `None`
    /// when it was refused before that.
    pub context: Option<Value>,
    /// The acting user: the rebuilt context's, else (a call refused before
    /// it was rebuilt) the user its context names when parton's signature
    /// on it verifies; `None` when nothing verified names one.
    pub user_id: Option<i64>,
    /// Whether the call was made as the system.
    pub system: bool,
    /// Whether the call writes.
    pub mutating: bool,
    /// The request as it ran (or as it came, when refused before that).
    pub request: Request,
    pub origin: Origin,
    pub outcome: Result<Value, Failure>,
}

impl CallRecord {
    fn of(c: &Completion, signer: &ContextSigner) -> Self {
        let (context, user_id, system) = if c.validated {
            let ctx = c.request.context.clone();
            let user = parton_core::user_id(&ctx);
            let system = parton_core::is_override(&ctx);
            (Some(ctx), if system { None } else { user }, system)
        } else {
            match signer.verify(&c.request.context) {
                Ok(caller) => (None, caller.user_id, caller.system),
                Err(_) => (None, None, false),
            }
        };
        CallRecord {
            op: c.op,
            function: (c.op == Op::Function)
                .then(|| c.request.method.clone())
                .flatten(),
            model: c.request.model.clone(),
            context,
            user_id,
            system,
            mutating: c.mutating,
            request: c.request.clone(),
            origin: c.origin.clone(),
            outcome: c.outcome.clone(),
        }
    }

    /// Whether the call was refused (a caller error: not trusted, not
    /// permitted, unknown, invalid), as opposed to failing (or running out
    /// of time: `ErrorType::Unavailable`).
    pub fn refused(&self) -> bool {
        matches!(&self.outcome, Err(f) if f.refused())
    }
}

/// What [`TEMPORALIZE_REQUEST`] handlers are told about a request.
#[derive(Debug, Clone)]
pub struct RequestInfo {
    pub op: Op,
    /// The worker's queue and the workflow that scheduled the activity.
    pub origin: Origin,
    /// The caller, rebuilt from parton's data (the request's `context` is
    /// its JSON form).
    pub context: PartonContext,
}

/// Waterfall: every request, after its context is verified and rebuilt and
/// before it runs. Return the request (rewritten or not), or an error to
/// refuse it.
pub const TEMPORALIZE_REQUEST: Event<Request, RequestInfo> = Event::new("temporalize:request");

type Configure = Arc<dyn Fn(temporalize::Options) -> temporalize::Options + Send + Sync>;

/// The slice. See the [crate docs](crate).
pub struct TemporalizeSlice {
    signer: ContextSigner,
    clock: SliceClock,
    queue: Option<String>,
    configure: Option<Configure>,
    permissions: SpiceDbPermissions,
    from_spicedb: bool,
    rls: Option<String>,
    refresh_every: std::time::Duration,
    engine: std::sync::RwLock<Option<Arc<Temporalize>>>,
    watcher: Mutex<Option<Arc<ChangeWatcher>>>,
}

/// The SpiceDB types whose changes alter what a role reaches.
pub const PERMISSION_TYPES: [&str; 3] = ["model", "model_field", "function"];

fn forbidden(message: impl Into<String>) -> Failure {
    Failure::caller(ErrorType::Forbidden, message)
}

fn not_trusted() -> Failure {
    forbidden("temporalize: the caller's context is not trusted")
}

/// Verify, reload, rebuild, then the [`TEMPORALIZE_REQUEST`] waterfall.
async fn validate(loaf: Loaf, signer: ContextSigner, v: Validation) -> Result<Request, Failure> {
    let caller = signer.verify(&v.request.context).map_err(|e| {
        tracing::warn!(reason = %e, origin = ?v.origin, "temporalize: refused an untrusted context");
        not_trusted()
    })?;
    let base = if caller.system {
        PartonContext::system()
    } else if let Some(id) = caller.user_id {
        let db = SeaOrmSlice::from_loaf(&loaf).map_err(|e| Failure::transient(e.to_string()))?;
        let id32 = i32::try_from(id).map_err(|_| not_trusted())?;
        let row = user::Entity::find_by_id(id32)
            .one(&db)
            .await
            .map_err(|e| Failure::transient(e.to_string()))?;
        match row {
            Some(u) if !u.disabled => PartonContext::user(UserRef {
                id,
                user_name: u.user_name,
                email: u.email,
                role_id: u.role_id.map(i64::from),
            }),
            _ => {
                tracing::warn!(user = id, origin = ?v.origin, "temporalize: refused a missing or disabled user");
                return Err(not_trusted());
            }
        }
    } else {
        PartonContext::anonymous()
    };
    let context = base
        .create(
            &loaf,
            ContextRequest {
                hostname: caller.hostname,
                site_id: caller.site_id,
            },
        )
        .await
        .map_err(|e| Failure::transient(e.to_string()))?;
    let mut req = v.request;
    req.context = context.to_json();
    // temporalize resolves a model name case-insensitively after the hooks:
    // the waterfall sees the model's own name, so a guard matching
    // `req.model` cannot be passed by spelling it differently
    if let Some(engine) = loaf.get::<TemporalizeSlice>().and_then(|t| t.engine().ok()) {
        if let Some(name) = engine.resolve(&req.model) {
            req.model = name.to_string();
        }
    }
    loaf.execute(
        TEMPORALIZE_REQUEST,
        req,
        RequestInfo {
            op: v.op,
            origin: v.origin,
            context,
        },
    )
    .await
    .map_err(|e| forbidden(refusal(e)))
}

/// A function call's default activity options: one attempt, within the
/// call timeout (the workflow bounds it by what is left of that, so the
/// caller's wait and the function's start-to-close agree).
fn once(timeout: std::time::Duration) -> ActivityConfig {
    ActivityConfig {
        start_to_close_timeout: Some(timeout.into()),
        retry: Some(temporalize::names::RetryConfig {
            maximum_attempts: Some(1),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// A `TEMPORALIZE_REQUEST` handler's refusal: its own message, without
/// sandwich's wrapping (which names the event and the slice).
fn refusal(e: Error) -> String {
    match e {
        Error::Handler { source, .. } => source.to_string(),
        e => e.to_string(),
    }
}

#[slice(
    name = NAME,
    depends(SeaOrmSlice, DataSlice),
    allow(TEMPORALIZE_REQUEST, TEMPORALIZE_FUNCTIONS, TEMPORALIZE_AFTER)
)]
impl TemporalizeSlice {
    /// Signing with `key` (at least 32 random bytes, the same in every
    /// process that starts workflows or runs workers).
    pub fn new(key: impl Into<Vec<u8>>) -> Self {
        let slice = Self::from_env();
        slice.signer.set_key(key.into());
        slice
    }

    /// Signing with the app's `PARTON_SIGNING_KEY` ([`parton_config::AppConfig`]),
    /// read from the jam's environment (the process, a `.env` file,
    /// `Jam::with_env`) at `LOAD`. Unset, empty or whitespace-only, the
    /// slice fails to load naming `PARTON_SIGNING_KEY`; the same startup
    /// checks as [`TemporalizeSlice::new`] apply (a short or padded key is
    /// refused in production).
    pub fn from_env() -> Self {
        let clock = SliceClock::default();
        TemporalizeSlice {
            signer: ContextSigner::unkeyed().slice_clock(clock.clone()),
            clock,
            queue: None,
            configure: None,
            permissions: SpiceDbPermissions::new(),
            from_spicedb: true,
            rls: Some(parton_data::APP_ROLE.into()),
            refresh_every: std::time::Duration::from_secs(300),
            engine: std::sync::RwLock::new(None),
            watcher: Mutex::new(None),
        }
    }

    /// How long a signed context is valid (default [`DEFAULT_MAX_AGE`],
    /// 24 hours): longer than any workflow's retries.
    pub fn max_age(mut self, d: std::time::Duration) -> Self {
        self.signer = self.signer.max_age(d);
        self
    }

    /// Read the time (a signed context's `iat` / `exp`) from `clock`
    /// instead of the app's (`Jam::context(clock)`, else the system clock).
    pub fn clock(mut self, clock: Clock) -> Self {
        self.clock = SliceClock::fixed(clock);
        self.signer = self.signer.slice_clock(self.clock.clone());
        self
    }

    /// Re-read every role's permissions at least this often (default 5
    /// minutes), besides after each SpiceDB change to `model` /
    /// `model_field`.
    pub fn refresh_every(mut self, d: std::time::Duration) -> Self {
        self.refresh_every = d;
        self
    }

    /// Serve every model (and the functions) on this one queue, instead of
    /// a queue per model (`parton.<Model>`) and [`FUNCTION_QUEUE`].
    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = Some(queue.into());
        self
    }

    /// Adjust the temporalize options (per-model queues, read-only, RLS).
    /// The queue naming, permission resolution and this slice's hook are
    /// set first; hooks you add run after it.
    pub fn options<F>(mut self, f: F) -> Self
    where
        F: Fn(temporalize::Options) -> temporalize::Options + Send + Sync + 'static,
    {
        self.configure = Some(Arc::new(f));
        self
    }

    /// The signer, to sign contexts for workflow input.
    pub fn signer(&self) -> &ContextSigner {
        &self.signer
    }

    /// `ctx` calling on `hostname`, signed.
    pub fn sign(&self, ctx: &PartonContext, hostname: Option<&str>) -> Value {
        self.signer.sign(ctx, hostname)
    }

    /// The engine, once `DB_READY` has built it.
    pub fn engine(&self) -> Result<Arc<Temporalize>, Error> {
        self.engine
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| Error::NotReady("the temporalize engine".into()))
    }

    /// Use these permissions as they are, instead of reading SpiceDB
    /// (tools and tests; the gate is still SpiceDB's plugin).
    pub fn permissions(mut self, p: SpiceDbPermissions) -> Self {
        self.permissions = p;
        self.from_spicedb = false;
        self
    }

    /// Run every call under Postgres row-level security as `app_role`
    /// (the default: `parton_data::APP_ROLE`).
    pub fn rls(mut self, app_role: impl Into<String>) -> Self {
        self.rls = Some(app_role.into());
        self
    }

    /// Run calls as the connecting role, outside row-level security (tools
    /// and apps without RLS policies; on Postgres every caller then sees
    /// every row its permission plugin lets it reach).
    pub fn without_rls(mut self) -> Self {
        self.rls = None;
        self
    }

    /// The functions' permission cache's answer: whether `context` (a
    /// rebuilt request context) may call the function `name`.
    pub fn may_call(&self, context: &Value, name: &str) -> bool {
        self.permissions.may_call(context, name)
    }

    /// Call the function `name` with `input` for `caller` (a request's
    /// context, `PartonContext::to_json`: its user and site are signed, the
    /// worker rebuilds the rest) through Temporal (`functionWorkflow` on the
    /// workflow queue, the function's activity on its queue), and wait for
    /// its answer. Tried once unless `options` say otherwise: a function's
    /// caller sees its failure. A refused or failed call is a
    /// [`ClientError`] (`kind` set for a caller error).
    ///
    /// The wait is bounded by the call timeout
    /// (`parton_temporal::call_timeout`, `PARTON_TEMPORAL_CALL_TIMEOUT`,
    /// 30 s by default): when no worker finishes the call in time it fails
    /// with `kind: Some(ErrorType::Unavailable)` and temporalize's
    /// `OUT_OF_TIME` message, and it never runs afterwards (the workflow's
    /// execution timeout; the function rolls back rather than commit past
    /// its activity's deadline). Only a commit already under way at the
    /// deadline can still land; to know, see
    /// [`TemporalizeSlice::call_function_as`].
    pub async fn call_function(
        &self,
        loaf: &Loaf,
        caller: &Value,
        name: &str,
        input: Value,
        options: Option<ActivityConfig>,
    ) -> Result<Value, ClientError> {
        self.call_function_as(loaf, caller, name, input, options, None)
            .await
    }

    /// [`TemporalizeSlice::call_function`] under the workflow id
    /// `workflow_id` (`None`: a fresh `parton-fn-…` one). Under an id
    /// starting [`fence::WRITE_FENCE_PREFIX`] (unique per call), a
    /// `Function::write` records itself in its own transaction just before
    /// it commits (parton's commit fence), so a caller whose call failed
    /// other than as refused ([`ErrorType::Unavailable`], a lost workflow,
    /// [`ClientError::lost`], or the workflow's own failure) learns what it
    /// came to with [`fence::take`]: committed (with its answer), abandoned
    /// (nothing saved, and no late commit can succeed) or unknown. See
    /// [`fence`].
    pub async fn call_function_as(
        &self,
        loaf: &Loaf,
        caller: &Value,
        name: &str,
        input: Value,
        options: Option<ActivityConfig>,
        workflow_id: Option<String>,
    ) -> Result<Value, ClientError> {
        let fail = |m: String| ClientError::new(None, m);
        let engine = self.engine().map_err(|e| fail(e.to_string()))?;
        let client = TemporalSlice::client_from_loaf(loaf).map_err(|e| fail(e.to_string()))?;
        let timeout = parton_temporal::call_timeout(loaf);
        let context = self.sign_caller(caller);
        let request = Request::function(name, context)
            .input(input)
            .activity_options(options.unwrap_or_else(|| once(timeout)));
        TemporalizeClient::new(client, engine.queue_map().clone())
            .workflow_id_prefix("parton-fn-")
            .call_timeout(timeout)
            .run(Op::Function, request, workflow_id)
            .await
    }

    /// A request context (`PartonContext::to_json`) signed for Temporal:
    /// the system as the system, else the user (by id) and the site (by
    /// id); never its role, which the worker looks up.
    pub fn sign_caller(&self, caller: &Value) -> Value {
        if parton_core::is_override(caller) {
            return self.sign(&PartonContext::system(), None);
        }
        let id_of = |key: &str| caller.get(key)?.get("id")?.as_i64();
        let base = match id_of("user") {
            Some(id) => PartonContext::user(UserRef {
                id,
                user_name: String::new(),
                email: None,
                role_id: None,
            }),
            None => PartonContext::anonymous(),
        };
        self.signer.sign_for_site(&base, None, id_of("site"))
    }

    /// Re-read every role's permissions from SpiceDB (after a grant on
    /// `model:*` changes).
    pub async fn refresh_roles(&self, loaf: &Loaf) -> Result<(), Error> {
        if !self.from_spicedb {
            return Ok(());
        }
        let authz = loaf
            .get::<SpiceDbSlice>()
            .ok_or_else(|| Error::missing(parton_spicedb::slice::NAME))?
            .authz()?;
        let roles: Vec<i64> = parton_core::roles(loaf)
            .await?
            .iter()
            .map(|r| r.id)
            .collect();
        self.permissions
            .refresh(&authz, &roles)
            .await
            .map_err(Error::handler)
    }

    /// The app's clock, unless [`Self::clock`] set one; and the signing
    /// key's rules: an empty (or whitespace-only) key fails the load
    /// everywhere, and a key shorter than
    /// [`parton_config::MIN_SIGNING_KEY_LEN`] bytes or with surrounding
    /// whitespace is refused in production (a startup check, a warning
    /// elsewhere).
    #[on(events::LOAD)]
    async fn load_clock(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        // `from_env`: the app's key, from the jam
        if !self.signer.has_key() {
            let app = parton_config::AppConfig::of(&loaf)?;
            let key = app.signing_key.as_ref().ok_or_else(|| {
                Error::Section(sandwich::SectionError::missing(
                    parton_config::AppConfig::NAME,
                    parton_config::SIGNING_KEY_VAR,
                ))
            })?;
            self.signer.set_key(key.expose().clone().into_bytes());
        }
        if self.signer.key_is_empty() {
            return Err(Error::msg(
                "temporalize: the signing key (PARTON_SIGNING_KEY) is empty",
            ));
        }
        self.clock.adopt(&loaf);
        let len = self.signer.key_len();
        let padded = self.signer.key_has_surrounding_whitespace();
        parton_config::check(&loaf, NAME, move |c| {
            if len < parton_config::MIN_SIGNING_KEY_LEN {
                c.refuse(
                    parton_config::SIGNING_KEY_VAR,
                    format!(
                        "the context signing key is shorter than {} bytes",
                        parton_config::MIN_SIGNING_KEY_LEN
                    ),
                );
            }
            if padded {
                c.refuse(
                    parton_config::SIGNING_KEY_VAR,
                    "the context signing key has whitespace at either end",
                );
            }
        })
    }

    #[on(DB_READY)]
    async fn ready(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let registry = Arc::new(parton_data::registry(&loaf).await?);
        let pool = gqlize::ormize::adapter::sea_orm::pool(SeaOrmSlice::from_loaf(&loaf)?);
        let permissions = self.permissions.clone();
        let may_call = self.permissions.clone();
        let signer = self.signer.clone();
        let hook_loaf = loaf.clone();
        let after_loaf = loaf.clone();
        let after_signer = self.signer.clone();
        let mut options = temporalize::Options {
            queue_prefix: Some(QUEUE_PREFIX.into()),
            include_datasource: false,
            function_queue: Some(FUNCTION_QUEUE.into()),
            workflow_queue: Some(parton_temporal::workflow_queue(&loaf)),
            ..Default::default()
        }
        // SpiceDB's plugin: the system is not gated, an unknown role gets
        // nothing
        .resolve_permission(move |ctx| permissions.for_context(ctx))
        .authorize_function(move |ctx, name| may_call.may_call(ctx, name))
        .validate(move |v| validate(hook_loaf.clone(), signer.clone(), v))
        .after(move |c| {
            let record = CallRecord::of(&c, &after_signer);
            let loaf = after_loaf.clone();
            async move {
                if let Err(e) = loaf.emit(TEMPORALIZE_AFTER, record).await {
                    tracing::error!(error = %e, "temporalize: an after-call hook failed");
                }
            }
        });
        if let Some(queue) = &self.queue {
            options.function_queue = Some(queue.clone());
            let queue = queue.clone();
            options.queue_name = Some(Arc::new(move |_| queue.clone()));
        }
        if let Some(role) = &self.rls {
            options = options.rls(parton_data::rls_config(role));
        }
        // the write fence (claimed writes that time out are answered
        // truthfully): Postgres only
        if pool.backend() == gqlize::ormize::adapter::Backend::Postgres {
            fence::install(&SeaOrmSlice::from_loaf(&loaf)?)
                .await
                .map_err(|e| Error::msg(format!("temporalize: installing the write fence: {e}")))?;
            options = options.commit_fence(|c| Box::pin(fence::record(c)));
        }
        if let Some(f) = &self.configure {
            options = f(options);
        }
        let mut engine = Temporalize::new(registry, pool, options);
        for f in loaf.execute(TEMPORALIZE_FUNCTIONS, Vec::new(), ()).await? {
            engine = engine.function(f).map_err(|e| Error::msg(e.message))?;
        }
        *self.engine.write().unwrap_or_else(|e| e.into_inner()) = Some(Arc::new(engine));
        Ok(())
    }

    /// The model and function queues (the workflow queue is the temporal
    /// slice's own).
    #[on(TEMPORAL_QUEUES)]
    async fn queues(self: Arc<Self>, mut q: Vec<String>) -> Result<Vec<String>, Error> {
        q.extend(self.engine()?.queue_map().queues());
        Ok(q)
    }

    /// A request that calls a function waits on its queue (the workflow
    /// queue is the temporal slice's own).
    #[on(parton_temporal::TEMPORAL_AWAITED)]
    async fn awaited(self: Arc<Self>, mut q: Vec<String>) -> Result<Vec<String>, Error> {
        let engine = self.engine()?;
        for f in engine.functions() {
            if let Some(queue) = engine.queue_map().queue_for_function(f.name()) {
                q.push(queue.to_string());
            }
        }
        Ok(q)
    }

    /// The names of the functions a role can be granted (for the
    /// authorization file's checks).
    #[on(parton_spicedb::AUTHZ_FUNCTIONS)]
    async fn function_names(
        self: Arc<Self>,
        loaf: Loaf,
        mut names: Vec<String>,
    ) -> Result<Vec<String>, Error> {
        match self.engine() {
            Ok(e) => names.extend(e.functions().map(|f| f.name().to_string())),
            Err(_) => names.extend(
                loaf.execute(TEMPORALIZE_FUNCTIONS, Vec::new(), ())
                    .await?
                    .iter()
                    .map(|f| f.name().to_string()),
            ),
        }
        Ok(names)
    }

    /// The `model` definition SpiceDB's permission plugin reads.
    #[on(parton_spicedb::SPICEDB_SCHEMA)]
    async fn authz_schema(
        self: Arc<Self>,
        s: parton_spicedb::AuthzSchema,
    ) -> Result<parton_spicedb::AuthzSchema, Error> {
        Ok(parton_spicedb::function_schema(
            parton_spicedb::model_schema(s),
        ))
    }

    /// Roles seeded by other slices' `DB_READY` exist by now. Then follow
    /// SpiceDB: a change to `model` / `model_field` re-reads every role.
    #[on(events::READY)]
    async fn roles_ready(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        self.refresh_roles(&loaf).await?;
        if !self.from_spicedb {
            return Ok(());
        }
        let authz = loaf
            .get::<SpiceDbSlice>()
            .ok_or_else(|| Error::missing(parton_spicedb::slice::NAME))?
            .authz()?;
        let me = Arc::downgrade(&self);
        let watcher =
            ChangeWatcher::spawn(authz, &PERMISSION_TYPES, self.refresh_every, move || {
                let (me, loaf) = (me.clone(), loaf.clone());
                async move {
                    match me.upgrade() {
                        Some(me) => me.refresh_roles(&loaf).await.map_err(|e| e.to_string()),
                        None => Ok(()),
                    }
                }
            });
        let old = self
            .watcher
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .replace(watcher);
        if let Some(old) = old {
            old.stop().await;
        }
        Ok(())
    }

    /// The generic workflows on the workflow queue's worker; each model or
    /// function queue's activities on its worker.
    #[on(TEMPORAL_WORKER)]
    async fn worker(self: Arc<Self>, mut opts: WorkerOptions) -> Result<WorkerOptions, Error> {
        let engine = self.engine()?;
        let queue = opts.task_queue.clone();
        if engine.queue_map().workflow_queue.as_deref() == Some(queue.as_str()) {
            temporalize::temporal::register_workflows(&mut opts).handler_err()?;
        }
        temporalize::temporal::register_activities(&mut opts, engine, &queue);
        Ok(opts)
    }

    /// Stops following SpiceDB and drops the engine (its hook holds the
    /// loaf).
    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>) -> Result<(), Error> {
        let watcher = self
            .watcher
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(w) = watcher {
            w.stop().await;
        }
        self.engine
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        Ok(())
    }
}

//! # parton-temporalize
//!
//! [temporalize](https://github.com/Azerothian/temporalize-rs) (Temporal
//! activities and workflows over ormize) as a parton slice.
//!
//! - **`DB_READY`** builds the engine over every slice's gqlize models
//!   ([`parton_data::DATA_MODELS`]) and the SeaORM connection. Its
//!   permission gate is SpiceDB's ormize plugin
//!   ([`parton_spicedb::SpiceDbPermissions`], refreshed on `READY` from
//!   SpiceDB for every role); rows are row-level security's. With
//!   [`TemporalizeSlice::rls`], each call runs under RLS.
//! - **`TEMPORAL_WORKER`** registers the activities and generic workflows on
//!   the worker for [`TemporalizeSlice::queue`] (default `parton.models`;
//!   run `TemporalSlice::worker("parton.models")`).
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
//! 1. verifies the signature (anything else is refused, as
//!    `TemporalizeForbidden`, without saying why);
//! 2. reloads the user (missing or disabled: refused) and rebuilds the
//!    context through [`parton_core::CONTEXT_CREATE`], so role, site and
//!    site role come from the database, never from the payload;
//! 3. runs the [`TEMPORALIZE_REQUEST`] waterfall: any slice can inspect the
//!    request with the rebuilt [`PartonContext`] and where it came from
//!    ([`RequestInfo`]), rewrite it, or refuse it by returning an error
//!    (a non-retryable `TemporalizeForbidden` carrying the error's message).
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

use parton_core::{ContextRequest, PartonContext, UserRef};
use parton_data::{user, DataSlice};
use parton_sea_orm::{SeaOrmSlice, DB_READY};
use parton_spicedb::{SpiceDbPermissions, SpiceDbSlice};
use parton_temporal::{WorkerOptions, TEMPORAL_WORKER};
use sandwich::{events, slice, Error, Event, Loaf, ResultExt};
use sea_orm::EntityTrait;
use serde_json::Value;

pub use temporalize;
pub use temporalize::{ErrorType, Failure, Op, Origin, Request, Temporalize, Validation};

mod signer;

pub use signer::{Caller, ContextSigner, Untrusted};

/// The slice name.
pub const NAME: &str = "temporalize";

/// The default task queue every model is served on.
pub const DEFAULT_QUEUE: &str = "parton.models";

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
    queue: String,
    configure: Option<Configure>,
    permissions: SpiceDbPermissions,
    from_spicedb: bool,
    rls: Option<String>,
    engine: Mutex<Option<Arc<Temporalize>>>,
}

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
    .map_err(|e| forbidden(e.to_string()))
}

#[slice(name = NAME, depends(SeaOrmSlice, DataSlice), allow(TEMPORALIZE_REQUEST))]
impl TemporalizeSlice {
    /// Signing with `key` (at least 32 random bytes, the same in every
    /// process that starts workflows or runs workers).
    pub fn new(key: impl Into<Vec<u8>>) -> Self {
        TemporalizeSlice {
            signer: ContextSigner::new(key),
            queue: DEFAULT_QUEUE.into(),
            configure: None,
            permissions: SpiceDbPermissions::new(),
            from_spicedb: true,
            rls: None,
            engine: Mutex::new(None),
        }
    }

    /// The task queue every model is served on (default
    /// [`DEFAULT_QUEUE`]).
    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = queue.into();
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
            .lock()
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
    /// (`parton_data::APP_ROLE`).
    pub fn rls(mut self, app_role: impl Into<String>) -> Self {
        self.rls = Some(app_role.into());
        self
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

    #[on(DB_READY)]
    async fn ready(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let registry = Arc::new(
            parton_data::models(&loaf)
                .await?
                .registry()
                .map_err(|e| Error::msg(e.0))?,
        );
        let pool = gqlize::ormize::adapter::sea_orm::pool(SeaOrmSlice::from_loaf(&loaf)?);
        let queue = self.queue.clone();
        let permissions = self.permissions.clone();
        let signer = self.signer.clone();
        let hook_loaf = loaf.clone();
        let mut options = temporalize::Options {
            queue_name: Some(Arc::new(move |_| queue.clone())),
            ..Default::default()
        }
        // SpiceDB's plugin: the system is not gated, an unknown role gets
        // nothing
        .resolve_permission(move |ctx| permissions.for_context(ctx))
        .validate(move |v| validate(hook_loaf.clone(), signer.clone(), v));
        if let Some(role) = &self.rls {
            options = options.rls(parton_data::rls_config(role));
        }
        if let Some(f) = &self.configure {
            options = f(options);
        }
        let engine = Arc::new(Temporalize::new(registry, pool, options));
        *self.engine.lock().unwrap_or_else(|e| e.into_inner()) = Some(engine);
        Ok(())
    }

    /// The `model` definition SpiceDB's permission plugin reads.
    #[on(parton_spicedb::SPICEDB_SCHEMA)]
    async fn authz_schema(
        self: Arc<Self>,
        s: parton_spicedb::AuthzSchema,
    ) -> Result<parton_spicedb::AuthzSchema, Error> {
        Ok(parton_spicedb::model_schema(s))
    }

    /// Roles seeded by other slices' `DB_READY` exist by now.
    #[on(events::READY)]
    async fn roles_ready(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        self.refresh_roles(&loaf).await
    }

    #[on(TEMPORAL_WORKER)]
    async fn worker(self: Arc<Self>, mut opts: WorkerOptions) -> Result<WorkerOptions, Error> {
        let engine = self.engine()?;
        let queue = opts.task_queue.clone();
        if engine.queue_map().by_queue.contains_key(&queue) {
            temporalize::temporal::register(&mut opts, engine, &queue, false).handler_err()?;
        }
        Ok(opts)
    }

    /// Drops the engine (its hook holds the loaf).
    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>) -> Result<(), Error> {
        self.engine.lock().unwrap_or_else(|e| e.into_inner()).take();
        Ok(())
    }
}

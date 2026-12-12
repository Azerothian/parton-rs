//! # parton-auth-local
//!
//! Local login for parton apps (the TS `auth-local` module): a user name or
//! email and a password, into the **same** session the OIDC login
//! (`parton-axum-oauth`) uses, so the rest of parton cannot tell them apart.
//!
//! - `POST {prefix}/login` (`/auth.api/login`, as `@parton/ui` calls it):
//!   `{"username", "password"}` as JSON. `200` with the user
//!   (`{id, userName, firstName, lastName, email, disabled, role}`), or
//!   `401 {"error": "Invalid username or password"}` whatever went wrong
//!   (unknown user, wrong password, disabled user, no local password); the
//!   reason is logged, never answered. `429` when rate limited.
//! - `POST {prefix}/logout`, as `application/json` or with a non-empty
//!   `X-Requested-With` / `GraphQL-Require-Preflight` header (a `GET` is
//!   `405`, another form `415`: no other site can log a user out): deletes
//!   the session from the store and answers `303` to `/`, or
//!   `200 {"redirect": "/"}` to `Accept: application/json` (served by
//!   `OAuthSlice` instead when its login is on the same prefix: the same
//!   session, the same flush, the provider's end-session URL).
//! - `POST {prefix}/forgot-password` `{"username"}` (a user name or email):
//!   always `200 {"ok": true}`; if an enabled user with an email address
//!   matches and has a local password, a single-use reset link (a random
//!   256-bit token; only its SHA-256 is stored, the raw token rides in the
//!   queued mail's secret data until it is sent;
//!   [`AuthLocalSlice::reset_ttl`], 1 h by default) is mailed through
//!   `parton-email` (template [`AuthLocalSlice::reset_template`]). A user
//!   **without** a local password (created by an SSO login, or migrated
//!   without a usable hash) gets one only as
//!   [`AuthLocalSlice::reset_sets_first_password`] allows ([`FirstPassword`]:
//!   never, by default; the link then sets their first password, the mail
//!   to their address being the proof they own it), and
//!   [`AuthLocalSlice::first_password_excludes`] does not exclude (staff,
//!   say: they get a password only from an admin); one it leaves out
//!   because they sign in with SSO is mailed
//!   [`AuthLocalSlice::sso_reset_template`] instead (if set: "sign in with
//!   SSO"). The work runs after the answer, so neither the answer nor its
//!   timing says whether the account exists, or which mail it got.
//! - `POST {prefix}/reset-password` `{"token", "password"}`: sets the
//!   password and uses the token up (`200 {"ok": true}`); an unknown, used or
//!   expired token, a disabled user, a user whose email address is no longer
//!   the one the link was mailed to (the row keeps it: `sent_to`; trimmed,
//!   case-insensitive), or a first password the policy no longer allows (the
//!   user signs in with SSO since), is `400` with one message. Disabling a
//!   user deletes their unused links (a trigger on `users`, so every way of
//!   disabling one does it): re-enabled, they ask again.
//! - `GET {prefix}/password`: for the signed-in user (local or OIDC login;
//!   `401` otherwise), which password options apply to their own account:
//!   `{"local"` (they have a local password), `"sso"` (they are linked to an
//!   SSO subject), `"reset"}` (a forgot-password request would mail them a
//!   link that sets one), for a profile page to offer the right one. Their
//!   own account only: the login's answers stay generic.
//! - Admins: `setPassword(userId: Int!, password: String!): Boolean` in the
//!   GraphQL schema of [`AuthLocalSlice::admin_roles`]; it hashes the
//!   password and runs `setPasswordWorkflow` with a system context (a
//!   system-only core mutation: a user's signed context is refused). System
//!   code calls [`set_password`] / [`import_hash`] directly.
//!
//! **Sessions.** A login stores a `parton_axum_oauth::SessionUser` under
//! `parton.oauth.user`, like the OIDC callback: a new session id first
//! ([`parton_axum_oauth::begin_session`]), the user's parton id in the
//! `parton:user_id` claim, `parton:auth = "local"`, lasting
//! [`AuthLocalSlice::session_ttl`] (8 h) and not refreshed. A layer (outside
//! `parton-graphql`'s `ContextSlice`) puts the logged-in user in each
//! request as a `UserRef`, re-reading the user every request: a user
//! disabled or deleted since the login is logged out.
//!
//! **Passwords** are argon2id ([`HashParams`]: 19 MiB, 2 iterations, 1 lane by
//! default). Legacy bcrypt hashes (the old SNP app's
//! `@vostro/c2-module-core`: `$2b$05$...`) verify and are replaced by
//! argon2id at the first successful login; so are argon2id hashes with other
//! parameters. A login for an unknown user verifies a dummy hash, so it
//! takes as long as a wrong password.
//!
//! **Rate limits** (in the database, `auth_rate_limits`: shared by every
//! replica and kept across restarts; one atomic upsert per count): failed
//! logins per account name (5 per 15 min) and per client address (30 per
//! 15 min), counted for unknown names too, so a `429` says nothing about
//! the account; forgot-password requests per address (10 per hour) and
//! mails per account (3 per hour, silently). The client address is the
//! axum slice's [`ClientIp`]: the peer's (`ConnectInfo`), or, behind a
//! proxy given to `AxumSlice::trusted_proxies` (`PARTON_TRUSTED_PROXIES`,
//! or `TRUSTED_PROXIES`, CIDR blocks), the rightmost `X-Forwarded-For`
//! entry that is not a trusted proxy, so every client gets its own limit
//! and a client's own header changes nothing. The blocks must contain
//! **only the proxies**: a client whose own address is in a trusted block
//! is skipped like a proxy, so the entry to its left (one it wrote itself)
//! becomes its address, and it can pick its limit.
//!
//! Precedence, so apps configured before the axum slice took this over
//! keep their answer: [`AuthLocalSlice::trusted_proxies`] when not empty
//! (this slice only), then [`AuthLocalSlice::trust_forwarded_for`], then
//! the axum slice's [`ClientIp`], then the peer.
//!
//! **CSRF.** Every `POST` must be `application/json` (anything else is
//! `415`): a cross-site form cannot send that without a CORS preflight.
//!
//! **Configuration.** [`AuthLocalSlice::new`] never reads the environment;
//! [`AuthLocalSlice::from_env`] reads the [`AuthLocalConfig`] section on
//! `LOAD`: `PARTON_RESET_URL` (alias `RESET_URL`) enables forgot / reset
//! password unless [`AuthLocalSlice::reset_url`] set a page. Startup check
//! (`parton-config`): a reset page that is not `https://` and leads to a
//! host other than `localhost`, `127.0.0.0/8` or `::1` is refused in
//! production, a warning elsewhere.

use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{ConnectInfo, Request, State};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE, RETRY_AFTER};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use chrono::Utc;
use gqlize::schema::ExtendField;
use gqlize::SchemaOptions;
use parton_axum::{AxumSlice, HTTP_LAYERS, HTTP_ROUTES};
use parton_axum_oauth::{AuthSource, AuthUser, OAuthSlice, SessionHandle, SessionUser};
use parton_clock::{Clock, SliceClock};
use parton_core::{ContextRequest, PartonContext, RoleRef, UserRef};
use parton_data::{user, DataSlice};
use parton_email::{EmailSlice, NewEmail};
use parton_graphql::GRAPHQL_OPTIONS;
use parton_sea_orm::ddl::{DdlObject, StartupDdl};
use parton_sea_orm::{Db, SeaOrmSlice, DB_READY, DB_SCHEMA};
use parton_temporal::{TemporalSlice, WorkerOptions, TEMPORAL_QUEUES, TEMPORAL_WORKER};
use parton_temporalize::TemporalizeSlice;
use parton_workflows::{CORE_QUEUE, PARTON_USER_ID_CLAIM};
use sandwich::{events, slice, Error, Loaf, ResultExt};
use sea_orm::sea_query::{Expr, ExprTrait, Func};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DbBackend, EntityTrait, QueryFilter,
    QuerySelect, SchemaBuilder, Set, TransactionTrait,
};
use serde::Deserialize;
use serde_json::{json, Value};

pub mod activities;
mod config;
pub mod entities;
pub mod hash;
mod limit;
pub mod workflows;
pub use workflows as workflow;

/// The trusted proxies' types, which now live in `parton-axum` (kept here
/// so `parton_auth_local::proxy::Cidr` still names them).
pub mod proxy {
    pub use parton_axum::{Cidr, CidrError};
}

pub use activities::{AuthLocalActivities, SetPasswordInput};
pub use config::{redact_url, AuthLocalConfig, RESET_URL_VAR};
pub use entities::{password_reset, user_password};
pub use hash::{HashParams, Hasher, Scheme, Verified};
pub use limit::RateLimit;

pub use parton_axum::{Cidr, CidrError, ClientIp};
pub use workflows::{register_workflows, SetPasswordWorkflow};

/// The slice name.
pub const NAME: &str = "auth-local";

/// The claim that marks a session as a local login.
pub const AUTH_CLAIM: &str = "parton:auth";

/// The one answer to a failed login.
pub const LOGIN_FAILED: &str = "Invalid username or password";

/// The one answer to a bad reset.
pub const RESET_FAILED: &str = "The reset link is invalid or has expired";

/// The largest password accepted (bytes): hashing is expensive, and bcrypt
/// only reads 72 bytes anyway.
pub const MAX_PASSWORD_BYTES: usize = 1024;

/// Whom a forgot-password request may mail a link that sets a **first**
/// local password (users who have one always get a reset link). See
/// [`AuthLocalSlice::reset_sets_first_password`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FirstPassword {
    /// Nobody: only users with a local password get a link (the default).
    #[default]
    Never,
    /// A user without one, unless they sign in with SSO (`users.subject`
    /// set): those are mailed [`AuthLocalSlice::sso_reset_template`]
    /// instead, and a link never gives them a local password.
    UnlessSso,
    /// Any enabled user with an email address.
    Always,
}

/// Who [`AuthLocalSlice::first_password_excludes`] keeps from a first
/// password by mail: `Ok(true)` excludes the user (an error does too).
pub type FirstPasswordExclude = Arc<
    dyn Fn(Loaf, user::Model) -> futures::future::BoxFuture<'static, Result<bool, Error>>
        + Send
        + Sync,
>;

/// What a forgot-password request does for a user.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResetFor {
    /// A reset link (`first`: it sets their first password).
    Link { first: bool },
    /// The "sign in with SSO" mail.
    Sso,
    /// Nothing.
    Nothing,
}

impl FirstPassword {
    fn allows(self, u: &user::Model) -> bool {
        match self {
            FirstPassword::Never => false,
            FirstPassword::UnlessSso => !has_subject(u),
            FirstPassword::Always => true,
        }
    }
}

fn has_subject(u: &user::Model) -> bool {
    u.subject.as_deref().is_some_and(|s| !s.trim().is_empty())
}

/// The local login slice. See the [crate docs](crate).
pub struct AuthLocalSlice {
    prefix: String,
    session_ttl: Duration,
    reset_url: Option<String>,
    /// [`AuthLocalSlice::from_env`]: read [`AuthLocalConfig`] on `LOAD`.
    from_env: bool,
    /// `PARTON_RESET_URL`, when the builder set none.
    env_reset_url: OnceLock<String>,
    reset_template: String,
    reset_ttl: Duration,
    first_password: FirstPassword,
    first_password_exclude: Option<FirstPasswordExclude>,
    sso_template: Option<String>,
    admin_roles: Vec<String>,
    min_password: usize,
    account_limit: RateLimit,
    ip_limit: RateLimit,
    forgot_ip_limit: RateLimit,
    forgot_account_limit: RateLimit,
    trust_forwarded_for: bool,
    trusted_proxies: Vec<Cidr>,
    queue: String,
    hasher: Hasher,
    /// Caps concurrent Argon2id `spawn_blocking` tasks so bursts cannot OOM.
    hash_permits: Arc<tokio::sync::Semaphore>,
    limiter: limit::Limiter,
    clock: SliceClock,
    background_tasks: tokio::sync::watch::Sender<usize>,
}

impl Default for AuthLocalSlice {
    fn default() -> Self {
        Self::new()
    }
}

/// The JSON body of a refusal.
fn refuse(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({ "error": message }))).into_response()
}

fn unavailable() -> Response {
    refuse(StatusCode::SERVICE_UNAVAILABLE, "Service Unavailable")
}

fn too_many(wait: Duration) -> Response {
    let mut res = refuse(
        StatusCode::TOO_MANY_REQUESTS,
        "Too many attempts; try again later",
    );
    if let Ok(v) = HeaderValue::from_str(&std::cmp::max(wait.as_secs(), 1).to_string()) {
        res.headers_mut().insert(RETRY_AFTER, v);
    }
    res
}

fn ok() -> Response {
    Json(json!({ "ok": true })).into_response()
}

/// A JSON body of at most 16 KiB, or the response to send instead.
async fn json_body<T: for<'de> Deserialize<'de>>(req: Request) -> Result<T, Response> {
    let is_json = req
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|v| {
            v.split(';')
                .next()
                .unwrap_or("")
                .trim()
                .eq_ignore_ascii_case("application/json")
        })
        .unwrap_or(false);
    if !is_json {
        return Err(refuse(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Send the request as application/json.",
        ));
    }
    let bytes: Bytes = axum::body::to_bytes(req.into_body(), 16 * 1024)
        .await
        .map_err(|_| refuse(StatusCode::PAYLOAD_TOO_LARGE, "The request is too large."))?;
    serde_json::from_slice(&bytes).map_err(|_| refuse(StatusCode::BAD_REQUEST, "Bad request."))
}

/// How a user name / email is compared: trimmed, lowercase.
fn normalize(name: &str) -> String {
    name.trim().to_lowercase()
}

/// Two email addresses are the same: trimmed, case-insensitive.
fn same_address(a: &str, b: &str) -> bool {
    a.trim().to_lowercase() == b.trim().to_lowercase()
}

/// [`AuthLocalSlice`]'s trigger on Postgres: disabling a user deletes their
/// unused reset links (a security definer: the request role that disables
/// the user has no grant on `password_resets`). Run as a
/// [`StartupDdl`](parton_sea_orm::ddl::StartupDdl) of the security class
/// ([`disable_trigger_ddl`]): skipped when the trigger and function are
/// current (no lock on `users`), else under a lock timeout, retried, and
/// start fails if it cannot be applied (see `parton_sea_orm::ddl`).
const POSTGRES_DISABLE_FUNCTION: &str = "CREATE OR REPLACE FUNCTION auth_local_revoke_resets() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER
  SET search_path = pg_catalog, public AS $$
BEGIN
  DELETE FROM public.password_resets WHERE user_id = NEW.id AND used_at IS NULL;
  RETURN NULL;
END $$;
REVOKE ALL ON FUNCTION auth_local_revoke_resets() FROM PUBLIC;";

/// The trigger (`CREATE OR REPLACE TRIGGER`: it holds up writers of `users`
/// while it waits, never readers).
const POSTGRES_DISABLE_TRIGGER: &str = "CREATE OR REPLACE TRIGGER auth_local_disabled_resets AFTER UPDATE OF disabled ON users
  FOR EACH ROW WHEN (NEW.disabled AND NOT OLD.disabled) EXECUTE FUNCTION auth_local_revoke_resets();";

/// [`POSTGRES_DISABLE_FUNCTION`] and [`POSTGRES_DISABLE_TRIGGER`] as
/// startup DDL, a part each (a changed function takes no lock on `users`):
/// the function owned by the system and executable by nobody else, the
/// trigger enabled.
pub fn disable_trigger_ddl() -> StartupDdl {
    StartupDdl::new(
        "auth-local.disable",
        POSTGRES_DISABLE_FUNCTION,
        vec![DdlObject::function("auth_local_revoke_resets()")],
    )
    .then(
        POSTGRES_DISABLE_TRIGGER,
        vec![DdlObject::trigger("users", "auth_local_disabled_resets")],
    )
}

/// The same on SQLite.
const SQLITE_DISABLE_TRIGGER: &str = "CREATE TRIGGER IF NOT EXISTS auth_local_disabled_resets
AFTER UPDATE OF disabled ON users WHEN NEW.disabled AND NOT OLD.disabled
BEGIN
  DELETE FROM password_resets WHERE user_id = NEW.id AND used_at IS NULL;
END;";

fn sha256_hex(s: &str) -> String {
    parton_shared::sha256_hex(s)
}

/// `lower(trim(<col>))`: how a stored user name / email is compared with a
/// [`normalize`]d one, so a name stored with surrounding spaces (an older
/// write, an imported row) still logs in. An expression index on
/// `lower(trim(user_name))` (and on `lower(trim(email))`) serves the lookup.
fn lower_trim(col: user::Column) -> Expr {
    Expr::expr(Func::lower(Func::cust("TRIM").arg(Expr::col(col))))
}

/// Users whose user name, else whose email, is `name` (normalized; compared
/// with [`lower_trim`]), at most five.
async fn candidates<C: ConnectionTrait>(db: &C, name: &str) -> Result<Vec<user::Model>, Error> {
    if name.is_empty() {
        return Ok(Vec::new());
    }
    let by_name = user::Entity::find()
        .filter(lower_trim(user::Column::UserName).eq(name))
        .limit(1)
        .all(db)
        .await
        .handler_err()?;
    if !by_name.is_empty() {
        return Ok(by_name);
    }
    user::Entity::find()
        .filter(lower_trim(user::Column::Email).eq(name))
        .limit(5)
        .all(db)
        .await
        .handler_err()
}

/// Store `hash` as `user_id`'s password (insert or replace), as a
/// password change: the user's session generation moves, so every local
/// session of theirs ends (see the [crate docs](crate)). It only grows:
/// the next of the old one and the clock (microseconds), so a row removed and written
/// again never brings an older session back.
pub(crate) async fn store_hash<C: ConnectionTrait>(
    db: &C,
    user_id: i32,
    hash: &str,
) -> Result<(), sea_orm::DbErr> {
    // microseconds: a row written again a moment later still starts past
    // every generation the old row reached
    let clock = Utc::now().timestamp_micros();
    let existing = user_password::Entity::find_by_id(user_id).one(db).await?;
    match existing {
        Some(row) => {
            let next = Ord::max(row.session_generation + 1, clock);
            let mut am: user_password::ActiveModel = row.into();
            am.hash = Set(hash.to_string());
            am.updated_at = Set(Utc::now());
            am.session_generation = Set(next);
            am.update(db).await?;
        }
        None => {
            user_password::ActiveModel {
                user_id: Set(user_id),
                hash: Set(hash.to_string()),
                updated_at: Set(Utc::now()),
                session_generation: Set(clock),
            }
            .insert(db)
            .await?;
        }
    }
    Ok(())
}

/// The claim a local login records the user's session generation in.
pub const SESSION_GENERATION_CLAIM: &str = "parton:session_generation";

/// Set `user_id`'s password to `password` (argon2id), as the system: for
/// seeding and system code. Admins go through `setPassword` (a workflow).
pub async fn set_password<C: ConnectionTrait>(
    db: &C,
    hasher: &Hasher,
    user_id: i64,
    password: &str,
) -> Result<(), Error> {
    let id = i32::try_from(user_id).map_err(|_| Error::msg("bad user id"))?;
    let hasher = hasher.clone();
    let pw = password.to_string();
    let hash = tokio::task::spawn_blocking(move || hasher.hash(&pw))
        .await
        .handler_err()?
        .map_err(Error::msg)?;
    store_hash(db, id, &hash).await.handler_err()
}

/// Store an existing hash for `user_id`: an argon2id PHC string, or a
/// legacy bcrypt hash (`$2a$` / `$2b$` / `$2y$`, 60 characters) that the
/// user's next login replaces. For migrations; anything else is refused.
pub async fn import_hash<C: ConnectionTrait>(
    db: &C,
    user_id: i64,
    hash: &str,
) -> Result<(), Error> {
    if hash::scheme(hash).is_none() {
        return Err(Error::msg("not an argon2id or bcrypt hash"));
    }
    let id = i32::try_from(user_id).map_err(|_| Error::msg("bad user id"))?;
    store_hash(db, id, hash).await.handler_err()
}

#[derive(Deserialize)]
struct LoginBody {
    #[serde(alias = "userName", alias = "email", default)]
    username: String,
    #[serde(default)]
    password: String,
}

#[derive(Deserialize)]
struct ForgotBody {
    #[serde(alias = "userName", alias = "email", default)]
    username: String,
}

#[derive(Deserialize)]
struct ResetBody {
    #[serde(default)]
    token: String,
    #[serde(default)]
    password: String,
}

#[slice(
    name = NAME,
    depends(DataSlice, AxumSlice),
    // outside parton-graphql's ContextSlice, so its UserRef is seen there
    depends(on(HTTP_LAYERS).optional_before(["parton-context"]))
)]
impl AuthLocalSlice {
    pub fn new() -> Self {
        AuthLocalSlice {
            prefix: "/auth.api".into(),
            session_ttl: Duration::from_secs(8 * 3600),
            reset_url: None,
            from_env: false,
            env_reset_url: OnceLock::new(),
            reset_template: "forgot-password".into(),
            reset_ttl: Duration::from_secs(3600),
            first_password: FirstPassword::Never,
            first_password_exclude: None,
            sso_template: None,
            admin_roles: Vec::new(),
            min_password: 8,
            account_limit: RateLimit::new(5, Duration::from_secs(15 * 60)),
            ip_limit: RateLimit::new(30, Duration::from_secs(15 * 60)),
            forgot_ip_limit: RateLimit::new(10, Duration::from_secs(3600)),
            forgot_account_limit: RateLimit::new(3, Duration::from_secs(3600)),
            trust_forwarded_for: false,
            trusted_proxies: Vec::new(),
            queue: CORE_QUEUE.into(),
            hasher: Hasher::default(),
            hash_permits: Arc::new(tokio::sync::Semaphore::new(
                std::thread::available_parallelism()
                    .map(|n| n.get())
                    .unwrap_or(4)
                    .clamp(2, 16),
            )),
            limiter: limit::Limiter::default(),
            clock: SliceClock::default(),
            background_tasks: tokio::sync::watch::channel(0).0,
        }
        .on_clock(SliceClock::default())
    }

    /// Wait until every spawned background forgot-password task has finished.
    #[doc(hidden)]
    pub async fn drain_background(&self) {
        let mut rx = self.background_tasks.subscribe();
        let _ = rx.wait_for(|&n| n == 0).await;
    }

    fn on_clock(mut self, clock: SliceClock) -> Self {
        self.limiter = limit::Limiter::new(clock.clone());
        self.clock = clock;
        self
    }

    /// Read the time (session expiry, reset-link expiry, rate-limit
    /// windows) from `clock`. Without it, the slice takes the OAuth slice's
    /// clock ([`parton_axum_oauth::session_clock`]: its own, else the app's
    /// `Jam::context(clock)`, else the system clock), so the sessions it
    /// writes are judged on the clock they were written on. Prefer setting
    /// the clock on the jam; set it here only with the same clock on the
    /// OAuth slice.
    pub fn clock(self, clock: Clock) -> Self {
        self.on_clock(SliceClock::fixed(clock))
    }

    /// Now in Unix seconds, on the slice's clock.
    fn now_secs(&self) -> u64 {
        self.clock.get().unix_secs()
    }

    /// Where the routes are served (default `/auth.api`, as `@parton/ui`
    /// expects); a trailing `/` is trimmed.
    pub fn route_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into().trim_end_matches('/').to_owned();
        self
    }

    /// How long a login lasts (default 8 h, as the OIDC login); not
    /// refreshed.
    pub fn session_ttl(mut self, ttl: Duration) -> Self {
        self.session_ttl = ttl;
        self
    }

    /// Enable forgot / reset password: the page that takes the token
    /// (`https://app.example/reset-password`; the mail links to it with
    /// `?token=...`). Needs `EmailSlice` to send the mail.
    pub fn reset_url(mut self, url: impl Into<String>) -> Self {
        self.reset_url = Some(url.into());
        self
    }

    /// [`AuthLocalSlice::new`], configured on `LOAD` from the jam's
    /// [`AuthLocalConfig`]: forgot / reset password enabled when
    /// `PARTON_RESET_URL` (alias `RESET_URL`) is set. Builder calls on top
    /// win ([`AuthLocalSlice::reset_url`]). [`AuthLocalSlice::new`] never
    /// reads the environment.
    pub fn from_env() -> Self {
        AuthLocalSlice {
            from_env: true,
            ..Self::new()
        }
    }

    /// The reset page: the builder's, else (after `LOAD`, with
    /// [`AuthLocalSlice::from_env`]) `PARTON_RESET_URL`. `None`: forgot /
    /// reset password is off.
    pub fn reset_page(&self) -> Option<&str> {
        self.reset_url
            .as_deref()
            .or_else(|| self.env_reset_url.get().map(String::as_str))
    }

    /// With [`AuthLocalSlice::from_env`], take the reset page from
    /// [`AuthLocalConfig`] unless the builder set one; then contribute the
    /// startup check: a reset page that is not `https://` and leads off this
    /// machine is refused in production (the token in the link would cross
    /// the network in plain text).
    #[on(events::LOAD)]
    async fn load_config(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        if self.from_env && self.reset_url.is_none() {
            if let Some(u) = &loaf.section::<AuthLocalConfig>()?.reset_url {
                let _ = self.env_reset_url.set(u.clone());
            }
        }
        let insecure = self.reset_page().is_some_and(config::is_insecure_link);
        parton_config::check(&loaf, NAME, move |c| {
            if insecure {
                c.refuse(
                    RESET_URL_VAR,
                    "the reset page is not https and leads off this machine: \
                     reset tokens would cross the network in plain text",
                );
            }
        })
    }

    /// The email template of the reset mail (default `forgot-password`). Its
    /// data: `name` (whom to greet: the first name, else the user name),
    /// `firstName`, `lastName`, `userName`, `email`, `expiresMinutes`, and
    /// (secret, not kept) `resetUrl` and `token`.
    pub fn reset_template(mut self, name: impl Into<String>) -> Self {
        self.reset_template = name.into();
        self
    }

    /// Who without a local password a forgot-password request may mail a
    /// link that sets their first ([`FirstPassword`]; default
    /// [`FirstPassword::Never`]). The reset mail's data then has
    /// `firstPassword: true`.
    pub fn reset_sets_first_password(mut self, policy: FirstPassword) -> Self {
        self.first_password = policy;
        self
    }

    /// The template mailed instead of a link to a user
    /// [`FirstPassword::UnlessSso`] leaves out because they sign in with SSO
    /// ("use your SSO login"; data: `name`, `firstName`, `lastName`,
    /// `userName`, `email`). Unset (the default): they get no mail.
    pub fn sso_reset_template(mut self, name: impl Into<String>) -> Self {
        self.sso_template = Some(name.into());
        self
    }

    /// Users [`AuthLocalSlice::reset_sets_first_password`] would allow a
    /// first password by mail that `exclude` keeps from it (`Ok(true)`; an
    /// error excludes too): staff, say, who should get a password only from
    /// an admin. Checked when the link is sent and again when it is used.
    /// They get no mail (a user it excludes who signs in with SSO still gets
    /// [`AuthLocalSlice::sso_reset_template`]'s).
    pub fn first_password_excludes<F, Fut>(mut self, exclude: F) -> Self
    where
        F: Fn(Loaf, user::Model) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<bool, Error>> + Send + 'static,
    {
        self.first_password_exclude = Some(Arc::new(move |loaf, u| Box::pin(exclude(loaf, u))));
        self
    }

    /// Whether `u` (without a local password) may be mailed a link that
    /// sets their first: the policy, then the exclusion.
    async fn first_allowed(&self, loaf: &Loaf, u: &user::Model) -> bool {
        if !self.first_password.allows(u) {
            return false;
        }
        let Some(exclude) = &self.first_password_exclude else {
            return true;
        };
        match exclude(loaf.clone(), u.clone()).await {
            Ok(excluded) => !excluded,
            Err(e) => {
                tracing::warn!(user = u.id, error = %e, "auth-local: deciding a first password");
                false
            }
        }
    }

    /// What a forgot-password request does for `u` (`has_password`: they
    /// have a local password).
    async fn reset_for(&self, loaf: &Loaf, u: &user::Model, has_password: bool) -> ResetFor {
        if u.disabled || !u.email.as_deref().is_some_and(|e| !e.trim().is_empty()) {
            return ResetFor::Nothing;
        }
        if has_password {
            return ResetFor::Link { first: false };
        }
        if self.first_allowed(loaf, u).await {
            return ResetFor::Link { first: true };
        }
        if self.first_password == FirstPassword::UnlessSso
            && has_subject(u)
            && self.sso_template.is_some()
        {
            return ResetFor::Sso;
        }
        ResetFor::Nothing
    }

    /// How long a reset link works (default 1 hour).
    pub fn reset_ttl(mut self, ttl: Duration) -> Self {
        self.reset_ttl = ttl;
        self
    }

    /// Roles whose GraphQL schema gets `setPassword`.
    pub fn admin_roles<I: IntoIterator<Item = S>, S: Into<String>>(mut self, roles: I) -> Self {
        self.admin_roles = roles.into_iter().map(Into::into).collect();
        self
    }

    /// The shortest password accepted (default 8 characters).
    pub fn min_password_len(mut self, n: usize) -> Self {
        self.min_password = n;
        self
    }

    /// Failed logins allowed per account name (default 5 per 15 minutes).
    pub fn account_limit(mut self, l: RateLimit) -> Self {
        self.account_limit = l;
        self
    }

    /// Failed logins allowed per client address (default 30 per 15
    /// minutes).
    pub fn ip_limit(mut self, l: RateLimit) -> Self {
        self.ip_limit = l;
        self
    }

    /// Forgot-password requests per client address (default 10 per hour)
    /// and reset mails per account (default 3 per hour).
    pub fn forgot_limits(mut self, per_ip: RateLimit, per_account: RateLimit) -> Self {
        self.forgot_ip_limit = per_ip;
        self.forgot_account_limit = per_account;
        self
    }

    /// Take the client address from the last `X-Forwarded-For` entry,
    /// whoever the peer is. Only when every connection comes through a
    /// proxy that sets it; otherwise clients choose their address. Prefer
    /// `parton_axum::AxumSlice::trusted_proxies` (`PARTON_TRUSTED_PROXIES`),
    /// which every slice shares. Ignored when
    /// [`AuthLocalSlice::trusted_proxies`] is set; when on, it wins over
    /// the axum slice's address.
    pub fn trust_forwarded_for(mut self, on: bool) -> Self {
        self.trust_forwarded_for = on;
        self
    }

    /// The proxies (address blocks, only the proxies' own: a client inside
    /// one can choose its address) whose `X-Forwarded-For` is believed for
    /// this slice's rate limits: for a peer in them the client is the
    /// rightmost entry that is not a trusted proxy; any other peer is the
    /// client itself (its header is ignored).
    ///
    /// Prefer `parton_axum::AxumSlice::trusted_proxies` (or
    /// `PARTON_TRUSTED_PROXIES` / `TRUSTED_PROXIES`), which gives every
    /// slice the same address. When this list is not empty it wins over
    /// the axum slice's for this slice; empty (the default): the axum
    /// slice's [`parton_axum::ClientIp`], else the peer.
    pub fn trusted_proxies(mut self, blocks: Vec<Cidr>) -> Self {
        self.trusted_proxies = blocks;
        self
    }

    /// The task queue `setPasswordWorkflow`'s activities run on (default
    /// `parton.core`; the workflow runs on the workflow queue).
    pub fn queue(mut self, q: impl Into<String>) -> Self {
        self.queue = q.into();
        self
    }

    /// argon2id parameters for new hashes (older ones are rehashed at
    /// login).
    pub fn hash_params(mut self, p: HashParams) -> Self {
        self.hasher = Hasher::new(p);
        self
    }

    pub fn hasher(&self) -> &Hasher {
        &self.hasher
    }

    /// Set `user_id`'s password through `setPasswordWorkflow`, as the
    /// system (what the admin mutation runs).
    pub async fn admin_set_password(
        &self,
        loaf: &Loaf,
        user_id: i64,
        password: &str,
    ) -> Result<(), Error> {
        self.check_password(password).map_err(Error::msg)?;
        let signer = loaf
            .get::<TemporalizeSlice>()
            .ok_or_else(|| Error::missing("temporalize"))?;
        let context = signer.sign(&PartonContext::system(), None);
        let hasher = self.hasher.clone();
        let pw = password.to_string();
        let permit = self.hash_permits.acquire().await.handler_err()?;
        let hash = tokio::task::spawn_blocking(move || hasher.hash(&pw))
            .await
            .handler_err()?
            .map_err(Error::msg)?;
        drop(permit);
        let client = TemporalSlice::client_from_loaf(loaf)?;
        workflow::run_set_password(
            &client,
            &parton_temporal::workflow_queue(loaf),
            SetPasswordInput {
                context,
                user_id,
                hash,
                activity_queue: Some(self.queue.clone()),
            },
            parton_temporal::call_timeout(loaf),
        )
        .await
    }

    /// The password rules: at least [`AuthLocalSlice::min_password_len`]
    /// characters, at most [`MAX_PASSWORD_BYTES`] bytes.
    pub fn check_password(&self, password: &str) -> Result<(), String> {
        if password.chars().count() < self.min_password {
            return Err(format!(
                "The password must be at least {} characters long.",
                self.min_password
            ));
        }
        if password.len() > MAX_PASSWORD_BYTES {
            return Err("The password is too long.".into());
        }
        Ok(())
    }

    fn request_ip(&self, req: &Request) -> String {
        let peer = req
            .extensions()
            .get::<ConnectInfo<SocketAddr>>()
            .map(|c| c.0);
        self.client_ip(
            req.headers(),
            peer,
            ClientIp::from_extensions(req.extensions()),
        )
    }

    /// The address the rate limits count: this slice's own trusted proxies
    /// when set, then `trust_forwarded_for`, then the axum slice's
    /// [`ClientIp`], then the peer.
    fn client_ip(
        &self,
        headers: &HeaderMap,
        peer: Option<SocketAddr>,
        resolved: Option<&ClientIp>,
    ) -> String {
        if !self.trusted_proxies.is_empty() && peer.is_some() {
            return parton_axum::client_address(&self.trusted_proxies, peer, headers);
        }
        if self.trust_forwarded_for {
            if let Some(last) = parton_axum::forwarded_for(headers).pop() {
                return last;
            }
        }
        if let Some(c) = resolved {
            return c.0.clone();
        }
        peer.map(|p| p.ip().to_string())
            .unwrap_or_else(|| "unknown".into())
    }

    /// The user `name` / `password` identify, if any. Always does about one
    /// password hash's work.
    async fn authenticate(
        &self,
        loaf: &Loaf,
        name: &str,
        password: &str,
    ) -> Option<(user::Model, i64)> {
        let db = match SeaOrmSlice::from_loaf(loaf) {
            Ok(db) => db,
            Err(e) => {
                tracing::error!(error = %e, "auth-local: no database");
                return None;
            }
        };
        let mut pairs = Vec::new();
        match candidates(&db, name).await {
            Ok(users) if !users.is_empty() => {
                let ids: Vec<i32> = users.iter().map(|u| u.id).collect();
                match user_password::Entity::find()
                    .filter(user_password::Column::UserId.is_in(ids))
                    .all(&db)
                    .await
                {
                    Ok(passwords) => {
                        let mut by_user: std::collections::HashMap<i32, user_password::Model> =
                            passwords.into_iter().map(|p| (p.user_id, p)).collect();
                        for u in users {
                            if let Some(p) = by_user.remove(&u.id) {
                                pairs.push((u, p));
                            }
                        }
                    }
                    Err(e) => tracing::error!(error = %e, "auth-local: reading passwords"),
                }
            }
            Ok(_) => {}
            Err(e) => tracing::error!(error = %e, "auth-local: looking up a user"),
        }
        let hasher = self.hasher.clone();
        let pw = password.to_string();
        let hashes: Vec<String> = pairs.iter().map(|(_, p)| p.hash.clone()).collect();
        // find the matching hash (or burn a dummy's time) off the runtime,
        // bounded so concurrent 19 MiB Argon2id runs cannot OOM the process
        let permit = self.hash_permits.acquire().await.ok()?;
        let outcome = tokio::task::spawn_blocking(move || {
            if hashes.is_empty() {
                hasher.burn(&pw);
                return None;
            }
            for (i, h) in hashes.iter().enumerate() {
                if let Verified::Yes { rehash } = hasher.verify(&pw, h) {
                    let new = if rehash { hasher.hash(&pw).ok() } else { None };
                    return Some((i, new));
                }
            }
            None
        })
        .await
        .ok()
        .flatten();
        drop(permit);
        let (i, new_hash) = outcome?;
        let (u, p) = pairs.swap_remove(i);
        if let Some(new_hash) = new_hash {
            // replace it only if nobody changed it meanwhile
            let res = user_password::Entity::update_many()
                .col_expr(user_password::Column::Hash, Expr::value(new_hash))
                .col_expr(user_password::Column::UpdatedAt, Expr::value(Utc::now()))
                .filter(user_password::Column::UserId.eq(p.user_id))
                .filter(user_password::Column::Hash.eq(p.hash.as_str()))
                .exec(&db)
                .await;
            match res {
                Ok(_) => tracing::info!(user = u.id, "auth-local: password rehashed"),
                Err(e) => tracing::warn!(error = %e, "auth-local: rehashing a password"),
            }
        }
        // the generation of the row whose hash this verified: a change
        // after it ends the session this login makes
        Some((u, p.session_generation))
    }

    async fn login(self: Arc<Self>, loaf: Loaf, req: Request) -> Response {
        let ip = self.request_ip(&req);
        let host = {
            let (parts, body) = req.into_parts();
            let host = parton_core::hostname(&parts);
            let session = parton_axum_oauth::request_session(&loaf, &parts).await;
            (host, session, Request::from_parts(parts, body))
        };
        let (hostname, session, req) = host;
        let session = match session {
            Ok(Some(s)) => s,
            Ok(None) => {
                tracing::error!("auth-local: no session layer on this request");
                return refuse(StatusCode::SERVICE_UNAVAILABLE, "Service Unavailable");
            }
            Err(e) => {
                tracing::error!(error = %e, "auth-local: the session backend failed");
                return refuse(StatusCode::SERVICE_UNAVAILABLE, "Service Unavailable");
            }
        };
        let body: LoginBody = match json_body(req).await {
            Ok(b) => b,
            Err(res) => return res,
        };
        let account = normalize(&body.username);
        let (akey, ikey) = (format!("login:a:{account}"), format!("login:i:{ip}"));
        let Ok(db) = SeaOrmSlice::from_loaf(&loaf) else {
            return unavailable();
        };
        let blocked = match self.limiter.blocked_pair(&db, &akey, &ikey).await {
            Ok(w) => w,
            Err(e) => {
                tracing::error!(error = %e, "auth-local: reading the rate limits");
                return unavailable();
            }
        };
        if let Some(wait) = blocked {
            tracing::info!(%ip, "auth-local: login rate limited");
            return too_many(wait);
        }
        let password_ok = body.password.len() <= MAX_PASSWORD_BYTES;
        let pw = if password_ok {
            body.password.as_str()
        } else {
            ""
        };
        let found = self.authenticate(&loaf, &account, pw).await;
        let (user, generation) = match found {
            Some((u, g)) if password_ok && !u.disabled => (u, g),
            other => {
                let why = match other {
                    Some(_) if !password_ok => "password too long",
                    Some(_) => "the user is disabled",
                    None => "unknown user, no local password, or wrong password",
                };
                tracing::info!(%ip, reason = why, "auth-local: login failed");
                let (acc_res, ip_res) = tokio::join!(
                    self.limiter.hit(&db, &akey, self.account_limit),
                    self.limiter.hit(&db, &ikey, self.ip_limit),
                );
                for res in [acc_res, ip_res] {
                    if let Err(e) = res {
                        tracing::error!(error = %e, "auth-local: counting a failed login");
                    }
                }
                return refuse(StatusCode::UNAUTHORIZED, LOGIN_FAILED);
            }
        };
        if let Err(e) = self.limiter.clear(&db, &akey).await {
            tracing::warn!(error = %e, "auth-local: clearing a rate limit");
        }

        let now = self.now_secs();
        let expires = now + self.session_ttl.as_secs();
        let id = i64::from(user.id);
        let name = match (&user.first_name, &user.last_name) {
            (Some(f), Some(l)) => Some(format!("{f} {l}")),
            (Some(f), None) => Some(f.clone()),
            (None, Some(l)) => Some(l.clone()),
            _ => None,
        };
        let subject = user
            .subject
            .clone()
            .unwrap_or_else(|| format!("local:{id}"));
        let auth = AuthUser {
            subject: subject.clone(),
            name: name.clone(),
            email: user.email.clone(),
            username: Some(user.user_name.clone()),
            roles: Vec::new(),
            expires_at: Some(expires),
            auth_time: Some(now),
            acr: None,
            source: AuthSource::Session,
            claims: json!({
                "sub": subject,
                "name": name,
                "preferred_username": user.user_name,
                "email": user.email,
                "given_name": user.first_name,
                "family_name": user.last_name,
                "amr": ["pwd"],
                "exp": expires,
                PARTON_USER_ID_CLAIM: id,
                AUTH_CLAIM: "local",
                SESSION_GENERATION_CLAIM: generation,
            }),
        };
        if let Err(e) = parton_axum_oauth::begin_session_in(
            &loaf,
            session.as_ref(),
            SessionUser::new(auth, expires).active_at(now),
        )
        .await
        {
            tracing::error!(error = %e, "auth-local: the session store failed");
            return refuse(StatusCode::SERVICE_UNAVAILABLE, "Service Unavailable");
        }
        tracing::info!(user = id, %ip, "auth-local: logged in");
        let role = PartonContext::user(user_ref(&user))
            .create(
                &loaf,
                ContextRequest {
                    hostname,
                    site_id: None,
                },
            )
            .await
            .ok()
            .and_then(|c| c.role);
        let mut res = Json(json!({
            "id": id,
            "userName": user.user_name,
            "firstName": user.first_name,
            "lastName": user.last_name,
            "email": user.email,
            "disabled": user.disabled,
            "role": role.map(|RoleRef { id, name }| json!({"id": id, "name": name})),
        }))
        .into_response();
        // a custom session backend's cookie
        session.apply_to_response(&mut res);
        res
    }

    async fn forgot(self: Arc<Self>, loaf: Loaf, req: Request) -> Response {
        let ip = self.request_ip(&req);
        let body: ForgotBody = match json_body(req).await {
            Ok(b) => b,
            Err(res) => return res,
        };
        let Ok(db) = SeaOrmSlice::from_loaf(&loaf) else {
            return unavailable();
        };
        match self
            .limiter
            .take(&db, &format!("forgot:i:{ip}"), self.forgot_ip_limit)
            .await
        {
            Ok(true) => {}
            Ok(false) => {
                tracing::info!(%ip, "auth-local: forgot-password rate limited");
                return too_many(self.forgot_ip_limit.window);
            }
            Err(e) => {
                tracing::error!(error = %e, "auth-local: counting a forgot-password request");
                return unavailable();
            }
        }
        let account = normalize(&body.username);
        // after the answer: neither it nor its timing tells whether the
        // account exists
        struct TaskGuard(tokio::sync::watch::Sender<usize>);
        impl Drop for TaskGuard {
            fn drop(&mut self) {
                self.0.send_modify(|n| *n = n.saturating_sub(1));
            }
        }
        self.background_tasks.send_modify(|n| *n += 1);
        let guard = TaskGuard(self.background_tasks.clone());
        let me = self.clone();
        tokio::spawn(async move {
            let _guard = guard;
            if let Err(e) = me.send_reset(&loaf, &account).await {
                tracing::warn!(error = %e, "auth-local: forgot-password");
            }
        });
        ok()
    }

    async fn send_reset(&self, loaf: &Loaf, account: &str) -> Result<(), Error> {
        let Some(reset_url) = self.reset_page() else {
            return Ok(());
        };
        let db = SeaOrmSlice::from_loaf(loaf)?;
        let mut target = None;
        for u in candidates(&db, account).await? {
            let has_password = user_password::Entity::find_by_id(u.id)
                .one(&db)
                .await
                .handler_err()?
                .is_some();
            match self.reset_for(loaf, &u, has_password).await {
                ResetFor::Nothing => {}
                what => {
                    target = Some((u, what));
                    break;
                }
            }
        }
        let Some((u, what)) = target else {
            tracing::info!("auth-local: forgot-password for no usable account");
            return Ok(());
        };
        if !self
            .limiter
            .take(
                &db,
                &format!("forgot:a:{}", u.id),
                self.forgot_account_limit,
            )
            .await
            .handler_err()?
        {
            tracing::info!(user = u.id, "auth-local: reset mails rate limited");
            return Ok(());
        }
        if loaf.get::<EmailSlice>().is_none() {
            return Err(Error::msg("no email slice: the reset mail was not sent"));
        }
        // whom to greet: the first name, else the user name (a template's
        // `{{ name }}` is never empty)
        let name = u
            .first_name
            .as_deref()
            .map(str::trim)
            .filter(|n| !n.is_empty())
            .unwrap_or(u.user_name.trim())
            .to_string();
        let first = match what {
            ResetFor::Link { first } => first,
            _ => {
                let template = self.sso_template.as_deref().unwrap_or_default();
                let email = NewEmail::new(u.email.clone().unwrap_or_default(), template)
                    .user(u.id.into())
                    .data(json!({
                        "name": name,
                        "firstName": u.first_name,
                        "lastName": u.last_name,
                        "userName": u.user_name,
                        "email": u.email,
                    }));
                let id = EmailSlice::enqueue(loaf, email).await?;
                tracing::info!(
                    user = u.id,
                    email = id,
                    "auth-local: SSO sign-in mail queued"
                );
                return Ok(());
            }
        };
        let mut raw = [0u8; 32];
        rand::fill(&mut raw[..]);
        let token = URL_SAFE_NO_PAD.encode(raw);
        let now = self.clock.get().now_utc();
        let ttl = chrono::Duration::from_std(self.reset_ttl).handler_err()?;
        password_reset::ActiveModel {
            user_id: Set(u.id),
            token_hash: Set(sha256_hex(&token)),
            created_at: Set(now),
            expires_at: Set(now + ttl),
            used_at: Set(None),
            sent_to: Set(u.email.clone()),
            ..Default::default()
        }
        .insert(&db)
        .await
        .handler_err()?;
        let mut link = url::Url::parse(reset_url).handler_err()?;
        link.query_pairs_mut().append_pair("token", &token);
        let email = NewEmail::new(u.email.clone().unwrap_or_default(), &self.reset_template)
            .user(u.id.into())
            .data(json!({
                "name": name,
                "firstName": u.first_name,
                "lastName": u.last_name,
                "userName": u.user_name,
                "email": u.email,
                "expiresMinutes": self.reset_ttl.as_secs() / 60,
                "firstPassword": first,
            }))
            .secret(json!({ "resetUrl": link.as_str(), "token": token }));
        let id = EmailSlice::enqueue(loaf, email).await?;
        tracing::info!(user = u.id, email = id, "auth-local: reset mail queued");
        Ok(())
    }

    async fn reset(self: Arc<Self>, loaf: Loaf, req: Request) -> Response {
        let ip = self.request_ip(&req);
        let body: ResetBody = match json_body(req).await {
            Ok(b) => b,
            Err(res) => return res,
        };
        let ikey = format!("reset:i:{ip}");
        let Ok(db) = SeaOrmSlice::from_loaf(&loaf) else {
            return unavailable();
        };
        match self.limiter.blocked(&db, &ikey).await {
            Ok(Some(wait)) => return too_many(wait),
            Ok(None) => {}
            Err(e) => {
                tracing::error!(error = %e, "auth-local: reading the rate limits");
                return unavailable();
            }
        }
        if let Err(m) = self.check_password(&body.password) {
            return refuse(StatusCode::BAD_REQUEST, &m);
        }
        match self.apply_reset(&loaf, &body.token, &body.password).await {
            Ok(true) => ok(),
            Ok(false) => {
                if let Err(e) = self.limiter.hit(&db, &ikey, self.ip_limit).await {
                    tracing::error!(error = %e, "auth-local: counting a failed reset");
                }
                refuse(StatusCode::BAD_REQUEST, RESET_FAILED)
            }
            Err(e) => {
                tracing::error!(error = %e, "auth-local: reset failed");
                refuse(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error")
            }
        }
    }

    /// Use the token up and set the password; `false` for a token that is
    /// unknown, used or expired, or a disabled or missing user.
    async fn apply_reset(&self, loaf: &Loaf, token: &str, password: &str) -> Result<bool, Error> {
        if token.is_empty() || token.len() > 256 {
            return Ok(false);
        }
        let db = SeaOrmSlice::from_loaf(loaf)?;
        let token_hash = sha256_hex(token);
        let now = self.clock.get().now_utc();
        // Pre-check that the token exists, is unused and unexpired before
        // paying the 19 MiB Argon2id cost (prevents CPU/memory burn on bogus
        // tokens without holding a DB transaction open during hashing).
        let Some(pre) = password_reset::Entity::find()
            .filter(password_reset::Column::TokenHash.eq(&token_hash))
            .one(&db)
            .await
            .handler_err()?
        else {
            return Ok(false);
        };
        if pre.used_at.is_some() || pre.expires_at <= now {
            return Ok(false);
        }
        let hasher = self.hasher.clone();
        let pw = password.to_string();
        let _permit = self.hash_permits.acquire().await.handler_err()?;
        let hash = tokio::task::spawn_blocking(move || hasher.hash(&pw))
            .await
            .handler_err()?
            .map_err(Error::msg)?;
        drop(_permit);
        let now = self.clock.get().now_utc();
        let txn = db.begin().await.handler_err()?;
        let Some(row) = password_reset::Entity::find()
            .filter(password_reset::Column::TokenHash.eq(token_hash))
            .one(&txn)
            .await
            .handler_err()?
        else {
            return Ok(false);
        };
        // single use: only one request can flip `used_at`
        let used = password_reset::Entity::update_many()
            .col_expr(password_reset::Column::UsedAt, Expr::value(now))
            .filter(password_reset::Column::Id.eq(row.id))
            .filter(password_reset::Column::UsedAt.is_null())
            .filter(password_reset::Column::ExpiresAt.gt(now))
            .exec(&txn)
            .await
            .handler_err()?;
        if used.rows_affected != 1 {
            return Ok(false);
        }
        let user = user::Entity::find_by_id(row.user_id)
            .one(&txn)
            .await
            .handler_err()?;
        let Some(u) = user.filter(|u| !u.disabled) else {
            return Ok(false);
        };
        // the link proves the user owns the address it went to, not the one
        // they have now
        if !row
            .sent_to
            .as_deref()
            .is_some_and(|to| u.email.as_deref().is_some_and(|e| same_address(to, e)))
        {
            tracing::info!(
                user = row.user_id,
                "auth-local: a reset link mailed to another address than the user's"
            );
            return Ok(false);
        }
        // a first password only while the policy still allows it (the
        // user may sign in with SSO since the link was sent)
        let has_password = user_password::Entity::find_by_id(row.user_id)
            .one(&txn)
            .await
            .handler_err()?
            .is_some();
        if !has_password && !self.first_allowed(loaf, &u).await {
            tracing::info!(
                user = row.user_id,
                "auth-local: a reset link would set a first password the policy refuses"
            );
            return Ok(false);
        }
        store_hash(&txn, row.user_id, &hash).await.handler_err()?;
        // the user's other links stop working too
        password_reset::Entity::delete_many()
            .filter(password_reset::Column::UserId.eq(row.user_id))
            .filter(password_reset::Column::UsedAt.is_null())
            .exec(&txn)
            .await
            .handler_err()?;
        txn.commit().await.handler_err()?;
        if let Err(e) = self
            .limiter
            .clear(&db, &format!("forgot:a:{}", row.user_id))
            .await
        {
            tracing::warn!(error = %e, "auth-local: clearing a rate limit");
        }
        tracing::info!(user = row.user_id, "auth-local: password reset");
        Ok(true)
    }

    /// `GET {prefix}/password`: the signed-in user's own password options
    /// (see the [crate docs](crate)).
    async fn password_options(self: Arc<Self>, loaf: Loaf, req: Request) -> Response {
        let (mut parts, _) = req.into_parts();
        let id = match parts.extensions.get::<UserRef>() {
            Some(u) => i32::try_from(u.id).ok(),
            None => {
                let login =
                    match <parton_axum_oauth::MaybeAuthUser as axum::extract::FromRequestParts<
                        Loaf,
                    >>::from_request_parts(&mut parts, &loaf)
                    .await
                    {
                        Ok(parton_axum_oauth::MaybeAuthUser(u)) => u,
                        Err(_) => None,
                    };
                login
                    .and_then(|u| u.claims.get(PARTON_USER_ID_CLAIM).and_then(Value::as_i64))
                    .and_then(|i| i32::try_from(i).ok())
            }
        };
        let Some(id) = id else {
            return refuse(StatusCode::UNAUTHORIZED, "Not signed in");
        };
        let Ok(db) = SeaOrmSlice::from_loaf(&loaf) else {
            return unavailable();
        };
        let found = match user::Entity::find_by_id(id).one(&db).await {
            Ok(Some(u)) => user_password::Entity::find_by_id(id)
                .one(&db)
                .await
                .map(|p| Some((u, p.is_some()))),
            Ok(None) => Ok(None),
            Err(e) => Err(e),
        };
        match found {
            Ok(Some((u, local))) if !u.disabled => {
                let reset = self.reset_page().is_some()
                    && matches!(
                        self.reset_for(&loaf, &u, local).await,
                        ResetFor::Link { .. }
                    );
                Json(json!({ "local": local, "sso": has_subject(&u), "reset": reset }))
                    .into_response()
            }
            Ok(_) => refuse(StatusCode::UNAUTHORIZED, "Not signed in"),
            Err(e) => {
                tracing::error!(error = %e, "auth-local: reading a user's password options");
                unavailable()
            }
        }
    }

    fn serves_logout(&self, loaf: &Loaf) -> bool {
        !loaf
            .get::<OAuthSlice>()
            .is_some_and(|o| o.login_enabled() && o.prefix() == self.prefix)
    }

    #[on(events::INITIALIZE)]
    async fn initialize(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        // the sessions' clock, unless `clock` set one (every slice's LOAD,
        // where the OAuth slice settles its own, has run by now)
        self.clock
            .adopt_clock(parton_axum_oauth::session_clock(&loaf));
        let axum = loaf
            .get::<AxumSlice>()
            .ok_or_else(|| Error::missing("axum"))?;
        let custom = loaf
            .get::<OAuthSlice>()
            .is_some_and(|o| o.has_session_backend());
        if !axum.sessions_enabled() && !custom {
            return Err(Error::msg(
                "local login needs sessions: configure the axum slice with \
                 `.sessions(store)` or `.redis_sessions(url)`, or the OAuth \
                 slice with `.session_backend(..)`",
            ));
        }
        if let Some(u) = self.reset_page() {
            url::Url::parse(u).map_err(|e| {
                Error::msg(format!("auth-local: bad reset URL {}: {e}", redact_url(u)))
            })?;
        }
        Ok(())
    }

    /// A user disabled loses their unused reset links (re-enabled, they
    /// ask again): a trigger, so every way of disabling one does it.
    #[on(DB_READY)]
    async fn revoke_on_disable(self: Arc<Self>, db: Db) -> Result<(), Error> {
        match db.get_database_backend() {
            DbBackend::Postgres => {
                // security DDL: a stale trigger would leave a disabled
                // user's reset links usable, so a start that cannot have
                // `users` fails (or, allowed, is unhealthy) until it is in
                disable_trigger_ddl()
                    .ensure_at_start(&*db)
                    .await
                    .handler_err()?;
            }
            DbBackend::Sqlite => {
                let txn = db.begin().await.handler_err()?;
                txn.execute_unprepared(SQLITE_DISABLE_TRIGGER)
                    .await
                    .handler_err()?;
                txn.commit().await.handler_err()?;
            }
            _ => {}
        }
        Ok(())
    }

    #[on(DB_SCHEMA)]
    async fn schema(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
        Ok(b.register(user_password::Entity)
            .register(password_reset::Entity)
            .register(entities::auth_rate_limit::Entity))
    }

    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, loaf: Loaf, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        let p = self.prefix.clone();
        let me = self.clone();
        let mut r = r.route(
            &format!("{p}/login"),
            post(move |State(loaf): State<Loaf>, req: Request| me.clone().login(loaf, req)),
        );
        let me = self.clone();
        r = r.route(
            &format!("{p}/password"),
            get(move |State(loaf): State<Loaf>, req: Request| {
                me.clone().password_options(loaf, req)
            }),
        );
        if self.reset_page().is_some() {
            let me = self.clone();
            r = r.route(
                &format!("{p}/forgot-password"),
                post(move |State(loaf): State<Loaf>, req: Request| me.clone().forgot(loaf, req)),
            );
            let me = self.clone();
            r = r.route(
                &format!("{p}/reset-password"),
                post(move |State(loaf): State<Loaf>, req: Request| me.clone().reset(loaf, req)),
            );
        }
        if self.serves_logout(&loaf) {
            r = r.route(
                &format!("{p}/logout"),
                post(|State(loaf): State<Loaf>, req: Request| logout(loaf, req)),
            );
        }
        Ok(r)
    }

    /// Puts a local login's user in each request as a `UserRef` (reloaded:
    /// a disabled or deleted user's login ends).
    #[on(HTTP_LAYERS)]
    async fn layer(self: Arc<Self>, loaf: Loaf, app: Router) -> Result<Router, Error> {
        Ok(app.layer(axum::middleware::from_fn(
            move |mut req: Request, next: Next| {
                let loaf = loaf.clone();
                async move {
                    let bearer = req.headers().contains_key(AUTHORIZATION);
                    let session = if bearer {
                        None
                    } else {
                        let (parts, body) = req.into_parts();
                        let session = parton_axum_oauth::request_session(&loaf, &parts).await;
                        req = Request::from_parts(parts, body);
                        match session {
                            Ok(s) => s,
                            Err(e) => {
                                tracing::error!(error = %e, "auth-local: the session backend failed");
                                None
                            }
                        }
                    };
                    if let Some(u) = session_user(&loaf, bearer, session.as_deref()).await {
                        req.extensions_mut().insert(u);
                    }
                    next.run(req).await
                }
            },
        )))
    }

    #[on(GRAPHQL_OPTIONS)]
    async fn graphql(
        self: Arc<Self>,
        loaf: Loaf,
        role: Arc<RoleRef>,
        mut opts: SchemaOptions,
    ) -> Result<SchemaOptions, Error> {
        if !self.admin_roles.contains(&role.name) {
            return Ok(opts);
        }
        let me = self.clone();
        let field = ExtendField::new("Boolean", move |call| {
            let loaf = loaf.clone();
            let me = me.clone();
            async move {
                let user = call.args.get("userId").and_then(Value::as_i64);
                let password = call.args.get("password").and_then(Value::as_str);
                let (Some(user), Some(password)) = (user, password) else {
                    return Err("userId and password are required".to_string());
                };
                me.check_password(password)?;
                me.admin_set_password(&loaf, user, password)
                    .await
                    .map(|()| Value::Bool(true))
                    .map_err(|e| {
                        tracing::warn!(error = %e, user, "auth-local: setPassword");
                        "the password change failed".to_string()
                    })
            }
        })
        .arg("userId", "Int!")
        .arg("password", "String!")
        .description("Set a user's local password (system-only; runs a workflow).");
        opts.extend_mutation.insert("setPassword".into(), field);
        Ok(opts)
    }

    #[on(TEMPORAL_WORKER)]
    async fn worker(
        self: Arc<Self>,
        loaf: Loaf,
        mut opts: WorkerOptions,
    ) -> Result<WorkerOptions, Error> {
        if opts.task_queue == self.queue {
            opts.register_activities(AuthLocalActivities::new(loaf.clone()));
        }
        if opts.task_queue == parton_temporal::workflow_queue(&loaf) {
            workflow::register_workflows(&mut opts).handler_err()?;
        }
        Ok(opts)
    }

    #[on(TEMPORAL_QUEUES)]
    async fn queues(self: Arc<Self>, mut q: Vec<String>) -> Result<Vec<String>, Error> {
        q.push(self.queue.clone());
        Ok(q)
    }
}

fn user_ref(u: &user::Model) -> UserRef {
    UserRef {
        id: u.id.into(),
        user_name: u.user_name.clone(),
        email: u.email.clone(),
        role_id: u.role_id.map(i64::from),
    }
}

/// The user of a local login in this request's session, if it is still
/// valid and the user exists and is enabled. A bearer token wins over the
/// session, as in `parton-axum-oauth`.
async fn session_user(
    loaf: &Loaf,
    bearer: bool,
    session: Option<&dyn SessionHandle>,
) -> Option<UserRef> {
    if bearer {
        return None;
    }
    let session = session?;
    let stored = match parton_axum_oauth::session_user(loaf, session).await {
        Ok(s) => s?,
        Err(e) => {
            tracing::error!(error = %e, "auth-local: could not read the session");
            return None;
        }
    };
    let claims = &stored.user.claims;
    if claims.get(AUTH_CLAIM).and_then(Value::as_str) != Some("local") {
        return None;
    }
    let now = match loaf.get::<AuthLocalSlice>() {
        Some(me) => me.now_secs(),
        None => Clock::of(loaf).unix_secs(),
    };
    if stored.expires <= now {
        return None;
    }
    let id = claims
        .get(PARTON_USER_ID_CLAIM)
        .and_then(Value::as_i64)
        .and_then(|i| i32::try_from(i).ok())?;
    // a login from before generations were recorded: generation 0
    let generation = claims
        .get(SESSION_GENERATION_CLAIM)
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let db = SeaOrmSlice::from_loaf(loaf).ok()?;
    let sql = match db.get_database_backend() {
        DbBackend::Postgres => {
            "SELECT u.id, u.user_name, u.email, u.role_id, u.disabled, p.session_generation \
             FROM users u LEFT JOIN user_passwords p ON p.user_id = u.id WHERE u.id = $1"
        }
        _ => {
            "SELECT u.id, u.user_name, u.email, u.role_id, u.disabled, p.session_generation \
             FROM users u LEFT JOIN user_passwords p ON p.user_id = u.id WHERE u.id = ?"
        }
    };
    let found = db
        .query_one_raw(sea_orm::Statement::from_sql_and_values(
            db.get_database_backend(),
            sql,
            [id.into()],
        ))
        .await;
    match found {
        Ok(Some(row)) => {
            let decode = (|| -> Result<_, sea_orm::DbErr> {
                let uid: i32 = row.try_get("", "id")?;
                let user_name: String = row.try_get("", "user_name")?;
                let email: Option<String> = row.try_get("", "email")?;
                let role_id: Option<i32> = row.try_get("", "role_id")?;
                let disabled: bool = row.try_get("", "disabled")?;
                let session_gen: Option<i64> = row.try_get("", "session_generation")?;
                Ok((uid, user_name, email, role_id, disabled, session_gen))
            })();
            let (uid, user_name, email, role_id, disabled, session_gen) = match decode {
                Ok(v) => v,
                Err(e) => {
                    tracing::error!(error = %e, user = id, "auth-local: reading the session user");
                    return None;
                }
            };
            if !disabled && session_gen == Some(generation) {
                return Some(UserRef {
                    id: uid.into(),
                    user_name,
                    email,
                    role_id: role_id.map(Into::into),
                });
            }
            // disabled or deleted since the login, or the password changed
            // (or was removed): the login ends
            let why = if disabled {
                "the user is disabled"
            } else if session_gen.is_some() {
                "the password changed"
            } else {
                "the user has no local password"
            };
            tracing::info!(user = id, reason = why, "auth-local: ending a login");
            if let Err(e) = session.flush().await {
                tracing::error!(error = %e, "auth-local: could not end a session");
            }
            None
        }
        Ok(None) => {
            tracing::info!(
                user = id,
                reason = "the user is gone",
                "auth-local: ending a login"
            );
            if let Err(e) = session.flush().await {
                tracing::error!(error = %e, "auth-local: could not end a session");
            }
            None
        }
        Err(e) => {
            tracing::error!(error = %e, "auth-local: loading the session's user");
            None
        }
    }
}

/// `POST` only, as `application/json` or with `X-Requested-With`: see
/// [`parton_axum_oauth::end_session`] (on the shared session, whichever
/// backend keeps it).
async fn logout(loaf: Loaf, req: Request) -> Response {
    let (parts, _) = req.into_parts();
    match parton_axum_oauth::request_session(&loaf, &parts).await {
        Ok(Some(session)) => {
            parton_axum_oauth::end_session_with(session.as_ref(), &parts.headers, "/").await
        }
        Ok(None) => {
            tracing::error!("auth-local: no session layer on this request");
            refuse(StatusCode::SERVICE_UNAVAILABLE, "Service Unavailable")
        }
        Err(e) => {
            tracing::error!(error = %e, "auth-local: the session backend failed");
            refuse(StatusCode::SERVICE_UNAVAILABLE, "Service Unavailable")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn passwords_have_rules() {
        let s = AuthLocalSlice::new();
        assert!(s.check_password("short").is_err());
        assert!(s.check_password("long enough").is_ok());
        assert!(s
            .check_password(&"x".repeat(MAX_PASSWORD_BYTES + 1))
            .is_err());
    }

    #[test]
    fn forwarded_for_is_only_trusted_when_asked() {
        let mut h = HeaderMap::new();
        h.insert(
            "x-forwarded-for",
            HeaderValue::from_static("1.1.1.1, 2.2.2.2"),
        );
        let peer: SocketAddr = "10.0.0.1:5000".parse().unwrap();
        let s = AuthLocalSlice::new();
        assert_eq!(s.client_ip(&h, Some(peer), None), "10.0.0.1");
        let s = AuthLocalSlice::new().trust_forwarded_for(true);
        assert_eq!(s.client_ip(&h, Some(peer), None), "2.2.2.2");
        assert_eq!(s.client_ip(&HeaderMap::new(), None, None), "unknown");
        // trusted proxies: only their header counts
        let s =
            AuthLocalSlice::new().trusted_proxies(crate::Cidr::parse_list("10.0.0.0/8").unwrap());
        assert_eq!(s.client_ip(&h, Some(peer), None), "2.2.2.2");
        let outside: SocketAddr = "8.8.8.8:5000".parse().unwrap();
        assert_eq!(s.client_ip(&h, Some(outside), None), "8.8.8.8");
    }

    #[test]
    fn the_axum_slices_address_is_used_unless_this_slice_has_its_own() {
        let mut h = HeaderMap::new();
        h.insert("x-forwarded-for", HeaderValue::from_static("2.2.2.2"));
        let peer: SocketAddr = "10.0.0.1:5000".parse().unwrap();
        let axum = ClientIp("3.3.3.3".into());
        // nothing of its own: the axum slice's answer
        let s = AuthLocalSlice::new();
        assert_eq!(s.client_ip(&h, Some(peer), Some(&axum)), "3.3.3.3");
        // its own trusted proxies win (apps that set them keep their answer)
        let s =
            AuthLocalSlice::new().trusted_proxies(crate::Cidr::parse_list("10.0.0.0/8").unwrap());
        assert_eq!(s.client_ip(&h, Some(peer), Some(&axum)), "2.2.2.2");
        // and so does trust_forwarded_for
        let s = AuthLocalSlice::new().trust_forwarded_for(true);
        assert_eq!(s.client_ip(&h, Some(peer), Some(&axum)), "2.2.2.2");
        // the old path still names the type
        let _: Vec<crate::proxy::Cidr> = Vec::new();
    }
}

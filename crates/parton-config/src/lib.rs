//! # parton-config
//!
//! parton's app-level config: the settings every slice and app share, a
//! naming policy for every parton variable, and startup checks that make
//! production refuse unsafe settings. Not a slice, and no parton
//! dependencies (like `parton-clock`), so any slice crate can use it.
//!
//! ## The app config
//!
//! [`AppConfig`] is a sandwich config section, read through the jam
//! (`Jam::with_env`, `Jam::configure`); unset, empty or only-whitespace
//! variables are unset, and a bad value is a load error naming the variable.
//!
//! | Variable | Field | Default |
//! |---|---|---|
//! | `PARTON_ENV` | [`AppConfig::env`]: `local`, `staging`, `production`, `testing` | `production` |
//! | `PARTON_DEBUG` | [`AppConfig::debug`] (refused in production) | `false` |
//! | `PARTON_URL` | [`AppConfig::url`]: the public base URL (`http(s)://…`) | none |
//! | `PARTON_SIGNING_KEY` | [`AppConfig::signing_key`] (`Secret`; 32+ bytes) | none |
//!
//! Read it with [`AppConfig::of`] (`loaf.section::<AppConfig>()`) or a
//! `Section<AppConfig>` handler parameter. A slice that depends on it
//! declares it (`#[slice(sections(AppConfig))]`) so a bad value fails that
//! slice at load.
//!
//! Unset, the environment is **production**, the strictest. Tests set
//! `Jam::with_env("PARTON_ENV", "testing")` (with or without
//! `isolated_env()`); a test jam that sets nothing runs its checks as
//! production.
//!
//! ## Startup checks
//!
//! Any slice or app contributes a check from its `LOAD` handler:
//!
//! ```ignore
//! #[on(events::LOAD)]
//! async fn load(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
//!     parton_config::check(&loaf, NAME, |c| {
//!         if c.is_production() && c.env().get("REDIS_URL").is_none() {
//!             c.refuse("PARTON_REDIS_URL", "sessions in memory don't survive a restart");
//!         }
//!         if c.app().url.is_none() {
//!             c.warn("PARTON_URL", "links in emails will be relative");
//!         }
//!     })
//! }
//! ```
//!
//! - The checks run **once**, at the very front of `INITIALIZE` (before any
//!   slice connects), with the resolved [`AppConfig`]; `check` installs that
//!   enforcer on its first call, so nothing needs wiring and no crumb needs
//!   allowing.
//! - Each [`Problem`] names its slice, its variable and a message, and is a
//!   [`Severity::Refuse`] (unsafe) or a [`Severity::Warn`].
//! - In **production** any `Refuse` fails the start with one error listing
//!   **every** problem from every slice; elsewhere every problem is only
//!   logged as a warning (`tracing`, target `parton_config`).
//! - A check never panics the app: a panic becomes a `Refuse` problem.
//! - Never put a secret's value in a message.
//!
//! Built in: `PARTON_DEBUG` on in production (refuse), a
//! `PARTON_SIGNING_KEY` shorter than 32 bytes (refuse), a plain `http://`
//! `PARTON_URL` in production (warn).
//!
//! **Apps call [`enforce`]** after `load()` and before `start()`. With no
//! contributing slice it is the only thing that runs the built-in checks;
//! with one, it is the same run (it passes once per loaf). [`report`] gives
//! the problems without failing.
//!
//! ## Naming policy
//!
//! Every parton setting's canonical variable is `PARTON_*`. A setting that
//! is read today under another name keeps that name as an **alias**, read
//! when the canonical one is unset (sandwich field aliases:
//! `#[env("PARTON_X", alias = "X")]`). New settings get only a `PARTON_*`
//! name. Settings owned by another tool and read by its own SDK under its
//! own names (Temporal's `TEMPORAL_*` client variables beyond the address
//! and namespace, AWS's) are not parton settings and keep their names.
//!
//! The mapping the renames apply (current name → canonical name; the
//! current name stays accepted):
//!
//! | Current | Canonical | Read by |
//! |---|---|---|
//! | `DATABASE_URL` | `PARTON_DATABASE_URL` | parton-sea-orm, examples |
//! | `TEMPORAL_ADDRESS` | `PARTON_TEMPORAL_ADDRESS` | parton-temporal, examples |
//! | `TEMPORAL_NAMESPACE` | `PARTON_TEMPORAL_NAMESPACE` | parton-temporal, examples |
//! | `SPICEDB_ENDPOINT` | `PARTON_SPICEDB_ENDPOINT` | parton-spicedb |
//! | `SPICEDB_PRESHARED_KEY` | `PARTON_SPICEDB_PRESHARED_KEY` | parton-spicedb |
//! | `SMTP_HOST` | `PARTON_SMTP_HOST` | parton-email (`EmailConfig`) |
//! | `SMTP_PORT` | `PARTON_SMTP_PORT` | parton-email (`EmailConfig`) |
//! | `SMTP_SECURITY` | `PARTON_SMTP_SECURITY` | parton-email (`EmailConfig`; `none` off-machine refused in production) |
//! | `SMTP_USERNAME` | `PARTON_SMTP_USERNAME` | parton-email (`EmailConfig`) |
//! | `SMTP_PASSWORD` | `PARTON_SMTP_PASSWORD` | parton-email (`EmailConfig`, `Secret`) |
//! | `EMAIL_FROM` | `PARTON_EMAIL_FROM` | parton-email (`EmailConfig`) |
//! | `EMAIL_TEMPLATES` | `PARTON_EMAIL_TEMPLATES` | parton-email (`EmailConfig`) |
//! | `OIDC_ISSUER` | `PARTON_OIDC_ISSUER` | parton-axum-oauth (`OAuthSlice::from_env`) |
//! | `OIDC_CLIENT_ID` | `PARTON_OIDC_CLIENT_ID` | parton-axum-oauth (`OAuthSlice::from_env`) |
//! | `OIDC_CLIENT_SECRET` | `PARTON_OIDC_CLIENT_SECRET` | parton-axum-oauth (`OAuthSlice::from_env`) |
//! | `OIDC_REDIRECT` | `PARTON_OIDC_REDIRECT` | parton-axum-oauth (`OAuthSlice::from_env`) |
//! | `S3_ENDPOINT` | `PARTON_S3_ENDPOINT` | parton-files (`FilesConfig`; plain http off-machine refused in production) |
//! | `S3_PUBLIC_ENDPOINT` | `PARTON_S3_PUBLIC_ENDPOINT` | parton-files (`FilesConfig`; as the endpoint) |
//! | `S3_BUCKET` | `PARTON_S3_BUCKET` | parton-files (`FilesConfig`) |
//! | `S3_REGION` | `PARTON_S3_REGION` | parton-files (`FilesConfig`) |
//! | `S3_ACCESS_KEY_ID` | `PARTON_S3_ACCESS_KEY_ID` | parton-files (`FilesConfig`) |
//! | `S3_SECRET_ACCESS_KEY` | `PARTON_S3_SECRET_ACCESS_KEY` | parton-files (`FilesConfig`, `Secret`) |
//! | `S3_CONNECT_TIMEOUT` | `PARTON_S3_CONNECT_TIMEOUT` | parton-files (`FilesConfig`) |
//! | `S3_READ_TIMEOUT` | `PARTON_S3_READ_TIMEOUT` | parton-files (`FilesConfig`) |
//! | `S3_REQUEST_TIMEOUT` | `PARTON_S3_REQUEST_TIMEOUT` | parton-files (`FilesConfig`) |
//! | `REDIS_URL` | `PARTON_REDIS_URL` | parton-axum (`sessions_from_env`) |
//! | `TRUSTED_PROXIES` | `PARTON_TRUSTED_PROXIES` | parton-axum |
//! | `CORS_ORIGINS` | `PARTON_CORS_ORIGINS` | parton-cors (`CorsSlice::from_env`) |
//! | `AUTHZ_FILE` | `PARTON_AUTHZ_FILE` | parton-authz (`AuthzConfig`) |
//! | `RESET_URL` | `PARTON_RESET_URL` | parton-auth-local (`AuthLocalConfig`; not https off-machine refused in production) |
//! | `ADDR` | `PARTON_ADDR` | parton-axum (`AxumSlice::from_env`) |
//!
//! Already canonical: `PARTON_SIGNING_KEY`, `PARTON_DB_CONNECT_TIMEOUT`,
//! `PARTON_DDL_*`, `PARTON_HTTP_*`, `PARTON_CORS_CREDENTIALS` (new, parton-cors),
//! `PARTON_SPICEDB_CONNECT_TIMEOUT`,
//! `PARTON_TEMPORAL_*`, `PARTON_RECORD_HISTORIES`.

mod app;
mod check;

pub use app::{
    AppConfig, Environment, DEBUG_VAR, ENV_VAR, MIN_SIGNING_KEY_LEN, SIGNING_KEY_VAR, URL_VAR,
};
pub use check::{
    check, enforce, report, CheckArgs, Checks, Problem, Report, Severity, CHECKS, NAME,
};

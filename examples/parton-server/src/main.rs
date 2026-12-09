//! The TS parton `apps/server`, on the parton-rs slices.
//!
//! ```text
//! DATABASE_URL=postgres://... SPICEDB_ENDPOINT=http://spicedb:50051 SPICEDB_PRESHARED_KEY=... \
//! TEMPORAL_ADDRESS=temporal:7233 TEMPORAL_NAMESPACE=default PARTON_SIGNING_KEY=<32+ random bytes> \
//! [OIDC_ISSUER=https://auth.example/realms/main OIDC_CLIENT_ID=parton OIDC_CLIENT_SECRET=... \
//!  OIDC_REDIRECT=https://app.example/auth.api/callback] [ADDR=0.0.0.0:3000] \
//! [AUTHZ_FILE=authz.yaml] cargo run -p parton-server
//! ```
//!
//! - Roles `admin` and `public`, from `authz.yaml` (built in; `AUTHZ_FILE`
//!   names another), applied at start by `parton-authz` before anything
//!   reads a grant. `admin` sees and writes every model and gets the
//!   `grant` / `assignRole` mutations (model, field and item grants; role
//!   membership and site admins only on sites it manages); `public` reads
//!   sites and items. Rows are row-level security's job: items and files by
//!   their item grants, every model's table by its role's
//!   `model:<Name>#query` / `#mutate`.
//! - `/graphql.api` (by the caller's role), `/gqljdt.api/<roleHex>`, local
//!   login (`POST /auth.api/login`, `/auth.api/logout`; admins get
//!   `setPassword`), and OIDC login at `GET /auth.api/login` when
//!   `OIDC_ISSUER` is set (users are provisioned by a workflow at login).
//!   Both keep the user in the same session.
//! - Email when `SMTP_HOST` and `EMAIL_FROM` are set (`SMTP_PORT`,
//!   `SMTP_SECURITY`, `SMTP_USERNAME`, `SMTP_PASSWORD`; templates seeded from
//!   `EMAIL_TEMPLATES`; a worker on `parton.email`); with it, `RESET_URL`
//!   enables `/auth.api/forgot-password` and `/auth.api/reset-password`
//!   (template `forgot-password`).
//! - `/healthz` on 127.0.0.1:9876, `/metrics`, and CORS for `CORS_ORIGINS`.
//! - `/file.api` on RustFS when `S3_ENDPOINT` (and `S3_BUCKET`,
//!   `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY`) are set.
//! - Writes to the core models (sites, site roles, users, roles, configs)
//!   run as Temporal workflows through the ormize mutation plugin. Workers
//!   poll every queue the slices serve (`parton.workflows`, `parton.core`,
//!   `parton.<Model>`, `parton.functions`, `parton.email` with SMTP), or the
//!   subset `PARTON_TEMPORAL_QUEUES` names (`PARTON_TEMPORAL_WORKER_THREADS`:
//!   their threads, default 1).
//! - `PARTON_ENV` (`local`, `staging`, `production` (the default),
//!   `testing`): the startup config checks (`parton-config`) run before
//!   anything connects, and production refuses unsafe settings
//!   (`PARTON_DEBUG` on, a `PARTON_SIGNING_KEY` under 32 bytes, and what
//!   the slices check), listing every problem.
//! - The database connects as the tables' owner (it bypasses RLS for the
//!   system); requests run as `parton_app` under RLS.

use std::sync::Arc;

use parton_auth_local::AuthLocalSlice;
use parton_authz::{AuthzFile, AuthzFileSlice};
use parton_axum::{AxumSlice, MemoryStore};
use parton_axum_oauth::OAuthSlice;
use parton_config::AppConfig;
use parton_cors::CorsSlice;
use parton_data::{DataSlice, FieldHashSlice};
use parton_email::{EmailSlice, SmtpConfig};
use parton_event_log::EventLogSlice;
use parton_files::{FilesSlice, S3Config};
use parton_gqljdt::GqljdtSlice;
use parton_graphql::{graphql, ContextSlice, GraphqlOptions, ModelSchemaSlice};
use parton_healthz::HealthzSlice;
use parton_items::{ItemsSlice, MATERIALIZE};
use parton_metrics::MetricsSlice;
use parton_sea_orm::{ConnectOptions, DbConfig, SeaOrmSlice};
use parton_spicedb::{MaterializerSlice, PartonAuthzSlice, SpiceDbRoles, SpiceDbSlice};
use parton_temporal::{TemporalConfig, TemporalSlice};
use parton_temporalize::TemporalizeSlice;
use parton_workflows::{WorkflowMutationsSlice, WorkflowsSlice};
use sandwich::config::{Env, FromEnv};
use sandwich::{Error, Jam};

fn env(k: &str) -> Result<String, Error> {
    std::env::var(k).map_err(|_| Error::msg(format!("{k} is not set")))
}

/// The authorization file: `AUTHZ_FILE`, else the one built in.
fn authz_file() -> Result<AuthzFile, Error> {
    match std::env::var("AUTHZ_FILE") {
        Ok(path) => AuthzFile::load(path),
        Err(_) => AuthzFile::from_yaml(include_str!("../authz.yaml")),
    }
    .map_err(Error::handler)
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    // the connection settings, through the slices' config sections (a bad
    // value is an error naming the variable)
    let process = Env::process();
    let db_config = DbConfig::from_env(&process).map_err(Error::Section)?;
    let temporal_config = TemporalConfig::from_env(&process).map_err(Error::Section)?;
    let unset = |k: &str| Error::msg(format!("{k} is not set"));
    // PARTON_ENV, PARTON_SIGNING_KEY, ... (parton-config): the signing key
    // is required; empty or only whitespace is unset
    let app = AppConfig::from_env(&process).map_err(Error::Section)?;
    let signing_key = app
        .signing_key
        .clone()
        .ok_or_else(|| unset("PARTON_SIGNING_KEY"))?;
    let url = db_config.url.ok_or_else(|| unset("DATABASE_URL"))?;
    let mut db = ConnectOptions::new(url.into_inner());
    db.sqlx_logging(false);
    let addr = std::env::var("ADDR").unwrap_or_else(|_| "0.0.0.0:3000".into());
    let oidc = std::env::var("OIDC_ISSUER").ok();
    // both logins (local and OIDC) keep their state in sessions (one
    // process: memory; several: `AxumSlice::redis_sessions` with the `redis`
    // feature)
    let axum = AxumSlice::bind(addr).sessions(MemoryStore::default());
    // email when SMTP_HOST is set: templates seeded from EMAIL_TEMPLATES,
    // sent by a worker on parton.email; RESET_URL then enables the
    // forgot-password mail
    let email = match std::env::var("SMTP_HOST") {
        Ok(_) => {
            let mut e = EmailSlice::new().smtp(SmtpConfig::from_env()?);
            if let Ok(dir) = std::env::var("EMAIL_TEMPLATES") {
                e = e.seed_dir(dir);
            }
            Some(e)
        }
        Err(_) => None,
    };
    let mut local = AuthLocalSlice::new().admin_roles(["admin"]);
    if let (Some(_), Ok(url)) = (&email, std::env::var("RESET_URL")) {
        local = local.reset_url(url);
    }
    // every queue the slices serve (PARTON_TEMPORAL_QUEUES picks a subset)
    let temporal = TemporalSlice::connect(
        temporal_config
            .address
            .as_deref()
            .ok_or_else(|| unset("TEMPORAL_ADDRESS"))?,
        temporal_config
            .namespace
            .clone()
            .ok_or_else(|| unset("TEMPORAL_NAMESPACE"))?,
    )?
    .poll_from_config(&temporal_config);
    let authz = authz_file()?;
    // `FilesSlice` is loaded (so the `files` table exists)
    let files = std::env::var("S3_ENDPOINT").is_ok();
    let mut jam = Jam::new("parton-server")
        .slice(SeaOrmSlice::new(db))
        .slice(DataSlice::new().role_resolver(Arc::new(SpiceDbRoles::new())))
        .slice(FieldHashSlice::new())
        .slice(SpiceDbSlice::from_env()?)
        .slice(PartonAuthzSlice)
        .slice(ModelSchemaSlice)
        // what the policies check (the file's, and the model grants)
        .slice(authz.materialize(MaterializerSlice::new().materialize("item", &MATERIALIZE)))
        .slice(ItemsSlice::new())
        .slice(EventLogSlice::new().table("items"))
        // roles, model grants and every table's row policies, applied on
        // INITIALIZE (after DataSlice and SpiceDbSlice), before any READY
        // handler reads a grant
        .slice(AuthzFileSlice::new(authz).base_policies(move |p| {
            let p = parton_items::policies(p);
            if files {
                parton_files::policies(p)
            } else {
                p
            }
        }))
        .slice(temporal)
        // every call under RLS as parton_app (the default)
        .slice(TemporalizeSlice::new(signing_key.into_inner().into_bytes()))
        .slice(WorkflowsSlice::new())
        // core models' writes run as workflows (an ormize plugin)
        .slice(WorkflowMutationsSlice::new([
            "Site", "SiteRole", "User", "Role", "Config",
        ]))
        .slice(axum)
        // POST /auth.api/login (user name or email + password), logout,
        // and setPassword for admins
        .slice(local)
        .slice(ContextSlice::new())
        .slice(graphql(GraphqlOptions {
            admin_roles: vec!["admin".into()],
            ..Default::default()
        }))
        .slice(GqljdtSlice::new())
        .slice(HealthzSlice::new())
        .slice(MetricsSlice::new());
    // CORS_ORIGINS: comma-separated origins allowed to call the API from a
    // browser (none by default)
    if let Ok(origins) = std::env::var("CORS_ORIGINS") {
        let mut cors = CorsSlice::new().credentials(true);
        for o in origins.split(',').map(str::trim).filter(|o| !o.is_empty()) {
            cors = cors.origin(o);
        }
        jam = jam.slice(cors);
    }
    if let Some(e) = email {
        jam = jam.slice(e);
    }
    // /file.api on RustFS (or any S3) when S3_ENDPOINT is set
    if files {
        jam = jam.slice(FilesSlice::new(S3Config::from_env()?));
    }
    if let Some(issuer) = oidc {
        let mut oauth = OAuthSlice::new(issuer, env("OIDC_CLIENT_ID")?).route_prefix("/auth.api");
        if let Ok(secret) = std::env::var("OIDC_CLIENT_SECRET") {
            oauth = oauth.client_secret(secret);
        }
        if let Ok(redirect) = std::env::var("OIDC_REDIRECT") {
            oauth = oauth.login(&redirect)?;
        }
        jam = jam.slice(oauth);
    }
    let (loaf, report) = jam.load().await?;
    for f in &report.failures {
        eprintln!("slice `{}` failed to load: {}", f.slice, f.error);
    }
    // PARTON_ENV (production unless set) and the startup config checks,
    // built in and the slices': production refuses unsafe settings
    if let Err(e) = parton_config::enforce(&loaf).await {
        eprintln!("config checks failed: {e}");
        loaf.shutdown().await?;
        return Err(e);
    }
    if let Err(e) = loaf.start().await {
        eprintln!("start failed: {e}");
        loaf.shutdown().await?;
        return Err(e);
    }
    if let Some(addr) = loaf.get::<AxumSlice>().and_then(|a| a.local_addr()) {
        println!("parton ({}) on http://{addr}/graphql.api", app.env);
    }
    tokio::signal::ctrl_c().await.ok();
    loaf.shutdown().await
}

//! The TS parton `apps/server`, on the parton-rs slices.
//!
//! ```text
//! DATABASE_URL=postgres://... SPICEDB_ENDPOINT=http://spicedb:50051 SPICEDB_PRESHARED_KEY=... \
//! TEMPORAL_ADDRESS=temporal:7233 TEMPORAL_NAMESPACE=default PARTON_SIGNING_KEY=<32+ random bytes> \
//! [OIDC_ISSUER=https://auth.example/realms/main OIDC_CLIENT_ID=parton OIDC_CLIENT_SECRET=... \
//!  OIDC_REDIRECT=https://app.example/auth.api/callback] [ADDR=0.0.0.0:3000] \
//! cargo run -p parton-server
//! ```
//!
//! - Roles `admin` and `public` (the site's default). `admin` sees and writes
//!   every model and gets the `grant` / `assignRole` mutations (model, field
//!   and item grants; role membership and site admins only on sites it
//!   manages); `public` reads sites and items. Model visibility is written to
//!   SpiceDB at start, before anything reads it; rows are row-level
//!   security's job: items and files by their item grants, every model's
//!   table by its role's `model:<Name>#query` / `#mutate`.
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
//!   run as Temporal workflows through the ormize mutation plugin; a worker
//!   runs on `parton.models` and `parton.core`.
//! - The database connects as the tables' owner (it bypasses RLS for the
//!   system); requests run as `parton_app` under RLS.

use std::sync::Arc;

use parton_auth_local::AuthLocalSlice;
use parton_axum::{AxumSlice, MemoryStore};
use parton_axum_oauth::OAuthSlice;
use parton_cors::CorsSlice;
use parton_data::{DataSlice, FieldHashSlice, RoleUpsertSlice, APP_ROLE};
use parton_email::{EmailSlice, SmtpConfig, EMAIL_QUEUE};
use parton_event_log::EventLogSlice;
use parton_files::{FilesSlice, S3Config};
use parton_gqljdt::GqljdtSlice;
use parton_graphql::{graphql, ContextSlice, GraphqlOptions, ModelSchemaSlice};
use parton_healthz::HealthzSlice;
use parton_items::{ItemsSlice, MATERIALIZE};
use parton_metrics::MetricsSlice;
use parton_sea_orm::{ConnectOptions, Db, SeaOrmSlice, DB_READY};
use parton_spicedb::{
    MaterializerSlice, Object, PartonAuthzSlice, Rel, RlsPolicies, SpiceDbRoles, SpiceDbSlice,
    Subject, Update, MODEL_PERMISSIONS,
};
use parton_temporal::TemporalSlice;
use parton_temporalize::TemporalizeSlice;
use parton_workflows::{WorkflowMutationsSlice, WorkflowsSlice, CORE_QUEUE};
use sandwich::{events, slice, Error, Jam, Loaf, ResultExt};
use sea_orm::ConnectionTrait;

fn env(k: &str) -> Result<String, Error> {
    std::env::var(k).map_err(|_| Error::msg(format!("{k} is not set")))
}

/// Applies the RLS policies (after the tables exist) and writes the roles'
/// model visibility to SpiceDB before anything reads it.
struct Setup {
    /// `FilesSlice` is loaded (the `files` table exists).
    files: bool,
}

#[slice(name = "server-setup", depends(DataSlice, SpiceDbSlice))]
impl Setup {
    /// Every table the request role touches gets policies: items and files
    /// by their item grants, every model's table by the model grants.
    #[on(DB_READY)]
    async fn policies(self: Arc<Self>, loaf: Loaf, db: Db) -> Result<(), Error> {
        let mut policies = parton_items::policies(RlsPolicies::new(APP_ROLE));
        if self.files {
            policies = parton_files::policies(policies);
        }
        let registry = parton_data::models(&loaf)
            .await?
            .registry()
            .map_err(|e| Error::msg(e.0))?;
        for m in registry.models.values() {
            policies = policies.model(&m.table, &m.name);
        }
        let sql = policies.sql().map_err(Error::handler)?;
        db.execute_unprepared(&sql).await.handler_err()?;
        Ok(())
    }

    /// On `INITIALIZE`, after SpiceDB connected (this slice depends on it)
    /// and the roles were seeded (`DB_READY`), so before any slice's
    /// `READY` (the materializer, temporalize, the GraphQL schemas) reads
    /// the grants.
    #[on(events::INITIALIZE)]
    async fn visibility(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let roles = parton_core::roles(&loaf).await?;
        let id = |name: &str| roles.iter().find(|r| r.name == name).map(|r| r.id);
        let registry = parton_data::models(&loaf)
            .await?
            .registry()
            .map_err(|e| Error::msg(e.0))?;
        let mut updates = Vec::new();
        let grant = |model: &str, perm: &str, role: i64| {
            Update::Touch(Rel::new(
                Object::new("model", model),
                perm,
                Subject::set("role", role, "member"),
            ))
        };
        if let Some(admin) = id("admin") {
            for model in registry.models.keys() {
                updates.push(grant(model, "query", admin));
                updates.push(grant(model, "mutate", admin));
            }
        }
        if let Some(public) = id("public") {
            updates.push(grant("Site", "query", public));
        }
        let authz = loaf
            .get::<SpiceDbSlice>()
            .ok_or_else(|| Error::missing("spicedb"))?
            .authz()?;
        authz.write(&updates).await.map_err(Error::handler)?;
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let mut db = ConnectOptions::new(env("DATABASE_URL")?);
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
    let mut temporal =
        TemporalSlice::connect(&env("TEMPORAL_ADDRESS")?, env("TEMPORAL_NAMESPACE")?)?
            .worker(CORE_QUEUE)
            .worker(parton_temporalize::DEFAULT_QUEUE);
    if email.is_some() {
        temporal = temporal.worker(EMAIL_QUEUE);
    }
    let mut jam = Jam::new("parton-server")
        .slice(SeaOrmSlice::new(db))
        .slice(DataSlice::new().role_resolver(Arc::new(SpiceDbRoles::new())))
        .slice(FieldHashSlice::new())
        .slice(RoleUpsertSlice::new().role("admin").role("public"))
        .slice(SpiceDbSlice::from_env()?)
        .slice(PartonAuthzSlice)
        .slice(ModelSchemaSlice)
        .slice(
            MaterializerSlice::new()
                .materialize("item", &MATERIALIZE)
                .materialize("model", &MODEL_PERMISSIONS),
        )
        .slice(ItemsSlice::new())
        .slice(EventLogSlice::new().table("items"))
        .slice(Setup {
            files: std::env::var("S3_ENDPOINT").is_ok(),
        })
        .slice(temporal)
        // every call under RLS as parton_app (the default)
        .slice(TemporalizeSlice::new(
            env("PARTON_SIGNING_KEY")?.into_bytes(),
        ))
        .slice(WorkflowsSlice)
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
    if std::env::var("S3_ENDPOINT").is_ok() {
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
    if let Err(e) = loaf.start().await {
        eprintln!("start failed: {e}");
        loaf.shutdown().await?;
        return Err(e);
    }
    if let Some(addr) = loaf.get::<AxumSlice>().and_then(|a| a.local_addr()) {
        println!("parton on http://{addr}/graphql.api");
    }
    tokio::signal::ctrl_c().await.ok();
    loaf.shutdown().await
}

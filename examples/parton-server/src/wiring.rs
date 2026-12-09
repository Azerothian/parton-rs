//! Which slices the server loads, and how: every setting comes from a
//! slice's own config section, read from the jam's environment (the
//! process, then `.env`). Only *whether* an optional slice is on is decided
//! here, from those same sections.

use std::sync::Arc;

use parton_auth_local::AuthLocalSlice;
use parton_authz::{AuthzFile, AuthzFileSlice};
use parton_axum::{AxumSlice, MemoryStore};
use parton_axum_oauth::OAuthSlice;
use parton_cli::KnownSection;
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
use parton_sea_orm::{DbConfig, DdlConfig, SeaOrmSlice};
use parton_spicedb::{
    MaterializerSlice, PartonAuthzSlice, SpiceDbConfig, SpiceDbRoles, SpiceDbSlice,
};
use parton_temporal::{TemporalConfig, TemporalSlice};
use parton_temporalize::TemporalizeSlice;
use parton_workflows::{WorkflowMutationsSlice, WorkflowsSlice};
use sandwich::config::{Env, FromEnv};
use sandwich::{Error, Jam, Section};

/// The server's own settings.
#[derive(Debug, Clone, Section)]
#[section(name = "server")]
pub struct ServerConfig {
    /// The address the API listens on.
    #[env("PARTON_ADDR", default = "0.0.0.0:3000", alias = "ADDR")]
    pub addr: String,
}

/// Every config section the server can load, for `parton-server config`:
/// the optional slices' too, so `config example` documents them and
/// `config check` knows their variables while they are off.
pub fn sections() -> Vec<KnownSection> {
    vec![
        KnownSection::of::<AppConfig>(),
        KnownSection::of::<ServerConfig>(),
        KnownSection::of::<DbConfig>(),
        KnownSection::of::<DdlConfig>(),
        KnownSection::of::<SpiceDbConfig>(),
        KnownSection::of::<TemporalConfig>(),
    ]
}

/// The first of `names` set in `env`, not blank.
fn set(env: &Env, names: &[&str]) -> Option<String> {
    env.get_any(names)
        .map(|(_, v)| v)
        .filter(|v| !v.trim().is_empty())
}

/// The jam: every slice, configured from `env` (the slices read their own
/// sections from it at `LOAD`; nothing connects before `INITIALIZE`).
pub fn jam(env: &Env) -> Result<Jam, Error> {
    let server = ServerConfig::from_env(env).map_err(Error::Section)?;
    // both logins (local and OIDC) keep their state in sessions (one
    // process: memory; several: `AxumSlice::redis_sessions` with the `redis`
    // feature)
    let axum = AxumSlice::bind(server.addr).sessions(MemoryStore::default());
    // email when an SMTP host is set: templates seeded from
    // PARTON_EMAIL_TEMPLATES, sent by a worker on parton.email; a reset URL
    // then enables the forgot-password mail
    let email = match set(env, &["PARTON_SMTP_HOST", "SMTP_HOST"]) {
        Some(_) => {
            let mut e = EmailSlice::new().smtp(SmtpConfig::from_env()?);
            if let Some(dir) = set(env, &["PARTON_EMAIL_TEMPLATES", "EMAIL_TEMPLATES"]) {
                e = e.seed_dir(dir);
            }
            Some(e)
        }
        None => None,
    };
    let mut local = AuthLocalSlice::new().admin_roles(["admin"]);
    if let (Some(_), Some(url)) = (&email, set(env, &["PARTON_RESET_URL", "RESET_URL"])) {
        local = local.reset_url(url);
    }
    let authz = match set(env, &["PARTON_AUTHZ_FILE", "AUTHZ_FILE"]) {
        Some(path) => AuthzFile::load(path),
        None => AuthzFile::from_yaml(include_str!("../authz.yaml")),
    }
    .map_err(Error::handler)?;
    // `FilesSlice` is loaded (so the `files` table exists)
    let files = set(env, &["PARTON_S3_ENDPOINT", "S3_ENDPOINT"]).is_some();
    let mut jam = Jam::new("parton-server")
        .env(env.clone())
        .slice(SeaOrmSlice::from_env()?)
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
        // every queue the slices serve (PARTON_TEMPORAL_QUEUES picks a subset)
        .slice(TemporalSlice::from_env()?)
        // every call under RLS as parton_app (the default); PARTON_SIGNING_KEY
        .slice(TemporalizeSlice::from_env())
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
    // comma-separated origins allowed to call the API from a browser, with
    // credentials (none by default)
    if let Some(origins) = set(env, &["PARTON_CORS_ORIGINS", "CORS_ORIGINS"]) {
        let mut cors = CorsSlice::new().credentials(true);
        for o in origins.split(',').map(str::trim).filter(|o| !o.is_empty()) {
            cors = cors.origin(o);
        }
        jam = jam.slice(cors);
    }
    if let Some(e) = email {
        jam = jam.slice(e);
    }
    // /file.api on RustFS (or any S3) when an S3 endpoint is set
    if files {
        jam = jam.slice(FilesSlice::new(S3Config::from_env()?));
    }
    if let Some(issuer) = set(env, &["PARTON_OIDC_ISSUER", "OIDC_ISSUER"]) {
        let client_id = set(env, &["PARTON_OIDC_CLIENT_ID", "OIDC_CLIENT_ID"])
            .ok_or_else(|| Error::msg("PARTON_OIDC_CLIENT_ID is not set"))?;
        let mut oauth = OAuthSlice::new(issuer, client_id).route_prefix("/auth.api");
        if let Some(secret) = set(env, &["PARTON_OIDC_CLIENT_SECRET", "OIDC_CLIENT_SECRET"]) {
            oauth = oauth.client_secret(secret);
        }
        if let Some(redirect) = set(env, &["PARTON_OIDC_REDIRECT", "OIDC_REDIRECT"]) {
            oauth = oauth.login(&redirect)?;
        }
        jam = jam.slice(oauth);
    }
    Ok(jam)
}

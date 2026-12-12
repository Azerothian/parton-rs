//! Which slices the server loads, and how: every setting comes from a
//! slice's own config section, read from the jam's environment (the
//! process, then `.env`) by the slice's `from_env()` at `LOAD`. Only
//! *whether* an optional slice is on is decided here ([`switches`]), from
//! those same sections, so both names of a variable count, the higher
//! layer wins whatever the name, and a blank value is unset.

use std::path::Path;
use std::sync::Arc;

use parton_auth_local::{AuthLocalConfig, AuthLocalSlice};
use parton_authz::{AuthzConfig, AuthzFile, AuthzFileSlice};
use parton_axum::{AxumConfig, AxumSlice, MemoryStore};
use parton_axum_oauth::{OAuthSlice, OidcConfig};
use parton_cli::KnownSection;
use parton_config::AppConfig;
use parton_cors::{CorsConfig, CorsSlice};
use parton_data::{DataSlice, FieldHashSlice};
use parton_email::{EmailConfig, EmailSlice};
use parton_event_log::EventLogSlice;
use parton_files::{FilesConfig, FilesSlice};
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
use sandwich::{Error, Jam};

/// The built-in authorization file (`PARTON_AUTHZ_FILE` names another).
pub const AUTHZ_YAML: &str = include_str!("../authz.yaml");

/// What `.env.example` says about the server's own choices.
pub const EXAMPLE_NOTE: &str = "\
parton-server turns on: email when PARTON_SMTP_HOST is set (and password reset
when PARTON_RESET_URL is set too), /file.api when PARTON_S3_ENDPOINT is set,
OIDC login when PARTON_OIDC_ISSUER is set, and CORS when PARTON_CORS_ORIGINS
is set, always with credentials (PARTON_CORS_CREDENTIALS doesn't turn them
off). PARTON_AUTHZ_FILE replaces the built-in authz.yaml.

A .env file is read only when the process itself sets PARTON_ENV to local,
staging or testing (for development: `export PARTON_ENV=local`); otherwise
it is ignored, so a stray .env can never turn production off.";

/// The environment the server reads: the process, and below it the `.env`
/// file at `dotenv`, but only when the **process** sets `PARTON_ENV` to a
/// non-production value (`local`, `staging`, `testing`). A `.env` copied
/// into a production image can never turn production off: it is ignored,
/// with a warning for `config check`.
pub fn environment(process: Env, dotenv: &Path) -> Result<(Env, Option<String>), Error> {
    let non_production = AppConfig::from_env(&process)
        .map(|c| !c.env.is_production())
        .unwrap_or(false);
    let mut env = process;
    if non_production {
        env.dotenv_optional(dotenv)
            .map_err(|e| Error::msg(e.to_string()))?;
        return Ok((env, None));
    }
    let warning = dotenv.exists().then(|| {
        format!(
            "`{}` is present but ignored: the process environment doesn't set PARTON_ENV \
             to a non-production value (local, staging, testing)",
            dotenv.display()
        )
    });
    Ok((env, warning))
}

/// Every config section the server can load, for `parton-server config`:
/// the optional slices' too, so `config example` documents them and
/// `config check` knows their variables while they are off.
pub fn sections() -> Vec<KnownSection> {
    vec![
        KnownSection::of::<AppConfig>(),
        KnownSection::of::<AxumConfig>(),
        KnownSection::of::<DbConfig>(),
        // the startup DDL reads PARTON_DDL_* from the process only
        KnownSection::of::<DdlConfig>().process_only(),
        KnownSection::of::<SpiceDbConfig>(),
        KnownSection::of::<TemporalConfig>(),
        KnownSection::of::<AuthzConfig>(),
        KnownSection::of::<OidcConfig>(),
        KnownSection::of::<CorsConfig>(),
        KnownSection::of::<EmailConfig>(),
        KnownSection::of::<AuthLocalConfig>(),
        KnownSection::of::<FilesConfig>(),
    ]
}

/// Which optional slices are on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Switches {
    /// An SMTP host is set: email, with a worker on `parton.email`.
    pub email: bool,
    /// Email is on and a reset page is set: forgot / reset password.
    pub reset: bool,
    /// An S3 endpoint is set: `/file.api` and the files table's policies.
    pub files: bool,
    /// An OIDC issuer is set: OIDC login at `/auth.api`.
    pub oidc: bool,
    /// CORS origins are set: CORS, with credentials.
    pub cors: bool,
}

/// Whether `T`'s setting is set: a section that doesn't read (a bad
/// value) counts as on, so the slice loads and fails with that error,
/// naming the variable, where `config check` shows it.
fn on<T: FromEnv>(env: &Env, set: impl Fn(&T) -> bool) -> bool {
    T::from_env(env).map_or(true, |c| set(&c))
}

/// [`Switches`] from `env`, through the slices' sections.
pub fn switches(env: &Env) -> Switches {
    let email = on::<EmailConfig>(env, |c| c.smtp_host.is_some());
    Switches {
        email,
        reset: email && on::<AuthLocalConfig>(env, |c| c.reset_url.is_some()),
        files: on::<FilesConfig>(env, |c| c.endpoint.is_some()),
        oidc: on::<OidcConfig>(env, OidcConfig::is_configured),
        cors: on::<CorsConfig>(env, |c| c.origins.as_ref().is_some_and(|o| !o.is_empty())),
    }
}

/// The authorization file: `PARTON_AUTHZ_FILE` (or `AUTHZ_FILE`), else
/// the built-in one.
pub fn authz_file(env: &Env) -> Result<AuthzFile, Error> {
    AuthzFile::from_env_or(env, AUTHZ_YAML)
}

/// The jam: every slice, configured from `env` (the slices read their own
/// sections from it at `LOAD`; nothing connects before `INITIALIZE`).
pub fn jam(env: &Env) -> Result<Jam, Error> {
    let on = switches(env);
    let authz = authz_file(env)?;
    let files = on.files;
    let mut jam = Jam::new("parton-server")
        .env(env.clone())
        // the probe port first: it answers while the slices after it start
        .slice(HealthzSlice::new())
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
        // PARTON_ADDR; both logins (local and OIDC) keep their state in
        // sessions (one process: memory; several: `redis_sessions` with the
        // `redis` feature)
        .slice(AxumSlice::from_env().sessions(MemoryStore::default()))
        // POST /auth.api/login (user name or email + password), logout,
        // and setPassword for admins; forgot / reset password only with
        // email
        .slice(
            if on.reset {
                AuthLocalSlice::from_env()
            } else {
                AuthLocalSlice::new()
            }
            .admin_roles(["admin"]),
        )
        .slice(ContextSlice::new())
        .slice(graphql(GraphqlOptions {
            admin_roles: vec!["admin".into()],
            ..Default::default()
        }))
        .slice(GqljdtSlice::new())
        .slice(MetricsSlice::new());
    // the origins allowed to call the API from a browser, with credentials
    // (the UI's session cookie) as before
    if on.cors {
        jam = jam.slice(CorsSlice::from_env().credentials(true));
    }
    // templates seeded from PARTON_EMAIL_TEMPLATES, sent by a worker on
    // parton.email
    if on.email {
        jam = jam.slice(EmailSlice::from_env());
    }
    // /file.api on RustFS (or any S3)
    if on.files {
        jam = jam.slice(FilesSlice::from_env());
    }
    if on.oidc {
        jam = jam.slice(OAuthSlice::from_env().route_prefix("/auth.api"));
    }
    Ok(jam)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(vars: &[(&str, &str)]) -> Env {
        let mut env = Env::isolated();
        for (k, v) in vars {
            env.set(*k, *v);
        }
        env
    }

    #[test]
    fn dotenv_is_read_only_when_the_process_is_not_production() {
        let dir = std::env::temp_dir().join(format!("parton-server-dotenv-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join(".env");
        std::fs::write(&file, "PARTON_ENV=local\nPARTON_DEBUG=true\n").unwrap();
        // the process sets nothing (production): the file is ignored
        let (e, warning) = environment(env(&[]), &file).unwrap();
        assert_eq!(e.get("PARTON_DEBUG"), None);
        assert!(AppConfig::from_env(&e).unwrap().env.is_production());
        assert!(warning.unwrap().contains("present but ignored"));
        // production set explicitly: ignored too
        let (e, warning) = environment(env(&[("PARTON_ENV", "production")]), &file).unwrap();
        assert_eq!(e.get("PARTON_DEBUG"), None);
        assert!(warning.is_some());
        // local in the process: read
        let (e, warning) = environment(env(&[("PARTON_ENV", "local")]), &file).unwrap();
        assert_eq!(e.get("PARTON_DEBUG").as_deref(), Some("true"));
        assert!(warning.is_none());
        // no file: no warning
        let (_, warning) = environment(env(&[]), &dir.join("missing")).unwrap();
        assert!(warning.is_none());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn nothing_set_turns_every_optional_slice_off() {
        assert_eq!(switches(&env(&[])), Switches::default());
    }

    #[test]
    fn each_switch_follows_the_canonical_and_the_old_name() {
        type Get = fn(&Switches) -> bool;
        let cases: [(&str, &str, &str, Get); 4] = [
            ("PARTON_SMTP_HOST", "SMTP_HOST", "mail", |s| s.email),
            ("PARTON_S3_ENDPOINT", "S3_ENDPOINT", "http://s3:9000", |s| {
                s.files
            }),
            (
                "PARTON_OIDC_ISSUER",
                "OIDC_ISSUER",
                "https://id.example",
                |s| s.oidc,
            ),
            (
                "PARTON_CORS_ORIGINS",
                "CORS_ORIGINS",
                "https://app.example",
                |s| s.cors,
            ),
        ];
        for (canonical, old, value, get) in cases {
            assert!(get(&switches(&env(&[(canonical, value)]))), "{canonical}");
            assert!(get(&switches(&env(&[(old, value)]))), "{old}");
            // a blank canonical value never hides the old name
            assert!(
                get(&switches(&env(&[(canonical, "  "), (old, value)]))),
                "blank {canonical} with {old}"
            );
            assert!(
                !get(&switches(&env(&[(canonical, " ")]))),
                "blank {canonical}"
            );
        }
    }

    #[test]
    fn the_reset_page_needs_email() {
        let reset = |vars: &[(&str, &str)]| switches(&env(vars)).reset;
        assert!(!reset(&[("PARTON_RESET_URL", "https://app.example/reset")]));
        assert!(reset(&[
            ("PARTON_SMTP_HOST", "mail"),
            ("PARTON_RESET_URL", "https://app.example/reset"),
        ]));
        assert!(reset(&[
            ("SMTP_HOST", "mail"),
            ("RESET_URL", "https://app.example/reset"),
        ]));
    }

    #[test]
    fn the_deployments_authz_file_is_read_under_either_name() {
        let dir = std::env::temp_dir().join(format!("parton-server-authz-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("authz.yaml");
        // the deployment's own file: one role, `auditor`
        std::fs::write(
            &path,
            "roles:\n  auditor:\n    models:\n      Site: [query]\n",
        )
        .unwrap();
        let path = path.to_str().unwrap();
        for name in ["PARTON_AUTHZ_FILE", "AUTHZ_FILE"] {
            let file = authz_file(&env(&[(name, path)])).unwrap();
            let roles: Vec<_> = file.spec().roles.keys().cloned().collect();
            assert_eq!(roles, ["auditor"], "{name}");
        }
        // unset: the built-in file
        let builtin = authz_file(&env(&[])).unwrap();
        assert!(builtin.spec().roles.contains_key("admin"));
        // a file that isn't there fails, naming the variable: never the
        // built-in file instead
        let missing = dir.join("missing.yaml");
        let missing = missing.to_str().unwrap();
        for name in ["PARTON_AUTHZ_FILE", "AUTHZ_FILE"] {
            let e = authz_file(&env(&[(name, missing)]))
                .err()
                .unwrap_or_else(|| panic!("{name}: a missing file is an error"));
            assert!(e.to_string().contains("PARTON_AUTHZ_FILE"), "{name}: {e}");
        }
        std::fs::remove_dir_all(&dir).ok();
    }
}

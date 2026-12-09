//! `AuthzFileSlice`'s config section (`AuthzConfig`), read through the jam:
//! the built-in file by default, `PARTON_AUTHZ_FILE` and its old alias
//! `AUTHZ_FILE`, the canonical name winning, `new()` never reading it, a
//! missing or bad file (a load failure, not a panic) and whitespace as
//! unset. Load only: no SpiceDB, no Postgres.

use std::path::PathBuf;

use parton_authz::{AuthzConfig, AuthzFileSlice};
use parton_data::DataSlice;
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use parton_spicedb::SpiceDbSlice;
use sandwich::{testing, Jam, Loaf};

const BUILTIN: &str = "roles:\n  admin:\n    models:\n      \"*\": [query, mutate]\n";
const OTHER: &str =
    "roles:\n  admin:\n    models:\n      \"*\": [query]\n  public:\n    models:\n      Site: [query]\n";

fn jam(slice: AuthzFileSlice) -> Jam {
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).sqlx_logging(false);
    Jam::new("authz-config")
        .isolated_env()
        .slice(SeaOrmSlice::new(opts))
        .slice(DataSlice::new())
        // nothing listens on port 1: never contacted at load
        .slice(SpiceDbSlice::new("http://127.0.0.1:1", "key"))
        .slice(slice)
}

fn from_env() -> AuthzFileSlice {
    AuthzFileSlice::from_env_or(BUILTIN).unwrap()
}

async fn load(jam: Jam) -> Loaf {
    let (loaf, report) = jam.load().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf
}

fn roles(loaf: &Loaf) -> usize {
    loaf.get::<AuthzFileSlice>()
        .unwrap()
        .file()
        .spec()
        .roles
        .len()
}

/// A file of this test's own, removed on drop.
struct TempFile(PathBuf);

impl TempFile {
    fn new(name: &str, text: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "parton-authz-config-{}-{name}.yaml",
            std::process::id()
        ));
        std::fs::write(&path, text).unwrap();
        TempFile(path)
    }

    fn path(&self) -> &str {
        self.0.to_str().unwrap()
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        std::fs::remove_file(&self.0).ok();
    }
}

#[tokio::test]
async fn the_built_in_file_by_default() {
    let loaf = load(jam(from_env())).await;
    assert_eq!(
        *loaf.section::<AuthzConfig>().unwrap(),
        AuthzConfig::default()
    );
    assert_eq!(roles(&loaf), 1);
}

#[tokio::test]
async fn the_canonical_name_the_alias_and_the_canonical_name_winning() {
    let other = TempFile::new("other", OTHER);
    let loaf = load(jam(from_env()).with_env("PARTON_AUTHZ_FILE", other.path())).await;
    assert_eq!(roles(&loaf), 2);

    let loaf = load(jam(from_env()).with_env("AUTHZ_FILE", other.path())).await;
    assert_eq!(roles(&loaf), 2);
    let sections = loaf.sections();
    let f = sections
        .iter()
        .flat_map(|s| &s.fields)
        .find(|f| f.info.variable == "PARTON_AUTHZ_FILE")
        .unwrap();
    assert_eq!(f.alias_in_use(), Some("AUTHZ_FILE"));

    let builtin = TempFile::new("builtin", BUILTIN);
    let loaf = load(jam(from_env()).with_envs([
        ("AUTHZ_FILE", builtin.path()),
        ("PARTON_AUTHZ_FILE", other.path()),
    ]))
    .await;
    assert_eq!(roles(&loaf), 2);
}

#[tokio::test]
async fn new_never_reads_the_environment() {
    let other = TempFile::new("new", OTHER);
    let file = parton_authz::AuthzFile::from_yaml(BUILTIN).unwrap();
    let loaf = load(jam(AuthzFileSlice::new(file)).with_env("AUTHZ_FILE", other.path())).await;
    assert_eq!(roles(&loaf), 1);
}

#[tokio::test]
async fn a_missing_or_bad_file_fails_load() {
    let failures = testing::load_fails(
        jam(from_env()).with_env("PARTON_AUTHZ_FILE", "/nonexistent/authz.yaml"),
    )
    .await;
    assert_eq!(failures.len(), 1);
    let msg = failures[0].error.to_string();
    assert!(
        msg.contains("PARTON_AUTHZ_FILE") && msg.contains("/nonexistent/authz.yaml"),
        "{msg}"
    );

    let bad = TempFile::new("bad", "roles:\n  admin:\n    models:\n      \"*\": [fly]\n");
    let failures = testing::load_fails(jam(from_env()).with_env("AUTHZ_FILE", bad.path())).await;
    assert!(
        failures[0].error.to_string().contains("PARTON_AUTHZ_FILE"),
        "{}",
        failures[0].error
    );

    // a bad built-in file is an error at once
    assert!(AuthzFileSlice::from_env_or("roles: [").is_err());
}

#[tokio::test]
async fn whitespace_only_is_unset() {
    let loaf = load(jam(from_env()).with_env("PARTON_AUTHZ_FILE", "  ")).await;
    assert_eq!(roles(&loaf), 1);
    let other = TempFile::new("blank", OTHER);
    let loaf =
        load(jam(from_env()).with_envs([("PARTON_AUTHZ_FILE", " "), ("AUTHZ_FILE", other.path())]))
            .await;
    assert_eq!(roles(&loaf), 2);
}

#[test]
fn an_app_reads_the_file_before_the_jam() {
    use sandwich::config::Env;
    let mut env = Env::isolated();
    let file = parton_authz::AuthzFile::from_env_or(&env, BUILTIN).unwrap();
    assert_eq!(file.spec().roles.len(), 1);

    let other = TempFile::new("app", OTHER);
    env.set("AUTHZ_FILE", other.path());
    let file = parton_authz::AuthzFile::from_env_or(&env, BUILTIN).unwrap();
    assert_eq!(file.spec().roles.len(), 2);

    env.set("PARTON_AUTHZ_FILE", "/nonexistent/authz.yaml");
    let err = parton_authz::AuthzFile::from_env_or(&env, BUILTIN)
        .unwrap_err()
        .to_string();
    assert!(err.contains("PARTON_AUTHZ_FILE"), "{err}");
    assert!(parton_authz::AuthzFile::from_env_or(&Env::isolated(), "roles: [").is_err());
}

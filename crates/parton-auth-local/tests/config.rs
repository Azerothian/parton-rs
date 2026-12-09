//! `AuthLocalSlice`'s config section (`AuthLocalConfig`), read through the
//! jam: default, `PARTON_RESET_URL` and its old alias `RESET_URL`, the
//! builder beating the environment, `new()` never reading it, a bad URL (a
//! load failure that never prints the value), whitespace as unset, and the
//! production check on a reset page that is not https. Load only.

use parton_auth_local::{AuthLocalConfig, AuthLocalSlice};
use parton_axum::{AxumSlice, MemoryStore};
use parton_data::DataSlice;
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use sandwich::{testing, Jam, Loaf};

fn jam(local: AuthLocalSlice) -> Jam {
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).sqlx_logging(false);
    Jam::new("auth-local-config")
        .isolated_env()
        .slice(SeaOrmSlice::new(opts))
        .slice(DataSlice::new())
        .slice(AxumSlice::bind("127.0.0.1:0").sessions(MemoryStore::default()))
        .slice(local)
}

async fn load(jam: Jam) -> Loaf {
    let (loaf, report) = jam.load().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf
}

fn page(loaf: &Loaf) -> Option<String> {
    loaf.get::<AuthLocalSlice>()
        .unwrap()
        .reset_page()
        .map(str::to_string)
}

const PAGE: &str = "https://app.example.com/reset-password";

#[tokio::test]
async fn off_by_default() {
    let loaf = load(jam(AuthLocalSlice::from_env())).await;
    assert_eq!(
        *loaf.section::<AuthLocalConfig>().unwrap(),
        AuthLocalConfig::default()
    );
    assert_eq!(page(&loaf), None);
}

#[tokio::test]
async fn the_canonical_name_the_alias_and_the_canonical_name_winning() {
    let loaf = load(jam(AuthLocalSlice::from_env()).with_env("PARTON_RESET_URL", PAGE)).await;
    assert_eq!(page(&loaf).as_deref(), Some(PAGE));

    let loaf = load(jam(AuthLocalSlice::from_env()).with_env("RESET_URL", PAGE)).await;
    assert_eq!(page(&loaf).as_deref(), Some(PAGE));
    let sections = loaf.sections();
    let f = sections
        .iter()
        .flat_map(|s| &s.fields)
        .find(|f| f.info.variable == "PARTON_RESET_URL")
        .unwrap();
    assert_eq!(f.alias_in_use(), Some("RESET_URL"));

    let loaf = load(jam(AuthLocalSlice::from_env()).with_envs([
        ("RESET_URL", "https://old.example.com/reset"),
        ("PARTON_RESET_URL", PAGE),
    ]))
    .await;
    assert_eq!(page(&loaf).as_deref(), Some(PAGE));
}

#[tokio::test]
async fn the_builder_beats_the_environment_and_new_never_reads_it() {
    let built = AuthLocalSlice::from_env().reset_url("https://code.example.com/reset");
    let loaf = load(jam(built).with_env("PARTON_RESET_URL", PAGE)).await;
    assert_eq!(
        page(&loaf).as_deref(),
        Some("https://code.example.com/reset")
    );

    let loaf = load(jam(AuthLocalSlice::new()).with_env("RESET_URL", PAGE)).await;
    assert_eq!(page(&loaf), None);
}

#[tokio::test]
async fn a_bad_url_fails_from_env_at_load_with_credentials_redacted() {
    for (var, value) in [
        ("PARTON_RESET_URL", "ann:s3cret@app.example.com/reset"),
        ("RESET_URL", "/reset"),
    ] {
        let failures =
            testing::load_fails(jam(AuthLocalSlice::from_env()).with_env(var, value)).await;
        assert_eq!(failures.len(), 1, "{var}");
        assert_eq!(failures[0].slice, "auth-local");
        let msg = failures[0].error.to_string();
        assert!(msg.contains(var), "{var}: {msg}");
        assert!(!msg.contains("s3cret"), "{msg}");
    }
}

#[tokio::test]
async fn new_loads_whatever_the_environment_holds() {
    // `new()` never reads or validates the section
    let loaf = load(jam(AuthLocalSlice::new()).with_env("RESET_URL", "/reset")).await;
    assert_eq!(page(&loaf), None);
}

#[tokio::test]
async fn reports_redact_credentials_in_the_reset_url() {
    let loaf = load(jam(AuthLocalSlice::from_env()).with_env(
        "PARTON_RESET_URL",
        "https://ann:s3cret@app.example.com/reset",
    ))
    .await;
    let c = loaf.section::<AuthLocalConfig>().unwrap();
    let shown: Vec<_> = sandwich::config::FromEnv::field_values(&*c);
    assert_eq!(shown[0].text(), Some("https://***@app.example.com/reset"));
}

#[tokio::test]
async fn whitespace_only_is_unset() {
    let loaf = load(jam(AuthLocalSlice::from_env()).with_env("PARTON_RESET_URL", "  ")).await;
    assert_eq!(page(&loaf), None);
    let loaf = load(
        jam(AuthLocalSlice::from_env()).with_envs([("PARTON_RESET_URL", " "), ("RESET_URL", PAGE)]),
    )
    .await;
    assert_eq!(page(&loaf).as_deref(), Some(PAGE));
}

#[tokio::test]
async fn a_plain_http_reset_page_is_refused_in_production() {
    // PARTON_ENV unset: production
    let loaf = load(
        jam(AuthLocalSlice::from_env()).with_env("PARTON_RESET_URL", "http://app.example.com/r"),
    )
    .await;
    let report = parton_config::report(&loaf).await.unwrap();
    let p = report.refusals().next().expect("refused");
    assert_eq!(
        (p.slice.as_str(), p.setting.as_str()),
        ("auth-local", "PARTON_RESET_URL")
    );
    assert!(parton_config::enforce(&loaf).await.is_err());

    // configured in code: the same check
    let loaf = load(jam(
        AuthLocalSlice::new().reset_url("http://app.example.com/r")
    ))
    .await;
    assert!(parton_config::report(&loaf).await.unwrap().is_refused());
}

#[tokio::test]
async fn a_plain_http_reset_page_is_only_a_warning_outside_production() {
    let loaf = load(
        jam(AuthLocalSlice::new().reset_url("http://app.example.com/r"))
            .with_env("PARTON_ENV", "local"),
    )
    .await;
    let report = parton_config::report(&loaf).await.unwrap();
    assert!(!report.is_refused(), "{report}");
    assert_eq!(report.warnings().count(), 1, "{report}");
    parton_config::enforce(&loaf).await.unwrap();
}

#[tokio::test]
async fn https_or_this_machine_passes() {
    for url in [
        PAGE,
        "http://localhost:5173/reset",
        "http://127.0.0.1:3000/reset",
    ] {
        let loaf = load(jam(AuthLocalSlice::new().reset_url(url))).await;
        let report = parton_config::report(&loaf).await.unwrap();
        assert!(report.problems.is_empty(), "{url}: {report}");
    }
}

//! `OAuthSlice`'s config section (`OidcConfig`) and `OAuthSlice::from_env`,
//! read through the jam: defaults, the `PARTON_OIDC_*` names and their
//! `OIDC_*` aliases, the builder beating the environment, bad and missing
//! values failing the load, whitespace as unset, the client secret never
//! printed, and the production checks (`parton_config`): refused in
//! production, only warnings elsewhere. Nothing here reaches a provider (the
//! slices are loaded, not started).

use std::sync::Arc;

use parton_axum::{AxumSlice, MemoryStore};
use parton_axum_oauth::{OAuthSlice, OidcConfig};
use sandwich::{Jam, LoadReport, Loaf};

fn jam() -> Jam {
    Jam::new("t").isolated_env()
}

async fn load(jam: Jam, env: &str, oauth: OAuthSlice) -> (Loaf, LoadReport) {
    jam.with_env("PARTON_ENV", env)
        .slice(AxumSlice::bind("127.0.0.1:0").sessions(MemoryStore::default()))
        .slice(oauth)
        .load()
        .await
        .unwrap()
}

/// Loaded without failures (in `testing`): the slice.
async fn loaded(jam: Jam, oauth: OAuthSlice) -> (Loaf, Arc<OAuthSlice>) {
    let (loaf, report) = load(jam, "testing", oauth).await;
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let s = loaf.get::<OAuthSlice>().unwrap();
    (loaf, s)
}

const ALL: [(&str, &str); 4] = [
    ("PARTON_OIDC_ISSUER", "https://auth.example/realms/main"),
    ("PARTON_OIDC_CLIENT_ID", "parton"),
    ("PARTON_OIDC_CLIENT_SECRET", "hunter2"),
    (
        "PARTON_OIDC_REDIRECT",
        "https://app.example/auth.api/callback",
    ),
];

#[tokio::test]
async fn defaults_without_variables() {
    let (loaf, s) = loaded(jam(), OAuthSlice::new("https://auth.example", "app")).await;
    assert_eq!(
        *loaf.section::<OidcConfig>().unwrap(),
        OidcConfig::default()
    );
    assert_eq!(s.client_id(), "app");
    assert!(!s.login_enabled());
}

#[tokio::test]
async fn from_env_reads_the_parton_names() {
    let (loaf, s) = loaded(jam().with_envs(ALL), OAuthSlice::from_env()).await;
    let c = loaf.section::<OidcConfig>().unwrap();
    assert_eq!(
        c.issuer.as_deref(),
        Some("https://auth.example/realms/main")
    );
    assert_eq!(c.client_id.as_deref(), Some("parton"));
    assert_eq!(
        c.client_secret.as_ref().map(|s| s.expose().as_str()),
        Some("hunter2")
    );
    assert_eq!(
        c.redirect.as_ref().map(|u| u.as_str()),
        Some("https://app.example/auth.api/callback")
    );
    assert_eq!(s.client_id(), "parton");
    assert!(s.login_enabled(), "PARTON_OIDC_REDIRECT enables the login");
}

#[tokio::test]
async fn the_old_names_are_aliases_and_the_parton_names_win() {
    let (_, s) = loaded(
        jam().with_envs([
            ("OIDC_ISSUER", "https://auth.example"),
            ("OIDC_CLIENT_ID", "old"),
            ("OIDC_REDIRECT", "https://app.example/cb"),
        ]),
        OAuthSlice::from_env(),
    )
    .await;
    assert_eq!(s.client_id(), "old");
    assert!(s.login_enabled());

    let (_, s) = loaded(
        jam().with_envs([
            ("OIDC_ISSUER", "https://auth.example"),
            ("OIDC_CLIENT_ID", "old"),
            ("PARTON_OIDC_CLIENT_ID", "new"),
        ]),
        OAuthSlice::from_env(),
    )
    .await;
    assert_eq!(s.client_id(), "new");
    assert!(!s.login_enabled());
}

#[tokio::test]
async fn the_builder_beats_the_environment() {
    // new(..) takes nothing from the environment
    let (_, s) = loaded(
        jam().with_envs(ALL),
        OAuthSlice::new("https://other.example", "app"),
    )
    .await;
    assert_eq!(s.client_id(), "app");
    assert!(
        !s.login_enabled(),
        "only from_env reads PARTON_OIDC_REDIRECT"
    );

    // from_env with login(..) and client_secret(..): the builder's
    let oauth = OAuthSlice::from_env()
        .client_secret("from-code")
        .login("http://localhost:3000/auth/cb")
        .unwrap();
    let (loaf, report) = load(
        jam().with_envs([
            ("PARTON_OIDC_ISSUER", "https://auth.example"),
            ("PARTON_OIDC_CLIENT_ID", "parton"),
            ("PARTON_OIDC_REDIRECT", "http://app.example/cb"),
        ]),
        "production",
        oauth,
    )
    .await;
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let r = parton_config::report(&loaf).await.unwrap();
    // the env's plain-http redirect was not used, and the builder's secret was
    assert!(r.problems.is_empty(), "{r}");
}

#[tokio::test]
async fn from_env_without_an_issuer_or_client_id_fails_the_load() {
    for (vars, missing) in [
        (
            vec![("PARTON_OIDC_CLIENT_ID", "parton")],
            "PARTON_OIDC_ISSUER",
        ),
        (
            vec![("OIDC_ISSUER", "https://auth.example")],
            "PARTON_OIDC_CLIENT_ID",
        ),
    ] {
        let (loaf, report) = load(jam().with_envs(vars), "testing", OAuthSlice::from_env()).await;
        let failure = report
            .failures
            .iter()
            .find(|f| f.slice == "axum-oauth")
            .expect("the slice fails its load");
        assert!(
            failure.error.to_string().contains(missing),
            "{}",
            failure.error
        );
        assert!(loaf.get::<OAuthSlice>().is_none());
    }
}

#[tokio::test]
async fn bad_values_fail_the_load_naming_the_variable() {
    for (k, v) in [
        ("PARTON_OIDC_ISSUER", "auth.example"),
        ("OIDC_ISSUER", "ftp://auth.example"),
        ("PARTON_OIDC_REDIRECT", "/auth/callback"),
        ("OIDC_REDIRECT", "javascript:alert(1)"),
    ] {
        // the issuer and client id are required; the issuer comes from the
        // case when it is the one tested
        let mut jam = jam().with_env("PARTON_OIDC_CLIENT_ID", "parton");
        if !k.ends_with("ISSUER") {
            jam = jam.with_env("PARTON_OIDC_ISSUER", "https://auth.example");
        }
        let (_, report) = load(jam.with_env(k, v), "testing", OAuthSlice::from_env()).await;
        let failure = report
            .failures
            .iter()
            .find(|f| f.slice == "axum-oauth")
            .unwrap_or_else(|| panic!("{k}={v}: the slice fails its load"));
        assert!(failure.error.to_string().contains(k), "{}", failure.error);
    }
}

/// `new(..)` and `with_resolver(..)` read nothing from the environment: an
/// `OIDC_*` value set for another tool, even a malformed one, is ignored.
#[tokio::test]
async fn new_never_reads_the_environment() {
    let (_, s) = loaded(
        jam().with_envs([
            ("OIDC_ISSUER", "not a url"),
            ("PARTON_OIDC_REDIRECT", "/nope"),
            ("OIDC_CLIENT_ID", "other"),
        ]),
        OAuthSlice::new("https://auth.example", "app"),
    )
    .await;
    assert_eq!(s.client_id(), "app");
    assert!(!s.login_enabled());
}

/// A canonical name set to only whitespace is unset: the alias is read.
#[tokio::test]
async fn whitespace_in_the_parton_name_falls_through_to_the_alias() {
    let (_, s) = loaded(
        jam().with_envs([
            ("PARTON_OIDC_ISSUER", " "),
            ("OIDC_ISSUER", "https://auth.example"),
            ("PARTON_OIDC_CLIENT_ID", "\t"),
            ("OIDC_CLIENT_ID", "old"),
        ]),
        OAuthSlice::from_env(),
    )
    .await;
    assert_eq!(s.client_id(), "old");
}

#[tokio::test]
async fn whitespace_is_unset() {
    let (loaf, _) = loaded(
        jam().with_envs([
            ("PARTON_OIDC_ISSUER", "  "),
            ("PARTON_OIDC_CLIENT_ID", "\t"),
            ("PARTON_OIDC_CLIENT_SECRET", " "),
            ("PARTON_OIDC_REDIRECT", "\n"),
        ]),
        OAuthSlice::new("https://auth.example", "app"),
    )
    .await;
    assert_eq!(
        *loaf.section::<OidcConfig>().unwrap(),
        OidcConfig::default()
    );
}

#[tokio::test]
async fn the_client_secret_is_never_printed() {
    let (loaf, _) = loaded(jam().with_envs(ALL), OAuthSlice::from_env()).await;
    let c = loaf.section::<OidcConfig>().unwrap();
    assert!(!format!("{c:?}").contains("hunter2"));
    let r = parton_config::report(&loaf).await.unwrap();
    assert!(!r.to_string().contains("hunter2"));
}

/// What the config checks say about `oauth` in `env`.
async fn checks(vars: &[(&str, &str)], env: &str, oauth: OAuthSlice) -> parton_config::Report {
    let (loaf, report) = load(jam().with_envs(vars.iter().copied()), env, oauth).await;
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    parton_config::report(&loaf).await.unwrap()
}

#[tokio::test]
async fn a_plain_http_redirect_off_this_machine_is_refused_in_production() {
    let vars = [
        ("PARTON_OIDC_ISSUER", "https://auth.example"),
        ("PARTON_OIDC_CLIENT_ID", "parton"),
        ("PARTON_OIDC_CLIENT_SECRET", "s"),
        ("PARTON_OIDC_REDIRECT", "http://app.example/cb"),
    ];
    let r = checks(&vars, "production", OAuthSlice::from_env()).await;
    assert!(
        r.refusals().any(|p| p.setting == "PARTON_OIDC_REDIRECT"),
        "{r}"
    );
    let r = checks(&vars, "local", OAuthSlice::from_env()).await;
    assert!(!r.is_refused(), "{r}");
    assert!(
        r.warnings().any(|p| p.setting == "PARTON_OIDC_REDIRECT"),
        "{r}"
    );

    // from the builder, named by its method
    let oauth = OAuthSlice::new("https://auth.example", "app")
        .client_secret("s")
        .login("http://app.example/cb")
        .unwrap();
    let r = checks(&[], "production", oauth).await;
    assert!(
        r.refusals().any(|p| p.setting == "OAuthSlice::login"),
        "{r}"
    );

    // on this machine, plain http is fine
    let oauth = OAuthSlice::new("https://auth.example", "app")
        .client_secret("s")
        .login("http://localhost:3000/cb")
        .unwrap();
    let r = checks(&[], "production", oauth).await;
    assert!(r.problems.is_empty(), "{r}");
}

#[tokio::test]
async fn a_plain_http_issuer_off_this_machine_is_refused_in_production() {
    let vars = [
        ("OIDC_ISSUER", "http://auth.example/realms/main"),
        ("OIDC_CLIENT_ID", "parton"),
    ];
    let r = checks(&vars, "production", OAuthSlice::from_env()).await;
    assert!(
        r.refusals().any(|p| p.setting == "PARTON_OIDC_ISSUER"),
        "{r}"
    );
    let r = checks(&vars, "local", OAuthSlice::from_env()).await;
    assert!(!r.is_refused(), "{r}");

    let r = checks(&[], "production", OAuthSlice::new("http://10.1.2.3", "app")).await;
    assert!(r.refusals().any(|p| p.setting == "OAuthSlice::new"), "{r}");
    let r = checks(
        &[],
        "production",
        OAuthSlice::new("http://127.0.0.1:8080", "app"),
    )
    .await;
    assert!(r.problems.is_empty(), "{r}");
}

#[tokio::test]
async fn a_login_without_a_client_secret_is_only_a_warning() {
    let vars = [
        ("PARTON_OIDC_ISSUER", "https://auth.example"),
        ("PARTON_OIDC_CLIENT_ID", "parton"),
        ("PARTON_OIDC_REDIRECT", "https://app.example/cb"),
    ];
    let r = checks(&vars, "production", OAuthSlice::from_env()).await;
    assert!(!r.is_refused(), "{r}");
    assert!(
        r.warnings()
            .any(|p| p.setting == "PARTON_OIDC_CLIENT_SECRET"),
        "{r}"
    );
    // bearer tokens only (no login): nothing to say
    let r = checks(&vars[..2], "production", OAuthSlice::from_env()).await;
    assert!(r.problems.is_empty(), "{r}");
}

/// The config report: every field, the client secret as `***`; and
/// `is_configured` follows the issuer.
#[tokio::test]
async fn the_report_masks_the_client_secret() {
    use sandwich::config::FromEnv;
    let (loaf, _) = loaded(jam().with_envs(ALL), OAuthSlice::from_env()).await;
    let c = loaf.section::<OidcConfig>().unwrap();
    assert!(c.is_configured());
    let values = c.field_values();
    assert_eq!(values.len(), OidcConfig::fields().len());
    assert_eq!(values[2].text(), Some("***"));
    assert!(!format!("{values:?}").contains("hunter2"));
    assert!(!OidcConfig::default().is_configured());
}

/// The jam's config report (`loaf.sections()`): the client secret is `***`,
/// has no printable default, and its text never appears.
#[tokio::test]
async fn the_jams_report_never_shows_the_client_secret() {
    let (loaf, _) = loaded(jam().with_envs(ALL), OAuthSlice::from_env()).await;
    let sections = loaf.sections();
    let oidc = sections
        .iter()
        .find(|s| s.name == OidcConfig::NAME)
        .expect("the OIDC section is in the report");
    let secret = oidc
        .fields
        .iter()
        .find(|f| f.info.variable == "PARTON_OIDC_CLIENT_SECRET")
        .unwrap();
    assert!(secret.info.secret);
    assert_eq!(secret.value.as_deref(), Some("***"));
    assert!(secret.info.default.is_none_or(|d| d == "***"));
    assert!(!format!("{sections:?}").contains("hunter2"));
    let issuer = oidc
        .fields
        .iter()
        .find(|f| f.info.variable == "PARTON_OIDC_ISSUER")
        .unwrap();
    assert_eq!(
        issuer.value.as_deref(),
        Some("https://auth.example/realms/main")
    );
}

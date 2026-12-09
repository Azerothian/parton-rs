//! `CorsSlice`'s config section (`CorsConfig`), read through the jam:
//! defaults, `PARTON_CORS_ORIGINS` and its `CORS_ORIGINS` alias,
//! `PARTON_CORS_CREDENTIALS`, the builder beating the environment, bad
//! values failing the load, whitespace as unset, and the production check
//! (credentials with a wildcard): refused in production, a warning
//! elsewhere, however the origins and credentials were set.

use parton_axum::AxumSlice;
use parton_cors::{CorsConfig, CorsOptions, CorsSlice};
use sandwich::{testing, Jam, LoadError, Loaf};

fn jam() -> Jam {
    Jam::new("t").isolated_env()
}

/// The options `LOAD` settled on (in `testing`).
async fn settled(jam: Jam, cors: CorsSlice) -> (Loaf, CorsOptions) {
    let (loaf, report) = jam
        .with_env("PARTON_ENV", "testing")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(cors)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let options = loaf.get::<CorsSlice>().unwrap().settled_options();
    (loaf, options)
}

#[tokio::test]
async fn defaults_without_variables() {
    let (loaf, o) = settled(jam(), CorsSlice::from_env()).await;
    assert_eq!(
        *loaf.section::<CorsConfig>().unwrap(),
        CorsConfig::default()
    );
    assert_eq!(o, CorsOptions::default());
}

#[tokio::test]
async fn the_parton_names_are_read() {
    let (_, o) = settled(
        jam().with_envs([
            (
                "PARTON_CORS_ORIGINS",
                "https://a.example, https://b.example,",
            ),
            ("PARTON_CORS_CREDENTIALS", "true"),
        ]),
        CorsSlice::from_env(),
    )
    .await;
    assert_eq!(o.origins, ["https://a.example", "https://b.example"]);
    assert!(o.credentials);
}

#[tokio::test]
async fn the_old_name_is_an_alias_and_the_parton_name_wins() {
    let (_, o) = settled(
        jam().with_env("CORS_ORIGINS", "https://old.example"),
        CorsSlice::from_env(),
    )
    .await;
    assert_eq!(o.origins, ["https://old.example"]);
    let (_, o) = settled(
        jam().with_envs([
            ("CORS_ORIGINS", "https://old.example"),
            ("PARTON_CORS_ORIGINS", "https://new.example"),
        ]),
        CorsSlice::from_env(),
    )
    .await;
    assert_eq!(o.origins, ["https://new.example"]);
}

#[tokio::test]
async fn the_builder_beats_the_environment() {
    let vars = [
        ("PARTON_CORS_ORIGINS", "https://env.example"),
        ("PARTON_CORS_CREDENTIALS", "true"),
    ];
    // the builder's origins replace the list; its credentials win
    let (_, o) = settled(
        jam().with_envs(vars),
        CorsSlice::from_env()
            .origin("https://code.example")
            .credentials(false),
    )
    .await;
    assert_eq!(o.origins, ["https://code.example"]);
    assert!(!o.credentials);
    // with_options reads nothing
    let (_, o) = settled(
        jam().with_envs(vars),
        CorsSlice::with_options(CorsOptions::default()),
    )
    .await;
    assert_eq!(o, CorsOptions::default());
}

#[tokio::test]
async fn whitespace_is_unset() {
    let (loaf, _) = settled(
        jam().with_envs([
            ("PARTON_CORS_ORIGINS", "  "),
            ("PARTON_CORS_CREDENTIALS", " "),
        ]),
        CorsSlice::from_env(),
    )
    .await;
    assert_eq!(
        *loaf.section::<CorsConfig>().unwrap(),
        CorsConfig::default()
    );
}

#[tokio::test]
async fn bad_values_fail_the_load_naming_the_variable() {
    for (k, v) in [("PARTON_CORS_CREDENTIALS", "maybe")] {
        let (_, report) = jam()
            .with_env(k, v)
            .slice(AxumSlice::bind("127.0.0.1:0"))
            .slice(CorsSlice::from_env())
            .load()
            .await
            .unwrap();
        let failure = report
            .failures
            .iter()
            .find(|f| f.slice == "cors")
            .expect("the slice fails its load");
        assert!(
            matches!(
                failure.error,
                LoadError::Section { .. } | LoadError::LoadHandler(sandwich::Error::Section(_))
            ),
            "{:?}",
            failure.error
        );
        assert!(failure.error.to_string().contains(k), "{}", failure.error);
    }
}

/// The variables reach the layer: an origin from `PARTON_CORS_ORIGINS` is
/// allowed on a real server.
#[tokio::test(flavor = "multi_thread")]
async fn origins_from_the_environment_are_served() {
    let jam = jam()
        .with_env("CORS_ORIGINS", "https://app.example")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(CorsSlice::from_env());
    testing::run(jam, |loaf: Loaf| async move {
        let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
        let res = reqwest::Client::new()
            .request(reqwest::Method::OPTIONS, format!("http://{addr}/"))
            .header("origin", "https://app.example")
            .header("access-control-request-method", "GET")
            .send()
            .await
            .unwrap();
        assert_eq!(
            res.headers()
                .get("access-control-allow-origin")
                .map(|v| v.to_str().unwrap()),
            Some("https://app.example")
        );
    })
    .await;
}

/// (environment, builder, the setting a refusal names)
type Case = (Vec<(&'static str, &'static str)>, CorsSlice, &'static str);

/// What the config checks say about `cors` in `env`.
async fn checks(jam: Jam, env: &str, cors: CorsSlice) -> parton_config::Report {
    let (loaf, report) = jam
        .with_env("PARTON_ENV", env)
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(cors)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    parton_config::report(&loaf).await.unwrap()
}

#[tokio::test]
async fn credentials_with_a_wildcard_are_refused_in_production_however_set() {
    // (environment, builder, the setting named)
    let cases: [Case; 4] = [
        (
            vec![("CORS_ORIGINS", "*"), ("PARTON_CORS_CREDENTIALS", "yes")],
            CorsSlice::from_env(),
            "CORS_ORIGINS",
        ),
        (
            vec![("PARTON_CORS_ORIGINS", "*")],
            CorsSlice::from_env().credentials(true),
            "PARTON_CORS_ORIGINS",
        ),
        (
            vec![("PARTON_CORS_CREDENTIALS", "true")],
            CorsSlice::from_env().origin("*"),
            "CorsSlice::origin",
        ),
        (
            vec![
                ("PARTON_CORS_ORIGINS", "https://a.example"),
                ("PARTON_CORS_CREDENTIALS", "1"),
            ],
            CorsSlice::from_env().headers(["*"]),
            "PARTON_CORS_CREDENTIALS",
        ),
    ];
    for (vars, cors, setting) in cases {
        let r = checks(jam().with_envs(vars), "production", cors).await;
        assert!(r.refusals().any(|p| p.setting == setting), "{setting}: {r}");
    }
    let r = checks(
        jam().with_envs([("CORS_ORIGINS", "*"), ("PARTON_CORS_CREDENTIALS", "true")]),
        "local",
        CorsSlice::from_env(),
    )
    .await;
    assert!(!r.is_refused(), "{r}");
    assert!(r.warnings().any(|p| p.setting == "CORS_ORIGINS"), "{r}");

    // a wildcard without credentials, or credentials with exact origins: fine
    for vars in [
        vec![("PARTON_CORS_ORIGINS", "*")],
        vec![
            ("PARTON_CORS_ORIGINS", "https://a.example"),
            ("PARTON_CORS_CREDENTIALS", "true"),
        ],
    ] {
        let r = checks(jam().with_envs(vars), "production", CorsSlice::from_env()).await;
        assert!(r.problems.is_empty(), "{r}");
    }
}

/// In production the start fails at the check, before any slice connects;
/// elsewhere the layer still refuses it when it is built.
#[tokio::test(flavor = "multi_thread")]
async fn credentials_with_a_wildcard_from_the_environment_fail_start() {
    for env in ["production", "local"] {
        let jam = jam()
            .with_envs([
                ("PARTON_ENV", env),
                ("CORS_ORIGINS", "*"),
                ("PARTON_CORS_CREDENTIALS", "true"),
            ])
            .slice(AxumSlice::bind("127.0.0.1:0"))
            .slice(CorsSlice::from_env());
        let e = testing::start_fails(jam).await;
        assert!(e.to_string().contains("wildcard"), "{env}: {e}");
    }
}

/// A canonical name set to only whitespace is unset: the alias is read.
#[tokio::test]
async fn whitespace_in_the_parton_name_falls_through_to_the_alias() {
    let (_, o) = settled(
        jam().with_envs([
            ("PARTON_CORS_ORIGINS", "  "),
            ("CORS_ORIGINS", "https://old.example"),
        ]),
        CorsSlice::from_env(),
    )
    .await;
    assert_eq!(o.origins, ["https://old.example"]);
}

/// The config report: one value per field.
#[tokio::test]
async fn the_report_lists_every_field() {
    use sandwich::config::FromEnv;
    let (loaf, _) = settled(
        jam().with_env("CORS_ORIGINS", "https://a.example"),
        CorsSlice::from_env(),
    )
    .await;
    let c = loaf.section::<CorsConfig>().unwrap();
    let shown: Vec<Option<String>> = c
        .field_values()
        .iter()
        .map(|v| v.text().map(str::to_string))
        .collect();
    assert_eq!(
        shown,
        [Some("https://a.example".into()), Some("false".into())]
    );
}

/// The jam's config report (`loaf.sections()`) shows the CORS values.
#[tokio::test]
async fn the_jams_report_shows_the_values() {
    let (loaf, _) = settled(
        jam().with_env("CORS_ORIGINS", "https://a.example"),
        CorsSlice::from_env(),
    )
    .await;
    let sections = loaf.sections();
    let cors = sections
        .iter()
        .find(|s| s.name == CorsConfig::NAME)
        .unwrap();
    let values: Vec<_> = cors.fields.iter().map(|f| f.value.as_deref()).collect();
    assert_eq!(values, [Some("https://a.example"), Some("false")]);
}

/// `new()` and `with_options` read nothing from the environment: a
/// `CORS_ORIGINS` set for another reason allows nothing, on a real server.
#[tokio::test(flavor = "multi_thread")]
async fn new_never_reads_the_environment() {
    let vars = [
        ("CORS_ORIGINS", "https://evil.example"),
        ("PARTON_CORS_CREDENTIALS", "not-a-bool"),
    ];
    let (_, o) = settled(jam().with_envs(vars), CorsSlice::new()).await;
    assert_eq!(o, CorsOptions::default());

    let jam = jam()
        .with_envs(vars)
        .with_env("PARTON_ENV", "testing")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .slice(CorsSlice::new());
    testing::run(jam, |loaf: Loaf| async move {
        let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
        let res = reqwest::Client::new()
            .request(reqwest::Method::OPTIONS, format!("http://{addr}/"))
            .header("origin", "https://evil.example")
            .header("access-control-request-method", "GET")
            .send()
            .await
            .unwrap();
        assert!(!res
            .headers()
            .keys()
            .any(|k| k.as_str().starts_with("access-control-")));
    })
    .await;
}

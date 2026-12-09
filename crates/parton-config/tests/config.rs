//! `AppConfig` and the startup checks, through sandwich's `testing` harness
//! and `Jam::with_env` (never the process environment): production by
//! default, bad values at load, whitespace as unset, slice checks refusing
//! the start in production (before any slice's `INITIALIZE`) and only
//! warning elsewhere, problems from several slices reported together, the
//! built-in checks through an app's `enforce` with no contributing slice,
//! and secrets never printed.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use parton_config::{AppConfig, Environment, Problem, Severity};
use sandwich::{events, slice, testing, Error, Jam, LoadError, Loaf};

const SECRET: &str = "s3cr3t-signing-key-value-of-32-bytes-or-more";

/// A slice contributing one check that refuses `setting` and warns about
/// another, and recording whether its own `INITIALIZE` ran.
macro_rules! contributor {
    ($ty:ident, $name:literal, $setting:literal) => {
        #[derive(Default)]
        struct $ty {
            initialized: Arc<AtomicBool>,
        }

        #[slice(name = $name, sections(AppConfig))]
        impl $ty {
            #[on(events::LOAD)]
            async fn load(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
                parton_config::check(&loaf, $name, |c| {
                    c.refuse($setting, "is unsafe");
                    c.warn("PARTON_URL", format!("checked in {}", c.environment()));
                })
            }

            #[on(events::INITIALIZE)]
            async fn initialize(self: Arc<Self>) -> Result<(), Error> {
                self.initialized.store(true, Ordering::SeqCst);
                Ok(())
            }
        }
    };
}

contributor!(Axum, "axum", "PARTON_AXUM_THING");
contributor!(Email, "email", "PARTON_SMTP_THING");

/// A slice with no checks.
struct Plain;

#[slice(name = "plain")]
impl Plain {}

/// A slice whose check panics.
struct Panics;

#[slice(name = "panics")]
impl Panics {
    #[on(events::LOAD)]
    async fn load(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        parton_config::check(&loaf, "panics", |_c| panic!("boom"))
    }
}

fn jam() -> Jam {
    Jam::new("t").isolated_env()
}

#[tokio::test]
async fn production_by_default() {
    let loaf = testing::load(jam().slice(Plain)).await;
    let app = AppConfig::of(&loaf).unwrap();
    assert_eq!(*app, AppConfig::default());
    assert_eq!(app.env, Environment::Production);
    assert!(app.env.is_production());
    assert!(!app.debug_enabled());
}

#[tokio::test]
async fn variables_are_read_through_the_jam() {
    let loaf = testing::load(jam().slice(Plain).with_envs([
        ("PARTON_ENV", " Staging "),
        ("PARTON_DEBUG", "yes"),
        ("PARTON_URL", "https://app.example"),
        ("PARTON_SIGNING_KEY", SECRET),
    ]))
    .await;
    let app = AppConfig::of(&loaf).unwrap();
    assert_eq!(app.env, Environment::Staging);
    assert!(app.debug && app.debug_enabled());
    assert_eq!(app.url.as_deref(), Some("https://app.example"));
    assert_eq!(app.signing_key.as_ref().unwrap().expose(), SECRET);
    for e in Environment::ALL {
        let loaf = testing::load(jam().slice(Plain).with_env("PARTON_ENV", e.as_str())).await;
        assert_eq!(AppConfig::of(&loaf).unwrap().env, e);
    }
}

#[tokio::test]
async fn whitespace_is_unset() {
    let loaf = testing::load(jam().slice(Plain).with_envs([
        ("PARTON_ENV", "   "),
        ("PARTON_DEBUG", " "),
        ("PARTON_URL", "\t"),
        ("PARTON_SIGNING_KEY", "  "),
    ]))
    .await;
    assert_eq!(*AppConfig::of(&loaf).unwrap(), AppConfig::default());
}

#[tokio::test]
async fn a_bad_value_fails_load() {
    // a slice declaring the section, and one only contributing a check:
    // both fail at load, naming the variable
    for (var, value) in [
        ("PARTON_ENV", "prod"),
        ("PARTON_DEBUG", "maybe"),
        ("PARTON_URL", "app.example"),
    ] {
        let failures = testing::load_fails(jam().slice(Axum::default()).with_env(var, value)).await;
        assert_eq!(failures.len(), 1, "{failures:?}");
        assert!(
            matches!(&failures[0].error, LoadError::Section { error: e, .. } if e.variable.as_deref() == Some(var)),
            "{var}: {:?}",
            failures[0].error
        );
    }
    // the app reading it itself gets the error too
    let loaf = testing::load(jam().slice(Plain).with_env("PARTON_ENV", "prod")).await;
    let err = parton_config::enforce(&loaf).await.unwrap_err();
    assert!(err.to_string().contains("PARTON_ENV"), "{err}");
}

#[tokio::test]
async fn production_refuses_before_any_slice_initializes() {
    // a jam of only contributing slices: no crumb allowed, nothing wired
    let axum = Axum::default();
    let email = Email::default();
    let (a, e) = (axum.initialized.clone(), email.initialized.clone());
    let err = testing::start_fails(
        jam()
            .slice(axum)
            .slice(email)
            .with_envs([("PARTON_DEBUG", "1"), ("PARTON_SIGNING_KEY", "short")]),
    )
    .await;
    assert!(!a.load(Ordering::SeqCst), "axum's INITIALIZE ran");
    assert!(!e.load(Ordering::SeqCst), "email's INITIALIZE ran");
    // every problem from every slice, together
    let msg = err.to_string();
    for want in [
        "production refuses to start: 4 unsafe setting(s)",
        "refuse: [axum] PARTON_AXUM_THING: is unsafe",
        "refuse: [email] PARTON_SMTP_THING: is unsafe",
        "refuse: [parton-config] PARTON_DEBUG",
        "refuse: [parton-config] PARTON_SIGNING_KEY: is shorter than 32 bytes",
        "warn: [axum] PARTON_URL: checked in production",
        "warn: [email] PARTON_URL",
    ] {
        assert!(msg.contains(want), "missing {want:?} in:\n{msg}");
    }
}

#[tokio::test]
async fn a_single_contributing_slice_refuses_alone() {
    let axum = Axum::default();
    let ran = axum.initialized.clone();
    let err = testing::start_fails(jam().slice(axum)).await;
    assert!(!ran.load(Ordering::SeqCst));
    assert!(err.to_string().contains("PARTON_AXUM_THING"), "{err}");
}

#[tokio::test]
async fn elsewhere_a_refusal_is_only_a_warning() {
    for env in ["local", "staging", "testing"] {
        let axum = Axum::default();
        let email = Email::default();
        let (a, e) = (axum.initialized.clone(), email.initialized.clone());
        let jam = jam().slice(axum).slice(email).with_envs([
            ("PARTON_ENV", env),
            ("PARTON_DEBUG", "1"),
            ("PARTON_SIGNING_KEY", "short"),
        ]);
        let report = testing::run(jam, |loaf| async move {
            parton_config::report(&loaf).await.unwrap()
        })
        .await;
        assert!(
            a.load(Ordering::SeqCst) && e.load(Ordering::SeqCst),
            "{env}"
        );
        assert!(!report.is_refused(), "{env}: {report}");
        // the debug check only concerns production; the key check stands
        assert_eq!(report.problems.len(), 5, "{env}: {report}");
        assert_eq!(report.warnings().count(), 5);
        assert!(report
            .problems
            .iter()
            .any(|p| p.setting == "PARTON_SIGNING_KEY" && p.severity == Severity::Refuse));
    }
}

#[tokio::test]
async fn an_app_enforces_the_built_in_checks_with_no_contributor() {
    let loaf = testing::load(jam().slice(Plain).with_env("PARTON_DEBUG", "on")).await;
    let err = parton_config::enforce(&loaf).await.unwrap_err();
    assert!(err.to_string().contains("PARTON_DEBUG"), "{err}");

    let loaf = testing::load(jam().slice(Plain).with_env("PARTON_SIGNING_KEY", "short")).await;
    let err = parton_config::enforce(&loaf).await.unwrap_err();
    assert!(err.to_string().contains("PARTON_SIGNING_KEY"), "{err}");

    // a plain http URL in production only warns
    let loaf = testing::load(jam().slice(Plain).with_envs([
        ("PARTON_URL", "http://app.example"),
        ("PARTON_SIGNING_KEY", SECRET),
    ]))
    .await;
    let report = parton_config::report(&loaf).await.unwrap();
    assert_eq!(
        report.problems,
        vec![Problem {
            slice: "parton-config".into(),
            setting: "PARTON_URL".into(),
            message: "is plain http:// in production".into(),
            severity: Severity::Warn,
        }]
    );
    parton_config::enforce(&loaf).await.unwrap();
    // passes once per loaf: a second call (or the INITIALIZE enforcer) is a no-op
    parton_config::enforce(&loaf).await.unwrap();
    loaf.start().await.unwrap();
    loaf.shutdown().await.unwrap();

    // local: nothing refused
    let loaf = testing::load(
        jam()
            .slice(Plain)
            .with_envs([("PARTON_ENV", "local"), ("PARTON_DEBUG", "1")]),
    )
    .await;
    parton_config::enforce(&loaf).await.unwrap();
}

#[tokio::test]
async fn a_panicking_check_is_a_refusal_not_a_panic() {
    let err = testing::start_fails(jam().slice(Panics)).await;
    assert!(
        err.to_string()
            .contains("refuse: [panics] its config check panicked"),
        "{err}"
    );
    let loaf = testing::load(jam().slice(Panics).with_env("PARTON_ENV", "testing")).await;
    parton_config::enforce(&loaf).await.unwrap();
}

#[tokio::test]
async fn secrets_are_never_printed() {
    let short = "tiny-secret";
    let jam = jam()
        .slice(Axum::default())
        .with_envs([("PARTON_SIGNING_KEY", short), ("PARTON_DEBUG", "1")]);
    let loaf = testing::load(jam).await;
    let app = AppConfig::of(&loaf).unwrap();
    let debug = format!("{app:?}");
    assert!(!debug.contains(short), "{debug}");
    assert!(debug.contains("Secret(***)"), "{debug}");
    let report = parton_config::report(&loaf).await.unwrap();
    assert!(!format!("{report}").contains(short));
    assert!(!format!("{report:?}").contains(short));
    let err = loaf.start().await.unwrap_err();
    loaf.shutdown().await.unwrap();
    assert!(err.to_string().contains("PARTON_SIGNING_KEY"));
    assert!(!err.to_string().contains(short), "{err}");
}

#[tokio::test]
async fn a_short_key_padded_with_whitespace_is_refused() {
    // 31 bytes plus a key file's trailing newline: still too short
    let padded = format!("{}\n", "k".repeat(31));
    let loaf = testing::load(jam().slice(Plain).with_env("PARTON_SIGNING_KEY", padded)).await;
    let err = parton_config::enforce(&loaf).await.unwrap_err().to_string();
    assert!(
        err.contains("PARTON_SIGNING_KEY: is shorter than 32 bytes"),
        "{err}"
    );
    assert!(
        err.contains("PARTON_SIGNING_KEY: has whitespace at either end"),
        "{err}"
    );

    // long enough, but padded: refused too (another process may trim it)
    let padded = format!(" {SECRET}");
    let loaf = testing::load(jam().slice(Plain).with_env("PARTON_SIGNING_KEY", padded)).await;
    let report = parton_config::report(&loaf).await.unwrap();
    assert_eq!(report.problems.len(), 1, "{report}");
    assert!(report.is_refused());
}

#[tokio::test]
async fn a_bad_url_is_never_printed() {
    let url = "postgres://user:pa55word@db/app";
    let failures =
        testing::load_fails(jam().slice(Axum::default()).with_env("PARTON_URL", url)).await;
    let msg = failures[0].error.to_string();
    assert!(msg.contains("PARTON_URL"), "{msg}");
    assert!(!msg.contains("pa55word"), "{msg}");
    assert!(!format!("{:?}", failures[0].error).contains("pa55word"));
}

#[tokio::test]
async fn the_report_lists_every_field_and_masks_the_key_and_the_url() {
    use sandwich::config::FromEnv;
    let url = "https://user:pa55word@app.example";
    let loaf = testing::load(jam().slice(Plain).with_envs([
        ("PARTON_ENV", "testing"),
        ("PARTON_SIGNING_KEY", SECRET),
        ("PARTON_URL", url),
    ]))
    .await;
    AppConfig::of(&loaf).unwrap();
    let report = loaf
        .sections()
        .into_iter()
        .find(|s| s.name == "parton")
        .expect("the app config is in the registry");
    let vars: Vec<_> = report.fields.iter().map(|f| f.info.variable).collect();
    assert_eq!(
        vars,
        [
            "PARTON_ENV",
            "PARTON_DEBUG",
            "PARTON_URL",
            "PARTON_SIGNING_KEY"
        ]
    );
    let values: Vec<_> = report.fields.iter().map(|f| f.value.as_deref()).collect();
    assert_eq!(
        values,
        [Some("testing"), Some("false"), Some("***"), Some("***")]
    );
    let shown = format!("{report:?}");
    assert!(
        !shown.contains(SECRET) && !shown.contains("pa55word"),
        "{shown}"
    );
    assert_eq!(
        AppConfig::fields().iter().filter(|f| f.secret).count(),
        2,
        "the key and the URL"
    );
}

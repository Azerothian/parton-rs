//! `SpiceDbSlice`'s config section (`SpiceDbConfig`), read through the jam:
//! defaults, overrides, the builder beating the environment, bad values (a
//! load failure, not a panic) and the preshared key never printed. No
//! SpiceDB needed: nothing here starts the slice.

use std::time::Duration;

use parton_spicedb::slice::DEFAULT_CONNECT_TIMEOUT;
use parton_spicedb::{SpiceDbConfig, SpiceDbSlice};
use sandwich::{testing, Jam, LoadError};

const KEY: &str = "hunter2-preshared";

fn jam() -> Jam {
    Jam::new("t")
        .isolated_env()
        .slice(SpiceDbSlice::new("http://127.0.0.1:1", "k"))
}

#[tokio::test]
async fn defaults_without_variables() {
    let (loaf, report) = jam().load().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let config = loaf.section::<SpiceDbConfig>().unwrap();
    assert_eq!(config.endpoint, None);
    assert!(config.preshared_key.is_none());
    assert_eq!(config.connect_timeout, None);
    let slice = loaf.get::<SpiceDbSlice>().unwrap();
    assert_eq!(slice.connect_timeout_from(&config), DEFAULT_CONNECT_TIMEOUT);
    // `from_config`'s errors name the canonical variable
    let e = SpiceDbSlice::from_config(&config).err().unwrap();
    assert_eq!(
        e.to_string(),
        "config section `spicedb`: `PARTON_SPICEDB_ENDPOINT` is required but not set"
    );
}

#[tokio::test]
async fn variables_override_and_the_builder_beats_them() {
    let jam = jam().with_envs([
        ("SPICEDB_ENDPOINT", "http://spicedb:50051"),
        ("SPICEDB_PRESHARED_KEY", KEY),
        ("PARTON_SPICEDB_CONNECT_TIMEOUT", "1500ms"),
    ]);
    let (loaf, report) = jam.load().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let config = loaf.section::<SpiceDbConfig>().unwrap();
    assert_eq!(config.endpoint.as_deref(), Some("http://spicedb:50051"));
    assert_eq!(
        config.preshared_key.as_ref().map(|k| k.expose().as_str()),
        Some(KEY)
    );
    let slice = loaf.get::<SpiceDbSlice>().unwrap();
    assert_eq!(
        slice.connect_timeout_from(&config),
        Duration::from_millis(1500)
    );
    let built = SpiceDbSlice::from_config(&config)
        .unwrap()
        .connect_timeout(Duration::from_secs(4));
    assert_eq!(built.connect_timeout_from(&config), Duration::from_secs(4));

    let shown = format!("{config:?}");
    assert!(!shown.contains(KEY), "{shown}");
}

#[tokio::test]
async fn whitespace_only_values_are_unset() {
    let jam = jam().with_envs([
        ("SPICEDB_ENDPOINT", "  "),
        ("PARTON_SPICEDB_CONNECT_TIMEOUT", " \t "),
    ]);
    let (loaf, report) = jam.load().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let config = loaf.section::<SpiceDbConfig>().unwrap();
    assert_eq!(config.endpoint, None);
    assert_eq!(config.connect_timeout, None);
}

#[tokio::test]
async fn a_bad_timeout_fails_the_slice_at_load() {
    for value in ["soon", "0", "-5s"] {
        let failures = testing::load_fails(jam().with_envs([
            ("SPICEDB_PRESHARED_KEY", KEY),
            ("PARTON_SPICEDB_CONNECT_TIMEOUT", value),
        ]))
        .await;
        assert_eq!(failures.len(), 1, "{value}");
        match &failures[0].error {
            LoadError::Section { slice, error } => {
                assert_eq!(slice, "spicedb");
                assert_eq!(
                    error.variable.as_deref(),
                    Some("PARTON_SPICEDB_CONNECT_TIMEOUT")
                );
                assert!(!error.to_string().contains(KEY));
            }
            other => panic!("{value}: {other}"),
        }
    }
}

#[tokio::test]
async fn the_canonical_names_win_over_the_old_ones_which_still_work() {
    let read = |vars: &[(&str, &str)]| {
        let mut env = sandwich::config::Env::isolated();
        for (k, v) in vars {
            env.set(*k, *v);
        }
        let c = <SpiceDbConfig as sandwich::config::FromEnv>::from_env(&env).unwrap();
        (c.endpoint, c.preshared_key.map(|k| k.expose().clone()))
    };
    assert_eq!(
        read(&[
            ("SPICEDB_ENDPOINT", "http://old:50051"),
            ("SPICEDB_PRESHARED_KEY", "old")
        ]),
        (Some("http://old:50051".into()), Some("old".into()))
    );
    assert_eq!(
        read(&[
            ("SPICEDB_ENDPOINT", "http://old:50051"),
            ("PARTON_SPICEDB_ENDPOINT", "http://new:50051"),
            ("SPICEDB_PRESHARED_KEY", "old"),
            ("PARTON_SPICEDB_PRESHARED_KEY", "new"),
        ]),
        (Some("http://new:50051".into()), Some("new".into())),
        "in the same layer the canonical name wins"
    );
}

#[tokio::test]
async fn from_env_reads_the_jam_at_load_and_fails_load_without_it() {
    let failures = testing::load_fails(
        Jam::new("t")
            .isolated_env()
            .with_env("SPICEDB_PRESHARED_KEY", KEY)
            .slice(SpiceDbSlice::from_env().unwrap()),
    )
    .await;
    let msg = failures[0].error.to_string();
    assert!(msg.contains("PARTON_SPICEDB_ENDPOINT"), "{msg}");
    assert!(!msg.contains(KEY), "{msg}");

    let (_loaf, report) = Jam::new("t")
        .isolated_env()
        .with_envs([
            ("SPICEDB_ENDPOINT", "http://127.0.0.1:1"),
            ("PARTON_SPICEDB_PRESHARED_KEY", KEY),
        ])
        .slice(SpiceDbSlice::from_env().unwrap())
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
}

#[tokio::test]
async fn the_report_names_every_variable_and_masks_the_key() {
    let (loaf, _) = jam()
        .with_envs([
            ("SPICEDB_ENDPOINT", "http://s:50051"),
            ("PARTON_SPICEDB_PRESHARED_KEY", KEY),
        ])
        .load()
        .await
        .unwrap();
    let sections = loaf.sections();
    let s = sections.iter().find(|s| s.name == "spicedb").unwrap();
    let vars: Vec<_> = s.fields.iter().map(|f| f.info.variable).collect();
    assert_eq!(
        vars,
        [
            "PARTON_SPICEDB_ENDPOINT",
            "PARTON_SPICEDB_PRESHARED_KEY",
            "PARTON_SPICEDB_CONNECT_TIMEOUT"
        ]
    );
    assert_eq!(s.fields[0].alias_in_use(), Some("SPICEDB_ENDPOINT"));
    assert_eq!(s.fields[1].value.as_deref(), Some("***"));
    assert!(!format!("{sections:?}").contains(KEY));
}

#[tokio::test]
async fn a_blank_canonical_value_never_hides_the_old_name() {
    let mut env = sandwich::config::Env::isolated();
    env.set("PARTON_SPICEDB_ENDPOINT", "  ")
        .set("SPICEDB_ENDPOINT", "http://old:50051")
        .set("PARTON_SPICEDB_PRESHARED_KEY", "\t")
        .set("SPICEDB_PRESHARED_KEY", KEY);
    let c = <SpiceDbConfig as sandwich::config::FromEnv>::from_env(&env).unwrap();
    assert_eq!(c.endpoint.as_deref(), Some("http://old:50051"));
    assert_eq!(
        c.preshared_key.map(|k| k.expose().clone()).as_deref(),
        Some(KEY)
    );
}

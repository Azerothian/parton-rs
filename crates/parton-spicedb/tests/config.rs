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
    // `from_env`'s errors, unchanged
    let e = SpiceDbSlice::from_config(&config).err().unwrap();
    assert_eq!(e.to_string(), "SPICEDB_ENDPOINT is not set");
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

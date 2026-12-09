//! `SeaOrmSlice`'s config sections (`DbConfig`, `DdlConfig`), read through
//! the jam: defaults, overrides, bad values (a load failure, not a panic),
//! the URL never printed, and the startup DDL reading the jam's policy.

use std::sync::Arc;
use std::time::Duration;

use parton_sea_orm::{ddl, DbConfig, DdlConfig, PositiveDuration, SeaOrmSlice};
use sandwich::{testing, Jam, LoadError, Loaf};
use sea_orm::ConnectOptions;

fn memory() -> SeaOrmSlice {
    let mut o = ConnectOptions::new("sqlite::memory:");
    o.max_connections(1).sqlx_logging(false);
    SeaOrmSlice::new(o)
}

/// The tests that start a jam: each sets the process's startup DDL policy
/// level ([`ddl::use_config`]) while it runs.
static STARTED: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn jam() -> Jam {
    Jam::new("t").isolated_env().slice(memory())
}

#[tokio::test]
async fn defaults_without_variables() {
    let _one = STARTED.lock().await;
    testing::run(jam(), |loaf: Loaf| async move {
        let db = loaf.section::<DbConfig>().unwrap();
        assert!(db.url.is_none());
        assert_eq!(db.connect_timeout, None);
        let slice = loaf.get::<SeaOrmSlice>().unwrap();
        assert_eq!(
            slice.connect_timeout_from(&db),
            parton_sea_orm::DEFAULT_CONNECT_TIMEOUT
        );
        assert_eq!(*loaf.section::<DdlConfig>().unwrap(), DdlConfig::default());
    })
    .await;
}

#[tokio::test]
async fn variables_override_and_the_builder_beats_them() {
    let _one = STARTED.lock().await;
    let jam = Jam::new("t")
        .isolated_env()
        .with_envs([
            ("DATABASE_URL", "postgres://u:hunter2@db/app"),
            ("PARTON_DB_CONNECT_TIMEOUT", "2m"),
            ("PARTON_DDL_DEADLINE", "1h"),
            ("PARTON_DDL_ALLOW_STALE", "yes"),
            ("PARTON_DDL_ALLOW_DOWNGRADE", "0"),
        ])
        .slice(memory().connect_timeout(Duration::from_secs(5)));
    let ddl_config = testing::run(jam, |loaf: Loaf| async move {
        let db = loaf.section::<DbConfig>().unwrap();
        assert_eq!(
            db.url.as_ref().map(|u| u.expose().as_str()),
            Some("postgres://u:hunter2@db/app")
        );
        assert_eq!(
            db.connect_timeout,
            Some(PositiveDuration(Duration::from_secs(120)))
        );
        // the builder wins over the variable
        let slice = loaf.get::<SeaOrmSlice>().unwrap();
        assert_eq!(slice.connect_timeout_from(&db), Duration::from_secs(5));
        assert_eq!(memory().connect_timeout_from(&db), Duration::from_secs(120));

        let ddl_config = loaf.section::<DdlConfig>().unwrap();
        assert_eq!(
            *ddl_config,
            DdlConfig {
                deadline: Some(PositiveDuration(Duration::from_secs(3600))),
                allow_stale: true,
                allow_downgrade: false,
            }
        );
        // the startup DDL of this jam reads the jam's policy
        assert!(Arc::ptr_eq(&ddl::env_config().unwrap(), &ddl_config));
        ddl_config
    })
    .await;
    // until it shuts down: then the process environment again
    if let Ok(after) = ddl::env_config() {
        assert!(!Arc::ptr_eq(&after, &ddl_config));
    }
}

#[tokio::test]
async fn bad_values_fail_the_slice_at_load() {
    for (var, value) in [
        ("PARTON_DB_CONNECT_TIMEOUT", "soon"),
        ("PARTON_DB_CONNECT_TIMEOUT", "0"),
        ("PARTON_DDL_DEADLINE", "5 minutes"),
        // was silently `false`: a typo in a fail-closed policy is an error
        ("PARTON_DDL_ALLOW_STALE", "maybe"),
        ("PARTON_DDL_ALLOW_DOWNGRADE", "yes please"),
    ] {
        let failures = testing::load_fails(jam().with_env(var, value)).await;
        assert_eq!(failures.len(), 1, "{var}");
        match &failures[0].error {
            LoadError::Section { slice, error } => {
                assert_eq!(slice, "sea-orm");
                assert_eq!(error.variable.as_deref(), Some(var));
            }
            other => panic!("{var}: {other}"),
        }
    }
}

#[test]
fn the_url_is_never_printed() {
    let config = DbConfig {
        url: Some("postgres://u:hunter2@db/app".to_string().into()),
        connect_timeout: None,
    };
    let shown = format!("{config:?}");
    assert!(!shown.contains("hunter2"), "{shown}");
}

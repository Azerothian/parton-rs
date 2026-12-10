//! `SeaOrmSlice`'s config sections (`DbConfig`, `DdlConfig`), read through
//! the jam: defaults, overrides, bad values (a load failure, not a panic),
//! the URL never printed, and the startup DDL policy never taken from a jam
//! (one jam's `PARTON_DDL_ALLOW_STALE` must not let another's locked
//! security DDL start stale).

use std::time::Duration;

use parton_sea_orm::ddl::{self, DdlClass, DdlSettings};
use parton_sea_orm::{DbConfig, DdlConfig, PositiveDuration, SeaOrmSlice};
use sandwich::config::{Env, FromEnv};
use sandwich::{testing, Jam, LoadError, Loaf};
use sea_orm::{ConnectOptions, DbErr};

fn memory() -> SeaOrmSlice {
    let mut o = ConnectOptions::new("sqlite::memory:");
    o.max_connections(1).sqlx_logging(false);
    SeaOrmSlice::new(o)
}

fn jam() -> Jam {
    Jam::new("t").isolated_env().slice(memory())
}

#[tokio::test]
async fn defaults_without_variables() {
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
    testing::run(jam, |loaf: Loaf| async move {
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
        // the jam's DDL section is read and checked...
        assert_eq!(
            *loaf.section::<DdlConfig>().unwrap(),
            DdlConfig {
                deadline: Some(PositiveDuration(Duration::from_secs(3600))),
                allow_stale: true,
                allow_downgrade: false,
            }
        );
    })
    .await;
}

/// The process environment's `PARTON_DDL_ALLOW_STALE` (normally unset).
fn process_allows_stale() -> bool {
    DdlConfig::from_env(&Env::process()).is_ok_and(|c| c.allow_stale)
}

#[tokio::test(flavor = "multi_thread")]
async fn one_jams_ddl_settings_never_reach_another_jams_startup_ddl() {
    if process_allows_stale() {
        eprintln!("skipped: PARTON_DDL_ALLOW_STALE is set in this process");
        return;
    }
    // a jam that says "start stale", running
    let stale = jam().with_envs([
        ("PARTON_DDL_ALLOW_STALE", "1"),
        ("PARTON_DDL_DEADLINE", "1h"),
    ]);
    testing::run(stale, |stale_loaf: Loaf| async move {
        assert!(stale_loaf.section::<DdlConfig>().unwrap().allow_stale);
        // ...but the startup DDL's environment level is still the process's
        let level = ddl::env_config().unwrap();
        assert!(!level.allow_stale);
        assert_eq!(level, DdlConfig::from_env(&Env::process()).unwrap());

        // another jam in the same process: its locked security DDL still
        // fails (start refused), it does not defer
        testing::run(jam(), |_other: Loaf| async move {
            let out = ddl::scoped(
                DdlSettings::default().deadline(Duration::from_millis(50)),
                ddl::run_at_start("test.two-jams", DdlClass::Security, || async {
                    Err::<(), _>(DbErr::Custom(
                        "canceling statement due to lock timeout".into(),
                    ))
                }),
            )
            .await;
            let e = out.expect_err("a locked security DDL is refused, not deferred");
            assert!(e.to_string().contains("test.two-jams"), "{e}");
            assert!(!ddl::deferred_security().contains(&"test.two-jams".to_string()));
        })
        .await;
    })
    .await;
    // and nothing of the stale jam is left behind
    assert!(!ddl::env_config().unwrap().allow_stale);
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

#[tokio::test]
async fn whitespace_only_values_are_unset() {
    let jam = jam().with_envs([
        ("DATABASE_URL", " \t "),
        ("PARTON_DB_CONNECT_TIMEOUT", "  "),
        ("PARTON_DDL_DEADLINE", " "),
        ("PARTON_DDL_ALLOW_STALE", "\t"),
        ("PARTON_DDL_ALLOW_DOWNGRADE", " \t "),
    ]);
    let (loaf, report) = jam.load().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let db = loaf.section::<DbConfig>().unwrap();
    assert!(db.url.is_none());
    assert_eq!(db.connect_timeout, None);
    assert_eq!(*loaf.section::<DdlConfig>().unwrap(), DdlConfig::default());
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

#[tokio::test]
async fn the_canonical_name_wins_over_the_old_one_which_still_works() {
    let read = |vars: &[(&str, &str)]| {
        let mut env = Env::isolated();
        for (k, v) in vars {
            env.set(*k, *v);
        }
        DbConfig::from_env(&env)
            .unwrap()
            .url
            .map(|u| u.expose().clone())
    };
    assert_eq!(
        read(&[("DATABASE_URL", "sqlite://old")]).as_deref(),
        Some("sqlite://old")
    );
    assert_eq!(
        read(&[("PARTON_DATABASE_URL", "sqlite://new")]).as_deref(),
        Some("sqlite://new")
    );
    assert_eq!(
        read(&[
            ("DATABASE_URL", "sqlite://old"),
            ("PARTON_DATABASE_URL", "sqlite://new"),
        ])
        .as_deref(),
        Some("sqlite://new"),
        "in the same layer the canonical name wins"
    );
}

#[tokio::test]
async fn from_env_reads_the_url_at_load_and_fails_load_without_it() {
    // unset: the slice fails to load, naming the canonical variable
    let failures = testing::load_fails(
        Jam::new("t")
            .isolated_env()
            .slice(SeaOrmSlice::from_env().unwrap()),
    )
    .await;
    let msg = failures[0].error.to_string();
    assert!(msg.contains("PARTON_DATABASE_URL"), "{msg}");

    // the old name, through the jam: connects
    let jam = Jam::new("t")
        .isolated_env()
        .with_env("DATABASE_URL", "sqlite::memory:")
        .slice(SeaOrmSlice::from_env().unwrap());
    testing::run(jam, |loaf: Loaf| async move {
        assert!(SeaOrmSlice::from_loaf(&loaf).is_ok());
    })
    .await;
}

#[tokio::test]
async fn the_report_names_every_variable_and_masks_the_url() {
    let jam = jam().with_envs([
        ("DATABASE_URL", "postgres://u:hunter2@db/app"),
        ("PARTON_DDL_DEADLINE", "1m"),
    ]);
    testing::run(jam, |loaf: Loaf| async move {
        let sections = loaf.sections();
        let db = sections.iter().find(|s| s.name == "sea-orm").unwrap();
        let url = &db.fields[0];
        assert_eq!(url.info.variable, "PARTON_DATABASE_URL");
        assert_eq!(url.info.aliases, ["DATABASE_URL"]);
        assert!(url.info.secret);
        assert_eq!(url.value.as_deref(), Some("***"));
        assert_eq!(url.alias_in_use(), Some("DATABASE_URL"));
        assert_eq!(db.fields[1].info.variable, "PARTON_DB_CONNECT_TIMEOUT");
        assert_eq!(db.fields[1].value.as_deref(), Some("30s"));
        let ddl = sections.iter().find(|s| s.name == "ddl").unwrap();
        let vars: Vec<_> = ddl.fields.iter().map(|f| f.info.variable).collect();
        assert_eq!(
            vars,
            [
                "PARTON_DDL_DEADLINE",
                "PARTON_DDL_ALLOW_STALE",
                "PARTON_DDL_ALLOW_DOWNGRADE"
            ]
        );
        assert_eq!(ddl.fields[0].value.as_deref(), Some("1m"));
        assert!(!format!("{sections:?}").contains("hunter2"));
    })
    .await;
}

#[tokio::test]
async fn a_blank_canonical_value_never_hides_the_old_name() {
    let mut env = Env::isolated();
    env.set("PARTON_DATABASE_URL", "   ")
        .set("DATABASE_URL", "sqlite://old");
    let url = DbConfig::from_env(&env)
        .unwrap()
        .url
        .map(|u| u.expose().clone());
    assert_eq!(url.as_deref(), Some("sqlite://old"));
}

//! `TemporalSlice`'s config section (`TemporalConfig`), read through the
//! jam: defaults, overrides (`none` for an API-only process), the builder
//! beating the environment, bad values (a load failure, not a panic) and
//! `INITIALIZE` using the jam's connect timeout. No Temporal server needed.

use std::time::{Duration, Instant};

use parton_temporal::{
    PositiveDuration, QueueSet, TemporalConfig, TemporalSlice, DEFAULT_CALL_TIMEOUT,
    DEFAULT_CONNECT_TIMEOUT,
};
use sandwich::{testing, Jam, LoadError};

fn slice() -> TemporalSlice {
    // nothing listens on port 1
    TemporalSlice::connect("127.0.0.1:1", "default").unwrap()
}

fn jam() -> Jam {
    Jam::new("t").isolated_env().slice(slice())
}

#[tokio::test]
async fn defaults_without_variables() {
    let (loaf, report) = jam().load().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let config = loaf.section::<TemporalConfig>().unwrap();
    assert_eq!(*config, TemporalConfig::default());
    let s = loaf.get::<TemporalSlice>().unwrap();
    assert_eq!(s.connect_timeout_from(&config), DEFAULT_CONNECT_TIMEOUT);
    // poll_from_env's defaults: every queue, the default call timeout
    let polled = slice().poll_from_config(&config);
    assert_eq!(polled.queue_set(), &QueueSet::All);
    assert_eq!(polled.call_timeout_value(), DEFAULT_CALL_TIMEOUT);
}

#[tokio::test]
async fn variables_override_and_the_builder_beats_them() {
    let jam = jam().with_envs([
        ("TEMPORAL_ADDRESS", "temporal:7233"),
        ("TEMPORAL_NAMESPACE", "billing"),
        ("PARTON_TEMPORAL_QUEUES", "none"),
        ("PARTON_TEMPORAL_CALL_TIMEOUT", "45s"),
        ("PARTON_TEMPORAL_CONNECT_TIMEOUT", "2m"),
        ("PARTON_TEMPORAL_WORKER_THREADS", "3"),
    ]);
    let (loaf, report) = jam.load().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let config = loaf.section::<TemporalConfig>().unwrap();
    assert_eq!(
        *config,
        TemporalConfig {
            address: Some("temporal:7233".into()),
            namespace: Some("billing".into()),
            queues: Some(QueueSet::None),
            call_timeout: Some(PositiveDuration(Duration::from_secs(45))),
            connect_timeout: Some(PositiveDuration(Duration::from_secs(120))),
            worker_threads: Some(3),
        }
    );
    let s = slice().poll_from_config(&config);
    assert_eq!(s.queue_set(), &QueueSet::None);
    assert_eq!(s.call_timeout_value(), Duration::from_secs(45));
    assert_eq!(s.connect_timeout_from(&config), Duration::from_secs(120));
    // the builder wins over the variable
    let built = slice().connect_timeout(Duration::from_secs(5));
    assert_eq!(built.connect_timeout_from(&config), Duration::from_secs(5));
    assert_eq!(
        built.connect_timeout_value().unwrap(),
        Duration::from_secs(5)
    );

    let only = TemporalConfig {
        queues: Some(QueueSet::parse("parton.*,!parton.email")),
        ..TemporalConfig::default()
    };
    assert!(slice()
        .poll_from_config(&only)
        .queue_set()
        .matches("parton.core"));
}

#[tokio::test]
async fn bad_values_fail_the_slice_at_load() {
    for (var, value) in [
        ("PARTON_TEMPORAL_CALL_TIMEOUT", "soon"),
        ("PARTON_TEMPORAL_CALL_TIMEOUT", "0"),
        ("PARTON_TEMPORAL_CONNECT_TIMEOUT", "1.5s"),
        ("PARTON_TEMPORAL_WORKER_THREADS", "many"),
    ] {
        let failures = testing::load_fails(jam().with_env(var, value)).await;
        assert_eq!(failures.len(), 1, "{var}");
        match &failures[0].error {
            LoadError::Section { slice, error } => {
                assert_eq!(slice, "temporal");
                assert_eq!(error.variable.as_deref(), Some(var));
            }
            other => panic!("{var}: {other}"),
        }
    }
}

#[tokio::test]
async fn whitespace_only_values_are_unset() {
    let jam = jam().with_envs([
        ("PARTON_TEMPORAL_QUEUES", "  "),
        ("PARTON_TEMPORAL_CALL_TIMEOUT", " "),
        ("PARTON_TEMPORAL_CONNECT_TIMEOUT", "\t"),
        ("PARTON_TEMPORAL_WORKER_THREADS", "   "),
    ]);
    let (loaf, report) = jam.load().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let config = loaf.section::<TemporalConfig>().unwrap();
    assert_eq!(*config, TemporalConfig::default());
    assert_eq!(
        slice().poll_from_config(&config).queue_set(),
        &QueueSet::All
    );
}

#[tokio::test]
async fn the_jams_queue_settings_apply_only_through_poll_from_config() {
    // checked at load, but a jam's queue variables alone change nothing
    let jam = Jam::new("t")
        .isolated_env()
        .with_env("PARTON_TEMPORAL_QUEUES", "none")
        .slice(slice());
    let (loaf, report) = jam.load().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let s = loaf.get::<TemporalSlice>().unwrap();
    assert_eq!(s.queue_set(), &QueueSet::Listed);
    let config = loaf.section::<TemporalConfig>().unwrap();
    assert_eq!(
        slice().poll_from_config(&config).queue_set(),
        &QueueSet::None
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn initialize_uses_the_jams_connect_timeout() {
    let jam = jam().with_env("PARTON_TEMPORAL_CONNECT_TIMEOUT", "1500ms");
    let t0 = Instant::now();
    let e = testing::start_fails(jam).await;
    let took = t0.elapsed();
    assert!(
        took >= Duration::from_millis(1400) && took < Duration::from_secs(10),
        "{took:?}"
    );
    assert!(
        format!("{e:?}").contains("still failing after 1.5s"),
        "{e:?}"
    );
}

#[tokio::test]
async fn the_canonical_names_win_over_the_old_ones_which_still_work() {
    let read = |vars: &[(&str, &str)]| {
        let mut env = sandwich::config::Env::isolated();
        for (k, v) in vars {
            env.set(*k, *v);
        }
        let c = <TemporalConfig as sandwich::config::FromEnv>::from_env(&env).unwrap();
        (c.address, c.namespace)
    };
    assert_eq!(
        read(&[
            ("TEMPORAL_ADDRESS", "old:7233"),
            ("TEMPORAL_NAMESPACE", "old")
        ]),
        (Some("old:7233".into()), Some("old".into()))
    );
    assert_eq!(
        read(&[
            ("TEMPORAL_ADDRESS", "old:7233"),
            ("PARTON_TEMPORAL_ADDRESS", "new:7233"),
            ("TEMPORAL_NAMESPACE", "old"),
            ("PARTON_TEMPORAL_NAMESPACE", "new"),
        ]),
        (Some("new:7233".into()), Some("new".into())),
        "in the same layer the canonical name wins"
    );
}

#[tokio::test]
async fn from_env_applies_the_jams_section_at_load_and_the_builder_wins() {
    let vars = [
        ("PARTON_TEMPORAL_ADDRESS", "temporal.example:7233"),
        ("TEMPORAL_NAMESPACE", "billing"),
        ("PARTON_TEMPORAL_QUEUES", "none"),
        ("PARTON_TEMPORAL_CALL_TIMEOUT", "45s"),
        ("PARTON_TEMPORAL_WORKER_THREADS", "3"),
    ];
    let jam = Jam::new("t")
        .isolated_env()
        .with_envs(vars)
        .slice(TemporalSlice::from_env().unwrap());
    let (loaf, report) = jam.load().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let s = loaf.get::<TemporalSlice>().unwrap();
    let (url, namespace) = s.endpoint();
    assert_eq!(url.as_str(), "http://temporal.example:7233/");
    assert_eq!(namespace, "billing");
    assert_eq!(s.queue_set(), &QueueSet::None);
    assert_eq!(s.call_timeout_value(), Duration::from_secs(45));
    assert_eq!(s.worker_thread_count(), 3);

    // the builder's settings win over the jam's
    let jam = Jam::new("t").isolated_env().with_envs(vars).slice(
        TemporalSlice::from_env()
            .unwrap()
            .poll(QueueSet::Listed)
            .call_timeout(Duration::from_secs(5))
            .worker_threads(2),
    );
    let (loaf, _) = jam.load().await.unwrap();
    let s = loaf.get::<TemporalSlice>().unwrap();
    assert_eq!(s.queue_set(), &QueueSet::Listed);
    assert_eq!(s.call_timeout_value(), Duration::from_secs(5));
    assert_eq!(s.worker_thread_count(), 2);

    // unset: every queue
    let jam = Jam::new("t")
        .isolated_env()
        .slice(TemporalSlice::from_env().unwrap());
    let (loaf, _) = jam.load().await.unwrap();
    assert_eq!(
        loaf.get::<TemporalSlice>().unwrap().queue_set(),
        &QueueSet::All
    );

    // a bad address fails the load, naming the variable
    let failures = testing::load_fails(
        Jam::new("t")
            .isolated_env()
            .with_env("TEMPORAL_ADDRESS", "http://[bad")
            .slice(TemporalSlice::from_env().unwrap()),
    )
    .await;
    let msg = failures[0].error.to_string();
    assert!(msg.contains("PARTON_TEMPORAL_ADDRESS"), "{msg}");
}

#[tokio::test]
async fn the_report_names_every_variable() {
    let jam = jam().with_envs([
        ("TEMPORAL_ADDRESS", "t:7233"),
        ("PARTON_TEMPORAL_QUEUES", "a,b"),
    ]);
    let (loaf, _) = jam.load().await.unwrap();
    let sections = loaf.sections();
    let t = sections.iter().find(|s| s.name == "temporal").unwrap();
    let vars: Vec<_> = t.fields.iter().map(|f| f.info.variable).collect();
    assert_eq!(
        vars,
        [
            "PARTON_TEMPORAL_ADDRESS",
            "PARTON_TEMPORAL_NAMESPACE",
            "PARTON_TEMPORAL_QUEUES",
            "PARTON_TEMPORAL_CALL_TIMEOUT",
            "PARTON_TEMPORAL_CONNECT_TIMEOUT",
            "PARTON_TEMPORAL_WORKER_THREADS",
        ]
    );
    assert_eq!(t.fields[0].value.as_deref(), Some("t:7233"));
    assert_eq!(t.fields[0].alias_in_use(), Some("TEMPORAL_ADDRESS"));
    assert_eq!(t.fields[2].value.as_deref(), Some("a,b"));
}

#[tokio::test]
async fn a_blank_canonical_value_never_hides_the_old_name() {
    let mut env = sandwich::config::Env::isolated();
    env.set("PARTON_TEMPORAL_ADDRESS", " \t")
        .set("TEMPORAL_ADDRESS", "old:7233")
        .set("PARTON_TEMPORAL_NAMESPACE", " ")
        .set("TEMPORAL_NAMESPACE", "old");
    let c = <TemporalConfig as sandwich::config::FromEnv>::from_env(&env).unwrap();
    assert_eq!(c.address.as_deref(), Some("old:7233"));
    assert_eq!(c.namespace.as_deref(), Some("old"));
}

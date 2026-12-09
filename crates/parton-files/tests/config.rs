//! `FilesSlice`'s config section (`FilesConfig`), read through the jam:
//! defaults, the canonical `PARTON_S3_*` names and their old aliases,
//! `new()` never reading the environment, required settings and bad values
//! (a load failure, not a panic), whitespace as unset, the secret key never
//! printed, and the production check on plain http. Load only: no S3.

use std::time::Duration;

use parton_files::{FilesConfig, FilesSlice, S3Config, StoreTimeouts};
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use sandwich::{testing, Jam, Loaf};

fn jam(files: FilesSlice) -> Jam {
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).sqlx_logging(false);
    Jam::new("files-config")
        .isolated_env()
        .slice(SeaOrmSlice::new(opts))
        .slice(files)
}

async fn load(jam: Jam) -> Loaf {
    let (loaf, report) = jam.load().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf
}

fn s3(loaf: &Loaf) -> S3Config {
    loaf.get::<FilesSlice>()
        .unwrap()
        .s3_config()
        .unwrap()
        .clone()
}

const REQUIRED: [(&str, &str); 4] = [
    ("PARTON_S3_ENDPOINT", "https://s3.example.com"),
    ("PARTON_S3_BUCKET", "uploads"),
    ("PARTON_S3_ACCESS_KEY_ID", "AKIA"),
    ("PARTON_S3_SECRET_ACCESS_KEY", "s3cret-key"),
];

fn in_code(endpoint: &str) -> S3Config {
    S3Config {
        endpoint: endpoint.into(),
        bucket: "code".into(),
        access_key: "k".into(),
        secret_key: "s".into(),
        region: "us-east-1".into(),
        public_endpoint: None,
        timeouts: StoreTimeouts::default(),
    }
}

#[tokio::test]
async fn defaults_and_the_canonical_names() {
    let loaf = load(jam(FilesSlice::from_env()).with_envs(REQUIRED)).await;
    let c = s3(&loaf);
    assert_eq!(c.endpoint, "https://s3.example.com");
    assert_eq!(c.bucket, "uploads");
    assert_eq!(c.access_key, "AKIA");
    assert_eq!(c.secret_key, "s3cret-key");
    assert_eq!(c.region, "us-east-1");
    assert_eq!(c.public_endpoint, None);
    assert_eq!(c.timeouts, StoreTimeouts::default());

    let loaf = load(jam(FilesSlice::from_env()).with_envs(REQUIRED).with_envs([
        ("PARTON_S3_REGION", "ap-southeast-2"),
        ("PARTON_S3_PUBLIC_ENDPOINT", "https://files.example.com"),
        ("PARTON_S3_CONNECT_TIMEOUT", "500ms"),
        ("PARTON_S3_READ_TIMEOUT", "45"),
        ("PARTON_S3_REQUEST_TIMEOUT", "2m"),
    ]))
    .await;
    let c = s3(&loaf);
    assert_eq!(c.region, "ap-southeast-2");
    assert_eq!(
        c.public_endpoint.as_deref(),
        Some("https://files.example.com")
    );
    assert_eq!(
        c.timeouts,
        StoreTimeouts {
            connect: Duration::from_millis(500),
            read: Duration::from_secs(45),
            request: Duration::from_secs(120),
        }
    );
}

#[tokio::test]
async fn the_old_names_are_aliases_and_the_canonical_name_wins() {
    let old = [
        ("S3_ENDPOINT", "https://old.example.com"),
        ("S3_BUCKET", "old"),
        ("S3_ACCESS_KEY_ID", "OLD"),
        ("S3_SECRET_ACCESS_KEY", "old-secret"),
        ("S3_READ_TIMEOUT", "5s"),
    ];
    let loaf = load(jam(FilesSlice::from_env()).with_envs(old)).await;
    let c = s3(&loaf);
    assert_eq!(
        (c.endpoint.as_str(), c.bucket.as_str()),
        ("https://old.example.com", "old")
    );
    assert_eq!(c.timeouts.read, Duration::from_secs(5));
    let sections = loaf.sections();
    let endpoint = sections
        .iter()
        .flat_map(|s| &s.fields)
        .find(|f| f.info.field == "endpoint")
        .unwrap();
    assert_eq!(endpoint.alias_in_use(), Some("S3_ENDPOINT"));

    let loaf = load(
        jam(FilesSlice::from_env())
            .with_envs(old)
            .with_envs(REQUIRED),
    )
    .await;
    let c = s3(&loaf);
    assert_eq!(
        (c.endpoint.as_str(), c.bucket.as_str()),
        ("https://s3.example.com", "uploads")
    );
}

#[tokio::test]
async fn new_never_reads_the_environment() {
    let loaf =
        load(jam(FilesSlice::new(in_code("https://code.example.com"))).with_envs(REQUIRED)).await;
    assert_eq!(s3(&loaf).endpoint, "https://code.example.com");
    // a given store has no settings at all
    let loaf = load(jam(FilesSlice::memory()).with_envs(REQUIRED)).await;
    assert!(loaf.get::<FilesSlice>().unwrap().s3_config().is_none());
}

#[tokio::test]
async fn from_env_fails_load_naming_the_first_unset_setting() {
    for (missing, _) in REQUIRED {
        let set: Vec<_> = REQUIRED
            .into_iter()
            .filter(|(k, _)| *k != missing)
            .collect();
        let failures = testing::load_fails(jam(FilesSlice::from_env()).with_envs(set)).await;
        let msg = failures[0].error.to_string();
        let want = format!("{missing} is not set");
        assert!(msg.contains(&want), "{msg}");
    }
    // `new()` needs none of them
    load(jam(FilesSlice::new(in_code("https://code.example.com")))).await;
}

#[tokio::test]
async fn bad_values_fail_from_env_at_load() {
    for (var, value) in [
        ("PARTON_S3_CONNECT_TIMEOUT", "soon"),
        ("PARTON_S3_READ_TIMEOUT", "0"),
        ("S3_REQUEST_TIMEOUT", "1h"),
    ] {
        let failures = testing::load_fails(
            jam(FilesSlice::from_env())
                .with_envs(REQUIRED)
                .with_env(var, value),
        )
        .await;
        assert_eq!(failures.len(), 1, "{var}");
        assert_eq!(failures[0].slice, "files");
        let msg = failures[0].error.to_string();
        assert!(msg.contains(var), "{var}: {msg}");
    }
}

#[tokio::test]
async fn new_with_store_and_memory_load_whatever_the_environment_holds() {
    let garbage = [
        ("S3_READ_TIMEOUT", "abc"),
        ("PARTON_S3_CONNECT_TIMEOUT", "0"),
    ];
    load(jam(FilesSlice::new(in_code("https://code.example.com"))).with_envs(garbage)).await;
    load(jam(FilesSlice::with_store(parton_files::Store::memory())).with_envs(garbage)).await;
    load(jam(FilesSlice::memory()).with_envs(garbage)).await;
}

#[tokio::test]
async fn whitespace_only_values_are_unset() {
    let loaf = load(jam(FilesSlice::memory()).with_envs([
        ("PARTON_S3_ENDPOINT", " "),
        ("PARTON_S3_REGION", "  "),
        ("PARTON_S3_SECRET_ACCESS_KEY", "\t"),
        ("PARTON_S3_CONNECT_TIMEOUT", " "),
    ]))
    .await;
    assert_eq!(
        *loaf.section::<FilesConfig>().unwrap(),
        FilesConfig::default()
    );
    // a blank canonical name falls back to its alias
    let loaf = load(
        jam(FilesSlice::from_env())
            .with_envs(REQUIRED)
            .with_envs([("PARTON_S3_BUCKET", " "), ("S3_BUCKET", "old")]),
    )
    .await;
    assert_eq!(s3(&loaf).bucket, "old");
}

#[tokio::test]
async fn the_secret_key_is_never_printed() {
    let loaf = load(jam(FilesSlice::from_env()).with_envs(REQUIRED)).await;
    let c = loaf.section::<FilesConfig>().unwrap();
    assert!(!format!("{c:?}").contains("s3cret-key"));
    assert!(!format!("{:?}", s3(&loaf)).contains("s3cret-key"));
    let sections = loaf.sections();
    let key = sections
        .iter()
        .flat_map(|s| &s.fields)
        .find(|f| f.info.field == "secret_access_key")
        .unwrap();
    assert!(key.info.secret);
    assert_eq!(key.value.as_deref(), Some("***"));
    assert!(!format!("{sections:?}").contains("s3cret-key"));
}

#[tokio::test]
async fn plain_http_off_the_machine_is_refused_in_production() {
    // PARTON_ENV unset: production
    let loaf = load(jam(FilesSlice::from_env()).with_envs(REQUIRED).with_envs([
        ("PARTON_S3_ENDPOINT", "http://rustfs:9000"),
        ("PARTON_S3_PUBLIC_ENDPOINT", "http://files.example.com"),
    ]))
    .await;
    let report = parton_config::report(&loaf).await.unwrap();
    let refused: Vec<&str> = report.refusals().map(|p| p.setting.as_str()).collect();
    assert_eq!(
        refused,
        ["PARTON_S3_ENDPOINT", "PARTON_S3_PUBLIC_ENDPOINT"],
        "{report}"
    );
    assert!(parton_config::enforce(&loaf).await.is_err());

    // configured in code: the same check
    let loaf = load(jam(FilesSlice::new(in_code("http://s3.example.com")))).await;
    assert!(parton_config::report(&loaf).await.unwrap().is_refused());
}

#[tokio::test]
async fn plain_http_is_only_a_warning_outside_production() {
    let loaf = load(
        jam(FilesSlice::new(in_code("http://s3.example.com"))).with_env("PARTON_ENV", "local"),
    )
    .await;
    let report = parton_config::report(&loaf).await.unwrap();
    assert!(!report.is_refused(), "{report}");
    assert_eq!(report.warnings().count(), 1, "{report}");
    parton_config::enforce(&loaf).await.unwrap();
}

#[tokio::test]
async fn https_or_this_machine_passes() {
    for endpoint in [
        "https://s3.example.com",
        "http://localhost:9000",
        "http://127.0.0.1:9000",
        "http://[::1]:9000",
    ] {
        let loaf = load(jam(FilesSlice::new(in_code(endpoint)))).await;
        let report = parton_config::report(&loaf).await.unwrap();
        assert!(report.problems.is_empty(), "{endpoint}: {report}");
    }
}

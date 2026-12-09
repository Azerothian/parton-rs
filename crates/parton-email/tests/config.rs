//! `EmailSlice`'s config section (`EmailConfig`), read through the jam:
//! defaults, the canonical `PARTON_*` names and their old aliases, the
//! builder beating the environment, `new()` never reading it, bad values
//! (a load failure, not a panic), whitespace as unset, the password never
//! printed, and the production check on SMTP without TLS. No services.

use std::path::Path;

use parton_data::DataSlice;
use parton_email::{EmailConfig, EmailSlice, SmtpConfig, SmtpSecurity};
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use sandwich::{testing, Jam, Loaf};

fn jam(email: EmailSlice) -> Jam {
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).sqlx_logging(false);
    Jam::new("email-config")
        .isolated_env()
        .slice(SeaOrmSlice::new(opts))
        .slice(DataSlice::new())
        .slice(email)
}

async fn load(jam: Jam) -> Loaf {
    let (loaf, report) = jam.load().await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf
}

fn smtp(loaf: &Loaf) -> Option<SmtpConfig> {
    loaf.get::<EmailSlice>().unwrap().smtp_config().cloned()
}

#[tokio::test]
async fn defaults_without_variables() {
    let loaf = load(jam(EmailSlice::from_env())).await;
    assert_eq!(
        *loaf.section::<EmailConfig>().unwrap(),
        EmailConfig::default()
    );
    // no host: no SMTP, as `new()`
    assert!(smtp(&loaf).is_none());
    assert!(loaf.get::<EmailSlice>().unwrap().templates().is_none());
}

#[tokio::test]
async fn the_canonical_names_configure_from_env() {
    let loaf = load(jam(EmailSlice::from_env()).with_envs([
        ("PARTON_SMTP_HOST", "mail.example.com"),
        ("PARTON_SMTP_PORT", "2525"),
        ("PARTON_SMTP_SECURITY", "TLS"),
        ("PARTON_SMTP_USERNAME", "mailer"),
        ("PARTON_SMTP_PASSWORD", "hunter2"),
        ("PARTON_EMAIL_FROM", "App <noreply@example.com>"),
        ("PARTON_EMAIL_TEMPLATES", "/srv/emails"),
    ]))
    .await;
    let c = smtp(&loaf).unwrap();
    assert_eq!(c.host, "mail.example.com");
    assert_eq!(c.port, Some(2525));
    assert_eq!(c.security, SmtpSecurity::Tls);
    assert_eq!(c.username.as_deref(), Some("mailer"));
    assert_eq!(c.password.as_deref(), Some("hunter2"));
    assert_eq!(c.from, "App <noreply@example.com>");
    assert_eq!(
        loaf.get::<EmailSlice>().unwrap().templates(),
        Some(Path::new("/srv/emails"))
    );
}

#[tokio::test]
async fn the_old_names_are_aliases_and_the_canonical_name_wins() {
    let loaf = load(jam(EmailSlice::from_env()).with_envs([
        ("SMTP_HOST", "old.example.com"),
        ("SMTP_SECURITY", "starttls"),
        ("EMAIL_FROM", "old@example.com"),
        ("EMAIL_TEMPLATES", "/old"),
    ]))
    .await;
    let c = smtp(&loaf).unwrap();
    assert_eq!(
        (c.host.as_str(), c.from.as_str()),
        ("old.example.com", "old@example.com")
    );
    let sections = loaf.sections();
    let host = sections
        .iter()
        .flat_map(|s| &s.fields)
        .find(|f| f.info.field == "smtp_host")
        .unwrap();
    assert_eq!(host.alias_in_use(), Some("SMTP_HOST"));

    let loaf = load(jam(EmailSlice::from_env()).with_envs([
        ("SMTP_HOST", "old.example.com"),
        ("PARTON_SMTP_HOST", "new.example.com"),
        ("EMAIL_FROM", "old@example.com"),
        ("PARTON_EMAIL_FROM", "new@example.com"),
    ]))
    .await;
    let c = smtp(&loaf).unwrap();
    assert_eq!(
        (c.host.as_str(), c.from.as_str()),
        ("new.example.com", "new@example.com")
    );
}

#[tokio::test]
async fn the_builder_beats_the_environment() {
    let env = [
        ("PARTON_SMTP_HOST", "env.example.com"),
        ("PARTON_EMAIL_FROM", "env@example.com"),
        ("PARTON_EMAIL_TEMPLATES", "/env"),
    ];
    let built = EmailSlice::from_env()
        .smtp(SmtpConfig::new("code.example.com", "code@example.com"))
        .seed_dir("/code");
    let loaf = load(jam(built).with_envs(env)).await;
    assert_eq!(smtp(&loaf).unwrap().host, "code.example.com");
    assert_eq!(
        loaf.get::<EmailSlice>().unwrap().templates(),
        Some(Path::new("/code"))
    );
}

#[tokio::test]
async fn new_never_reads_the_environment() {
    let loaf = load(jam(EmailSlice::new()).with_envs([
        ("SMTP_HOST", "mail.example.com"),
        ("EMAIL_FROM", "noreply@example.com"),
        ("EMAIL_TEMPLATES", "/srv/emails"),
    ]))
    .await;
    assert!(smtp(&loaf).is_none());
    assert!(loaf.get::<EmailSlice>().unwrap().templates().is_none());
    // the section is still read (and checked) for the app
    let c = loaf.section::<EmailConfig>().unwrap();
    assert_eq!(c.smtp_host.as_deref(), Some("mail.example.com"));
}

#[tokio::test]
async fn bad_values_fail_from_env_at_load() {
    for (var, value) in [
        ("PARTON_SMTP_PORT", "smtp"),
        ("PARTON_SMTP_PORT", "70000"),
        ("PARTON_SMTP_SECURITY", "ssl"),
        ("SMTP_SECURITY", "ssl"),
    ] {
        let failures = testing::load_fails(jam(EmailSlice::from_env()).with_env(var, value)).await;
        assert_eq!(failures.len(), 1, "{var}");
        assert_eq!(failures[0].slice, "email");
        let msg = failures[0].error.to_string();
        assert!(msg.contains(var), "{var}: {msg}");
    }
}

#[tokio::test]
async fn new_loads_whatever_the_environment_holds() {
    // `new()` never reads or validates the section
    load(jam(EmailSlice::new()).with_envs([
        ("SMTP_PORT", "smtp"),
        ("SMTP_SECURITY", "ssl"),
        ("PARTON_SMTP_HOST", "mail.example.com"),
    ]))
    .await;
    load(jam(EmailSlice::fake()).with_env("PARTON_SMTP_PORT", "70000")).await;
}

#[tokio::test]
async fn a_host_without_a_from_address_fails_from_env_at_load() {
    let failures = testing::load_fails(
        jam(EmailSlice::from_env()).with_env("PARTON_SMTP_HOST", "mail.example.com"),
    )
    .await;
    assert_eq!(failures.len(), 1);
    assert!(
        failures[0]
            .error
            .to_string()
            .contains("PARTON_EMAIL_FROM is not set"),
        "{}",
        failures[0].error
    );
    let failures = testing::load_fails(jam(EmailSlice::from_env()).with_envs([
        ("PARTON_SMTP_HOST", "mail.example.com"),
        ("PARTON_EMAIL_FROM", "not an address"),
    ]))
    .await;
    assert!(
        failures[0].error.to_string().contains("From address"),
        "{}",
        failures[0].error
    );
}

#[tokio::test]
async fn whitespace_only_values_are_unset() {
    let loaf = load(jam(EmailSlice::from_env()).with_envs([
        ("PARTON_SMTP_HOST", "  "),
        ("PARTON_SMTP_PORT", " "),
        ("PARTON_SMTP_SECURITY", "\t"),
        ("PARTON_SMTP_PASSWORD", "   "),
        ("PARTON_EMAIL_FROM", " "),
        ("PARTON_EMAIL_TEMPLATES", " "),
    ]))
    .await;
    assert_eq!(
        *loaf.section::<EmailConfig>().unwrap(),
        EmailConfig::default()
    );
    assert!(smtp(&loaf).is_none());
    // a blank canonical name falls back to its alias
    let loaf = load(jam(EmailSlice::from_env()).with_envs([
        ("PARTON_SMTP_HOST", " "),
        ("SMTP_HOST", "old.example.com"),
        ("EMAIL_FROM", "old@example.com"),
    ]))
    .await;
    assert_eq!(smtp(&loaf).unwrap().host, "old.example.com");
}

#[tokio::test]
async fn the_password_is_never_printed() {
    let loaf = load(jam(EmailSlice::from_env()).with_envs([
        ("PARTON_SMTP_HOST", "localhost"),
        ("PARTON_SMTP_PASSWORD", "hunter2-secret"),
        ("PARTON_EMAIL_FROM", "noreply@example.com"),
    ]))
    .await;
    let c = loaf.section::<EmailConfig>().unwrap();
    assert!(!format!("{c:?}").contains("hunter2-secret"));
    assert!(!format!("{:?}", smtp(&loaf).unwrap()).contains("hunter2-secret"));
    let sections = loaf.sections();
    let password = sections
        .iter()
        .flat_map(|s| &s.fields)
        .find(|f| f.info.field == "smtp_password")
        .unwrap();
    assert!(password.info.secret);
    assert_eq!(password.value.as_deref(), Some("***"));
    assert!(!format!("{sections:?}").contains("hunter2-secret"));
}

fn plain_to(host: &str) -> [(&str, &str); 3] {
    [
        ("PARTON_SMTP_HOST", host),
        ("PARTON_SMTP_SECURITY", "none"),
        ("PARTON_EMAIL_FROM", "noreply@example.com"),
    ]
}

#[tokio::test]
async fn smtp_without_tls_off_the_machine_is_refused_in_production() {
    // PARTON_ENV unset: production
    let loaf = load(jam(EmailSlice::from_env()).with_envs(plain_to("mail.example.com"))).await;
    let report = parton_config::report(&loaf).await.unwrap();
    assert!(report.is_refused(), "{report}");
    let p = report.refusals().next().unwrap();
    assert_eq!(
        (p.slice.as_str(), p.setting.as_str()),
        ("email", "PARTON_SMTP_SECURITY")
    );
    let err = parton_config::enforce(&loaf).await.unwrap_err().to_string();
    assert!(err.contains("PARTON_SMTP_SECURITY"), "{err}");

    // configured in code: the same check
    let built = EmailSlice::new().smtp(
        SmtpConfig::new("mail.example.com", "noreply@example.com").security(SmtpSecurity::None),
    );
    let loaf = load(jam(built)).await;
    assert!(parton_config::report(&loaf).await.unwrap().is_refused());
}

#[tokio::test]
async fn smtp_without_tls_is_only_a_warning_outside_production() {
    let loaf = load(
        jam(EmailSlice::from_env())
            .with_envs(plain_to("mail.example.com"))
            .with_env("PARTON_ENV", "local"),
    )
    .await;
    let report = parton_config::report(&loaf).await.unwrap();
    assert!(!report.is_refused(), "{report}");
    assert_eq!(report.warnings().count(), 1, "{report}");
    parton_config::enforce(&loaf).await.unwrap();
}

#[tokio::test]
async fn smtp_without_tls_to_this_machine_or_with_tls_passes() {
    for host in ["localhost", "127.0.0.1", "::1"] {
        let loaf = load(jam(EmailSlice::from_env()).with_envs(plain_to(host))).await;
        let report = parton_config::report(&loaf).await.unwrap();
        assert!(report.problems.is_empty(), "{host}: {report}");
    }
    let loaf = load(jam(EmailSlice::from_env()).with_envs([
        ("PARTON_SMTP_HOST", "mail.example.com"),
        ("PARTON_EMAIL_FROM", "noreply@example.com"),
    ]))
    .await;
    assert!(parton_config::report(&loaf)
        .await
        .unwrap()
        .problems
        .is_empty());
}

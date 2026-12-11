//! `AxumSlice`'s config section (`AxumConfig`), read through the jam:
//! defaults, the `PARTON_*` names and their aliases, the builder beating the
//! environment, bad values failing the load, whitespace as unset, the Redis
//! URL never printed, and the production checks (`parton_config`): refused
//! in production, only warnings elsewhere.

use std::sync::Arc;
use std::time::Duration;

use axum::routing::get;
use axum::Router;
use parton_axum::{
    AxumConfig, AxumPartonConfig, AxumSlice, Cidr, ClientIp, SessionCookie, HTTP_ROUTES,
    MAX_CONNECTIONS_LIMIT,
};
use sandwich::{slice, Error, Jam, LoadError, Loaf};

fn jam() -> Jam {
    Jam::new("t").isolated_env()
}

fn cidrs(s: &str) -> Vec<Cidr> {
    Cidr::parse_list(s).unwrap()
}

async fn config(jam: Jam) -> Arc<AxumConfig> {
    let (loaf, report) = jam
        .with_env("PARTON_ENV", "testing")
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.section::<AxumConfig>().unwrap()
}

#[tokio::test]
async fn defaults_without_variables() {
    assert_eq!(*config(jam()).await, AxumConfig::default());
}

#[tokio::test]
async fn the_parton_names_are_read() {
    let c = config(jam().with_envs([
        ("PARTON_TRUSTED_PROXIES", "10.0.0.0/8 ::1"),
        ("PARTON_HTTP_MAX_CONNECTIONS", "0"),
        ("PARTON_HTTP_IDLE_TIMEOUT", "2m"),
        ("PARTON_REDIS_URL", "redis://cache:6379/0"),
    ]))
    .await;
    assert_eq!(c.trusted_proxies, Some(cidrs("10.0.0.0/8, ::1")));
    assert_eq!(c.max_connections, Some(0));
    assert_eq!(c.idle_timeout, Some(Duration::from_secs(120)));
    assert_eq!(
        c.redis_url.as_ref().map(|u| u.expose().as_str()),
        Some("redis://cache:6379/0")
    );
    // whole seconds, as before
    let c = config(jam().with_env("PARTON_HTTP_IDLE_TIMEOUT", " 0 ")).await;
    assert_eq!(c.idle_timeout, Some(Duration::ZERO));
}

#[tokio::test]
async fn the_old_names_are_aliases_and_the_parton_names_win() {
    let c = config(jam().with_envs([
        ("TRUSTED_PROXIES", "10.0.0.0/8"),
        ("REDIS_URL", "redis://old:6379"),
    ]))
    .await;
    assert_eq!(c.trusted_proxies, Some(cidrs("10.0.0.0/8")));
    assert_eq!(
        c.redis_url.as_ref().map(|u| u.expose().as_str()),
        Some("redis://old:6379")
    );

    let c = config(jam().with_envs([
        ("TRUSTED_PROXIES", "10.0.0.0/8"),
        ("PARTON_TRUSTED_PROXIES", "127.0.0.1"),
        ("REDIS_URL", "redis://old:6379"),
        ("PARTON_REDIS_URL", "redis://new:6379"),
    ]))
    .await;
    assert_eq!(c.trusted_proxies, Some(cidrs("127.0.0.1")));
    assert_eq!(
        c.redis_url.as_ref().map(|u| u.expose().as_str()),
        Some("redis://new:6379")
    );
}

#[tokio::test]
async fn whitespace_is_unset() {
    let c = config(jam().with_envs([
        ("PARTON_TRUSTED_PROXIES", "  "),
        ("PARTON_HTTP_MAX_CONNECTIONS", " "),
        ("PARTON_HTTP_IDLE_TIMEOUT", "\t"),
        ("PARTON_REDIS_URL", " \n"),
    ]))
    .await;
    assert_eq!(*c, AxumConfig::default());
}

#[tokio::test]
async fn bad_values_fail_the_load_naming_the_variable() {
    let too_many = (MAX_CONNECTIONS_LIMIT + 1).to_string();
    for (k, v) in [
        ("PARTON_TRUSTED_PROXIES", "10.0.0.0/8,nope"),
        ("TRUSTED_PROXIES", "10.0.0.0/33"),
        ("PARTON_HTTP_MAX_CONNECTIONS", "-1"),
        ("PARTON_HTTP_MAX_CONNECTIONS", too_many.as_str()),
        ("PARTON_HTTP_IDLE_TIMEOUT", "1.5"),
        ("PARTON_HTTP_IDLE_TIMEOUT", "8d"),
    ] {
        let (loaf, report) = jam()
            .with_env(k, v)
            .slice(AxumSlice::bind("127.0.0.1:0"))
            .load()
            .await
            .unwrap();
        let failure = report.failures.first().expect("the slice fails its load");
        assert!(
            matches!(failure.error, LoadError::Section { .. }),
            "{k}={v}: {:?}",
            failure.error
        );
        assert!(failure.error.to_string().contains(k), "{}", failure.error);
        assert!(loaf.get::<AxumSlice>().is_none());
    }
}

#[tokio::test]
async fn the_redis_url_is_never_printed() {
    let c = config(jam().with_env("PARTON_REDIS_URL", "redis://user:hunter2@cache:6379")).await;
    assert!(!format!("{c:?}").contains("hunter2"));
}

/// Answers the request's `ClientIp`.
struct Ip;

#[slice(name = "ip", depends(AxumSlice))]
impl Ip {
    #[on(HTTP_ROUTES)]
    async fn routes(self: Arc<Self>, r: Router<Loaf>) -> Result<Router<Loaf>, Error> {
        Ok(r.route("/ip", get(|ClientIp(ip): ClientIp| async move { ip })))
    }
}

/// The client address a request from 127.0.0.1 claiming `1.2.3.4` gets.
async fn client_ip(jam: Jam, axum: AxumSlice) -> String {
    let (loaf, report) = jam
        .with_env("PARTON_ENV", "testing")
        .slice(axum)
        .slice(Ip)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
    let ip = reqwest::Client::new()
        .get(format!("http://{addr}/ip"))
        .header("x-forwarded-for", "1.2.3.4")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    loaf.shutdown().await.unwrap();
    ip
}

#[tokio::test]
async fn the_environment_applies_and_the_builder_beats_it() {
    let trusted = || jam().with_env("TRUSTED_PROXIES", "127.0.0.1");
    // the variable: the proxy (127.0.0.1) is believed
    assert_eq!(
        client_ip(trusted(), AxumSlice::bind("127.0.0.1:0")).await,
        "1.2.3.4"
    );
    // the builder's empty list wins: the peer
    assert_eq!(
        client_ip(
            trusted(),
            AxumSlice::bind("127.0.0.1:0").trusted_proxies(Vec::new())
        )
        .await,
        "127.0.0.1"
    );
}

/// What the config checks say about `axum` in `env`.
async fn checks(jam: Jam, env: &str, axum: AxumSlice) -> parton_config::Report {
    let (loaf, report) = jam
        .with_env("PARTON_ENV", env)
        .slice(axum)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    parton_config::report(&loaf).await.unwrap()
}

fn mentions(report: &parton_config::Report, setting: &str) -> bool {
    report.problems.iter().any(|p| p.setting == setting)
}

#[tokio::test]
async fn a_session_cookie_that_is_not_secure_is_refused_in_production() {
    let insecure = || {
        AxumSlice::bind("127.0.0.1:0")
            .sessions_from_with(None, SessionCookie::default().secure(false))
    };
    let r = checks(jam(), "production", insecure()).await;
    assert!(r.is_refused(), "{r}");
    assert!(
        r.refusals().any(|p| p.setting == "SessionCookie::secure"),
        "{r}"
    );
    // and through sessions_from_env_with
    let r = checks(
        jam(),
        "production",
        AxumSlice::bind("127.0.0.1:0")
            .sessions_from_env_with(SessionCookie::default().secure(false)),
    )
    .await;
    assert!(r.is_refused(), "{r}");

    let r = checks(jam(), "local", insecure()).await;
    assert!(!r.is_refused(), "{r}");
    assert!(
        r.warnings().any(|p| p.setting == "SessionCookie::secure"),
        "{r}"
    );

    // Secure (the default) is fine
    let r = checks(
        jam(),
        "production",
        AxumSlice::bind("127.0.0.1:0").sessions_from(None),
    )
    .await;
    assert!(!mentions(&r, "SessionCookie::secure"), "{r}");
}

#[tokio::test]
async fn trusting_every_address_as_a_proxy_is_refused_in_production() {
    for (var, value) in [
        ("PARTON_TRUSTED_PROXIES", "10.0.0.0/8, 0.0.0.0/0"),
        ("TRUSTED_PROXIES", "::/0"),
    ] {
        let r = checks(
            jam().with_env(var, value),
            "production",
            AxumSlice::bind("127.0.0.1:0"),
        )
        .await;
        assert!(r.refusals().any(|p| p.setting == var), "{r}");
        let r = checks(
            jam().with_env(var, value),
            "local",
            AxumSlice::bind("127.0.0.1:0"),
        )
        .await;
        assert!(!r.is_refused(), "{r}");
        assert!(r.warnings().any(|p| p.setting == var), "{r}");
    }
    // from the builder, named by its method
    let r = checks(
        jam(),
        "production",
        AxumSlice::bind("127.0.0.1:0").trusted_proxies(cidrs("0.0.0.0/0")),
    )
    .await;
    assert!(
        r.refusals()
            .any(|p| p.setting == "AxumSlice::trusted_proxies"),
        "{r}"
    );
    // a proxy's own block is fine
    let r = checks(
        jam().with_env("PARTON_TRUSTED_PROXIES", "10.0.0.0/8"),
        "production",
        AxumSlice::bind("127.0.0.1:0"),
    )
    .await;
    assert!(r.problems.is_empty(), "{r}");
}

#[tokio::test]
async fn sessions_in_memory_from_the_environment_are_only_a_warning() {
    let r = checks(
        jam(),
        "production",
        AxumSlice::bind("127.0.0.1:0").sessions_from_env(),
    )
    .await;
    assert!(!r.is_refused(), "{r}");
    assert!(r.warnings().any(|p| p.setting == "PARTON_REDIS_URL"), "{r}");
}

/// Without the `redis` feature, a Redis URL for `sessions_from_env` fails
/// the load rather than keeping sessions in memory.
#[cfg(not(feature = "redis"))]
#[tokio::test]
async fn a_redis_url_without_the_feature_fails_the_load() {
    let (_, report) = jam()
        .with_env("REDIS_URL", "redis://cache:6379")
        .slice(AxumSlice::bind("127.0.0.1:0").sessions_from_env())
        .load()
        .await
        .unwrap();
    let failure = report.failures.first().expect("the slice fails its load");
    assert!(
        failure.error.to_string().contains("PARTON_REDIS_URL"),
        "{}",
        failure.error
    );
}

/// The section's values reach the server: the variables need no builder
/// call, and nothing set keeps the defaults (a start in production with no
/// variables has nothing to refuse).
#[tokio::test]
async fn a_slice_with_no_variables_starts_in_production() {
    let (loaf, report) = jam()
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn from_env_listens_on_parton_addr_or_its_alias() {
    let c = config(jam().with_env("ADDR", "localhost:8080")).await;
    assert_eq!(c.addr.as_deref(), Some("localhost:8080"));
    let c = config(jam().with_envs([("ADDR", "old:1"), ("PARTON_ADDR", "new:2")])).await;
    assert_eq!(c.addr.as_deref(), Some("new:2"));

    // the slice binds it at INITIALIZE
    let (loaf, report) = jam()
        .with_env("PARTON_ADDR", "127.0.0.1:0")
        .slice(AxumSlice::from_env())
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    let addr = loaf.get::<AxumSlice>().unwrap().local_addr().unwrap();
    assert!(addr.ip().is_loopback() && addr.port() != 0, "{addr}");
    loaf.shutdown().await.unwrap();

    for bad in ["3000", "localhost", ":80", "host:http"] {
        let (_, report) = jam()
            .with_env("PARTON_ADDR", bad)
            .slice(AxumSlice::from_env())
            .load()
            .await
            .unwrap();
        let failure = report.failures.first().expect("the slice fails its load");
        assert!(
            failure.error.to_string().contains("PARTON_ADDR"),
            "{bad}: {}",
            failure.error
        );
    }
}

#[tokio::test]
async fn blocks_that_together_cover_every_address_are_refused_and_broad_ones_warned() {
    // no single /0, but every IPv4 address
    let r = checks(
        jam().with_env("PARTON_TRUSTED_PROXIES", "0.0.0.0/1, 128.0.0.0/1"),
        "production",
        AxumSlice::bind("127.0.0.1:0"),
    )
    .await;
    assert!(
        r.refusals().any(|p| p.setting == "PARTON_TRUSTED_PROXIES"),
        "{r}"
    );
    // broader than a /8: a warning, even in production
    for blocks in ["10.0.0.0/7", "fd00::/12"] {
        let r = checks(
            jam().with_env("PARTON_TRUSTED_PROXIES", blocks),
            "production",
            AxumSlice::bind("127.0.0.1:0"),
        )
        .await;
        assert!(!r.is_refused(), "{r}");
        assert!(
            r.warnings().any(|p| p.setting == "PARTON_TRUSTED_PROXIES"),
            "{blocks}: {r}"
        );
    }
}

/// A canonical name set to only whitespace is unset: the alias is read.
#[tokio::test]
async fn whitespace_in_the_parton_name_falls_through_to_the_alias() {
    let c = config(jam().with_envs([
        ("PARTON_TRUSTED_PROXIES", " "),
        ("TRUSTED_PROXIES", "10.0.0.0/8"),
        ("PARTON_REDIS_URL", "\t"),
        ("REDIS_URL", "redis://old:6379"),
    ]))
    .await;
    assert_eq!(c.trusted_proxies, Some(cidrs("10.0.0.0/8")));
    assert_eq!(
        c.redis_url.as_ref().map(|u| u.expose().as_str()),
        Some("redis://old:6379")
    );
}

/// The jam's config report (`loaf.sections()`, what `parton config show`
/// prints): the Redis URL is `***` and the section's secret field has no
/// printable default; the URL's text never appears anywhere in it.
#[tokio::test]
async fn the_jams_report_never_shows_the_redis_url() {
    let (loaf, report) = jam()
        .with_envs([
            ("PARTON_ENV", "testing"),
            ("REDIS_URL", "redis://user:hunter2@cache:6379"),
        ])
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let sections = loaf.sections();
    let axum = sections
        .iter()
        .find(|s| s.name == AxumConfig::NAME)
        .expect("the axum section is in the report");
    let redis = axum
        .fields
        .iter()
        .find(|f| f.info.variable == "PARTON_REDIS_URL")
        .unwrap();
    assert!(redis.info.secret);
    assert_eq!(redis.value.as_deref(), Some("***"));
    assert_eq!(redis.alias_in_use(), Some("REDIS_URL"));
    assert!(redis.info.default.is_none_or(|d| d == "***"));
    assert!(!format!("{sections:?}").contains("hunter2"));
    // every other field has a value (defaults included)
    assert!(
        axum.fields
            .iter()
            .filter(|f| f.info.variable != "PARTON_TRUSTED_PROXIES")
            .all(|f| f.value.is_some()),
        "{:?}",
        axum.fields
    );
}

#[tokio::test]
async fn config_checks_off_contributes_none_and_starts_in_production() {
    let unchecked = || {
        AxumSlice::bind("127.0.0.1:0")
            .config_checks(false)
            .sessions_from_with(None, SessionCookie::default().secure(false))
    };
    let env = [("PARTON_TRUSTED_PROXIES", "0.0.0.0/0")];
    let r = checks(jam().with_envs(env), "production", unchecked()).await;
    assert!(!r.is_refused(), "{r}");
    assert!(!mentions(&r, "SessionCookie::secure"), "{r}");
    assert!(!mentions(&r, "PARTON_TRUSTED_PROXIES"), "{r}");

    // the same slice with its checks on is refused
    let r = checks(
        jam().with_envs(env),
        "production",
        unchecked().config_checks(true),
    )
    .await;
    assert!(r.is_refused(), "{r}");

    // and it starts in production (PARTON_ENV unset)
    let (loaf, report) = jam()
        .with_envs(env)
        .slice(unchecked())
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    loaf.shutdown().await.unwrap();

    // a value that does not parse still fails the load
    let (_, report) = jam()
        .with_env("PARTON_HTTP_MAX_CONNECTIONS", "-1")
        .slice(AxumSlice::bind("127.0.0.1:0").config_checks(false))
        .load()
        .await
        .unwrap();
    assert!(!report.failures.is_empty());
}

#[tokio::test]
async fn parton_names_only_ignores_the_generic_names() {
    // the generic names, even with values that would fail the load, are
    // neither read nor checked
    let generic = [
        ("ADDR", "not an address"),
        ("TRUSTED_PROXIES", "::/0"),
        ("REDIS_URL", "redis://someone-elses:6379"),
    ];
    let strict = || AxumSlice::bind("127.0.0.1:0").parton_names_only();
    let (loaf, report) = jam()
        .with_env("PARTON_ENV", "testing")
        .with_envs(generic)
        .with_env("PARTON_HTTP_MAX_CONNECTIONS", "7")
        .slice(strict().sessions_from_env())
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    let c = loaf.section::<AxumPartonConfig>().unwrap();
    assert_eq!(
        c.0,
        AxumConfig {
            max_connections: Some(7),
            ..AxumConfig::default()
        }
    );
    // REDIS_URL was not taken: sessions stay in memory (only a warning),
    // so the slice starts without a Redis
    loaf.start().await.unwrap();
    loaf.shutdown().await.unwrap();

    // TRUSTED_PROXIES=::/0 is not refused: it is not this slice's setting
    let r = checks(jam().with_envs(generic), "production", strict()).await;
    assert!(!r.is_refused(), "{r}");

    // the PARTON_* names are read and checked as before
    let r = checks(
        jam().with_env("PARTON_TRUSTED_PROXIES", "::/0"),
        "production",
        strict(),
    )
    .await;
    assert!(r.is_refused(), "{r}");
    let (_, report) = jam()
        .with_env("PARTON_ADDR", "nope")
        .slice(AxumSlice::from_env().parton_names_only())
        .load()
        .await
        .unwrap();
    let failure = report.failures.first().expect("a bad PARTON_ADDR fails");
    assert!(
        failure.error.to_string().contains("PARTON_ADDR"),
        "{}",
        failure.error
    );

    // without it, the same generic names fail the load
    let (_, report) = jam()
        .with_envs(generic)
        .slice(AxumSlice::bind("127.0.0.1:0"))
        .load()
        .await
        .unwrap();
    assert!(!report.failures.is_empty());
}

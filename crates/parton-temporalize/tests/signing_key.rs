//! The context signing key's rules (no services: SQLite in memory, and the
//! start is refused before any slice connects): an empty or whitespace-only
//! key fails the load everywhere and verifies nothing; a key shorter than
//! 32 bytes (or padded with whitespace) is refused in production by
//! temporalize's startup check, and only warned about elsewhere.

use parton_core::PartonContext;
use parton_data::DataSlice;
use parton_sea_orm::{ConnectOptions, SeaOrmSlice};
use parton_temporalize::{ContextSigner, TemporalizeSlice};
use sandwich::{testing, Jam};

fn jam(key: &[u8]) -> Jam {
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).sqlx_logging(false);
    Jam::new("signing-key")
        .isolated_env()
        .slice(SeaOrmSlice::new(opts))
        .slice(DataSlice::new())
        .slice(TemporalizeSlice::new(key.to_vec()))
}

#[tokio::test]
async fn an_empty_or_blank_key_fails_the_load() {
    for key in [&b""[..], b"   ", b"\n"] {
        for env in ["production", "local", "testing"] {
            let failures = testing::load_fails(jam(key).with_env("PARTON_ENV", env)).await;
            let f = failures
                .iter()
                .find(|f| f.slice == parton_temporalize::NAME)
                .unwrap_or_else(|| panic!("{key:?} in {env}: {failures:?}"));
            assert!(f.error.to_string().contains("is empty"), "{}", f.error);
        }
    }
}

#[tokio::test]
async fn an_empty_key_verifies_nothing() {
    for key in [&b""[..], b"  \t"] {
        let signer = ContextSigner::new(key.to_vec());
        let signed = signer.sign(&PartonContext::system(), None);
        assert!(signer.verify(&signed).is_err(), "{key:?}");
    }
}

#[tokio::test]
async fn a_short_key_is_refused_in_production() {
    let short = [b'k'; 31];
    let err = testing::start_fails(jam(&short)).await.to_string();
    assert!(
        err.contains(
            "[temporalize] PARTON_SIGNING_KEY: the context signing key is shorter than 32 bytes"
        ),
        "{err}"
    );
    let padded = b"0123456789abcdef0123456789abcdef\n";
    let err = testing::start_fails(jam(padded)).await.to_string();
    assert!(err.contains("has whitespace at either end"), "{err}");

    // elsewhere only a warning
    let loaf = testing::load(jam(&short).with_env("PARTON_ENV", "local")).await;
    let report = parton_config::report(&loaf).await.unwrap();
    assert!(!report.is_refused(), "{report}");
    assert_eq!(report.problems.len(), 1, "{report}");
    parton_config::enforce(&loaf).await.unwrap();

    // 32 bytes: nothing to say
    let loaf = testing::load(jam(b"0123456789abcdef0123456789abcdef")).await;
    assert!(parton_config::report(&loaf)
        .await
        .unwrap()
        .problems
        .is_empty());
}

fn env_jam() -> Jam {
    let mut opts = ConnectOptions::new("sqlite::memory:");
    opts.max_connections(1).sqlx_logging(false);
    Jam::new("signing-key")
        .isolated_env()
        .slice(SeaOrmSlice::new(opts))
        .slice(DataSlice::new())
        .slice(TemporalizeSlice::from_env())
}

#[tokio::test]
async fn from_env_reads_the_apps_signing_key_at_load() {
    // unset, empty or blank: the load fails naming the variable
    for vars in [&[][..], &[("PARTON_SIGNING_KEY", "  ")][..]] {
        let failures = testing::load_fails(
            env_jam()
                .with_env("PARTON_ENV", "testing")
                .with_envs(vars.iter().copied()),
        )
        .await;
        let f = failures
            .iter()
            .find(|f| f.slice == parton_temporalize::NAME)
            .unwrap_or_else(|| panic!("{vars:?}: {failures:?}"));
        assert!(
            f.error.to_string().contains("PARTON_SIGNING_KEY"),
            "{}",
            f.error
        );
    }

    // set: it signs with it, and a signer with the same key verifies
    let key = "0123456789abcdef0123456789abcdef";
    let loaf = testing::load(env_jam().with_env("PARTON_SIGNING_KEY", key)).await;
    let slice = loaf.get::<TemporalizeSlice>().unwrap();
    let signed = slice.sign(&PartonContext::system(), None);
    assert!(ContextSigner::new(key.as_bytes().to_vec())
        .verify(&signed)
        .is_ok());
    assert!(parton_config::report(&loaf)
        .await
        .unwrap()
        .problems
        .is_empty());

    // short: refused in production, like a key given in code
    let err = testing::start_fails(env_jam().with_env("PARTON_SIGNING_KEY", "short"))
        .await
        .to_string();
    assert!(err.contains("shorter than 32 bytes"), "{err}");
    assert!(!err.contains("short\""), "{err}");
}

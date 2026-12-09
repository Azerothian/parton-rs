//! `.env.example` is what `parton-server config example` prints, so it never
//! goes stale. Run with no environment and in an empty directory (no `.env`):
//! the output depends only on the sections' field metadata.
//!
//! To refresh it: `cargo run -p parton-server -- config example >
//! examples/parton-server/.env.example`.

use std::path::PathBuf;
use std::process::Command;

#[test]
fn env_example_matches_config_example() {
    let dir =
        std::env::temp_dir().join(format!("parton-server-env-example-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_parton-server"))
        .args(["config", "example"])
        .env_clear()
        .current_dir(&dir)
        .output()
        .unwrap();
    std::fs::remove_dir_all(&dir).ok();
    assert!(
        out.status.success(),
        "config example failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let generated = String::from_utf8(out.stdout).unwrap();
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".env.example");
    let committed = std::fs::read_to_string(&path).unwrap_or_default();
    assert!(
        committed == generated,
        "{} is stale; regenerate it with `cargo run -p parton-server -- config example > \
         examples/parton-server/.env.example`\n--- generated ---\n{generated}",
        path.display()
    );
}

#[test]
fn config_commands_answer_without_any_service() {
    let dir = std::env::temp_dir().join(format!("parton-server-config-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    // a .env file below the process environment; a secret in it never printed
    std::fs::write(
        dir.join(".env"),
        "PARTON_ENV=local\nPARTON_SIGNING_KEY=from-the-dotenv-file-0123456789abcdef\nDATABASE_URL=postgres://u:pa55word@db/app\n",
    )
    .unwrap();
    let run = |args: &[&str], vars: &[(&str, &str)]| {
        let out = Command::new(env!("CARGO_BIN_EXE_parton-server"))
            .args(args)
            .env_clear()
            .envs(vars.iter().copied())
            .current_dir(&dir)
            .output()
            .unwrap();
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        (out.status.code(), text)
    };

    let (code, out) = run(&["config", "show"], &[("PARTON_ENV", "testing")]);
    assert_eq!(code, Some(0), "{out}");
    // the process wins over .env
    assert!(
        out.contains("PARTON_ENV = testing  # env `PARTON_ENV`"),
        "{out}"
    );
    assert!(out.contains("PARTON_SIGNING_KEY = ***"), "{out}");
    assert!(out.contains("`.env` `PARTON_SIGNING_KEY`"), "{out}");
    assert!(out.contains("PARTON_DATABASE_URL = ***"), "{out}");
    assert!(
        !out.contains("from-the-dotenv-file") && !out.contains("pa55word"),
        "{out}"
    );

    // local: the old name and a typo only warn; nothing connects
    let (code, out) = run(
        &["config", "check"],
        &[
            ("PARTON_ENV", "local"),
            ("PARTON_SPICEDB_ENDPOINT", "http://s:50051"),
            ("PARTON_SPICEDB_PRESHARED_KEY", "k"),
            ("PARTON_DEBGU", "1"),
        ],
    );
    assert!(
        out.contains("`DATABASE_URL` is a deprecated name; use `PARTON_DATABASE_URL`"),
        "{out}"
    );
    assert!(
        out.contains(
            "`PARTON_DEBGU` is set but no config section reads it (did you mean `PARTON_DEBUG`?)"
        ),
        "{out}"
    );
    assert_eq!(code, Some(0), "{out}");

    // the process doesn't say non-production: `.env` is ignored, its
    // PARTON_ENV=local can't turn production off, and check says so
    let (code, out) = run(&["config", "check"], &[]);
    assert_eq!(code, Some(1), "{out}");
    assert!(out.contains("`.env` is present but ignored"), "{out}");
    assert!(out.contains("PARTON_ENV=production:"), "{out}");
    let (_, out) = run(&["config", "show", "parton"], &[]);
    assert!(out.contains("PARTON_ENV = production  # default"), "{out}");

    // production, nothing set: every missing setting, exit 1
    std::fs::remove_file(dir.join(".env")).unwrap();
    let (code, out) = run(&["config", "check"], &[]);
    assert_eq!(code, Some(1), "{out}");
    for want in [
        "PARTON_DATABASE_URL",
        "PARTON_SPICEDB_ENDPOINT",
        "PARTON_SIGNING_KEY",
    ] {
        assert!(out.contains(want), "missing {want} in:\n{out}");
    }
    std::fs::remove_dir_all(&dir).ok();
}

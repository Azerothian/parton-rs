//! Conformance against the real gqlize: golden files from
//! `conformance/regen.sh`.

use std::path::PathBuf;

use parton_gqlize::{Definition, Registry, SchemaOptions};
use serde_json::Value;

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/conformance")
}

fn load(name: &str) -> (Value, Value) {
    let read = |p: PathBuf| -> Value {
        serde_json::from_str(
            &std::fs::read_to_string(&p).unwrap_or_else(|e| panic!("{}: {e}", p.display())),
        )
        .unwrap()
    };
    (
        read(dir().join("fixtures").join(format!("{name}.json"))),
        read(dir().join("golden").join(format!("{name}.json"))),
    )
}

fn definitions(fixture: &Value) -> Vec<Definition> {
    serde_json::from_value(fixture["definitions"].clone()).expect("definitions parse")
}

/// Compare line by line, so a failure shows where the SDL first differs.
fn assert_sdl(name: &str, ours: &str, golden: &str) {
    if ours == golden {
        return;
    }
    let (a, b): (Vec<&str>, Vec<&str>) = (ours.lines().collect(), golden.lines().collect());
    let first = a
        .iter()
        .zip(&b)
        .position(|(x, y)| x != y)
        .unwrap_or(a.len().min(b.len()));
    let from = first.saturating_sub(5);
    let show = |v: &[&str]| v[from.min(v.len())..(first + 8).min(v.len())].join("\n");
    let out =
        PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("parton-gqlize-{name}.graphql"));
    std::fs::write(&out, ours).ok();
    panic!(
        "{name}: SDL differs at line {} (ours {} lines, gqlize {}); ours written to {}\n--- ours\n{}\n--- gqlize\n{}",
        first + 1,
        a.len(),
        b.len(),
        out.display(),
        show(&a),
        show(&b)
    );
}

fn sdl_matches(name: &str) {
    let (fixture, golden) = load(name);
    let registry = Registry::new(definitions(&fixture)).unwrap();
    let schema = parton_gqlize::build(&registry, &SchemaOptions::default());
    assert_sdl(name, &schema.sdl(), golden["sdl"].as_str().unwrap());
}

#[test]
fn basic_sdl() {
    sdl_matches("basic");
}

#[test]
fn types_sdl() {
    sdl_matches("types");
}

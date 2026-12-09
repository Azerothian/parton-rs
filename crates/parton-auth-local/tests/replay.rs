//! Replays the committed histories (`tests/histories`) of `setPassword`
//! offline (no server): a change that breaks its runs in flight fails
//! here. The histories are recorded by `auth_local.rs` with
//! `PARTON_RECORD_HISTORIES`; regenerate them only for a deliberate,
//! incompatible change.

#[test]
fn histories_replay() {
    let n = parton_temporal::replay::Replay::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/histories"
    ))
    .register(parton_auth_local::workflow::register_workflows)
    .run()
    .unwrap_or_else(|e| panic!("{e}"));
    assert!(n > 0);
}

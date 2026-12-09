//! Replays the committed histories (`tests/histories`) of the core
//! workflows (grant, assignRole, provisioning, syncStructure) offline (no
//! server): a change that breaks their runs in flight fails here. The
//! histories are recorded by `stack.rs` with `PARTON_RECORD_HISTORIES`;
//! regenerate them only for a deliberate, incompatible change.

#[test]
fn histories_replay() {
    let n = parton_temporal::replay::Replay::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/histories"
    ))
    .register(parton_workflows::register_workflows)
    .run()
    .unwrap_or_else(|e| panic!("{e}"));
    assert!(n > 0);
}

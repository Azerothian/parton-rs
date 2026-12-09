//! Replays the committed histories (`tests/histories`) of the email
//! workflows offline (no server): a change that breaks `sendEmail` or
//! `sweepEmails` runs in flight fails here. The histories are recorded by
//! `email.rs`'s `queued_emails_go_out_through_the_workflow` with
//! `PARTON_RECORD_HISTORIES`; regenerate them only for a deliberate,
//! incompatible change.

#[test]
fn histories_replay() {
    let n = parton_temporal::replay::Replay::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/histories"
    ))
    .register(parton_email::register_workflows)
    .run()
    .unwrap_or_else(|e| panic!("{e}"));
    assert!(n > 0);
}

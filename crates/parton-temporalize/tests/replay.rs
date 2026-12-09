//! Replays the committed histories (`tests/histories`) of temporalize's
//! generic workflows offline (no server): a temporalize bump that changes
//! what one of them schedules, and so breaks the runs in flight, fails
//! here. The histories are recorded by `temporalize.rs`'s
//! `records_every_generic_workflow` (`PARTON_RECORD_HISTORIES`); regenerate
//! them only for a deliberate, incompatible change.

use parton_temporal::replay::Replay;
use parton_temporal::{WorkerOptions, WorkflowRegistry};
use parton_temporalize::temporalize::temporal::{
    register_workflows, ClassMethodWorkflow, CountWorkflow, CreateWorkflow, CsvWorkflow,
    DestroyWorkflow, FindAllWorkflow, FindByPkWorkflow, FindOneWorkflow, FunctionWorkflow,
    InstanceMethodWorkflow, MutateWorkflow, SelectWorkflow, UpdateWorkflow,
};

#[test]
fn histories_replay() {
    // what the slice registers on the workflow queue (temporalize's own
    // function, which takes a worker's options only)
    let mut worker = WorkerOptions::new("parton.workflows").build();
    register_workflows(&mut worker).unwrap();
    let n = Replay::new(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/histories"))
        .register(|r| {
            r.workflow::<CreateWorkflow>()?
                .workflow::<FindAllWorkflow>()?
                .workflow::<FindOneWorkflow>()?
                .workflow::<FindByPkWorkflow>()?
                .workflow::<CountWorkflow>()?
                .workflow::<UpdateWorkflow>()?
                .workflow::<DestroyWorkflow>()?
                .workflow::<SelectWorkflow>()?
                .workflow::<ClassMethodWorkflow>()?
                .workflow::<InstanceMethodWorkflow>()?
                .workflow::<MutateWorkflow>()?
                .workflow::<CsvWorkflow>()?
                .workflow::<FunctionWorkflow>()?;
            Ok(())
        })
        .expect_types_of(&worker)
        .run()
        .unwrap_or_else(|e| panic!("{e}"));
    assert!(n >= 13, "{n}");
}

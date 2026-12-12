//! Workflow injection as an ormize plugin.
//!
//! [`WorkflowMutationsSlice`] adds a [`MutationPlugin`] to every slice's
//! models (`DATA_MODELS`): the writes of the models it claims, from any
//! engine (gqlize's GraphQL, a slice's own writer), run as temporalize's
//! `mutateWorkflow` on the models' queue instead of in the request (its
//! activity is the model's own, `<model-service>.mutate`: `note.mutate`):
//!
//! 1. the caller's context is signed (`parton-temporalize`'s signer: the
//!    user, and the site by id; the system as the system);
//! 2. the workflow's activity verifies it, rebuilds it from parton's data,
//!    runs the `TEMPORALIZE_REQUEST` waterfall, and writes (temporalize
//!    writes directly, so the plugin does not take it again), under RLS when
//!    `TemporalizeSlice::rls` is set;
//! 3. the rows it wrote come back as the mutation's result.
//!
//! CSV uploads to a claimed model run the same way (temporalize's
//! `csvWorkflow` and `<model-service>.csv`, the upload's rows in one
//! transaction).
//!
//! The workflows run on the workflow queue (`parton.workflows`), each
//! activity on its model's queue (`parton.<Model>`).
//!
//! **Bounded, truthfully.** The caller waits at most the call timeout
//! (`parton_temporal::call_timeout`, `PARTON_TEMPORAL_CALL_TIMEOUT`): the
//! workflow's execution timeout, its activity bounded by what is left, and
//! no commit within temporalize's margin of the activity's deadline, so a
//! write no worker finished in time never runs later. Each write runs
//! under a fenced workflow id (`parton_temporalize::fence`): on any
//! failure but a refusal (a timeout, a workflow the client lost track of:
//! a start or transport error, `ClientError::lost`; or the workflow's own
//! failure) the caller takes the write's fence, so a commit already under
//! way is waited for and a committed write is answered as done (with its
//! rows). Otherwise nothing was saved, then or later, and the answer is
//! `parton_temporal::NO_WORKER` for a timeout or a lost workflow, else the
//! failure's own answer (an input error keeps its words); if the commit
//! cannot be confirmed in time the answer is
//! `parton_temporal::OUTCOME_UNKNOWN`. The models' queues are in
//! `TEMPORAL_AWAITED` (a process polling none of them is warned about).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use gqlize::ormize::adapter::BoxFut;
use gqlize::ormize::plugin::{CsvCall, MutationCall, MutationPlugin};
use gqlize::ormize::read::Row;
use gqlize::ormize::OrmError;
use gqlize::Models;
use parton_core::{is_override, PartonContext, UserRef};
use parton_data::DATA_MODELS;
use parton_temporal::TemporalSlice;
use parton_temporalize::fence::{self, Fenced, WRITE_FENCE_PREFIX};
use parton_temporalize::temporalize::names::ErrorType;
use parton_temporalize::temporalize::names::{ActivityConfig, RetryConfig};
use parton_temporalize::temporalize::temporal::TemporalizeClient;
use parton_temporalize::temporalize::CsvUpload;
use parton_temporalize::{Op, Request, TemporalizeSlice};
use sandwich::{slice, Error, Loaf};
use serde_json::Value;

/// How many times a claimed write's activity is tried before its failure is
/// the mutation's answer.
pub const WRITE_ATTEMPTS: u32 = 3;

/// The activity options of a claimed write ([`WRITE_ATTEMPTS`] attempts,
/// 200 ms then 400 ms apart, a minute each), unless the request names its
/// own. Temporal's default retries for ever, and the request would wait for
/// ever on a write the database keeps refusing.
pub fn write_activity_options() -> ActivityConfig {
    ActivityConfig {
        start_to_close_timeout: Some(Duration::from_secs(60).into()),
        retry: Some(RetryConfig {
            initial_interval: Some(Duration::from_millis(200).into()),
            backoff_coefficient: Some(2.0),
            maximum_interval: Some(Duration::from_secs(2).into()),
            maximum_attempts: Some(WRITE_ATTEMPTS),
            non_retryable_error_types: Vec::new(),
        }),
        ..Default::default()
    }
}

/// ormize's wording of a write the caller's input made fail, as gqlize
/// answers it for writes that are not handed off: a constraint the database
/// refused (`Validation error`, `SQLITE_CONSTRAINT: …`) or a required field
/// left out (`notNull Violation: <Model>.<field> cannot be null`). No
/// database detail is in it.
fn is_input_message(m: &str) -> bool {
    m == "Validation error"
        || m.starts_with("SQLITE_CONSTRAINT: ")
        || m.starts_with("notNull Violation: ")
}

/// The plugin. See the [module docs](self).
pub struct WorkflowMutations {
    models: BTreeSet<String>,
    loaf: Loaf,
}

fn id_of(ctx: &Value, key: &str) -> Option<i64> {
    ctx.get(key)?.get("id")?.as_i64()
}

impl WorkflowMutations {
    async fn run(loaf: Loaf, call: MutationCall) -> Result<Vec<Row>, OrmError> {
        // nothing to write (gqlize runs a mutation field's JSON lists before
        // its CSV uploads, empty when only a CSV came): no workflow, which
        // temporalize would refuse as an empty mutation
        let a = &call.args;
        if a.create.is_empty()
            && a.update.is_empty()
            && a.delete.is_empty()
            && a.restore.is_empty()
            && a.select.is_empty()
        {
            return Ok(Vec::new());
        }
        let model = call.model.clone();
        Self::dispatch(loaf, Op::Mutate, model, call.context, |r| Request {
            mutation: Some(call.args),
            ..r
        })
        .await
    }

    async fn run_csv(loaf: Loaf, call: CsvCall) -> Result<Vec<Row>, OrmError> {
        let model = call.model.clone();
        Self::dispatch(loaf, Op::Csv, model, call.context, |r| Request {
            csv: Some(CsvUpload::new(call.op, call.rows).apply(call.apply)),
            ..r
        })
        .await
    }

    async fn dispatch(
        loaf: Loaf,
        op: Op,
        model: String,
        caller: Value,
        fill: impl FnOnce(Request) -> Request,
    ) -> Result<Vec<Row>, OrmError> {
        let call_context = caller;
        let unavailable =
            |what: &str| OrmError::msg(format!("workflow mutations: {what} is not available"));
        let temporalize = loaf
            .get::<TemporalizeSlice>()
            .ok_or_else(|| unavailable("temporalize"))?;
        let engine = temporalize
            .engine()
            .map_err(|_| unavailable("the temporalize engine"))?;
        let client = TemporalSlice::client_from_loaf(&loaf)
            .map_err(|_| unavailable("the temporal client"))?;
        // the caller, signed: who they are and the site; never their role
        // (the worker looks it up)
        let context = if is_override(&call_context) {
            temporalize.sign(&PartonContext::system(), None)
        } else {
            let base = match id_of(&call_context, "user") {
                Some(id) => PartonContext::user(UserRef {
                    id,
                    user_name: String::new(),
                    email: None,
                    role_id: None,
                }),
                None => PartonContext::anonymous(),
            };
            temporalize
                .signer()
                .sign_for_site(&base, None, id_of(&call_context, "site"))
        };
        let mut request = fill(Request::new(model.clone(), context));
        // the caller waits for the answer: a write that keeps failing (a
        // constraint the database checks, a hook's refusal) ends after a few
        // attempts instead of being retried for ever
        if request.activity_options.is_none() {
            request.activity_options = Some(write_activity_options());
        }
        let timeout = parton_temporal::call_timeout(&loaf);
        let t = TemporalizeClient::new(client, engine.queue_map().clone()).call_timeout(timeout);
        let workflow_id = fenced_id(&model, op);
        // the server closes the workflow at the timeout; the wait itself is
        // capped too (an unreachable server), and the fence tells the rest
        let out = tokio::time::timeout(
            timeout + WAIT_GRACE,
            t.run(op, request, Some(workflow_id.clone())),
        )
        .await
        .unwrap_or_else(|_| {
            Err(parton_temporalize::temporalize::temporal::ClientError::out_of_time())
        });
        let out = match out {
            Ok(v) => v,
            // anything but a refusal (out of time, a workflow the client
            // lost track of, the workflow's own failure) may have committed
            // or may still: the fence tells
            Err(e) if !e.refused() => {
                let caller = if is_override(&call_context) {
                    None
                } else {
                    id_of(&call_context, "user")
                };
                match fence::take(&loaf, &workflow_id, caller).await {
                    Fenced::Committed(v) => {
                        tracing::warn!(
                            model,
                            op = op.as_str(),
                            lost = e.lost(),
                            error = %e.message,
                            "workflow mutations: a write's call failed after it had committed; answered as done"
                        );
                        v
                    }
                    // provably nothing saved: a lost workflow is answered
                    // as one no worker finished in time
                    Fenced::Abandoned if e.lost() => {
                        tracing::warn!(
                            model,
                            op = op.as_str(),
                            error = %e.message,
                            "workflow mutations: lost track of a write's workflow; nothing was saved"
                        );
                        return Err(OrmError::msg(parton_temporal::NO_WORKER));
                    }
                    Fenced::Abandoned => return Err(failure(&model, op, e)),
                    Fenced::Unknown => {
                        tracing::error!(
                            model,
                            op = op.as_str(),
                            workflow_id,
                            lost = e.lost(),
                            error = %e.message,
                            "workflow mutations: a write's call failed and its outcome is unknown"
                        );
                        return Err(OrmError::msg(parton_temporal::OUTCOME_UNKNOWN));
                    }
                }
            }
            Err(e) => return Err(failure(&model, op, e)),
        };
        Ok(match out {
            Value::Array(rows) => rows
                .into_iter()
                .filter_map(|r| match r {
                    Value::Object(m) => Some(m),
                    _ => None,
                })
                .collect(),
            _ => Vec::new(),
        })
    }
}

/// How long past the call timeout a caller waits for the server's answer
/// before taking the write's fence itself.
const WAIT_GRACE: Duration = Duration::from_secs(5);

/// A fenced workflow id for one write (`parton-write-<Model>-<op>-…`).
fn fenced_id(model: &str, op: Op) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let nanos = parton_shared::now_nanos();
    format!(
        "{WRITE_FENCE_PREFIX}{model}-{}-{nanos:x}-{:x}-{:x}",
        op.as_str(),
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    )
}

/// The caller's answer for a failed workflow; the server log has the cause.
fn failure(
    model: &str,
    op: Op,
    e: parton_temporalize::temporalize::temporal::ClientError,
) -> OrmError {
    let op = op.as_str();
    match e.kind {
        // out of time (no worker, or it would have committed too late): the
        // fence has shown nothing was saved
        Some(ErrorType::Unavailable) => {
            tracing::warn!(
                model,
                op,
                "workflow mutations: no worker finished the write in time"
            );
            OrmError::msg(parton_temporal::NO_WORKER)
        }
        // a caller error keeps its message (the guards' wording)
        Some(kind) => {
            tracing::info!(model, op, kind = ?kind, error = %e.message, "workflow mutations: refused");
            OrmError::msg(format!("Not permitted: {}", e.message))
        }
        // the caller's input, as ormize words it for any writer: kept, as a
        // direct write would answer
        None if is_input_message(&e.message) => {
            tracing::info!(model, op, error = %e.message, "workflow mutations: the write was refused");
            OrmError::msg(e.message)
        }
        // anything else stays in the log: the caller learns only that it
        // failed
        None => {
            tracing::error!(
                model,
                op,
                cause = %e.message,
                "workflow mutations: the workflow failed (the caller is told only that)"
            );
            OrmError::msg("the mutation's workflow failed")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parton_temporalize::temporalize::temporal::ClientError;

    fn answer(kind: Option<ErrorType>, message: &str) -> String {
        failure("SiteRole", Op::Mutate, ClientError::new(kind, message)).message
    }

    #[test]
    fn input_errors_keep_their_wording_and_the_rest_is_generic() {
        let not_null = "notNull Violation: SiteRole.siteId cannot be null,\nnotNull Violation: SiteRole.roleId cannot be null";
        assert_eq!(answer(None, not_null), not_null);
        assert_eq!(answer(None, "Validation error"), "Validation error");
        assert_eq!(
            answer(Some(ErrorType::Forbidden), "no"),
            "Not permitted: no"
        );
        // a database or engine error never reaches the caller
        assert_eq!(
            answer(
                None,
                "error returned from database: relation \"x\" does not exist"
            ),
            "the mutation's workflow failed"
        );
        // out of time is never a refusal
        assert_eq!(
            answer(Some(ErrorType::Unavailable), "temporalize: no worker"),
            parton_temporal::NO_WORKER
        );
    }

    #[test]
    fn every_write_has_a_fenced_id_of_its_own() {
        let a = fenced_id("Config", Op::Mutate);
        assert!(a.starts_with("parton-write-Config-mutate-"), "{a}");
        assert_ne!(a, fenced_id("Config", Op::Mutate));
    }
}

impl MutationPlugin for WorkflowMutations {
    fn claims(&self, model: &str) -> bool {
        self.models.contains(model)
    }

    fn mutate(&self, call: MutationCall) -> BoxFut<'static, Result<Vec<Row>, OrmError>> {
        Box::pin(Self::run(self.loaf.clone(), call))
    }

    fn csv(&self, call: CsvCall) -> BoxFut<'static, Result<Vec<Row>, OrmError>> {
        Box::pin(Self::run_csv(self.loaf.clone(), call))
    }
}

/// Puts [`WorkflowMutations`] on every slice's models for `models`.
#[derive(Debug, Default)]
pub struct WorkflowMutationsSlice {
    models: BTreeSet<String>,
}

#[slice(name = "workflow-mutations", depends(TemporalizeSlice))]
impl WorkflowMutationsSlice {
    /// Run the writes of `models` (gqlize model names) as workflows.
    pub fn new<I, S>(models: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        WorkflowMutationsSlice {
            models: models.into_iter().map(Into::into).collect(),
        }
    }

    /// A request writing a claimed model waits on the model's queue (the
    /// workflow queue is the temporal slice's own).
    #[on(parton_temporal::TEMPORAL_AWAITED)]
    async fn awaited(
        self: Arc<Self>,
        loaf: Loaf,
        mut q: Vec<String>,
    ) -> Result<Vec<String>, Error> {
        let engine = loaf
            .get::<TemporalizeSlice>()
            .ok_or_else(|| Error::missing("temporalize"))?
            .engine()?;
        for m in &self.models {
            if let Some(queue) = engine.queue_map().queue_for(m) {
                if !q.iter().any(|x| x == queue) {
                    q.push(queue.to_string());
                }
            }
        }
        Ok(q)
    }

    #[on(DATA_MODELS)]
    async fn plugin(self: Arc<Self>, loaf: Loaf, models: Models) -> Result<Models, Error> {
        Ok(models.mutation_plugin(Arc::new(WorkflowMutations {
            models: self.models.clone(),
            loaf,
        })))
    }
}

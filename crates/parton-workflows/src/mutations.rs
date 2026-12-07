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
        let t = TemporalizeClient::new(client, engine.queue_map().clone());
        let out = t
            .run(op, request, None)
            .await
            .map_err(|e| failure(&model, op, e))?;
        Ok(out
            .as_array()
            .map(|rows| rows.iter().filter_map(|r| r.as_object().cloned()).collect())
            .unwrap_or_default())
    }
}

/// The caller's answer for a failed workflow; the server log has the cause.
fn failure(
    model: &str,
    op: Op,
    e: parton_temporalize::temporalize::temporal::ClientError,
) -> OrmError {
    let op = op.as_str();
    match e.kind {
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
    use parton_temporalize::temporalize::names::ErrorType;
    use parton_temporalize::temporalize::temporal::ClientError;

    fn answer(kind: Option<ErrorType>, message: &str) -> String {
        failure(
            "SiteRole",
            Op::Mutate,
            ClientError {
                kind,
                message: message.into(),
            },
        )
        .message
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

    #[on(DATA_MODELS)]
    async fn plugin(self: Arc<Self>, loaf: Loaf, models: Models) -> Result<Models, Error> {
        Ok(models.mutation_plugin(Arc::new(WorkflowMutations {
            models: self.models.clone(),
            loaf,
        })))
    }
}

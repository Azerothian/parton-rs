//! Workflow injection as an ormize plugin.
//!
//! [`WorkflowMutationsSlice`] adds a [`MutationPlugin`] to every slice's
//! models (`DATA_MODELS`): the writes of the models it claims, from any
//! engine (gqlize's GraphQL, a slice's own writer), run as temporalize's
//! `mutateWorkflow` on the models' queue instead of in the request:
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
//! `csvWorkflow`, the upload's rows in one transaction).
//!
//! Run a worker on `parton_temporalize::DEFAULT_QUEUE` (or the
//! `TemporalizeSlice::queue` you set).

use std::collections::BTreeSet;
use std::sync::Arc;

use gqlize::ormize::adapter::BoxFut;
use gqlize::ormize::plugin::{CsvCall, MutationCall, MutationPlugin};
use gqlize::ormize::read::Row;
use gqlize::ormize::OrmError;
use gqlize::Models;
use parton_core::{is_override, PartonContext, UserRef};
use parton_data::DATA_MODELS;
use parton_temporal::TemporalSlice;
use parton_temporalize::temporalize::temporal::TemporalizeClient;
use parton_temporalize::temporalize::CsvUpload;
use parton_temporalize::{Op, Request, TemporalizeSlice};
use sandwich::{slice, Error, Loaf};
use serde_json::Value;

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
        let request = fill(Request::new(model.clone(), context));
        let t = TemporalizeClient::new(client, engine.queue_map().clone());
        let out = t
            .run(op, request, None)
            .await
            .map_err(|e| match e.kind {
                // a caller error keeps its message (the guards' wording)
                Some(_) => OrmError::msg(format!("Not permitted: {}", e.message)),
                None => {
                    tracing::error!(error = %e, model = %model, "workflow mutations: the workflow failed");
                    OrmError::msg("the mutation's workflow failed")
                }
            })?;
        Ok(out
            .as_array()
            .map(|rows| rows.iter().filter_map(|r| r.as_object().cloned()).collect())
            .unwrap_or_default())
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

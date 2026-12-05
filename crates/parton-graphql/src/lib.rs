//! # parton-graphql
//!
//! parton's GraphQL, the TS `yoga` module, over [`parton_gqlize`]:
//!
//! - [`ContextSlice`] (`HTTP_LAYERS`): every request gets its
//!   [`PartonContext`] in its extensions: the signed-in user (a `UserRef` an
//!   outer auth layer put in the extensions, else the OIDC login's parton
//!   user id that `parton-workflows` recorded, else anonymous),
//!   the site from the `Host` header, and the user's role on that site,
//!   through `CONTEXT_CREATE`.
//! - [`graphql`] builds the `GqlizeSlice`: `/graphql.api` (the caller's role
//!   picks the schema, as `@parton/ui` expects), every slice's models from
//!   `DATA_MODELS`, one schema per role, Postgres row-level security
//!   (`parton_data::rls_config`), batching and GraphiQL.
//! - **Visibility**: which models a role's schema has comes from SpiceDB,
//!   through its ormize permission plugin
//!   ([`parton_spicedb::SpiceDbPermission`]: `model:<Name>#query` /
//!   `#mutate` granted to `role:<id>#member`). Rows are RLS's job.
//!   [`ModelSchemaSlice`] adds the `model` definition.
//! - **Admin roles** also get the system-only mutations `grant` and
//!   `assignRole`, which run `parton-workflows` as the system.

use std::sync::Arc;

use axum::extract::Request;
use axum::middleware::Next;
use axum::Router;
use gqlize::schema::ExtendField;
use gqlize::SchemaOptions;
use parton_axum::HTTP_LAYERS;
use parton_axum_oauth::MaybeAuthUser;
use parton_core::{role_hex, ContextRequest, PartonContext, UserRef};
use parton_data::{user, DataSlice};
use parton_gqlize::GqlizeSlice;
use parton_sea_orm::SeaOrmSlice;
use parton_spicedb::{AuthzSchema, SpiceDbPermission, SpiceDbSlice, SPICEDB_SCHEMA};
use parton_temporalize::TemporalizeSlice;
use parton_workflows::{Changes, Workflows, PARTON_USER_ID_CLAIM};
use sandwich::{slice, Error, Loaf};
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter};
use serde_json::Value;

/// Where parton serves GraphQL.
pub const PATH: &str = "/graphql.api";

/// Waterfall, once per role while the schemas are built: add query or
/// mutation extensions (`opts.extend_query.insert(..)`) to the role's
/// schema options.
pub const GRAPHQL_OPTIONS: sandwich::Event<SchemaOptions, parton_core::RoleRef> =
    sandwich::Event::new("graphql:options");

/// Adds `definition model { relation query: role#member  relation mutate: role#member }`.
#[derive(Debug, Default)]
pub struct ModelSchemaSlice;

#[slice(name = "parton-graphql-schema")]
impl ModelSchemaSlice {
    #[on(SPICEDB_SCHEMA)]
    async fn schema(self: Arc<Self>, s: AuthzSchema) -> Result<AuthzSchema, Error> {
        Ok(parton_spicedb::model_schema(s))
    }
}

/// The request's caller: a [`UserRef`] an earlier auth layer put in the
/// extensions, else the OIDC login's parton user (missing or disabled:
/// anonymous), on the request's host.
async fn caller(loaf: &Loaf, parts: &mut axum::http::request::Parts) -> PartonContext {
    let request = ContextRequest {
        hostname: parton_core::hostname(parts),
        site_id: None,
    };
    if let Some(u) = parts.extensions.get::<UserRef>().cloned() {
        return PartonContext::user(u)
            .create(loaf, request)
            .await
            .unwrap_or_else(|e| {
                tracing::error!(error = %e, "parton-graphql: building the request context failed");
                PartonContext::anonymous()
            });
    }
    let login = match <MaybeAuthUser as axum::extract::FromRequestParts<Loaf>>::from_request_parts(
        parts, loaf,
    )
    .await
    {
        Ok(MaybeAuthUser(u)) => u,
        Err(_) => None,
    };
    // the browser login recorded the parton user id; a bearer token is
    // matched by its subject (users are provisioned at login)
    let id = login
        .as_ref()
        .and_then(|u| u.claims.get(PARTON_USER_ID_CLAIM))
        .and_then(Value::as_i64)
        .and_then(|id| i32::try_from(id).ok());
    let mut base = PartonContext::anonymous();
    if let (Some(login), Ok(db)) = (&login, SeaOrmSlice::from_loaf(loaf)) {
        let found = match id {
            Some(id) => user::Entity::find_by_id(id).one(&db).await,
            None => {
                user::Entity::find()
                    .filter(user::Column::Subject.eq(login.subject.as_str()))
                    .one(&db)
                    .await
            }
        };
        if let Ok(Some(u)) = found {
            if !u.disabled {
                base = PartonContext::user(UserRef {
                    id: u.id.into(),
                    user_name: u.user_name,
                    email: u.email,
                    role_id: u.role_id.map(i64::from),
                });
            }
        }
    }
    match base.create(loaf, request).await {
        Ok(ctx) => ctx,
        Err(e) => {
            tracing::error!(error = %e, "parton-graphql: building the request context failed");
            PartonContext::anonymous()
        }
    }
}

/// Puts each request's [`PartonContext`] in its extensions.
#[derive(Debug, Default)]
pub struct ContextSlice;

#[slice(name = "parton-context", depends(DataSlice), allow(GRAPHQL_OPTIONS))]
impl ContextSlice {
    #[on(HTTP_LAYERS)]
    async fn layer(self: Arc<Self>, loaf: Loaf, app: Router) -> Result<Router, Error> {
        Ok(app.layer(axum::middleware::from_fn(
            move |req: Request, next: Next| {
                let loaf = loaf.clone();
                async move {
                    let (mut parts, body) = req.into_parts();
                    let ctx = caller(&loaf, &mut parts).await;
                    parts.extensions.insert(ctx);
                    next.run(Request::from_parts(parts, body)).await
                }
            },
        )))
    }
}

/// [`graphql`]'s options.
#[derive(Debug, Clone)]
pub struct GraphqlOptions {
    /// Role names whose schema has the system-only mutations.
    pub admin_roles: Vec<String>,
    /// The role requests run as under RLS.
    pub app_role: String,
    pub graphiql: bool,
    /// CSV uploads (`createCsv`, `csvImport`...) with these limits; off when
    /// `None`. A claimed model's uploads run as workflows.
    pub csv: Option<gqlize::ormize::csv::CsvLimits>,
}

impl Default for GraphqlOptions {
    fn default() -> Self {
        GraphqlOptions {
            admin_roles: Vec::new(),
            app_role: parton_data::APP_ROLE.into(),
            graphiql: true,
            csv: None,
        }
    }
}

fn system_context(loaf: &Loaf) -> Result<Value, String> {
    loaf.get::<TemporalizeSlice>()
        .map(|t| t.sign(&PartonContext::system(), None))
        .ok_or_else(|| "temporalize is not loaded".to_string())
}

fn strings(v: Option<&Value>) -> Vec<String> {
    v.and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|x| x.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

/// `grant(touch: [String!], delete: [String!]): String` and
/// `assignRole(userId: Int!, siteId: Int!, roleId: Int): String`.
fn admin_mutations(loaf: &Loaf) -> Vec<(String, ExtendField)> {
    let l1 = loaf.clone();
    let grant = ExtendField::new("String", move |call| {
        let loaf = l1.clone();
        async move {
            let changes = Changes {
                touch: strings(call.args.get("touch")),
                delete: strings(call.args.get("delete")),
            };
            let wf = Workflows::from_loaf(&loaf).map_err(|e| e.to_string())?;
            wf.grant(system_context(&loaf)?, changes)
                .await
                .map(Value::String)
                .map_err(|_| "the grant failed".to_string())
        }
    })
    .arg("touch", "[String!]")
    .arg("delete", "[String!]")
    .description("Touch / delete authorization relationships (system-only; runs a workflow).");
    let l2 = loaf.clone();
    let assign = ExtendField::new("String", move |call| {
        let loaf = l2.clone();
        async move {
            let int = |k: &str| call.args.get(k).and_then(Value::as_i64);
            let (Some(user), Some(site)) = (int("userId"), int("siteId")) else {
                return Err("userId and siteId are required".to_string());
            };
            let wf = Workflows::from_loaf(&loaf).map_err(|e| e.to_string())?;
            wf.assign_role(system_context(&loaf)?, user, site, int("roleId"))
                .await
                .map(Value::String)
                .map_err(|_| "the role assignment failed".to_string())
        }
    })
    .arg("userId", "Int!")
    .arg("siteId", "Int!")
    .arg("roleId", "Int")
    .description("Give a user one role (or none) on a site (system-only; runs a workflow).");
    vec![("grant".into(), grant), ("assignRole".into(), assign)]
}

/// parton's `GqlizeSlice` (see the [crate docs](crate)). Add it with
/// [`ContextSlice`], `ModelSchemaSlice`, `DataSlice`, the axum and SeaORM
/// slices, and (for the admin mutations) `TemporalizeSlice` and
/// `parton-workflows`.
pub fn graphql(options: GraphqlOptions) -> GqlizeSlice {
    let admins = Arc::new(options.admin_roles.clone());
    let csv = options.csv;
    GqlizeSlice::deferred(|loaf: Loaf| async move { parton_data::models(&loaf).await })
        .path(PATH)
        .graphiql(options.graphiql)
        .rls(parton_data::rls_config(&options.app_role))
        .context(|parts| {
            parts
                .extensions
                .get::<PartonContext>()
                .map(PartonContext::to_json)
                .unwrap_or_else(|| PartonContext::anonymous().to_json())
        })
        .select(|parts| {
            let ctx = parts.extensions.get::<PartonContext>()?;
            ctx.role.as_ref().map(|r| role_hex(r.id))
        })
        .variants(move |loaf: Loaf| {
            let admins = admins.clone();
            async move {
                let mut out = Vec::new();
                for role in parton_core::roles(&loaf).await? {
                    let authz = loaf
                        .get::<SpiceDbSlice>()
                        .ok_or_else(|| Error::missing("spicedb"))?
                        .authz()?;
                    let visibility = SpiceDbPermission::load(&authz, role.id)
                        .await
                        .map_err(Error::handler)?;
                    let mut opts = SchemaOptions {
                        permission: Some(Arc::new(visibility)),
                        csv,
                        ..Default::default()
                    };
                    if admins.contains(&role.name) {
                        opts.extend_mutation.extend(admin_mutations(&loaf));
                    }
                    let key = role_hex(role.id);
                    let opts = loaf.execute(GRAPHQL_OPTIONS, opts, role).await?;
                    out.push((key, opts));
                }
                Ok(out)
            }
        })
}

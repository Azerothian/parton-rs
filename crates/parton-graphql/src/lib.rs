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
//!   (`parton_data::rls_config`: every request runs as the app role, the
//!   system as the connecting role), batching and GraphiQL.
//! - **Visibility**: which models a role's schema has comes from SpiceDB,
//!   through its ormize permission plugin
//!   ([`parton_spicedb::SpiceDbPermission`]: `model:<Name>#query` /
//!   `#mutate` granted to `role:<id>#member`). Rows are RLS's job.
//!   [`ModelSchemaSlice`] adds the `model` definition. The schemas are
//!   rebuilt (and swapped in without holding up requests) after a `grant`,
//!   whenever SpiceDB's `model` / `model_field` relationships change
//!   ([`ContextSlice`] follows them), and every
//!   [`ContextSlice::refresh_every`].
//! - **Every role** (the anonymous site default included) gets
//!   `classMethods { User { getCurrentUser { .. } } }`, the caller's own
//!   user ([`parton_data::with_current_user`]), whether or not it may read
//!   the `User` model.
//! - **Admin roles** also get the mutations `grant` and `assignRole`, which
//!   run `parton-workflows` as the system, within limits ([`check_grant`]):
//!   `grant` only touches the relations [`GraphqlOptions::grantable`] lists
//!   (model, field and item grants by default), plus role membership
//!   (`site_role:<id>#member`) and site admins (`site:<id>#admin`) of sites
//!   the caller can `manage` ([`manages`]: the committed rows when role
//!   membership is row-owned, else SpiceDB); `assignRole` only on such a
//!   site.
//!   `mutate` on a system model (`Role`, `Site`, `SiteRole`:
//!   [`parton_data::SYSTEM_MODELS`]) is never granted: no role's schema
//!   writes them (the permission ignores such a grant anyway).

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
use parton_spicedb::{
    AuthzSchema, ChangeWatcher, Consistency, Object, Rel, SpiceDbPermission, SpiceDbSlice, Subject,
    SPICEDB_SCHEMA,
};
use parton_temporalize::TemporalizeSlice;
use parton_workflows::{Changes, Workflows, PARTON_USER_ID_CLAIM};
use sandwich::{slice, Error, Loaf};
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QuerySelect};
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
        type UserCols = (i32, String, Option<String>, Option<i32>, bool);
        let q = match id {
            Some(id) => user::Entity::find_by_id(id),
            None => user::Entity::find().filter(user::Column::Subject.eq(login.subject.as_str())),
        };
        let found = q
            .select_only()
            .columns([
                user::Column::Id,
                user::Column::UserName,
                user::Column::Email,
                user::Column::RoleId,
                user::Column::Disabled,
            ])
            .into_tuple::<UserCols>()
            .one(&db)
            .await;
        if let Ok(Some((uid, user_name, email, role_id, disabled))) = found {
            if !disabled {
                base = PartonContext::user(UserRef {
                    id: uid.into(),
                    user_name,
                    email,
                    role_id: role_id.map(i64::from),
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

/// Puts each request's [`PartonContext`] in its extensions, and keeps the
/// per-role schemas in step with SpiceDB (see the [crate docs](crate)).
pub struct ContextSlice {
    refresh_every: std::time::Duration,
    watcher: std::sync::Mutex<Option<Arc<ChangeWatcher>>>,
}

impl Default for ContextSlice {
    fn default() -> Self {
        Self::new()
    }
}

/// Rebuild what a role reaches from SpiceDB, now: every role's GraphQL
/// schema (and so its JTD document) and temporalize's permissions. Requests
/// keep the schema they picked until the new ones are swapped in.
pub async fn refresh_permissions(loaf: &Loaf) -> Result<(), Error> {
    if let Some(g) = loaf.get::<GqlizeSlice>() {
        g.rebuild_variants(loaf.clone()).await?;
    }
    if let Some(t) = loaf.get::<TemporalizeSlice>() {
        t.refresh_roles(loaf).await?;
    }
    Ok(())
}

#[slice(name = "parton-context", depends(DataSlice), allow(GRAPHQL_OPTIONS))]
impl ContextSlice {
    pub fn new() -> Self {
        ContextSlice {
            refresh_every: std::time::Duration::from_secs(300),
            watcher: std::sync::Mutex::new(None),
        }
    }

    /// Rebuild the schemas at least this often (default 5 minutes; new roles
    /// show up then), besides after each SpiceDB change to `model` /
    /// `model_field`.
    pub fn refresh_every(mut self, d: std::time::Duration) -> Self {
        self.refresh_every = d;
        self
    }

    /// Follow SpiceDB's `model` / `model_field` changes and rebuild the
    /// schemas after them (when gqlize and SpiceDB are loaded).
    #[on(sandwich::events::READY)]
    async fn follow(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        let (Some(spicedb), true) = (
            loaf.get::<SpiceDbSlice>(),
            loaf.get::<GqlizeSlice>().is_some(),
        ) else {
            return Ok(());
        };
        let authz = spicedb.authz()?;
        let weak = loaf.clone();
        let watcher = ChangeWatcher::spawn(
            authz,
            &parton_temporalize::PERMISSION_TYPES,
            self.refresh_every,
            move || {
                let loaf = weak.clone();
                async move {
                    match loaf.get::<GqlizeSlice>() {
                        Some(g) => g
                            .rebuild_variants(loaf.clone())
                            .await
                            .map_err(|e| e.to_string()),
                        None => Ok(()),
                    }
                }
            },
        );
        let old = self
            .watcher
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .replace(watcher);
        if let Some(old) = old {
            old.stop().await;
        }
        Ok(())
    }

    #[on(sandwich::events::SHUTDOWN)]
    async fn stop_following(self: Arc<Self>) -> Result<(), Error> {
        let watcher = self
            .watcher
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(w) = watcher {
            w.stop().await;
        }
        Ok(())
    }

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
    /// `(resource type, relation)` pairs the `grant` mutation may touch or
    /// delete on any object (default [`DEFAULT_GRANTABLE`]). Role membership
    /// (`site_role#member`) and site admins (`site#admin`) are allowed only on
    /// sites the caller can `manage`; everything else (structure such as
    /// `item#parent`, global `role#member`, ...) is refused.
    pub grantable: Vec<(String, String)>,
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
            grantable: DEFAULT_GRANTABLE
                .iter()
                .map(|(t, r)| (t.to_string(), r.to_string()))
                .collect(),
            app_role: parton_data::APP_ROLE.into(),
            graphiql: true,
            csv: None,
        }
    }
}

/// What the `grant` mutation may change on any object: model visibility,
/// field visibility, and item grants.
pub const DEFAULT_GRANTABLE: [(&str, &str); 7] = [
    ("model", "query"),
    ("model", "mutate"),
    ("model_field", "hide"),
    ("model_field", "readonly"),
    ("item", "viewer"),
    ("item", "editor"),
    ("item", "private_viewer"),
];

/// Whether the caller (a request context) can `manage` site `site_id`
/// (`site:<id>#manage`, which `parton-items` defines): what `assignRole`
/// (and `grant` of a site's role membership or admins) checks.
///
/// With row-owned role membership (a
/// [`RoleMembershipSlice`](parton_spicedb::membership::RoleMembershipSlice)
/// in the jam) and `site#manage` materialized, the answer is the committed
/// rows', as row-level security's (`parton_can`) and the role resolver's
/// (`RowRoles`): the materialized grants and memberships over the owner
/// connection, which a role change updates in its own transaction (the
/// copy trigger's provisional rows and revocation). So an admin promoted a
/// moment ago manages the site from the promotion's commit on, and one
/// demoted no longer does, whatever SpiceDB (behind the copy) says. Without
/// row-owned membership (SpiceDB owns it) the answer is SpiceDB's, at full
/// consistency. A failure to read either answers `false`.
pub async fn manages(loaf: &Loaf, ctx: &Value, site_id: &str) -> bool {
    let Some(user) = ctx
        .get("user")
        .and_then(|u| u.get("id"))
        .and_then(Value::as_i64)
    else {
        return false;
    };
    if let Some(answer) = manages_by_rows(loaf, user, site_id).await {
        return answer;
    }
    let Some(authz) = loaf.get::<SpiceDbSlice>().and_then(|s| s.authz().ok()) else {
        return false;
    };
    match authz
        .check(
            &Object::new("site", site_id),
            "manage",
            &Subject::user(user),
            Consistency::Full,
        )
        .await
    {
        Ok(b) => b,
        Err(e) => {
            tracing::warn!(error = %e, "parton-graphql: checking site manage failed");
            false
        }
    }
}

/// [`manages`] from the materialized rows, when role membership is
/// row-owned and the running materializer materializes `site#manage`;
/// `None` otherwise (SpiceDB answers).
async fn manages_by_rows(loaf: &Loaf, user: i64, site_id: &str) -> Option<bool> {
    parton_spicedb::membership::row_membership(loaf)?;
    let m = loaf.get::<parton_spicedb::MaterializerSlice>()?;
    let materialized = m
        .targets()
        .iter()
        .any(|(t, ps)| t == "site" && ps.iter().any(|p| p == "manage"));
    if !materialized {
        return None;
    }
    let Ok(db) = SeaOrmSlice::from_loaf(loaf) else {
        return Some(false);
    };
    // `parton_can('site', ARRAY[site], 'manage')` for `user`
    let row = sea_orm::ConnectionTrait::query_one_raw(
        &db,
        sea_orm::Statement::from_sql_and_values(
            sea_orm::DbBackend::Postgres,
            "SELECT EXISTS (SELECT 1 FROM authz_grant g JOIN authz_member m ON m.set_id = g.set_id \
             WHERE g.resource_type = 'site' AND g.resource_id = $1 AND g.permission = 'manage' \
             AND m.user_id IN ($2, '*')) AS ok",
            [site_id.to_string().into(), user.to_string().into()],
        ),
    )
    .await;
    match row {
        Ok(r) => Some(
            r.and_then(|r| r.try_get::<bool>("", "ok").ok())
                .unwrap_or(false),
        ),
        Err(e) => {
            tracing::warn!(error = %e, "parton-graphql: reading site manage from the rows failed");
            Some(false)
        }
    }
}

/// The site a site role belongs to.
async fn site_of_site_role(loaf: &Loaf, id: &str) -> Option<String> {
    let id: i32 = id.parse().ok()?;
    let db = SeaOrmSlice::from_loaf(loaf).ok()?;
    parton_data::site_role::Entity::find_by_id(id)
        .one(&db)
        .await
        .ok()
        .flatten()
        .map(|sr| sr.site_id.to_string())
}

/// The object types whose ids are parton's own rows' integer ids (`users`,
/// `roles`, `sites`, `site_roles`): a relationship naming one must name an
/// existing row by its canonical id.
const ROW_TYPES: [&str; 4] = ["user", "role", "site", "site_role"];

/// An object id as SpiceDB takes it (`[a-zA-Z0-9/_|\-=+]`, up to 1024
/// characters) that cannot be mistaken for another object: a number is
/// written without a sign or leading zeros (SpiceDB compares ids as text,
/// so `site_role:042` is not `site_role:42`), and the ids of [`ROW_TYPES`]
/// are such numbers.
pub fn canonical_object_id(ty: &str, id: &str) -> bool {
    let spicedb = !id.is_empty()
        && id.len() <= 1024
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"/_|-=+".contains(&b));
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let canonical_number = |s: &str| digits(s) && (s == "0" || !s.starts_with('0'));
    // a signed number is never canonical
    let signed = id.strip_prefix(['+', '-']).is_some_and(digits);
    let number_ok = !digits(id) || canonical_number(id);
    let row_ok = !ROW_TYPES.contains(&ty) || (canonical_number(id) && id.parse::<i32>().is_ok());
    spicedb && !signed && number_ok && row_ok
}

/// Whether SpiceDB's schema takes `rel`: its resource type exists and has
/// the relation (not a permission), the relation allows the subject's type
/// (a plain object, `type:*` or `type#relation`, exactly as written in the
/// definition), and every id is canonical ([`canonical_object_id`]).
/// Returns why not.
pub fn check_relationship(schema: &AuthzSchema, rel: &Rel) -> Result<(), String> {
    use parton_spicedb::model::SubjectType;
    let (ty, relation) = (rel.resource.ty.as_str(), rel.relation.as_str());
    if !schema.types().iter().any(|t| t == ty) {
        return Err(format!(
            "invalid relationship {rel}: there is no type `{ty}`"
        ));
    }
    let Some(allowed) = schema.relation_subjects(ty, relation) else {
        return Err(format!(
            "invalid relationship {rel}: `{ty}` has no relation `{relation}`"
        ));
    };
    let subject = &rel.subject;
    let sty = subject.object.ty.as_str();
    let wildcard = subject.object.id == "*";
    let fits = allowed.iter().any(|a| match (a, &subject.relation) {
        (SubjectType::Type(t), None) => t == sty && !wildcard,
        (SubjectType::Wildcard(t), None) => t == sty && wildcard,
        (SubjectType::Set(t, r), Some(sr)) => t == sty && r == sr && !wildcard,
        _ => false,
    });
    if !fits {
        let written = match (&subject.relation, wildcard) {
            (_, true) => format!("{sty}:*"),
            (Some(r), _) => format!("{sty}#{r}"),
            (None, _) => sty.to_string(),
        };
        return Err(format!(
            "invalid relationship {rel}: `{ty}#{relation}` does not take `{written}` subjects"
        ));
    }
    if !canonical_object_id(ty, &rel.resource.id) {
        return Err(format!(
            "invalid relationship {rel}: `{}` is not a {ty} id",
            rel.resource.id
        ));
    }
    if !wildcard && !canonical_object_id(sty, &subject.object.id) {
        return Err(format!(
            "invalid relationship {rel}: `{}` is not a {sty} id",
            subject.object.id
        ));
    }
    Ok(())
}

/// Whether the row of a [`ROW_TYPES`] object exists (other types: yes).
async fn row_exists(loaf: &Loaf, ty: &str, id: &str) -> Result<bool, String> {
    use sea_orm::PaginatorTrait;
    let Ok(id) = id.parse::<i32>() else {
        return Ok(!ROW_TYPES.contains(&ty));
    };
    let db = SeaOrmSlice::from_loaf(loaf).map_err(|e| e.to_string())?;
    let n = match ty {
        "user" => user::Entity::find_by_id(id).count(&db).await,
        "role" => parton_data::role::Entity::find_by_id(id).count(&db).await,
        "site" => parton_data::site::Entity::find_by_id(id).count(&db).await,
        "site_role" => {
            parton_data::site_role::Entity::find_by_id(id)
                .count(&db)
                .await
        }
        _ => return Ok(true),
    };
    n.map(|n| n > 0).map_err(|e| e.to_string())
}

/// [`check_relationship`] against the schema the slices declared, then
/// the rows it names: a user, role, site or site role must exist. Returns
/// why not (a database failure says so, without the details).
pub async fn validate_relationship(loaf: &Loaf, rel: &Rel) -> Result<(), String> {
    let schema = loaf
        .get::<SpiceDbSlice>()
        .ok_or_else(|| "the spicedb slice is not loaded".to_string())?
        .schema()
        .map_err(|e| e.to_string())?;
    check_relationship(&schema, rel)?;
    for (ty, id) in [
        (rel.resource.ty.as_str(), rel.resource.id.as_str()),
        (
            rel.subject.object.ty.as_str(),
            rel.subject.object.id.as_str(),
        ),
    ] {
        if id == "*" {
            continue;
        }
        match row_exists(loaf, ty, id).await {
            Ok(true) => {}
            Ok(false) => return Err(format!("invalid relationship {rel}: there is no {ty} {id}")),
            Err(e) => {
                tracing::warn!(error = %e, "parton-graphql: checking a relationship's rows");
                return Err(format!("could not check the relationship {rel}"));
            }
        }
    }
    Ok(())
}

/// Whether the caller `ctx` (an admin role's request) may make the change
/// `rel` through the `grant` mutation: a relationship SpiceDB's schema takes
/// whose rows exist ([`validate_relationship`]), and then an allowlisted
/// `(type, relation)` ([`GraphqlOptions::grantable`]), or role membership /
/// site admin on a site the caller can `manage`. Returns the refusal
/// otherwise, before anything is written.
pub async fn check_grant(
    loaf: &Loaf,
    ctx: &Value,
    grantable: &[(String, String)],
    rel: &Rel,
) -> Result<(), String> {
    validate_relationship(loaf, rel).await?;
    let (ty, relation) = (rel.resource.ty.as_str(), rel.relation.as_str());
    // the system models are the deployment's configuration: no role writes
    // them (parton_data::SYSTEM_MODELS), so no one grants that
    if ty == "model" && relation == "mutate" && parton_data::is_system_model(&rel.resource.id) {
        return Err(format!(
            "not allowed: {rel}: {} is written only by the system",
            rel.resource.id
        ));
    }
    // row-owned membership: the rows are its source (assignRole)
    if let Some(refused) = parton_spicedb::membership::refuse_membership_grant(loaf, rel) {
        return Err(refused);
    }
    if grantable.iter().any(|(t, r)| t == ty && r == relation) {
        return Ok(());
    }
    let site = match (ty, relation) {
        ("site_role", "member") => site_of_site_role(loaf, &rel.resource.id).await,
        ("site", "admin") => Some(rel.resource.id.clone()),
        _ => None,
    };
    match site {
        Some(site) if manages(loaf, ctx, &site).await => Ok(()),
        _ => Err(format!("not allowed: {rel}")),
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
fn admin_mutations(
    loaf: &Loaf,
    grantable: Arc<Vec<(String, String)>>,
) -> Vec<(String, ExtendField)> {
    let l1 = loaf.clone();
    let grant = ExtendField::new("String", move |call| {
        let loaf = l1.clone();
        let grantable = grantable.clone();
        async move {
            let changes = Changes {
                touch: strings(call.args.get("touch")),
                delete: strings(call.args.get("delete")),
            };
            for s in changes.touch.iter().chain(&changes.delete) {
                let rel = s
                    .parse::<Rel>()
                    .map_err(|_| format!("not a relationship: {s}"))?;
                check_grant(&loaf, &call.context, &grantable, &rel).await?;
            }
            let wf = Workflows::from_loaf(&loaf).map_err(|e| e.to_string())?;
            let revision = wf
                .grant(system_context(&loaf)?, changes)
                .await
                .map_err(|e| {
                    tracing::warn!(error = %e, "parton-graphql: grant");
                    "the grant failed".to_string()
                })?;
            // the caller's next request sees the new permissions
            if let Err(e) = refresh_permissions(&loaf).await {
                tracing::warn!(error = %e, "parton-graphql: refreshing permissions after a grant");
            }
            Ok(Value::String(revision))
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
            if !manages(&loaf, &call.context, &site.to_string()).await {
                return Err(format!("not allowed: you do not manage site {site}"));
            }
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
    let grantable = Arc::new(options.grantable.clone());
    let csv = options.csv;
    GqlizeSlice::deferred_registry(|loaf: Loaf| async move { parton_data::registry(&loaf).await })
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
            let grantable = grantable.clone();
            async move {
                use futures::stream::{self, StreamExt, TryStreamExt};
                let authz = loaf
                    .get::<SpiceDbSlice>()
                    .ok_or_else(|| Error::missing("spicedb"))?
                    .authz()?;
                let roles = parton_core::roles(&loaf).await?;
                // Load each role's SpiceDB visibility concurrently instead of
                // 5 * N_roles sequential RPCs.
                let loaded: Vec<(parton_core::RoleRef, SpiceDbPermission)> = stream::iter(roles)
                    .map(|role| {
                        let authz = authz.clone();
                        async move {
                            let vis = SpiceDbPermission::load(&authz, role.id)
                                .await
                                .map_err(Error::handler)?;
                            Ok::<_, Error>((role, vis))
                        }
                    })
                    .buffered(8)
                    .try_collect()
                    .await?;
                let mut out = Vec::with_capacity(loaded.len());
                for (role, visibility) in loaded {
                    // every role gets `classMethods.User.getCurrentUser`
                    let mut opts = parton_data::with_current_user(SchemaOptions {
                        permission: Some(Arc::new(visibility)),
                        csv,
                        ..Default::default()
                    });
                    if admins.contains(&role.name) {
                        opts.extend_mutation
                            .extend(admin_mutations(&loaf, grantable.clone()));
                    }
                    let key = role_hex(role.id);
                    let opts = loaf.execute(GRAPHQL_OPTIONS, opts, role).await?;
                    out.push((key, opts));
                }
                Ok(out)
            }
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use parton_spicedb::Definition;

    fn schema() -> AuthzSchema {
        parton_spicedb::base_schema(AuthzSchema::new())
            .definition(
                Definition::new("model")
                    .relation("query", &["role#member"])
                    .permission("read", &["query"]),
            )
            .definition(
                Definition::new("item").relation("viewer", &["user", "user:*", "role#member"]),
            )
    }

    #[test]
    fn relationships_are_checked_against_the_schema() {
        let s = schema();
        let check = |r: &str| check_relationship(&s, &r.parse::<Rel>().unwrap());
        for ok in [
            "model:Client#query@role:2#member",
            "item:7#viewer@user:5",
            "item:7#viewer@user:*",
            "item:a-b_c#viewer@role:0#member",
            "site_role:3#member@user:42",
        ] {
            assert_eq!(check(ok), Ok(()), "{ok}");
        }
        for (bad, why) in [
            // the subject type the relation does not take
            ("model:Client#query@user:5", "does not take `user` subjects"),
            ("model:Client#query@role:2", "does not take `role` subjects"),
            (
                "model:Client#query@role:2#viewer",
                "does not take `role#viewer`",
            ),
            ("site_role:3#member@user:*", "does not take `user:*`"),
            (
                "site_role:3#member@role:1#member",
                "does not take `role#member`",
            ),
            // a permission is not a relation, an unknown type or relation
            ("model:Client#read@role:2#member", "has no relation `read`"),
            (
                "model:Client#mutate@role:2#member",
                "has no relation `mutate`",
            ),
            ("nothing:1#member@user:5", "there is no type `nothing`"),
            // ids that are not the rows they look like
            ("site_role:042#member@user:42", "is not a site_role id"),
            ("site_role:3#member@user:007", "is not a user id"),
            ("site_role:3#member@user:abc", "is not a user id"),
            (
                "site_role:99999999999#member@user:1",
                "is not a site_role id",
            ),
            ("item:+4#viewer@user:5", "is not a item id"),
            ("item:007#viewer@user:5", "is not a item id"),
        ] {
            let e = check(bad).expect_err(bad);
            assert!(e.contains(why), "{bad}: {e}");
        }
        assert!(canonical_object_id("model", "Client"));
        assert!(canonical_object_id("function", "users/create"));
        assert!(!canonical_object_id("item", "a b"));
        assert!(!canonical_object_id("item", ""));
    }
}

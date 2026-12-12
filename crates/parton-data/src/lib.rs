//! # parton-data
//!
//! The TS parton's `data` module as a sandwich slice over `parton-sea-orm`
//! and ormize, plus its two small helpers:
//!
//! - [`DataSlice`]: the `roles`, `users`, `sites`, `site_roles` and
//!   `configs` tables ([`entities`]); the [`DATA_MODELS`] waterfall that
//!   gathers every slice's gqlize models; [`parton_core::ROLES`] from the
//!   database; and [`parton_core::CONTEXT_CREATE`], which gives a request
//!   its site (by id or hostname), role (the user's on that site, from the
//!   [`RoleResolver`] — SpiceDB in `parton-spicedb` — else the site's
//!   default) and site role. Sites, site roles and roles are cached
//!   ([`DataSlice::cache_ttl`]); [`DataSlice::invalidate`] drops the cache.
//!   There are no role documents: what a role may do is SpiceDB's.
//!   `Role`, `Site` and `SiteRole` are [`SYSTEM_MODELS`]: the deployment's
//!   configuration, written by the system only (`parton-authz`'s file,
//!   [`RoleUpsertSlice`], a migration), never by a request role.
//! - [`RoleUpsertSlice`]: creates missing roles by name on `DB_READY`.
//! - [`FieldHashSlice`]: keeps `docHash` in step with `doc` on gqlize writes.
//!
//! ```no_run
//! use parton_data::{DataSlice, RoleUpsertSlice};
//! use parton_sea_orm::SeaOrmSlice;
//! use sandwich::Jam;
//! # async fn run() -> Result<(), sandwich::Error> {
//! let (loaf, _) = Jam::new("app")
//!     .slice(SeaOrmSlice::from_url("sqlite::memory:"))
//!     .slice(DataSlice::new())
//!     .slice(RoleUpsertSlice::new().role("public"))
//!     .load()
//!     .await?;
//! loaf.start().await
//! # }
//! ```

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use gqlize::ormize::describe;
use gqlize::Models;
use parton_core::{
    ContextRequest, PartonContext, RoleRef, SiteRef, SiteRoleRef, CONTEXT_CREATE, ROLES,
};
use parton_sea_orm::{Db, SeaOrmSlice, DB_READY, DB_SCHEMA};
use sandwich::{slice, Dep, Error, Event, Loaf, ResultExt};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, EntityTrait, IdenStatic, Iterable, QueryFilter, SchemaBuilder,
    Set,
};
use serde_json::Value;

pub mod current_user;
pub mod entities;
pub mod extend;
pub mod rls;

pub use current_user::{with_current_user, CurrentUserGate};
pub use entities::{config, role, site, site_role, user};
pub use extend::{
    extensions, registry, ColumnExt, ModelExtension, ModelExtensions, DATA_MODEL_EXTENSIONS,
};
pub use gqlize::ormize::definition::DataType;
pub use rls::{enforced, request_txn, request_txn_json, rls_config, SystemDb, APP_ROLE};

/// The slice name.
pub const NAME: &str = "data";

/// Waterfall: every slice adds its gqlize models (`models.model(describe::<E>("Name"))`)
/// and global hooks. [`DataSlice`] adds `Role`, `User`, `Site`, `SiteRole`
/// and `Config`. Read the result with [`models`].
pub const DATA_MODELS: Event<Models> = Event::new("data:models");

/// Every slice's gqlize models, from [`DATA_MODELS`].
pub async fn models(loaf: &Loaf) -> Result<Models, Error> {
    loaf.execute(DATA_MODELS, Models::new(), ()).await
}

/// The gqlize models of the [`entities`] (without `getCurrentUser`, which
/// needs [`DataSlice`]'s connection).
pub fn data_models(models: Models) -> Models {
    CORE_MODELS
        .iter()
        .fold(models, |m, (name, _)| core_model_default(name, m, None))
}

/// parton's core models and their tables, in registration order.
pub const CORE_MODELS: [(&str, &str); 5] = [
    ("Role", "roles"),
    ("User", "users"),
    ("Site", "sites"),
    ("SiteRole", "site_roles"),
    ("Config", "configs"),
];

/// The core models whose rows are the deployment's configuration: roles,
/// sites and which roles a site has (with the SpiceDB relationships that
/// hang off them: `site_role:<id>#member`, `site:<id>#admin`, the model
/// grants of `role:<id>#member`). Only the system writes them (in a parton
/// deployment, `parton-authz`'s file); no request role is ever given
/// `mutate` on them, whatever its grants say (`parton-spicedb`'s permission
/// never answers it, `parton-authz` refuses it in a file, the admin `grant`
/// mutation refuses to write it), so a role's GraphQL schema has no
/// create / update / delete for them, nor nested writes into them. They
/// stay readable as granted. Users are assigned to a site's roles with
/// `assignRole`, not by writing these rows.
pub const SYSTEM_MODELS: [&str; 3] = ["Role", "Site", "SiteRole"];

/// Whether `model` is one of the [`SYSTEM_MODELS`].
pub fn is_system_model(model: &str) -> bool {
    SYSTEM_MODELS.contains(&model)
}

/// One core model's default description.
fn core_model_default(name: &str, models: Models, db: Option<&current_user::DbCell>) -> Models {
    match name {
        "Role" => models.model(
            describe::<role::Entity>("Role")
                .has_many("users", role::Relation::User)
                .has_many("siteRoles", role::Relation::SiteRole),
        ),
        "User" => {
            let b = describe::<user::Entity>("User").belongs_to("role", user::Relation::Role);
            models.model(match db {
                Some(db) => current_user::add_method(b, db.clone()),
                None => b,
            })
        }
        "Site" => models.model(
            describe::<site::Entity>("Site").has_many("siteRoles", site::Relation::SiteRole),
        ),
        "SiteRole" => models.model(
            describe::<site_role::Entity>("SiteRole")
                .belongs_to("site", site_role::Relation::Site)
                .belongs_to("role", site_role::Relation::Role),
        ),
        "Config" => models.model(describe::<config::Entity>("Config")),
        _ => models,
    }
}

/// One core table's default entity.
fn core_entity_default(table: &str, b: SchemaBuilder) -> SchemaBuilder {
    match table {
        "roles" => b.register(role::Entity),
        "users" => b.register(user::Entity),
        "sites" => b.register(site::Entity),
        "site_roles" => b.register(site_role::Entity),
        "configs" => b.register(config::Entity),
        _ => b,
    }
}

/// The column names of a core table's entity.
fn core_columns(table: &str) -> Vec<String> {
    fn names<E: EntityTrait>() -> Vec<String> {
        E::Column::iter().map(|c| c.as_str().to_string()).collect()
    }
    match table {
        "roles" => names::<role::Entity>(),
        "users" => names::<user::Entity>(),
        "sites" => names::<site::Entity>(),
        "site_roles" => names::<site_role::Entity>(),
        "configs" => names::<config::Entity>(),
        _ => Vec::new(),
    }
}

type ModelsFn = Arc<dyn Fn(Models) -> Models + Send + Sync>;
type SchemaFn = Arc<dyn Fn(SchemaBuilder) -> SchemaBuilder + Send + Sync>;

/// An app's description of a core model (see [`DataSlice::core_model`]).
#[derive(Clone)]
struct CoreOverride {
    models: ModelsFn,
    schema: SchemaFn,
}

/// A stable hash of a JSON document (object keys sorted): the `docHash`
/// columns.
pub fn doc_hash(doc: &Value) -> String {
    fn canonical(v: &Value, out: &mut String) {
        match v {
            Value::Object(o) => {
                let sorted: BTreeMap<&String, &Value> = o.iter().collect();
                out.push('{');
                for (i, (k, v)) in sorted.into_iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    out.push_str(&Value::String(k.clone()).to_string());
                    out.push(':');
                    canonical(v, out);
                }
                out.push('}');
            }
            Value::Array(a) => {
                out.push('[');
                for (i, v) in a.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    canonical(v, out);
                }
                out.push(']');
            }
            other => out.push_str(&other.to_string()),
        }
    }
    let mut s = String::new();
    canonical(doc, &mut s);
    parton_shared::sha256_hex(s)
}

/// Precomputed per-site role lookups inside [`Snapshot`].
struct SiteRoleIndex {
    /// `(site_role.id, site_role.role_id)` in ascending order.
    candidates: Vec<(i64, i64)>,
    /// `role_id` -> index into `Snapshot::site_roles` (first matching row).
    by_role: HashMap<i32, usize>,
    /// Index of the site's default `site_role`, if any.
    default_idx: Option<usize>,
}

/// What the context waterfall reads, loaded together and cached.
struct Snapshot {
    at: Instant,
    sites: Vec<site::Model>,
    sites_by_id: HashMap<i32, usize>,
    host_to_site: HashMap<String, usize>,
    default_site: Option<usize>,
    site_roles: Vec<site_role::Model>,
    site_roles_by_site: HashMap<i32, SiteRoleIndex>,
    roles: HashMap<i32, role::Model>,
}

/// The data slice. See the [crate docs](crate).
pub struct DataSlice {
    ttl: Duration,
    snapshot: RwLock<Option<Arc<Snapshot>>>,
    generation: AtomicU64,
    refresh: tokio::sync::Mutex<()>,
    resolver: Option<Arc<dyn RoleResolver>>,
    /// By core model name.
    overrides: HashMap<String, CoreOverride>,
    /// Problems with [`DataSlice::core_model`] calls, reported by
    /// `DB_SCHEMA` (so `start()` fails instead of a panic).
    override_errors: Vec<String>,
    /// Apply missing [`DATA_MODEL_EXTENSIONS`] columns on `DB_READY`.
    auto_apply_extensions: bool,
    /// The owner connection `getCurrentUser` reads with.
    db: current_user::DbCell,
}

/// Which of a site's roles a user holds there (one role per user per site).
/// The default reads `users.role_id`; `parton-spicedb` answers from SpiceDB.
pub trait RoleResolver: Send + Sync {
    /// `candidates`: the site's site roles as `(site role id, role id)`, in
    /// site role id order. Return the role id of the one the user holds, or
    /// `None` (the site's default applies).
    fn role_for<'a>(
        &'a self,
        loaf: &'a Loaf,
        user: &'a parton_core::UserRef,
        site_id: i64,
        candidates: &'a [(i64, i64)],
    ) -> futures_lite::BoxFuture<'a, Result<Option<i64>, Error>>;
}

mod futures_lite {
    pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;
}

pub use futures_lite::BoxFuture;

impl Default for DataSlice {
    fn default() -> Self {
        Self::new()
    }
}

fn role_ref(r: &role::Model) -> RoleRef {
    RoleRef {
        id: r.id.into(),
        name: r.name.clone(),
    }
}

fn site_ref(s: &site::Model) -> SiteRef {
    SiteRef {
        id: s.id.into(),
        name: s.name.clone(),
        doc: s.doc.clone(),
    }
}

fn site_role_ref(s: &site_role::Model) -> SiteRoleRef {
    SiteRoleRef {
        site_id: s.site_id.into(),
        role_id: s.role_id.into(),
        default: s.is_default,
        doc: s.doc.clone(),
    }
}

impl Snapshot {
    fn build(
        sites: Vec<site::Model>,
        site_roles: Vec<site_role::Model>,
        roles: HashMap<i32, role::Model>,
    ) -> Self {
        let mut sites_by_id = HashMap::with_capacity(sites.len());
        let mut host_to_site = HashMap::new();
        let mut default_site = None;
        for (idx, s) in sites.iter().enumerate() {
            sites_by_id.insert(s.id, idx);
            if default_site.is_none() && s.is_default {
                default_site = Some(idx);
            }
            if let Some(hs) = s.doc.get("hostnames").and_then(Value::as_array) {
                for h in hs.iter().filter_map(Value::as_str) {
                    host_to_site.entry(h.to_ascii_lowercase()).or_insert(idx);
                }
            }
        }
        let mut site_roles_by_site: HashMap<i32, SiteRoleIndex> = HashMap::new();
        for (idx, sr) in site_roles.iter().enumerate() {
            let entry = site_roles_by_site
                .entry(sr.site_id)
                .or_insert_with(|| SiteRoleIndex {
                    candidates: Vec::new(),
                    by_role: HashMap::new(),
                    default_idx: None,
                });
            entry
                .candidates
                .push((i64::from(sr.id), i64::from(sr.role_id)));
            entry.by_role.entry(sr.role_id).or_insert(idx);
            if entry.default_idx.is_none() && sr.is_default {
                entry.default_idx = Some(idx);
            }
        }
        for index in site_roles_by_site.values_mut() {
            index.candidates.sort();
        }
        Snapshot {
            at: Instant::now(),
            sites,
            sites_by_id,
            host_to_site,
            default_site,
            site_roles,
            site_roles_by_site,
            roles,
        }
    }

    /// The site with id `id`.
    fn site_by_id(&self, id: i64) -> Option<&site::Model> {
        let id = i32::try_from(id).ok()?;
        self.sites_by_id.get(&id).map(|&idx| &self.sites[idx])
    }

    /// The site whose `doc.hostnames` lists `host`, else the default site.
    fn site(&self, host: Option<&str>) -> Option<&site::Model> {
        let by_host = host.and_then(|h| {
            let idx = if h.bytes().all(|b| !b.is_ascii_uppercase()) {
                self.host_to_site.get(h)
            } else {
                self.host_to_site.get(&h.to_ascii_lowercase())
            };
            idx.map(|&i| &self.sites[i])
        });
        by_host.or_else(|| self.default_site.map(|idx| &self.sites[idx]))
    }

    fn role(&self, id: i64) -> Option<&role::Model> {
        let id = i32::try_from(id).ok()?;
        self.roles.get(&id).filter(|r| r.enabled)
    }
}

#[slice(
    name = NAME,
    depends(SeaOrmSlice),
    allow(DATA_MODELS, DATA_MODEL_EXTENSIONS, CONTEXT_CREATE, ROLES)
)]
impl DataSlice {
    pub fn new() -> Self {
        DataSlice {
            ttl: Duration::from_secs(300),
            snapshot: RwLock::new(None),
            generation: AtomicU64::new(0),
            refresh: tokio::sync::Mutex::new(()),
            resolver: None,
            overrides: HashMap::new(),
            override_errors: Vec::new(),
            auto_apply_extensions: true,
            db: Arc::default(),
        }
    }

    /// Whether `DB_READY` adds missing columns contributed via
    /// [`DATA_MODEL_EXTENSIONS`] (default `true`; checks the database catalog
    /// first so already-present columns take no table locks). Set to `false`
    /// when migrations exclusively manage extension columns.
    pub fn auto_apply_extensions(mut self, on: bool) -> Self {
        self.auto_apply_extensions = on;
        self
    }

    /// Describe core model `name` (`"User"`, `"Role"`, `"Site"`,
    /// `"SiteRole"`, `"Config"`) with an app's own SeaORM entity on the same
    /// table, so the app can add columns (`users.is_booking_target`): the
    /// entity must use the core table and keep every core column (checked;
    /// a mismatch fails `start()`), and `describe` must name the model
    /// `name` and keep the core relationships the app needs
    /// (`.belongs_to("role", ..)` for `User`).
    ///
    /// The entity is registered on `DB_SCHEMA` in place of the core one
    /// (with `SchemaMode::Apply` the table gets the new columns; with
    /// migrations, add them in a migration), and the gqlize model (GraphQL,
    /// temporalize, CSV) reads and writes them. Other slices keep using the
    /// core entity, which neither reads nor writes the extra columns, so
    /// every added column must be nullable or have a default.
    pub fn core_model<E, F>(mut self, name: &str, describe: F) -> Self
    where
        E: EntityTrait + Sync,
        E::Model: Sync + sea_orm::IntoActiveModel<E::ActiveModel>,
        E::ActiveModel:
            sea_orm::ActiveModelTrait<Entity = E> + sea_orm::ActiveModelBehavior + Send + Sync,
        F: Fn() -> gqlize::ormize::entity::ModelBuilder<E> + Send + Sync + 'static,
    {
        let Some((_, table)) = CORE_MODELS.iter().find(|(n, _)| *n == name) else {
            self.override_errors
                .push(format!("`{name}` is not a core model"));
            return self;
        };
        let own = E::default().table_name().to_string();
        if own != *table {
            self.override_errors.push(format!(
                "core model `{name}` lives in `{table}`, but the entity given uses `{own}`"
            ));
            return self;
        }
        let have: Vec<String> = E::Column::iter().map(|c| c.as_str().to_string()).collect();
        let missing: Vec<String> = core_columns(table)
            .into_iter()
            .filter(|c| !have.contains(c))
            .collect();
        if !missing.is_empty() {
            self.override_errors.push(format!(
                "the entity given for core model `{name}` lacks the core column(s) {}",
                missing.join(", ")
            ));
            return self;
        }
        let describe = Arc::new(describe);
        // the app's `User` gets `getCurrentUser` too
        let db = (name == "User").then(|| self.db.clone());
        self.overrides.insert(
            name.to_string(),
            CoreOverride {
                models: Arc::new(move |m: Models| match &db {
                    Some(db) => m.model(current_user::add_method(describe(), db.clone())),
                    None => m.model(describe()),
                }),
                schema: Arc::new(|b: SchemaBuilder| b.register(E::default())),
            },
        );
        self
    }

    /// Resolve a signed-in user's role per site with `resolver` instead of
    /// `users.role_id`.
    pub fn role_resolver(mut self, resolver: Arc<dyn RoleResolver>) -> Self {
        self.resolver = Some(resolver);
        self
    }

    /// How long sites, site roles and roles are cached for the context
    /// waterfall (default five minutes; zero: always read).
    pub fn cache_ttl(mut self, ttl: Duration) -> Self {
        self.ttl = ttl;
        self
    }

    /// Drop the cache (after changing sites, site roles or roles).
    pub fn invalidate(&self) {
        self.generation.fetch_add(1, Ordering::AcqRel);
        *self.snapshot.write().unwrap_or_else(|e| e.into_inner()) = None;
    }

    async fn snapshot(&self, db: &sea_orm::DatabaseConnection) -> Result<Arc<Snapshot>, Error> {
        if self.ttl.is_zero() {
            let (sites, site_roles, roles_vec) = tokio::try_join!(
                site::Entity::find().all(db),
                site_role::Entity::find().all(db),
                role::Entity::find().all(db),
            )
            .handler_err()?;
            let roles = roles_vec.into_iter().map(|r| (r.id, r)).collect();
            return Ok(Arc::new(Snapshot::build(sites, site_roles, roles)));
        }
        {
            let cached = self
                .snapshot
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            if let Some(s) = cached.filter(|s| s.at.elapsed() < self.ttl) {
                return Ok(s);
            }
        }
        // Single-flight reload so concurrent requests on cache expiry do not
        // stampede the database.
        let _guard = self.refresh.lock().await;
        {
            let cached = self
                .snapshot
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            if let Some(s) = cached.filter(|s| s.at.elapsed() < self.ttl) {
                return Ok(s);
            }
        }
        let gen_before = self.generation.load(Ordering::Acquire);
        let (sites, site_roles, roles_vec) = tokio::try_join!(
            site::Entity::find().all(db),
            site_role::Entity::find().all(db),
            role::Entity::find().all(db),
        )
        .handler_err()?;
        let roles = roles_vec.into_iter().map(|r| (r.id, r)).collect();
        let s = Arc::new(Snapshot::build(sites, site_roles, roles));
        let mut slot = self.snapshot.write().unwrap_or_else(|e| e.into_inner());
        if self.generation.load(Ordering::Acquire) == gen_before {
            *slot = Some(s.clone());
        }
        Ok(s)
    }

    #[on(DB_SCHEMA)]
    async fn schema(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
        if !self.override_errors.is_empty() {
            return Err(Error::msg(format!(
                "data: {}",
                self.override_errors.join("; ")
            )));
        }
        Ok(CORE_MODELS
            .iter()
            .fold(b, |b, (name, table)| match self.overrides.get(*name) {
                Some(o) => (o.schema)(b),
                None => core_entity_default(table, b),
            }))
    }

    #[on(DATA_MODELS)]
    async fn models(self: Arc<Self>, models: Models) -> Result<Models, Error> {
        Ok(CORE_MODELS
            .iter()
            .fold(models, |m, (name, _)| match self.overrides.get(*name) {
                Some(o) => (o.models)(m),
                None => core_model_default(name, m, Some(&self.db)),
            }))
    }

    /// Keeps the owner connection for `getCurrentUser` and applies any missing
    /// [`DATA_MODEL_EXTENSIONS`] columns when enabled.
    #[on(DB_READY)]
    async fn db_ready(self: Arc<Self>, db: Db, loaf: Loaf) -> Result<(), Error> {
        *self.db.write().unwrap_or_else(|e| e.into_inner()) = Some((*db).clone());
        if self.auto_apply_extensions {
            let ext = extensions(&loaf).await?;
            if ext.has_columns() {
                let reg = registry(&loaf).await?;
                ext.apply_columns(&db, &reg).await?;
            }
        }
        Ok(())
    }

    #[on(ROLES)]
    async fn roles(
        self: Arc<Self>,
        db: Db,
        mut roles: Vec<RoleRef>,
    ) -> Result<Vec<RoleRef>, Error> {
        let mut rows = role::Entity::find()
            .filter(role::Column::Enabled.eq(true))
            .all(&*db)
            .await
            .handler_err()?;
        rows.sort_by_key(|r| r.id);
        roles.extend(rows.iter().map(role_ref));
        Ok(roles)
    }

    /// Site by hostname; role: an explicit one, else the user's, else the
    /// site's default site role's; the site role for that pair.
    #[on(CONTEXT_CREATE)]
    async fn context(
        self: Arc<Self>,
        db: Db,
        loaf: Loaf,
        request: Arc<ContextRequest>,
        mut ctx: PartonContext,
    ) -> Result<PartonContext, Error> {
        if ctx.override_ {
            return Ok(ctx);
        }
        let snap = self.snapshot(&db).await?;
        let site = match request.site_id {
            Some(id) => snap.site_by_id(id),
            None => snap.site(request.hostname.as_deref()),
        };
        ctx.site = site.map(site_ref);
        if ctx.role.is_none() {
            let role_id = match (&self.resolver, &ctx.user, site) {
                (Some(r), Some(u), Some(site)) => {
                    let candidates: &[(i64, i64)] = snap
                        .site_roles_by_site
                        .get(&site.id)
                        .map_or(&[], |idx| idx.candidates.as_slice());
                    r.role_for(&loaf, u, site.id.into(), candidates)
                        .await?
                        .filter(|id| candidates.iter().any(|(_, r)| r == id))
                }
                (Some(_), _, _) => None,
                (None, u, _) => u.as_ref().and_then(|u| u.role_id),
            };
            ctx.role = role_id.and_then(|id| snap.role(id)).map(role_ref);
        }
        if let Some(site) = site {
            if let Some(index) = snap.site_roles_by_site.get(&site.id) {
                let pair = ctx
                    .role
                    .as_ref()
                    .and_then(|r| i32::try_from(r.id).ok())
                    .and_then(|rid| index.by_role.get(&rid))
                    .map(|&idx| &snap.site_roles[idx]);
                let chosen = pair.or_else(|| index.default_idx.map(|idx| &snap.site_roles[idx]));
                if let Some(sr) = chosen {
                    if ctx.role.is_none() {
                        ctx.role = snap.role(sr.role_id.into()).map(role_ref);
                    }
                    ctx.site_role = Some(site_role_ref(sr));
                }
            }
        }
        Ok(ctx)
    }
}

/// Creates missing roles by name on `DB_READY` (the TS `core-role-upsert`),
/// then drops [`DataSlice`]'s cache. What a role may do is SpiceDB's.
#[derive(Default)]
pub struct RoleUpsertSlice {
    roles: Vec<String>,
}

#[slice(name = "core-role-upsert", depends(DataSlice))]
impl RoleUpsertSlice {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a role.
    pub fn role(mut self, name: impl Into<String>) -> Self {
        self.roles.push(name.into());
        self
    }

    #[on(DB_READY)]
    async fn upsert(self: Arc<Self>, db: Db, data: Dep<DataSlice>) -> Result<(), Error> {
        for name in &self.roles {
            let found = role::Entity::find()
                .filter(role::Column::Name.eq(name.as_str()))
                .one(&*db)
                .await
                .handler_err()?;
            if found.is_none() {
                role::ActiveModel {
                    name: Set(name.clone()),
                    enabled: Set(true),
                    ..Default::default()
                }
                .insert(&*db)
                .await
                .handler_err()?;
            }
        }
        data.invalidate();
        Ok(())
    }
}

/// Keeps hash fields in step on gqlize writes (the TS `core-field-hash`):
/// a `beforeValidate` hook on every model sets `hash = doc_hash(source)`
/// for each configured `(model, source, hash)`. By default `doc` →
/// `docHash` on `Site` and `SiteRole`.
pub struct FieldHashSlice {
    fields: Arc<Vec<(String, String, String)>>,
}

impl Default for FieldHashSlice {
    fn default() -> Self {
        Self::new()
    }
}

#[slice(name = "core-field-hash", depends(DataSlice))]
impl FieldHashSlice {
    /// `doc` → `docHash` on `Site` and `SiteRole`.
    pub fn new() -> Self {
        FieldHashSlice::empty()
            .field("Site", "doc", "docHash")
            .field("SiteRole", "doc", "docHash")
    }

    /// No fields.
    pub fn empty() -> Self {
        FieldHashSlice {
            fields: Arc::new(Vec::new()),
        }
    }

    /// Hash `model.source` into `model.hash`.
    pub fn field(
        mut self,
        model: impl Into<String>,
        source: impl Into<String>,
        hash: impl Into<String>,
    ) -> Self {
        Arc::make_mut(&mut self.fields).push((model.into(), source.into(), hash.into()));
        self
    }

    #[on(DATA_MODELS)]
    async fn hook(self: Arc<Self>, models: Models) -> Result<Models, Error> {
        let fields = self.fields.clone();
        Ok(models.global_hook("beforeValidate", move |model, inst| {
            for (m, source, hash) in fields.iter() {
                if m != model {
                    continue;
                }
                if let Some(obj) = inst.as_object_mut() {
                    if let Some(v) = obj.get(source) {
                        let h = Value::String(doc_hash(v));
                        obj.insert(hash.clone(), h);
                    }
                }
            }
            Ok(())
        }))
    }
}

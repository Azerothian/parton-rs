//! # parton-items
//!
//! The TS `items` module, as rows under Postgres row-level security:
//!
//! - **Tables** ([`item`], [`item_private`]): a site's item tree, one row
//!   per item, `path` unique per site, `ancestor_ids` (root first) kept with
//!   the row. Template fields marked private live in `item_private_values`,
//!   with their own policy (`view_private`).
//! - **Authorization**: SpiceDB `item { site, parent, viewer, editor; view,
//!   edit, view_private }` ([`ItemsSlice`] adds it). Structure (`parent`,
//!   `site`) is owned by the row and copied to SpiceDB; grants are SpiceDB's.
//!   The policies ([`policies`]) check a grant on the row or any ancestor,
//!   so a folder grant covers its subtree and a new child is visible at once.
//! - **Import** ([`import_site`]): an `ImportSite` tree becomes rows plus
//!   structural relationships; each role's glob sets become folder grants.
//!   Every glob must name a subtree (`/news/**`, `/news`, `/**`); anything
//!   else is refused. [`import_site_with`] with [`ImportMode::Sync`] brings
//!   a deployed site up to date with a changed file (idempotent: ids of
//!   existing paths kept, grants only added, removals opt-in).
//! - **`getPage(uri, levels)`** (a query extension in every role's schema):
//!   the item at `uri` on the request's site and its children to `levels`,
//!   read under RLS, with private values when visible and its template's
//!   values under its own (a template is read as the system: it is how a
//!   visible item renders, not content of its own). Answers are cached per
//!   (site, uri, levels, the caller's set memberships, the materialized
//!   grants' version), so callers who see the same sets share them, and any
//!   change to `authz_grant` / `authz_member` (the materializer's, or a
//!   provisional write, in any process: `parton_spicedb::authz_version`)
//!   starts a fresh cache generation; entries also expire after
//!   [`ItemsSlice::cache_ttl`].
//!   When no item is at `uri`, the nearest ancestor item whose values have
//!   `"dynamic": true` answers (the TS `/**/*` web paths), with the rest of
//!   the path as `rest`.
//! - **Moving** ([`move_item`], the `moveItem` mutation): an item and its
//!   subtree, under RLS (the caller must edit every moved item, where it was
//!   and where it goes), with the copies of its ancestors (private values,
//!   files) following in the same transaction. SpiceDB's `parent` follows
//!   the row through `parton-workflows`' `syncStructureWorkflow`, started
//!   inside the transaction: it locks the row, so it copies whatever
//!   committed, and Temporal retries it until SpiceDB takes it.
//! - [`ITEM_PROCESS`]: a waterfall over each item a page returns.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use gqlize::schema::ExtendField;
use parton_core::PartonContext;
use parton_graphql::GRAPHQL_OPTIONS;
use parton_spicedb::{
    Authz, AuthzSchema, Command, Definition, MaterializerSlice, Object, Rel, RlsPolicies,
    SpiceDbSlice, StructureSpec, Subject, TablePolicy, Update, SPICEDB_SCHEMA,
};
use parton_temporalize::TemporalizeSlice;
use parton_workflows::Workflows;
use sandwich::{slice, Error, Event, Loaf};
use sea_orm::{
    ConnectionTrait, DatabaseConnection, DbBackend, SchemaBuilder, Statement, TransactionTrait,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

pub mod entities;
pub use entities::{item, item_private};

/// Waterfall over each item a page returns (its JSON), with the request's
/// context JSON.
pub const ITEM_PROCESS: Event<Value, Value> = Event::new("item:process");

/// The SpiceDB definitions items need (`site`, `item`).
pub fn schema(s: AuthzSchema) -> AuthzSchema {
    s.definition(
        Definition::new("site")
            .relation("admin", &["user", "site_role#member", "role#member"])
            .permission("manage", &["admin"]),
    )
    .definition(
        Definition::new("item")
            .relation("site", &["site"])
            .relation("parent", &["item"])
            .relation(
                "viewer",
                &["user", "user:*", "role#member", "site_role#member"],
            )
            .relation("editor", &["user", "role#member", "site_role#member"])
            .relation(
                "private_viewer",
                &["user", "role#member", "site_role#member"],
            )
            .permission("edit", &["editor", "parent->edit", "site->manage"])
            .permission("view", &["viewer", "edit", "parent->view"])
            .permission(
                "view_private",
                &["private_viewer", "edit", "parent->view_private"],
            )
            .hierarchy("parent"),
    )
}

/// The RLS policies for the item tables (add them to the app's
/// `RlsPolicies`), and the permissions to materialize: `item` `view`,
/// `edit`, `view_private`.
pub fn policies(p: RlsPolicies) -> RlsPolicies {
    p.table(
        TablePolicy::new("items", "item")
            .ancestors("ancestor_ids")
            .rule(Command::Select, "view")
            .rule(Command::Insert, "edit")
            .rule(Command::Update, "edit")
            .rule(Command::Delete, "edit"),
    )
    .table(
        TablePolicy::new("item_private_values", "item")
            .id_column("item_id")
            .ancestors("ancestor_ids")
            .rule(Command::Select, "view_private")
            .rule(Command::Insert, "edit")
            .rule(Command::Update, "edit")
            .rule(Command::Delete, "edit"),
    )
}

/// The permissions [`policies`] check, for `MaterializerSlice::materialize`.
pub const MATERIALIZE: [&str; 3] = ["view", "edit", "view_private"];

/// An item to import.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ImportItem {
    pub name: String,
    #[serde(default = "folder", rename = "type")]
    pub item_type: String,
    /// The path of the template item whose values are this item's defaults.
    #[serde(default, rename = "templatePath")]
    pub template_path: Option<String>,
    #[serde(default)]
    pub values: Map<String, Value>,
    /// Values only `view_private` may read.
    #[serde(default, rename = "privateValues")]
    pub private_values: Map<String, Value>,
    #[serde(default)]
    pub children: Vec<ImportItem>,
}

fn folder() -> String {
    "folder".into()
}

/// A permission set: `r` → viewer, `w` → editor, `p` → private viewer, on the
/// folders `paths` name.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ImportSet {
    #[serde(default)]
    pub r: bool,
    #[serde(default)]
    pub w: bool,
    #[serde(default)]
    pub p: bool,
    pub paths: Vec<String>,
}

/// A site to import: its root item, and the glob sets per role name.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ImportSite {
    pub site_id: i32,
    pub root: ImportItem,
    #[serde(default)]
    pub roles: BTreeMap<String, Vec<ImportSet>>,
}

/// A glob that is not a subtree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportError(pub String);

impl std::fmt::Display for ImportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ImportError {}

/// The folder a subtree glob names: `/news/**` and `/news` → `/news`,
/// `/**` → `/`. Anything with another wildcard is refused.
pub fn subtree(glob: &str) -> Result<String, ImportError> {
    let base = glob
        .strip_suffix("/**")
        .map(|b| if b.is_empty() { "/" } else { b })
        .unwrap_or(glob);
    if !base.starts_with('/') || base.contains(['*', '?', '[', '{']) {
        return Err(ImportError(format!(
            "`{glob}` is not a subtree: use `/folder/**`, `/folder` or `/**`"
        )));
    }
    Ok(if base.len() > 1 {
        base.trim_end_matches('/').to_string()
    } else {
        base.to_string()
    })
}

fn child_path(parent: &str, name: &str) -> String {
    if parent == "/" {
        format!("/{name}")
    } else {
        format!("{parent}/{name}")
    }
}

/// An item waiting to be imported, with where it goes.
struct Pending<'a> {
    item: &'a ImportItem,
    parent: Option<i32>,
    parent_path: String,
    ancestors: Vec<i32>,
    index: i32,
}

/// How [`import_site_with`] treats a site's existing items.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ImportMode {
    /// Into an empty site ([`import_site`]): an item whose path exists is an
    /// error, and nothing is written.
    #[default]
    Create,
    /// Make the site match the import, idempotently: add new paths, update
    /// the items whose values, private values, template, type, name or
    /// position changed (the file wins), keep the ids of existing paths,
    /// and with `remove_missing`, delete the items no longer in it (rows,
    /// private values, and their SpiceDB relationships). Grants are only
    /// added: the import's role grants are written (again), and grants
    /// given by anything else are kept. An item moved in the file is a
    /// removal and an addition (a new id).
    Sync { remove_missing: bool },
}

/// What [`import_site_with`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ImportReport {
    /// Every imported path → its id.
    pub ids: BTreeMap<String, i32>,
    /// Paths added.
    pub added: Vec<String>,
    /// Paths whose row changed.
    pub updated: Vec<String>,
    /// Paths deleted (`Sync { remove_missing: true }`).
    pub removed: Vec<String>,
}

/// An item already in the site.
struct Existing {
    id: i32,
    parent_id: Option<i32>,
    ancestors: Vec<i32>,
    name: String,
    item_type: String,
    template_id: Option<i32>,
    index: i32,
    values: Value,
    private: Option<Value>,
}

async fn existing_items(
    txn: &sea_orm::DatabaseTransaction,
    site_id: i32,
) -> Result<BTreeMap<String, Existing>, Error> {
    let rows = txn
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT i.id, i.parent_id, i.ancestor_ids, i.path, i.name, i.item_type, i.template_id, \
             i.index, i.values, p.values AS private \
             FROM items i LEFT JOIN item_private_values p ON p.item_id = i.id \
             WHERE i.site_id = $1 FOR UPDATE OF i",
            [site_id.into()],
        ))
        .await
        .map_err(Error::handler)?;
    let mut out = BTreeMap::new();
    for r in rows {
        let g = |e: sea_orm::DbErr| Error::handler(e);
        out.insert(
            r.try_get::<String>("", "path").map_err(g)?,
            Existing {
                id: r.try_get("", "id").map_err(g)?,
                parent_id: r.try_get("", "parent_id").map_err(g)?,
                ancestors: r.try_get("", "ancestor_ids").map_err(g)?,
                name: r.try_get("", "name").map_err(g)?,
                item_type: r.try_get("", "item_type").map_err(g)?,
                template_id: r.try_get("", "template_id").map_err(g)?,
                index: r.try_get("", "index").map_err(g)?,
                values: r.try_get("", "values").map_err(g)?,
                private: r.try_get("", "private").map_err(g)?,
            },
        );
    }
    Ok(out)
}

/// Import `site` as the system: rows (in one transaction), then the
/// structural relationships and the role grants in SpiceDB. Role names map
/// to the site's site roles (`site_role:<id>#member`). Into an empty site
/// only ([`ImportMode::Create`]); [`import_site_with`] with
/// [`ImportMode::Sync`] brings a deployed site up to date. Returns path →
/// id.
pub async fn import_site(
    db: &DatabaseConnection,
    authz: &Authz,
    site: &ImportSite,
) -> Result<BTreeMap<String, i32>, Error> {
    Ok(import_site_with(db, authz, site, ImportMode::Create)
        .await?
        .ids)
}

/// [`import_site`] with a [`ImportMode`]: `Sync` runs every start without
/// harm (an unchanged file changes no row).
pub async fn import_site_with(
    db: &DatabaseConnection,
    authz: &Authz,
    site: &ImportSite,
    mode: ImportMode,
) -> Result<ImportReport, Error> {
    // check the globs before writing anything
    let mut grants = Vec::new();
    for (role, sets) in &site.roles {
        for set in sets {
            for g in &set.paths {
                let folder = subtree(g).map_err(Error::handler)?;
                grants.push((role.clone(), folder, set.clone()));
            }
        }
    }
    let txn = db.begin().await.map_err(Error::handler)?;
    // serialize imports of one site (two replicas starting at once)
    txn.execute_raw(Statement::from_sql_and_values(
        DbBackend::Postgres,
        "SELECT pg_advisory_xact_lock(hashtext($1))",
        [format!("parton.items.import.{}", site.site_id).into()],
    ))
    .await
    .map_err(Error::handler)?;
    let (sync, remove_missing) = match mode {
        ImportMode::Create => (false, false),
        ImportMode::Sync { remove_missing } => (true, remove_missing),
    };
    let mut existing = if sync {
        existing_items(&txn, site.site_id).await?
    } else {
        BTreeMap::new()
    };
    let mut report = ImportReport::default();
    let mut templates: Vec<(i32, Option<String>, Option<i32>)> = Vec::new();
    let mut updates = Vec::new();
    let mut stack = vec![Pending {
        item: &site.root,
        parent: None,
        parent_path: String::new(),
        ancestors: vec![],
        index: 0,
    }];
    while let Some(Pending {
        item: it,
        parent,
        parent_path,
        ancestors,
        index,
    }) = stack.pop()
    {
        let path = if parent.is_none() {
            "/".to_string()
        } else {
            child_path(&parent_path, &it.name)
        };
        if report.ids.contains_key(&path) {
            return Err(Error::msg(format!("`{path}` is in the import twice")));
        }
        let values = Value::Object(it.values.clone());
        let private =
            (!it.private_values.is_empty()).then(|| Value::Object(it.private_values.clone()));
        let id = match existing.remove(&path) {
            Some(e) => {
                let row_changed = e.parent_id != parent
                    || e.ancestors != ancestors
                    || e.name != it.name
                    || e.item_type != it.item_type
                    || e.index != index
                    || e.values != values;
                if row_changed {
                    txn.execute_raw(Statement::from_sql_and_values(
                        DbBackend::Postgres,
                        "UPDATE items SET parent_id = $2, ancestor_ids = $3, name = $4, \
                         item_type = $5, index = $6, values = $7 WHERE id = $1",
                        [
                            e.id.into(),
                            parent.into(),
                            ancestors.clone().into(),
                            it.name.clone().into(),
                            it.item_type.clone().into(),
                            index.into(),
                            values.clone().into(),
                        ],
                    ))
                    .await
                    .map_err(Error::handler)?;
                }
                let private_changed = e.private != private || (row_changed && private.is_some());
                if private_changed {
                    match &private {
                        Some(p) => txn
                            .execute_raw(Statement::from_sql_and_values(
                                DbBackend::Postgres,
                                "INSERT INTO item_private_values (item_id, ancestor_ids, values) \
                                 VALUES ($1, $2, $3) ON CONFLICT (item_id) DO UPDATE \
                                 SET ancestor_ids = excluded.ancestor_ids, values = excluded.values",
                                [e.id.into(), ancestors.clone().into(), p.clone().into()],
                            ))
                            .await
                            .map_err(Error::handler)?,
                        None => txn
                            .execute_raw(Statement::from_sql_and_values(
                                DbBackend::Postgres,
                                "DELETE FROM item_private_values WHERE item_id = $1",
                                [e.id.into()],
                            ))
                            .await
                            .map_err(Error::handler)?,
                    };
                }
                if row_changed || private_changed {
                    report.updated.push(path.clone());
                }
                templates.push((e.id, it.template_path.clone(), e.template_id));
                e.id
            }
            None => {
                let row = txn
                    .query_one_raw(Statement::from_sql_and_values(
                        DbBackend::Postgres,
                        "INSERT INTO items (site_id, parent_id, ancestor_ids, path, name, item_type, index, values) \
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING id",
                        [
                            site.site_id.into(),
                            parent.into(),
                            ancestors.clone().into(),
                            path.clone().into(),
                            it.name.clone().into(),
                            it.item_type.clone().into(),
                            index.into(),
                            values.into(),
                        ],
                    ))
                    .await
                    .map_err(Error::handler)?
                    .ok_or_else(|| Error::msg("insert returned nothing"))?;
                let id: i32 = row.try_get("", "id").map_err(Error::handler)?;
                if let Some(p) = &private {
                    txn.execute_raw(Statement::from_sql_and_values(
                        DbBackend::Postgres,
                        "INSERT INTO item_private_values (item_id, ancestor_ids, values) VALUES ($1, $2, $3)",
                        [id.into(), ancestors.clone().into(), p.clone().into()],
                    ))
                    .await
                    .map_err(Error::handler)?;
                }
                templates.push((id, it.template_path.clone(), None));
                let obj = Object::new("item", id);
                updates.push(Update::Touch(Rel::new(
                    obj.clone(),
                    "site",
                    Subject {
                        object: Object::new("site", site.site_id),
                        relation: None,
                    },
                )));
                if let Some(p) = parent {
                    updates.push(Update::Touch(Rel::new(
                        obj,
                        "parent",
                        Subject {
                            object: Object::new("item", p),
                            relation: None,
                        },
                    )));
                }
                report.added.push(path.clone());
                id
            }
        };
        report.ids.insert(path.clone(), id);
        let mut child_anc = ancestors.clone();
        child_anc.push(id);
        for (i, c) in it.children.iter().enumerate().rev() {
            stack.push(Pending {
                item: c,
                parent: Some(id),
                parent_path: path.clone(),
                ancestors: child_anc.clone(),
                index: i as i32,
            });
        }
    }
    // what is left of `existing` is no longer in the import
    let mut removed_ids = Vec::new();
    if remove_missing && !existing.is_empty() {
        let ids: Vec<i32> = existing.values().map(|e| e.id).collect();
        txn.execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "DELETE FROM item_private_values WHERE item_id = ANY($1)",
            [ids.clone().into()],
        ))
        .await
        .map_err(Error::handler)?;
        txn.execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "DELETE FROM items WHERE id = ANY($1)",
            [ids.clone().into()],
        ))
        .await
        .map_err(Error::handler)?;
        report.removed = existing.keys().cloned().collect();
        removed_ids = ids;
    }
    for (id, tpath, had) in templates {
        let tid = match &tpath {
            Some(t) => Some(
                *report
                    .ids
                    .get(t)
                    .ok_or_else(|| Error::msg(format!("template `{t}` is not in the import")))?,
            ),
            None => None,
        };
        if tid != had {
            txn.execute_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                "UPDATE items SET template_id = $1 WHERE id = $2",
                [tid.into(), id.into()],
            ))
            .await
            .map_err(Error::handler)?;
            let path = report
                .ids
                .iter()
                .find(|(_, v)| **v == id)
                .map(|(k, _)| k.clone());
            if let Some(p) = path {
                if !report.added.contains(&p) && !report.updated.contains(&p) {
                    report.updated.push(p);
                }
            }
        }
    }
    // role names → the site's site roles
    let rows = txn
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT sr.id, r.name FROM site_roles sr JOIN roles r ON r.id = sr.role_id WHERE sr.site_id = $1",
            [site.site_id.into()],
        ))
        .await
        .map_err(Error::handler)?;
    let site_roles: HashMap<String, i32> = rows
        .iter()
        .filter_map(|r| {
            Some((
                r.try_get::<String>("", "name").ok()?,
                r.try_get::<i32>("", "id").ok()?,
            ))
        })
        .collect();
    for (role, folder, set) in grants {
        let sr = site_roles.get(&role).ok_or_else(|| {
            Error::msg(format!(
                "role `{role}` is not mapped to site {}",
                site.site_id
            ))
        })?;
        let id = report
            .ids
            .get(&folder)
            .ok_or_else(|| Error::msg(format!("`{folder}` is not an imported item")))?;
        let subject = Subject::set("site_role", sr, "member");
        for (on, relation) in [
            (set.r, "viewer"),
            (set.w, "editor"),
            (set.p, "private_viewer"),
        ] {
            if on {
                updates.push(Update::Touch(Rel::new(
                    Object::new("item", id),
                    relation,
                    subject.clone(),
                )));
            }
        }
    }
    txn.commit().await.map_err(Error::handler)?;
    for chunk in updates.chunks(500) {
        authz.write(chunk).await.map_err(Error::handler)?;
    }
    // a removed item's relationships (structure and grants) go too
    for id in removed_ids {
        authz
            .delete(&parton_spicedb::Filter::resource(&Object::new("item", id)))
            .await
            .map_err(Error::handler)?;
    }
    report.added.sort();
    report.updated.sort();
    Ok(report)
}

/// `/a/b/c` → `["/a/b", "/a", "/"]`: the paths a dynamic item above `uri`
/// can have.
fn prefixes(uri: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut p = uri.trim_end_matches('/');
    while let Some(i) = p.rfind('/') {
        p = &p[..i];
        out.push(if p.is_empty() {
            "/".to_string()
        } else {
            p.to_string()
        });
    }
    out
}

/// Why a move was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MoveError {
    /// The item or the new parent is not visible, the root was named, or
    /// the parent is on another site.
    NotFound,
    /// The new parent is the item or under it.
    Cycle,
    /// The caller may not edit everything the move touches (the subtree, or
    /// the new place).
    Forbidden,
    Failed(String),
}

impl std::fmt::Display for MoveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MoveError::NotFound => f.write_str("no such item or parent"),
            MoveError::Cycle => f.write_str("an item cannot move under itself"),
            MoveError::Forbidden => f.write_str("you may not move this item there"),
            MoveError::Failed(m) => write!(f, "the move failed: {m}"),
        }
    }
}

impl std::error::Error for MoveError {}

/// Move item `id` (and its subtree) under `new_parent`, as the caller `ctx`
/// (a request context), under row-level security: the caller must be able to
/// edit every item that moves, at the old place and the new one. The rows
/// that copy an item's ancestors (private values, files) follow in the same
/// transaction.
///
/// SpiceDB's `item#parent` follows the row: with Temporal (the jam has
/// `TemporalSlice` and `TemporalizeSlice`; run `parton-workflows` on the
/// core queue) a `syncStructureWorkflow` is started before the commit (if it
/// cannot be started, the move is rolled back); it waits for the row, copies
/// what committed and is retried until SpiceDB takes it. Without Temporal
/// the copy runs here after the commit (a few tries; if they all fail the
/// rows have moved and the error says so: run
/// `parton_spicedb::structure::sync` again).
pub async fn move_item(
    loaf: &Loaf,
    ctx: &Value,
    app_role: &str,
    id: i32,
    new_parent: i32,
) -> Result<(), MoveError> {
    let db = &parton_sea_orm::SeaOrmSlice::from_loaf(loaf)
        .map_err(|e| MoveError::Failed(e.to_string()))?;
    let fail = |e: sea_orm::DbErr| MoveError::Failed(e.to_string());
    let txn = parton_data::request_txn_json(db, ctx, app_role)
        .await
        .map_err(fail)?;
    let get = |sql: &'static str, id: i32| {
        let txn = &txn;
        async move {
            txn.query_one_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                sql,
                [id.into()],
            ))
            .await
        }
    };
    let item = get(
        "SELECT site_id, parent_id, ancestor_ids, path FROM items WHERE id = $1",
        id,
    )
    .await
    .map_err(fail)?
    .ok_or(MoveError::NotFound)?;
    let parent = get(
        "SELECT site_id, ancestor_ids, path FROM items WHERE id = $1",
        new_parent,
    )
    .await
    .map_err(fail)?
    .ok_or(MoveError::NotFound)?;
    let site: i32 = item.try_get("", "site_id").map_err(fail)?;
    let old_parent: Option<i32> = item.try_get("", "parent_id").map_err(fail)?;
    let old_path: String = item.try_get("", "path").map_err(fail)?;
    let p_site: i32 = parent.try_get("", "site_id").map_err(fail)?;
    let mut new_anc: Vec<i32> = parent.try_get("", "ancestor_ids").map_err(fail)?;
    let p_path: String = parent.try_get("", "path").map_err(fail)?;
    if old_parent.is_none() {
        return Err(MoveError::NotFound);
    }
    if site != p_site {
        return Err(MoveError::NotFound);
    }
    if new_parent == id || new_anc.contains(&id) {
        return Err(MoveError::Cycle);
    }
    new_anc.push(new_parent);
    let name = old_path.rsplit('/').next().unwrap_or_default().to_string();
    let new_path = child_path(&p_path, &name);
    // the system's count of what moves, to check RLS let the caller move all
    let total = db
        .query_one_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT count(*)::int AS n FROM items WHERE id = $1 OR $1 = ANY (ancestor_ids)",
            [id.into()],
        ))
        .await
        .map_err(fail)?
        .and_then(|r| r.try_get::<i32>("", "n").ok())
        .unwrap_or(0);
    // under RLS: the update needs `edit` where each row is and where it goes
    let moved = txn
        .execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "UPDATE items SET \
               parent_id = CASE WHEN id = $1 THEN $2 ELSE parent_id END, \
               ancestor_ids = $3 || ancestor_ids[coalesce(array_position(ancestor_ids, $1), cardinality(ancestor_ids) + 1):], \
               path = $4 || substr(path, length($5) + 1) \
             WHERE id = $1 OR $1 = ANY (ancestor_ids)",
            [
                id.into(),
                new_parent.into(),
                new_anc.clone().into(),
                new_path.clone().into(),
                old_path.clone().into(),
            ],
        ))
        .await;
    match moved {
        Ok(r) if r.rows_affected() as i32 == total && total > 0 => {}
        // fewer rows than the subtree (some not editable), or a policy refusal
        Ok(_) | Err(_) => {
            txn.rollback().await.ok();
            return Err(MoveError::Forbidden);
        }
    }
    // the rows that copy an item's ancestors follow, as the system
    txn.execute_unprepared("RESET ROLE").await.map_err(fail)?;
    for table in ["item_private_values", "files"] {
        let exists = txn
            .query_one_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                "SELECT to_regclass($1) IS NOT NULL AS e",
                [table.into()],
            ))
            .await
            .map_err(fail)?
            .and_then(|r| r.try_get::<bool>("", "e").ok())
            .unwrap_or(false);
        if !exists {
            continue;
        }
        let tail = if table == "files" { " || i.id" } else { "" };
        txn.execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            format!(
                "UPDATE {table} t SET ancestor_ids = i.ancestor_ids{tail} FROM items i \
                 WHERE t.item_id = i.id AND (i.id = $1 OR $1 = ANY (i.ancestor_ids))"
            ),
            [id.into()],
        ))
        .await
        .map_err(fail)?;
    }
    // structure is the row's; SpiceDB gets a copy. Started before the
    // commit, the workflow waits for this transaction's lock on the row
    let durable = match (Workflows::from_loaf(loaf), loaf.get::<TemporalizeSlice>()) {
        (Ok(wf), Some(t)) => {
            let system = t.sign(&PartonContext::system(), None);
            if let Err(e) = wf
                .start_sync_structure(system, StructureSpec::item_parent(), id.into())
                .await
            {
                txn.rollback().await.ok();
                return Err(MoveError::Failed(format!("starting the parent sync: {e}")));
            }
            true
        }
        _ => false,
    };
    txn.commit().await.map_err(fail)?;
    if durable {
        return Ok(());
    }
    let authz = loaf
        .get::<SpiceDbSlice>()
        .ok_or_else(|| MoveError::Failed("spicedb is not loaded".into()))?
        .authz()
        .map_err(|e| MoveError::Failed(e.to_string()))?;
    let materializer = loaf.get::<MaterializerSlice>();
    let mut last = String::new();
    for attempt in 0..3u64 {
        if attempt > 0 {
            tokio::time::sleep(Duration::from_millis(200 * attempt)).await;
        }
        match parton_spicedb::structure::sync(
            db,
            &authz,
            materializer.as_deref(),
            &StructureSpec::item_parent(),
            id.into(),
        )
        .await
        {
            Ok(_) => return Ok(()),
            Err(e) => last = e.to_string(),
        }
    }
    Err(MoveError::Failed(format!(
        "the rows moved but SpiceDB's parent did not follow ({last}); sync item {id} again"
    )))
}

/// Maximum number of pages kept in the per-process cache.
const CACHE_LIMIT: usize = 4096;

/// A cached page.
struct Cached {
    at: Instant,
    page: Value,
}

/// The slice. See the [crate docs](crate).
pub struct ItemsSlice {
    app_role: String,
    ttl: Duration,
    cache: RwLock<HashMap<String, Cached>>,
}

impl Default for ItemsSlice {
    fn default() -> Self {
        Self::new()
    }
}

fn site_id(ctx: &Value) -> Option<i64> {
    ctx.get("site")?.get("id")?.as_i64()
}

#[slice(name = "items", depends(parton_data::DataSlice), allow(ITEM_PROCESS))]
impl ItemsSlice {
    pub fn new() -> Self {
        ItemsSlice {
            app_role: parton_data::APP_ROLE.into(),
            ttl: Duration::from_secs(30),
            cache: RwLock::new(HashMap::new()),
        }
    }

    /// How long a page is cached (default 30 s; zero: never).
    pub fn cache_ttl(mut self, ttl: Duration) -> Self {
        self.ttl = ttl;
        self
    }

    /// Drop every cached page (after changing items).
    pub fn invalidate(&self) {
        self.cache
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    /// The caller's set memberships and current authz version, fetched in one
    /// Postgres round trip when possible (falling back if `authz_version` is
    /// absent).
    async fn cache_state(
        db: &DatabaseConnection,
        ctx: &Value,
    ) -> Result<(Option<i64>, String), Error> {
        let user = match ctx.get("user").and_then(|u| u.get("id")) {
            Some(Value::Number(n)) => n.to_string(),
            _ => String::new(),
        };
        let combined = db
            .query_one_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                "SELECT \
                   (SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM authz_version) AS v, \
                   COALESCE(array_agg(set_id ORDER BY set_id), ARRAY[]::text[]) AS sets \
                 FROM authz_member \
                 WHERE user_id IN ($1, '*')",
                [user.clone().into()],
            ))
            .await;
        if let Ok(Some(row)) = combined {
            if let (Ok(v), Ok(sets)) = (
                row.try_get::<i64>("", "v"),
                row.try_get::<Vec<String>>("", "sets"),
            ) {
                let mut h = Sha256::new();
                for s in &sets {
                    h.update(s.as_bytes());
                    h.update([0]);
                }
                return Ok((Some(v), parton_shared::hex_encode(&h.finalize())));
            }
        }
        // Fallback (e.g. if `authz_version` does not exist): query concurrently.
        let (version, membership) = tokio::join!(
            parton_spicedb::authz_version(db),
            Self::membership_key(db, &user),
        );
        Ok((version, membership?))
    }

    async fn membership_key(db: &DatabaseConnection, user: &str) -> Result<String, Error> {
        let rows = db
            .query_all_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                "SELECT set_id FROM authz_member WHERE user_id IN ($1, '*') ORDER BY set_id",
                [user.into()],
            ))
            .await
            .map_err(Error::handler)?;
        let mut h = Sha256::new();
        for r in rows {
            h.update(
                r.try_get::<String>("", "set_id")
                    .unwrap_or_default()
                    .as_bytes(),
            );
            h.update([0]);
        }
        Ok(parton_shared::hex_encode(&h.finalize()))
    }

    /// `getPage(uri, levels)` for the context `ctx`.
    pub async fn page(
        &self,
        loaf: &Loaf,
        ctx: &Value,
        uri: &str,
        levels: i32,
    ) -> Result<Value, Error> {
        let db = parton_sea_orm::SeaOrmSlice::from_loaf(loaf)?;
        let Some(site) = site_id(ctx) else {
            return Ok(Value::Null);
        };
        let levels = levels.clamp(0, 10);
        // Only query authz_version & membership_key when caching is enabled.
        let key = if !self.ttl.is_zero() {
            let (version, membership) = Self::cache_state(&db, ctx).await?;
            let key = format!("{site}\u{0}{uri}\u{0}{levels}\u{0}{membership}\u{0}{version:?}");
            let cache = self.cache.read().unwrap_or_else(|e| e.into_inner());
            if let Some(c) = cache.get(&key).filter(|c| c.at.elapsed() < self.ttl) {
                return Ok(c.page.clone());
            }
            drop(cache);
            Some(key)
        } else {
            None
        };
        let txn = parton_data::request_txn_json(&db, ctx, &self.app_role)
            .await
            .map_err(Error::handler)?;
        // Resolve an exact path match or, if none exists, the nearest
        // `dynamic` ancestor (the TS `/**/*` web paths) in one RLS query.
        let prefixes = prefixes(uri);
        let root = txn
            .query_one_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                "SELECT id, path, cardinality(ancestor_ids) AS depth, (path = $2) AS exact \
                 FROM items \
                 WHERE site_id = $1 \
                   AND (path = $2 OR (path = ANY ($3) AND (values->>'dynamic')::boolean IS TRUE)) \
                 ORDER BY (path = $2) DESC, length(path) DESC \
                 LIMIT 1",
                [(site as i32).into(), uri.into(), prefixes.into()],
            ))
            .await
            .map_err(Error::handler)?;
        let Some(root) = root else {
            txn.rollback().await.ok();
            return Ok(Value::Null);
        };
        let exact: bool = root.try_get("", "exact").map_err(Error::handler)?;
        let rest: Option<String> = if exact {
            None
        } else {
            let base: String = root.try_get("", "path").map_err(Error::handler)?;
            let tail = uri.strip_prefix(base.as_str()).unwrap_or(uri);
            Some(tail.trim_start_matches('/').to_string())
        };
        let root_id: i32 = root.try_get("", "id").map_err(Error::handler)?;
        let depth: i32 = root.try_get("", "depth").map_err(Error::handler)?;
        let rows = txn
            .query_all_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                "SELECT i.id, i.parent_id, i.path, i.name, i.item_type, i.index, i.values, \
                 i.template_id, p.values AS private_values \
                 FROM items i LEFT JOIN item_private_values p ON p.item_id = i.id \
                 WHERE i.id = $1 OR ($1 = ANY (i.ancestor_ids) AND cardinality(i.ancestor_ids) <= $2) \
                 ORDER BY cardinality(i.ancestor_ids), i.index, i.id",
                [root_id.into(), (depth + levels).into()],
            ))
            .await
            .map_err(Error::handler)?;
        txn.rollback().await.ok();
        // a template is how a visible item renders, not content of its own:
        // its values are read as the system, for the templates visible items
        // name
        let mut template_ids: Vec<i32> = rows
            .iter()
            .filter_map(|r| r.try_get::<Option<i32>>("", "template_id").ok().flatten())
            .collect();
        template_ids.sort_unstable();
        template_ids.dedup();
        let mut templates: HashMap<i32, Map<String, Value>> = HashMap::new();
        if !template_ids.is_empty() {
            let found = db
                .query_all_raw(Statement::from_sql_and_values(
                    DbBackend::Postgres,
                    "SELECT id, values FROM items WHERE id = ANY ($1)",
                    [template_ids.into()],
                ))
                .await
                .map_err(Error::handler)?;
            for t in found {
                if let (Ok(id), Ok(Value::Object(v))) =
                    (t.try_get::<i32>("", "id"), t.try_get::<Value>("", "values"))
                {
                    templates.insert(id, v);
                }
            }
        }
        let mut nodes: HashMap<i32, (Option<i32>, Value)> = HashMap::with_capacity(rows.len());
        let mut order = Vec::with_capacity(rows.len());
        for r in &rows {
            let get_json = |c: &str| r.try_get::<Option<Value>>("", c).ok().flatten();
            let mut values = r
                .try_get::<Option<i32>>("", "template_id")
                .ok()
                .flatten()
                .and_then(|t| templates.get(&t).cloned())
                .unwrap_or_default();
            if let Some(Value::Object(o)) = get_json("values") {
                values.extend(o);
            }
            if let Some(Value::Object(o)) = get_json("private_values") {
                values.extend(o);
            }
            let id: i32 = r.try_get("", "id").map_err(Error::handler)?;
            let node = json!({
                "id": id,
                "path": r.try_get::<String>("", "path").unwrap_or_default(),
                "name": r.try_get::<String>("", "name").unwrap_or_default(),
                "type": r.try_get::<String>("", "item_type").unwrap_or_default(),
                "values": Value::Object(values),
                "children": [],
            });
            let node = loaf.execute(ITEM_PROCESS, node, ctx.clone()).await?;
            let parent: Option<i32> = r.try_get("", "parent_id").ok().flatten();
            nodes.insert(id, (parent, node));
            order.push(id);
        }
        // children under their parents, deepest first (push in reverse then
        // reverse each children list once to avoid O(K^2) insert(0, ..))
        for id in order.iter().rev() {
            if *id == root_id {
                continue;
            }
            let Some((Some(parent), mut node)) = nodes.remove(id) else {
                continue;
            };
            if let Some(Value::Array(children)) = node.get_mut("children") {
                children.reverse();
            }
            if let Some((_, p)) = nodes.get_mut(&parent) {
                if let Some(Value::Array(children)) = p.get_mut("children") {
                    children.push(node);
                }
            }
        }
        let mut page = nodes
            .remove(&root_id)
            .map(|(_, mut n)| {
                if let Some(Value::Array(children)) = n.get_mut("children") {
                    children.reverse();
                }
                n
            })
            .unwrap_or(Value::Null);
        if let (Some(rest), Some(o)) = (rest, page.as_object_mut()) {
            o.insert("rest".into(), Value::String(rest));
        }
        if let Some(key) = key {
            let mut cache = self.cache.write().unwrap_or_else(|e| e.into_inner());
            if cache.len() >= CACHE_LIMIT {
                let ttl = self.ttl;
                cache.retain(|_, c| c.at.elapsed() < ttl);
                if cache.len() >= CACHE_LIMIT {
                    cache.clear();
                }
            }
            cache.insert(
                key,
                Cached {
                    at: Instant::now(),
                    page: page.clone(),
                },
            );
        }
        Ok(page)
    }

    #[on(SPICEDB_SCHEMA)]
    async fn authz_schema(self: Arc<Self>, s: AuthzSchema) -> Result<AuthzSchema, Error> {
        Ok(schema(s))
    }

    #[on(parton_sea_orm::DB_SCHEMA)]
    async fn tables(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
        Ok(b.register(item::Entity).register(item_private::Entity))
    }

    /// `getPage(uri: String!, levels: Int): GQLTJson` in every role's schema.
    #[on(GRAPHQL_OPTIONS)]
    async fn extend(
        self: Arc<Self>,
        loaf: Loaf,
        mut opts: gqlize::SchemaOptions,
    ) -> Result<gqlize::SchemaOptions, Error> {
        let loaf_for_move = loaf.clone();
        let me = Arc::downgrade(&self);
        let field = ExtendField::new("GQLTJson", move |call| {
            let me = me.clone();
            let loaf = loaf.clone();
            async move {
                let me = me.upgrade().ok_or("items is shut down")?;
                let uri = call
                    .args
                    .get("uri")
                    .and_then(Value::as_str)
                    .unwrap_or("/")
                    .to_string();
                let levels = call.args.get("levels").and_then(Value::as_i64).unwrap_or(1) as i32;
                me.page(&loaf, &call.context, &uri, levels)
                    .await
                    .map_err(|e| {
                        tracing::error!(error = %e, "items: getPage");
                        "getPage failed".to_string()
                    })
            }
        })
        .arg("uri", "String!")
        .arg("levels", "Int")
        .description("The item at `uri` on the request's site, with its children to `levels`.");
        opts.extend_query.insert("getPage".into(), field);
        let me = Arc::downgrade(&self);
        let move_loaf = loaf_for_move;
        let mv = ExtendField::new("Boolean", move |call| {
            let me = me.clone();
            let loaf = move_loaf.clone();
            async move {
                let me = me.upgrade().ok_or("items is shut down")?;
                let int = |k: &str| {
                    call.args
                        .get(k)
                        .and_then(Value::as_i64)
                        .and_then(|v| i32::try_from(v).ok())
                };
                let (Some(id), Some(parent)) = (int("id"), int("parentId")) else {
                    return Err("id and parentId are required".to_string());
                };
                match move_item(&loaf, &call.context, &me.app_role, id, parent).await {
                    Ok(()) => {
                        me.invalidate();
                        Ok(Value::Bool(true))
                    }
                    Err(MoveError::Failed(e)) => {
                        tracing::error!(error = %e, "items: moveItem");
                        Err("the move failed".to_string())
                    }
                    Err(e) => Err(e.to_string()),
                }
            }
        })
        .arg("id", "Int!")
        .arg("parentId", "Int!")
        .description(
            "Move an item and its subtree under another item (you must edit both places).",
        );
        opts.extend_mutation.insert("moveItem".into(), mv);
        Ok(opts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_subtree_globs_are_accepted() {
        assert_eq!(subtree("/news/**").unwrap(), "/news");
        assert_eq!(subtree("/news").unwrap(), "/news");
        assert_eq!(subtree("/**").unwrap(), "/");
        assert_eq!(subtree("/").unwrap(), "/");
        assert!(subtree("**/private/*").is_err());
        assert!(subtree("/news/*.html").is_err());
        assert!(subtree("news/**").is_err());
    }

    #[test]
    fn dynamic_paths_look_up_every_ancestor() {
        assert_eq!(prefixes("/shop/p/42"), ["/shop/p", "/shop", "/"]);
        assert_eq!(prefixes("/a/"), ["/"]);
        assert!(prefixes("/").is_empty());
    }

    #[test]
    fn the_schema_is_valid() {
        let s = parton_spicedb::base_schema(AuthzSchema::new());
        schema(s).validate().unwrap();
    }
}

//! # parton-authz
//!
//! A deployment's authorization as one YAML file, applied idempotently to
//! SpiceDB and Postgres.
//!
//! ```yaml
//! sites:
//!   main: { default: true, hostnames: [www.example] }
//! roles:
//!   admin:  { models: { "*": [query, mutate] } }
//!   client:
//!     models: { Location: [query], Document: [query] }
//!     fields: { User.email: [hide], Location.state: [readonly] }
//!     items:  [{ path: /portal, grant: [viewer] }]
//!     functions: [user-admin.create]
//!   public: { models: { Site: [query] } }
//! site_roles:
//!   - { site: main, role: public, default: true }
//!   - { site: main, role: client }
//!   - { site: main, role: admin }
//! definitions:
//!   platform: { relations: { staff: [role#member] } }
//!   client:
//!     relations: { platform: [platform], member: [user] }
//!     permissions: { staff: [platform->staff], view: [staff], view_published: [member, view] }
//! relationships:
//!   - platform:main#staff@role:admin#member
//! copies:
//!   - { table: user_clients, resource: client, column: client_id, relation: member, subject: user, subject_column: user_id }
//!   - { table: clients, resource: client, relation: platform, subject: platform, subject_id: main }
//! policies:
//!   locations:
//!     resource: client
//!     foreign_key: client_id
//!     select: [view, { permission: view_published, when: "state <> 'Hidden'" }]
//!     insert: [view]
//! ```
//!
//! - [`AuthzFile`]: the parsed file ([`AuthzFile::load`],
//!   [`AuthzFile::from_yaml`]); parsing checks everything that needs no
//!   database (names, permissions' spelling, relationships, conditions).
//!   [`AuthzFile::materialize`] adds what the policies check to a
//!   `MaterializerSlice`.
//! - [`AuthzFile::apply`] (with an [`Env`]): checks the rest against the
//!   running app (models and fields in `DATA_MODELS`, the merged SpiceDB
//!   schema, tables and columns, items, sites), then upserts sites, roles
//!   and site roles, writes the SpiceDB schema if it differs, makes the
//!   relationships the file owns match it, syncs the copies and applies
//!   the RLS policies. `dry_run` computes the same [`Report`] and writes
//!   nothing. Every problem names its place in the file
//!   (`roles.client.models.Locaton: unknown model`).
//! - **Functions.** `roles.<role>.functions` lists the named functions
//!   (temporalize's, `<service>.<verb>`; `*`: every one) the role may call:
//!   `function:<service>/<verb>#call@role:<id>#member`, owned like the
//!   model grants. Nothing else lets a role call a function; the system
//!   calls any. A name no slice serves (`AUTHZ_FUNCTIONS`) is a problem.
//! - **System models.** `Role`, `Site` and `SiteRole`
//!   ([`parton_data::SYSTEM_MODELS`]) are this file's own rows: `"*"` grants
//!   them `query` only, and `mutate` on one by name is a problem
//!   (`roles.admin.models.Role: ...`). A grant an earlier file wrote is
//!   deleted on the next apply (it is recorded as the file's).
//! - **Ownership.** The relationships the file writes (model, field and item
//!   grants, `relationships`) are recorded in `authz_file_owned`; a
//!   relationship the file no longer implies is deleted only if it is
//!   recorded there, so relationships written by anything else (the admin
//!   `grant` mutation, workflows) are never touched. A copy owns its whole
//!   relation (`client#member@user`): SpiceDB is made to match the rows.
//!   Database rows are only created or updated, never deleted.
//! - **The default role's pages are everyone's.** Item grants go to the
//!   role's site role (`site_role:<id>#member`), except for a site's
//!   default role (anonymous visitors, and users with no role there): no
//!   one is a member of it and anonymous callers only match `*`, so its
//!   item grants go to `user:*`.
//! - [`AuthzFileSlice`]: adds the file's definitions to `SPICEDB_SCHEMA`,
//!   applies the file on `INITIALIZE` (after `DataSlice` and
//!   `SpiceDbSlice`, so before any `READY` reads a grant), and adds the
//!   `authz apply [--dry-run]` subcommand to `parton-cli`.
//! - **Copies follow their rows at run time.** Applying installs a row
//!   trigger on each copy's table that queues every write's old and new
//!   resource id in the writing transaction (any writer: GraphQL,
//!   temporalize, workflows, plain SQL); from `READY` the slice drains the
//!   queue (`parton_spicedb::copy::CopyFollower`): each queued resource is
//!   synced to SpiceDB, with provisional rows so row-level security follows
//!   at once, and retried until SpiceDB takes it
//!   ([`AuthzFileSlice::follow_copies`]).
//!
//! Conditions (`when`, `filter`, `insert_check`) are **trusted SQL**: they
//! come from the deployment's file, never from a request.
//!
//! **Configuration.** [`AuthzFileSlice::new`] applies the file it is given
//! and never reads the environment; [`AuthzFileSlice::from_env_or`] applies
//! the file `PARTON_AUTHZ_FILE` (alias `AUTHZ_FILE`) names, read on `LOAD`
//! from the [`AuthzConfig`] section, else the app's built-in one. A missing
//! or bad file fails the load.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};

use futures::stream::{self, StreamExt, TryStreamExt};

use gqlize::ormize::Registry;
use parton_cli::{ArgMatches, CliOutcome, Command, CLI_CONFIGURE, CLI_RUN};
use parton_data::{doc_hash, role, site, site_role, DataSlice};
use parton_sea_orm::ddl::{
    lock_timeout_sql, run_at_start, DdlClass, DdlOutcome, DdlSettings, DDL_LOCK_TIMEOUT,
};
use parton_sea_orm::SeaOrmSlice;
use parton_spicedb::copy::{CopyFollower, RelationCopy, SubjectSource};
use parton_spicedb::model::{SubjectType, Term};
use parton_spicedb::{
    Authz, AuthzSchema, Check, Command as Cmd, Consistency, Definition, Filter, MaterializerSlice,
    Object, Rel, RlsPolicies, SpiceDbSlice, Subject, TablePolicy, Update, EVERYONE,
    MODEL_PERMISSIONS, SPICEDB_SCHEMA,
};
use sandwich::{events, slice, Error, Loaf};
use sea_orm::{
    ActiveModelTrait, ConnectionTrait, DatabaseConnection, DbBackend, EntityTrait, Set, Statement,
    TransactionTrait,
};
use serde_json::json;

mod config;
pub mod format;

pub use config::{AuthzConfig, AUTHZ_FILE_VAR};
pub use format::{CheckSpec, FileSpec, FullCheck, PolicySpec};

/// One problem with the file, at a place in it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Problem {
    /// `roles.client.models.Location`; empty for the whole file.
    pub path: String,
    pub message: String,
}

impl std::fmt::Display for Problem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.path.is_empty() {
            f.write_str(&self.message)
        } else {
            write!(f, "{}: {}", self.path, self.message)
        }
    }
}

/// Everything wrong with a file (or the failure that stopped an apply).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthzFileError(pub Vec<Problem>);

impl AuthzFileError {
    fn one(path: impl Into<String>, message: impl Into<String>) -> Self {
        AuthzFileError(vec![Problem {
            path: path.into(),
            message: message.into(),
        }])
    }

    fn failed(e: impl std::fmt::Display) -> Self {
        Self::one("", format!("apply failed: {e}"))
    }
}

impl std::fmt::Display for AuthzFileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "authorization file: ")?;
        for (i, p) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str("; ")?;
            }
            write!(f, "{p}")?;
        }
        Ok(())
    }
}

impl std::error::Error for AuthzFileError {}

#[derive(Default)]
struct Problems(Vec<Problem>);

impl Problems {
    fn add(&mut self, path: impl Into<String>, message: impl Into<String>) {
        self.0.push(Problem {
            path: path.into(),
            message: message.into(),
        });
    }

    fn into_result(self) -> Result<(), AuthzFileError> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(AuthzFileError(self.0))
        }
    }
}

const MODEL_GRANTS: [&str; 2] = ["query", "mutate"];
const FIELD_RULES: [&str; 2] = ["hide", "readonly"];

fn is_ident(s: &str) -> bool {
    s.len() <= parton_shared::MAX_IDENT_LEN && parton_shared::is_spicedb_ident(s)
}

/// Role and site names appear in object ids (`site_role:<site>/<role>`).
/// `<service>.<verb>`: a lowercase kebab-case service, a dot, and a verb
/// starting with a lowercase letter (letters, digits, `_`), as temporalize
/// names functions.
fn is_function_name(name: &str) -> bool {
    let Some((service, verb)) = name.split_once('.') else {
        return false;
    };
    let lower = |c: char| c.is_ascii_lowercase();
    service.starts_with(lower)
        && service
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
        && verb.starts_with(lower)
        && verb.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn is_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 100
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
}

/// `/x/**`, `/x` → `/x`; `/**` → `/`.
fn subtree(glob: &str) -> Option<String> {
    let base = glob
        .strip_suffix("/**")
        .map(|b| if b.is_empty() { "/" } else { b })
        .unwrap_or(glob);
    if !base.starts_with('/') || base.contains(['*', '?', '[', '{']) {
        return None;
    }
    Some(if base.len() > 1 {
        base.trim_end_matches('/').to_string()
    } else {
        base.to_string()
    })
}

/// A parsed, checked authorization file. See the [crate docs](crate).
#[derive(Debug, Clone)]
pub struct AuthzFile {
    spec: FileSpec,
    copies: Vec<(String, RelationCopy)>,
    tables: Vec<(String, TablePolicy)>,
    relationships: Vec<(String, Rel)>,
}

fn command_name(c: Cmd) -> &'static str {
    match c {
        Cmd::Select => "select",
        Cmd::Insert => "insert",
        Cmd::Update => "update",
        Cmd::Delete => "delete",
    }
}

impl AuthzFile {
    /// The file `PARTON_AUTHZ_FILE` (alias `AUTHZ_FILE`) names in `env`
    /// ([`AuthzConfig`]; `Env::process()`, a jam's `Loaf::env()`), else
    /// `builtin_yaml`. For an app that needs the file while it builds the
    /// jam (`AuthzFile::materialize`); pass the result to
    /// [`AuthzFileSlice::new`]. A bad variable, a missing or bad file, or a
    /// bad built-in file is an error naming it.
    pub fn from_env_or(env: &sandwich::config::Env, builtin_yaml: &str) -> Result<Self, Error> {
        use sandwich::config::FromEnv;
        match AuthzConfig::from_env(env).map_err(Error::Section)?.file {
            Some(path) => load_named(&path),
            None => Self::from_yaml(builtin_yaml).map_err(Error::handler),
        }
    }

    /// Read and check `path`.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, AuthzFileError> {
        let p = path.as_ref();
        let text = std::fs::read_to_string(p)
            .map_err(|e| AuthzFileError::one("", format!("{}: {e}", p.display())))?;
        Self::from_yaml(&text)
    }

    /// Parse and check a file's text.
    pub fn from_yaml(text: &str) -> Result<Self, AuthzFileError> {
        let spec: FileSpec = serde_norway::from_str(text)
            .map_err(|e| AuthzFileError::one("", format!("not a valid file: {e}")))?;
        Self::from_spec(spec)
    }

    /// Check a file given as data.
    pub fn from_spec(spec: FileSpec) -> Result<Self, AuthzFileError> {
        let mut p = Problems::default();
        for (name, s) in &spec.sites {
            if !is_name(name) {
                p.add(
                    format!("sites.{name}"),
                    "a site name is letters, digits, `_`, `-`, `.`",
                );
            }
            if s.hostnames.iter().any(|h| h.is_empty()) {
                p.add(format!("sites.{name}.hostnames"), "empty host name");
            }
        }
        if spec.sites.values().filter(|s| s.default).count() > 1 {
            p.add("sites", "more than one default site");
        }
        for (name, r) in &spec.roles {
            let at = format!("roles.{name}");
            if !is_name(name) {
                p.add(&at, "a role name is letters, digits, `_`, `-`, `.`");
            }
            for (model, grants) in &r.models {
                for g in grants {
                    if !MODEL_GRANTS.contains(&g.as_str()) {
                        p.add(
                            format!("{at}.models.{model}"),
                            format!("unknown model grant `{g}` (use query, mutate)"),
                        );
                    } else if g == "mutate" && parton_data::is_system_model(model) {
                        p.add(
                            format!("{at}.models.{model}"),
                            format!(
                                "`{model}` is the deployment's configuration (this file's sites, \
                                 roles and site_roles), written only by the system: no role is \
                                 granted mutate on it (query only)"
                            ),
                        );
                    }
                }
            }
            for f in &r.functions {
                if f != "*" && !is_function_name(f) {
                    p.add(
                        format!("{at}.functions.{f}"),
                        "a function is `<service>.<verb>` (or `*`)",
                    );
                }
            }
            for (field, rules) in &r.fields {
                if field
                    .split_once('.')
                    .is_none_or(|(m, f)| m.is_empty() || f.is_empty())
                {
                    p.add(format!("{at}.fields.{field}"), "a field is `Model.field`");
                }
                for rule in rules {
                    if !FIELD_RULES.contains(&rule.as_str()) {
                        p.add(
                            format!("{at}.fields.{field}"),
                            format!("unknown field rule `{rule}` (use hide, readonly)"),
                        );
                    }
                }
            }
            for (i, item) in r.items.iter().enumerate() {
                let at = format!("{at}.items[{i}]");
                if subtree(&item.path).is_none() {
                    p.add(
                        format!("{at}.path"),
                        format!(
                            "`{}` is not a subtree: use `/folder/**`, `/folder` or `/**`",
                            item.path
                        ),
                    );
                }
                if item.grant.is_empty() {
                    p.add(format!("{at}.grant"), "no relation to grant");
                }
                if let Some(s) = &item.site {
                    if !spec
                        .site_roles
                        .iter()
                        .any(|x| &x.site == s && &x.role == name)
                    {
                        p.add(
                            format!("{at}.site"),
                            format!("role `{name}` is not mapped to site `{s}` (site_roles)"),
                        );
                    }
                } else if spec.site_roles.iter().filter(|x| &x.role == name).count() != 1 {
                    p.add(
                        format!("{at}.site"),
                        format!("name the site: role `{name}` is not mapped to exactly one site"),
                    );
                }
            }
        }
        let mut pairs = BTreeSet::new();
        let mut defaults = BTreeMap::new();
        for (i, sr) in spec.site_roles.iter().enumerate() {
            let at = format!("site_roles[{i}]");
            if !spec.roles.contains_key(&sr.role) {
                p.add(format!("{at}.role"), format!("unknown role `{}`", sr.role));
            }
            if !pairs.insert((sr.site.clone(), sr.role.clone())) {
                p.add(&at, format!("`{}/{}` is listed twice", sr.site, sr.role));
            }
            if sr.default {
                *defaults.entry(sr.site.clone()).or_insert(0) += 1;
            }
        }
        for (site, n) in defaults {
            if n > 1 {
                p.add("site_roles", format!("site `{site}` has {n} default roles"));
            }
        }
        for (name, d) in &spec.definitions {
            let at = format!("definitions.{name}");
            if !is_ident(name) {
                p.add(&at, "a type name is lower case, digits, `_`");
            }
            for (r, subjects) in &d.relations {
                if !is_ident(r) {
                    p.add(format!("{at}.relations.{r}"), "not an identifier");
                }
                for s in subjects {
                    if let Err(e) = SubjectType::parse(s) {
                        p.add(format!("{at}.relations.{r}"), e.0);
                    }
                }
            }
            for (perm, terms) in &d.permissions {
                if !is_ident(perm) {
                    p.add(format!("{at}.permissions.{perm}"), "not an identifier");
                }
                for t in terms {
                    if let Err(e) = Term::parse(t) {
                        p.add(format!("{at}.permissions.{perm}"), e.0);
                    }
                }
            }
        }
        let mut relationships = Vec::new();
        for (i, r) in spec.relationships.iter().enumerate() {
            let at = format!("relationships[{i}]");
            match r.parse::<Rel>() {
                Ok(rel) => relationships.push((at, rel)),
                Err(e) => p.add(at, e.message),
            }
        }
        let mut copies = Vec::new();
        for (i, c) in spec.copies.iter().enumerate() {
            let at = format!("copies[{i}]");
            let subject = match (&c.subject_column, &c.subject_id) {
                (Some(col), None) => SubjectSource::Column(col.clone()),
                (None, Some(id)) => SubjectSource::Fixed(id.clone()),
                _ => {
                    p.add(&at, "give one of `subject_column` and `subject_id`");
                    continue;
                }
            };
            let copy = RelationCopy {
                table: c.table.clone(),
                resource_column: c.column.clone(),
                resource_type: c.resource.clone(),
                relation: c.relation.clone(),
                subject_type: c.subject.clone(),
                subject,
                subject_relation: c.subject_relation.clone(),
                filter: c.filter.clone(),
            };
            match copy.check() {
                Ok(()) => copies.push((at, copy)),
                Err(e) => p.add(at, e.to_string()),
            }
        }
        for (i, (at, c)) in copies.iter().enumerate() {
            if copies[..i].iter().any(|(_, o)| o.owns() == c.owns()) {
                p.add(at, format!("another copy already owns `{}`", c.owns()));
            }
            for (rat, rel) in &relationships {
                if c.owns_rel(rel) {
                    p.add(
                        rat,
                        format!("`{rel}` is in `{}`, which {at} owns", c.owns()),
                    );
                }
            }
        }
        let mut tables = Vec::new();
        for (table, ps) in &spec.policies {
            let at = format!("policies.{table}");
            let mut t = TablePolicy::new(table, &ps.resource);
            match (&ps.id_column, &ps.foreign_key) {
                (Some(_), Some(_)) => p.add(&at, "give `id_column` or `foreign_key`, not both"),
                (Some(c), None) => t = t.id_column(c),
                (None, Some(c)) => t = t.foreign_key(c),
                (None, None) => {}
            }
            if let Some(a) = &ps.ancestors {
                t = t.ancestors(a);
            }
            if let Some(sql) = &ps.insert_check {
                t = t.insert_check(sql);
            }
            for (cmd, checks) in [
                (Cmd::Select, &ps.select),
                (Cmd::Insert, &ps.insert),
                (Cmd::Update, &ps.update),
                (Cmd::Delete, &ps.delete),
            ] {
                for (i, c) in checks.iter().enumerate() {
                    let at = format!("{at}.{}[{i}]", command_name(cmd));
                    let f = c.full();
                    let mut check = Check::new(&f.permission);
                    if let Some(on) = &f.on {
                        check = check.on(on);
                    }
                    match (&f.column, &f.id) {
                        (Some(_), Some(_)) => p.add(&at, "give `column` or `id`, not both"),
                        (Some(col), None) => check = check.column(col),
                        (None, Some(id)) => check = check.literal(id),
                        (None, None) if f.on.is_some() => {
                            p.add(&at, "a check `on` another type needs `column` or `id`")
                        }
                        (None, None) => {}
                    }
                    if let Some(w) = &f.when {
                        check = check.when(w);
                    }
                    // one table at a time, so the problem has a place
                    let single = RlsPolicies::new(parton_data::APP_ROLE)
                        .table(TablePolicy::new(table, &ps.resource).check(cmd, check.clone()));
                    if let Err(e) = single.sql() {
                        p.add(&at, e.0);
                    }
                    t = t.check(cmd, check);
                }
            }
            if t.rules.is_empty() {
                p.add(&at, "no command has a check (the request role could do nothing: use `lock` in code instead)");
            }
            if let Err(e) = RlsPolicies::new(parton_data::APP_ROLE)
                .table(t.clone())
                .sql()
            {
                p.add(&at, e.0);
            }
            tables.push((at, t));
        }
        for (ty, perms) in &spec.materialize {
            if !is_ident(ty) || perms.iter().any(|x| !is_ident(x)) {
                p.add(format!("materialize.{ty}"), "not an identifier");
            }
        }
        p.into_result()?;
        Ok(AuthzFile {
            spec,
            copies,
            tables,
            relationships,
        })
    }

    /// The file as data.
    pub fn spec(&self) -> &FileSpec {
        &self.spec
    }

    /// The file's SpiceDB definitions, added to `schema`.
    pub fn schema(&self, mut schema: AuthzSchema) -> AuthzSchema {
        for (name, d) in &self.spec.definitions {
            let mut def = Definition::new(name.clone());
            for (r, subjects) in &d.relations {
                let s: Vec<&str> = subjects.iter().map(String::as_str).collect();
                def = def.relation(r, &s);
            }
            for (perm, terms) in &d.permissions {
                let t: Vec<&str> = terms.iter().map(String::as_str).collect();
                def = def.permission(perm, &t);
            }
            if let Some(h) = &d.hierarchy {
                def = def.hierarchy(h);
            }
            schema = schema.definition(def);
        }
        schema
    }

    /// Every `(type, permission)` the file needs materialized: the
    /// policies' checks, `materialize`, and (for model-gated tables) the
    /// model permissions.
    pub fn materialized(&self) -> Vec<(String, String)> {
        let mut out: BTreeSet<(String, String)> =
            self.tables.iter().flat_map(|(_, t)| t.checked()).collect();
        for (ty, perms) in &self.spec.materialize {
            for p in perms {
                out.insert((ty.clone(), p.clone()));
            }
        }
        for p in MODEL_PERMISSIONS {
            out.insert(("model".into(), p.into()));
        }
        out.into_iter().collect()
    }

    /// Add what [`AuthzFile::materialized`] lists to a materializer.
    pub fn materialize(&self, mut m: MaterializerSlice) -> MaterializerSlice {
        for (ty, p) in self.materialized() {
            m = m.materialize(&ty, &[p.as_str()]);
        }
        m
    }

    /// The copies, as the loader syncs them.
    pub fn copies(&self) -> Vec<RelationCopy> {
        self.copies.iter().map(|(_, c)| c.clone()).collect()
    }

    /// The row policies, added to `p`.
    pub fn policies(&self, mut p: RlsPolicies) -> RlsPolicies {
        for (_, t) in &self.tables {
            p = p.table(t.clone());
        }
        p
    }
}

/// What an apply works against.
pub struct Env<'a> {
    pub db: &'a DatabaseConnection,
    pub authz: &'a Authz,
    /// The merged schema (`SpiceDbSlice::schema`, which includes the file's
    /// definitions when [`AuthzFileSlice`] is loaded).
    pub schema: &'a AuthzSchema,
    /// The app's models (`parton_data::models(..).registry()`).
    pub registry: &'a Registry,
    /// The named functions a role can be granted
    /// (`parton_spicedb::AUTHZ_FUNCTIONS`).
    pub functions: &'a [String],
    /// What the running materializer materializes (`None`: not checked).
    pub materialized: Option<&'a [(String, Vec<String>)]>,
    /// For the copies' provisional rows.
    pub materializer: Option<&'a MaterializerSlice>,
    /// The app's other policies (items, files), which the file's are added
    /// to.
    pub base_policies: RlsPolicies,
    /// Gate every model table no policy covers by the model grants
    /// (`RlsPolicies::model`).
    pub model_policies: bool,
    /// The ledger key: one per file.
    pub source: &'a str,
}

/// What an apply did (or would do).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Report {
    /// One line per change: `+ ...` added, `- ...` removed, `~ ...` changed.
    pub changes: Vec<String>,
    pub dry_run: bool,
}

impl Report {
    /// Nothing to do.
    pub fn is_noop(&self) -> bool {
        self.changes.is_empty()
    }
}

impl std::fmt::Display for Report {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.changes.is_empty() {
            return writeln!(f, "authorization: up to date");
        }
        let verb = if self.dry_run {
            "would apply"
        } else {
            "applied"
        };
        writeln!(f, "authorization: {verb} {} change(s)", self.changes.len())?;
        for c in &self.changes {
            writeln!(f, "  {c}")?;
        }
        Ok(())
    }
}

async fn exec<C: ConnectionTrait>(db: &C, sql: &str) -> Result<(), AuthzFileError> {
    db.execute_unprepared(sql)
        .await
        .map(|_| ())
        .map_err(AuthzFileError::failed)
}

async fn query<C: ConnectionTrait>(
    db: &C,
    sql: &str,
    values: Vec<sea_orm::Value>,
) -> Result<Vec<sea_orm::QueryResult>, AuthzFileError> {
    db.query_all_raw(Statement::from_sql_and_values(
        DbBackend::Postgres,
        sql,
        values,
    ))
    .await
    .map_err(AuthzFileError::failed)
}

const LEDGER: &str = "CREATE TABLE IF NOT EXISTS authz_file_owned \
     (source text NOT NULL, rel text NOT NULL, PRIMARY KEY (source, rel));\n\
     CREATE TABLE IF NOT EXISTS authz_file_state \
     (source text PRIMARY KEY, policies_sha text NOT NULL);\n\
     REVOKE ALL ON authz_file_owned, authz_file_state FROM PUBLIC;";

/// The schema text as comparable lines per definition.
fn schema_shape(zed: &str) -> BTreeMap<String, BTreeSet<String>> {
    let mut out: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut current = String::new();
    for line in zed.lines() {
        let l = line.split_whitespace().collect::<Vec<_>>().join(" ");
        if l.is_empty() || l == "}" || l.starts_with("//") || l.starts_with("/*") {
            continue;
        }
        if let Some(rest) = l.strip_prefix("definition ") {
            current = rest
                .trim_end_matches("{}")
                .trim_end_matches('{')
                .trim()
                .to_string();
            out.entry(current.clone()).or_default();
            continue;
        }
        out.entry(current.clone()).or_default().insert(l);
    }
    out
}

/// Ids by name, from the database.
#[derive(Default)]
struct Ids {
    sites: BTreeMap<String, site::Model>,
    roles: BTreeMap<String, role::Model>,
    /// `(site id, role id)` → site role.
    site_roles: BTreeMap<(i32, i32), site_role::Model>,
}

impl Ids {
    async fn load(db: &DatabaseConnection) -> Result<Self, AuthzFileError> {
        let (sites, roles, site_roles) = futures::future::try_join3(
            site::Entity::find().all(db),
            role::Entity::find().all(db),
            site_role::Entity::find().all(db),
        )
        .await
        .map_err(AuthzFileError::failed)?;
        Ok(Ids {
            sites: sites.into_iter().map(|s| (s.name.clone(), s)).collect(),
            roles: roles.into_iter().map(|r| (r.name.clone(), r)).collect(),
            site_roles: site_roles
                .into_iter()
                .map(|s| ((s.site_id, s.role_id), s))
                .collect(),
        })
    }

    /// `None` for a name not created yet (a dry run).
    fn site(&self, name: &str) -> Option<i32> {
        self.sites.get(name).map(|s| s.id)
    }

    fn role(&self, name: &str) -> Option<i32> {
        self.roles.get(name).map(|r| r.id)
    }

    fn site_role(&self, site: &str, role: &str) -> Option<i32> {
        let key = (self.site(site)?, self.role(role)?);
        self.site_roles.get(&key).map(|s| s.id)
    }
}

/// An id, or a placeholder for one a dry run would create.
fn or_new(id: Option<i32>, name: &str) -> String {
    id.map(|i| i.to_string())
        .unwrap_or_else(|| format!("new({name})"))
}

impl AuthzFile {
    /// Check the file against `env` and apply it (or, with `dry_run`, only
    /// report what would change). See the [crate docs](crate).
    pub async fn apply(&self, env: &Env<'_>, dry_run: bool) -> Result<Report, AuthzFileError> {
        if env.db.get_database_backend() != DbBackend::Postgres {
            return Err(AuthzFileError::one("", "needs Postgres"));
        }
        // instances starting together apply one after the other: the lock
        // lives in a transaction held until this apply ends
        let guard = env.db.begin().await.map_err(AuthzFileError::failed)?;
        query(
            &guard,
            "SELECT pg_advisory_xact_lock(hashtext($1))::text AS l",
            vec![format!("parton.authz.{}", env.source).into()],
        )
        .await?;
        let out = self.apply_locked(env, dry_run).await;
        guard.rollback().await.ok();
        out
    }

    async fn apply_locked(&self, env: &Env<'_>, dry_run: bool) -> Result<Report, AuthzFileError> {
        exec(env.db, LEDGER).await?;
        let mut report = Report {
            changes: Vec::new(),
            dry_run,
        };
        let ids = Ids::load(env.db).await?;
        self.check_env(env, &ids).await?;

        // 1. sites, roles, site roles
        let ids = self.apply_rows(env, ids, dry_run, &mut report).await?;

        // 2. the schema
        let want = env
            .schema
            .to_zed()
            .map_err(|e| AuthzFileError::one("definitions", e.0))?;
        let have = env
            .authz
            .read_schema()
            .await
            .map_err(AuthzFileError::failed)?;
        if schema_shape(&want) != schema_shape(&have) {
            report.changes.push("~ spicedb schema".into());
            if !dry_run {
                env.authz
                    .write_schema(&want)
                    .await
                    .map_err(AuthzFileError::failed)?;
            }
        }

        // 3. the relationships the file owns
        let expected = self.expected(env, &ids).await?;
        self.apply_owned(env, &expected, dry_run, &mut report)
            .await?;

        // 4. copies: the triggers that queue each later write first, so
        // nothing written after the full sync is missed
        if !dry_run {
            parton_spicedb::copy::install_triggers(env.db, env.source, &self.copies())
                .await
                .map_err(AuthzFileError::failed)?;
        }
        for c in self.copies() {
            let updates = if dry_run {
                c.plan(env.db, env.authz, None).await
            } else {
                c.sync_all(env.db, env.authz, env.materializer).await
            }
            .map_err(AuthzFileError::failed)?;
            for u in updates {
                report.changes.push(update_line(&u, Some(&c.owns())));
            }
        }

        // 5. row policies
        let sql = self
            .all_policies(env)
            .sql()
            .map_err(|e| AuthzFileError::one("policies", e.0))?;
        let sha = parton_shared::sha256_hex(&sql);
        let stored = query(
            env.db,
            "SELECT policies_sha FROM authz_file_state WHERE source = $1",
            vec![env.source.into()],
        )
        .await?
        .first()
        .and_then(|r| r.try_get::<String>("", "policies_sha").ok());
        if stored.as_deref() != Some(sha.as_str()) {
            let tables: Vec<String> = self.tables.iter().map(|(_, t)| t.table.clone()).collect();
            report
                .changes
                .push(format!("~ row policies ({})", tables.join(", ")));
            if !dry_run {
                // the policies' DDL locks every table they cover: security
                // startup DDL (`parton_sea_orm::ddl::run_at_start`), each try
                // under a short lock timeout, retried with backoff until the
                // deadline, so a long transaction on one makes this start
                // fail (or, with PARTON_DDL_ALLOW_STALE, start unhealthy with
                // the old policies and retry in the background) rather than
                // queue every request behind it. Their text comes from
                // the file, not the build: no version, the last start to
                // apply a file wins (a rollout must not mix processes whose
                // files differ)
                let (db, sql, source, sha) = (
                    env.db.clone(),
                    sql.clone(),
                    env.source.to_string(),
                    sha.clone(),
                );
                let once = move || {
                    let (db, sql, source, sha) =
                        (db.clone(), sql.clone(), source.clone(), sha.clone());
                    async move {
                        let txn = db.begin().await?;
                        let out = async {
                            txn.execute_unprepared(&lock_timeout_sql(DDL_LOCK_TIMEOUT))
                                .await?;
                            // another process may have applied them meanwhile
                            let stored = txn
                                .query_one_raw(Statement::from_sql_and_values(
                                    DbBackend::Postgres,
                                    "SELECT policies_sha FROM authz_file_state WHERE source = $1",
                                    [source.clone().into()],
                                ))
                                .await?
                                .and_then(|r| r.try_get::<String>("", "policies_sha").ok());
                            if stored.as_deref() == Some(sha.as_str()) {
                                return Ok(());
                            }
                            txn.execute_unprepared(&sql).await?;
                            txn.execute_raw(Statement::from_sql_and_values(
                                DbBackend::Postgres,
                                "INSERT INTO authz_file_state (source, policies_sha) VALUES ($1, $2) \
                                 ON CONFLICT (source) DO UPDATE SET policies_sha = EXCLUDED.policies_sha",
                                [source.clone().into(), sha.clone().into()],
                            ))
                            .await?;
                            Ok::<(), sea_orm::DbErr>(())
                        }
                        .await;
                        match out {
                            Ok(()) => txn.commit().await,
                            Err(e) => {
                                txn.rollback().await.ok();
                                Err(e)
                            }
                        }
                    }
                };
                let out = run_at_start(
                    format!("authz.policies.{}", env.source),
                    DdlClass::Security,
                    once,
                )
                .await
                .map_err(AuthzFileError::failed)?;
                if let DdlOutcome::Deferred(why) = out {
                    report.changes.push(format!(
                        "! row policies deferred (tables locked; the old ones stay, unhealthy until applied): {why}"
                    ));
                }
            }
        }
        Ok(report)
    }

    /// Every policy: the app's, the file's, and the model gate for every
    /// other model table.
    fn all_policies(&self, env: &Env<'_>) -> RlsPolicies {
        let mut p = self.policies(env.base_policies.clone());
        if env.model_policies {
            for m in env.registry.models.values() {
                if !p.covers(&m.table) {
                    p = p.model(&m.table, &m.name);
                }
            }
        }
        p
    }

    /// The checks that need the database, the schema and the models.
    async fn check_env(&self, env: &Env<'_>, ids: &Ids) -> Result<(), AuthzFileError> {
        let mut p = Problems::default();
        let spec = &self.spec;
        let site_known = |s: &str| spec.sites.contains_key(s) || ids.sites.contains_key(s);
        for (i, sr) in spec.site_roles.iter().enumerate() {
            if !site_known(&sr.site) {
                p.add(
                    format!("site_roles[{i}].site"),
                    format!("unknown site `{}`", sr.site),
                );
            }
        }
        let schema = env.schema;
        if let Err(e) = schema.validate() {
            p.add("definitions", e.0);
        }
        let reg = env.registry;
        for (name, r) in &spec.roles {
            for model in r.models.keys() {
                if model != "*" && reg.model(model).is_none() {
                    p.add(format!("roles.{name}.models.{model}"), "unknown model");
                }
            }
            for f in &r.functions {
                if f != "*" && !env.functions.contains(f) {
                    p.add(format!("roles.{name}.functions.{f}"), "unknown function");
                }
            }
            for field in r.fields.keys() {
                let at = format!("roles.{name}.fields.{field}");
                let Some((m, f)) = field.split_once('.') else {
                    continue;
                };
                match reg.model(m) {
                    None => p.add(at, format!("unknown model `{m}`")),
                    Some(model) => {
                        let known = model.fields.contains_key(f)
                            || model.associations.contains_key(f)
                            || model
                                .definition
                                .expose
                                .instance_methods
                                .query
                                .contains_key(f)
                            || model
                                .definition
                                .expose
                                .instance_methods
                                .mutations
                                .contains_key(f);
                        if !known {
                            p.add(at, format!("`{m}` has no field `{f}`"));
                        }
                    }
                }
            }
            for (i, item) in r.items.iter().enumerate() {
                for g in &item.grant {
                    if schema.relation_subjects("item", g).is_none() {
                        p.add(
                            format!("roles.{name}.items[{i}].grant"),
                            format!("`item` has no relation `{g}`"),
                        );
                    }
                }
            }
        }
        for (at, rel) in &self.relationships {
            match schema.relation_subjects(&rel.resource.ty, &rel.relation) {
                None => p.add(
                    at,
                    format!("`{}` has no relation `{}`", rel.resource.ty, rel.relation),
                ),
                Some(subjects) => {
                    let ok = subjects.iter().any(|s| match (s, &rel.subject.relation) {
                        (SubjectType::Type(t), None) => *t == rel.subject.object.ty,
                        (SubjectType::Wildcard(t), None) => {
                            *t == rel.subject.object.ty && rel.subject.object.id == "*"
                        }
                        (SubjectType::Set(t, r), Some(sr)) => {
                            *t == rel.subject.object.ty && r == sr
                        }
                        _ => false,
                    });
                    if !ok {
                        p.add(
                            at,
                            format!(
                                "`{}#{}` does not allow subject `{}`",
                                rel.resource.ty, rel.relation, rel.subject
                            ),
                        );
                    }
                }
            }
            for o in [&rel.resource, &rel.subject.object] {
                match o.ty.as_str() {
                    "role" if !spec.roles.contains_key(&o.id) => {
                        p.add(at, format!("unknown role `{}`", o.id))
                    }
                    "site" if !site_known(&o.id) => p.add(at, format!("unknown site `{}`", o.id)),
                    "site_role" => {
                        let known = o.id.split_once('/').is_some_and(|(s, r)| {
                            spec.site_roles.iter().any(|x| x.site == s && x.role == r)
                        });
                        if !known {
                            p.add(
                                at,
                                format!(
                                    "`site_role:{}` is not `<site>/<role>` from site_roles",
                                    o.id
                                ),
                            );
                        }
                    }
                    _ => {}
                }
            }
        }
        // Load column metadata for every referenced table in one pg_catalog
        // round-trip instead of N+1 information_schema.columns queries.
        let mut tables_to_check: Vec<String> = Vec::new();
        let mut seen_tables: HashSet<&str> = HashSet::new();
        for (_, c) in &self.copies {
            if seen_tables.insert(c.table.as_str()) {
                tables_to_check.push(c.table.clone());
            }
        }
        for (_, t) in &self.tables {
            if seen_tables.insert(t.table.as_str()) {
                tables_to_check.push(t.table.clone());
            }
        }
        let table_columns = load_table_columns(env.db, &tables_to_check).await?;

        for (at, c) in &self.copies {
            match schema.relation_subjects(&c.resource_type, &c.relation) {
                None => p.add(
                    at,
                    format!("`{}` has no relation `{}`", c.resource_type, c.relation),
                ),
                Some(subjects) => {
                    let ok = subjects.iter().any(|s| match (s, &c.subject_relation) {
                        (SubjectType::Type(t), None) => *t == c.subject_type,
                        (SubjectType::Set(t, r), Some(sr)) => *t == c.subject_type && r == sr,
                        _ => false,
                    });
                    if !ok {
                        p.add(
                            at,
                            format!(
                                "`{}#{}` does not allow `{}` subjects",
                                c.resource_type, c.relation, c.subject_type
                            ),
                        );
                    }
                }
            }
            let mut cols = vec![c.resource_column.clone()];
            if let SubjectSource::Column(s) = &c.subject {
                cols.push(s.clone());
            }
            check_columns_from(&table_columns, &mut p, at, &c.table, &cols);
        }
        let materialized: Option<BTreeSet<(String, String)>> = env.materialized.map(|m| {
            m.iter()
                .flat_map(|(t, ps)| ps.iter().map(move |p| (t.clone(), p.clone())))
                .collect()
        });
        for (at, t) in &self.tables {
            let mut cols = vec![t.id_column.clone()];
            if let Some(a) = &t.ancestors_column {
                cols.push(a.clone());
            }
            for (cmd, check) in &t.rules {
                let cat = format!("{at}.{}", command_name(*cmd));
                let ty = check.resource_type.as_deref().unwrap_or(&t.resource_type);
                if let Err(e) = schema.decompose(ty, &check.permission) {
                    p.add(&cat, e.0);
                } else if let Some(m) = &materialized {
                    if !m.contains(&(ty.to_string(), check.permission.clone())) {
                        p.add(
                            &cat,
                            format!(
                                "the materializer does not materialize `{ty}#{}` (build it with `AuthzFile::materialize`)",
                                check.permission
                            ),
                        );
                    }
                }
                if let parton_spicedb::Ids::Column(c) = &check.ids {
                    cols.push(c.clone());
                }
            }
            check_columns_from(&table_columns, &mut p, at, &t.table, &cols);
        }
        p.into_result()
    }

    /// Upsert sites, roles and site roles; returns the ids afterwards.
    async fn apply_rows(
        &self,
        env: &Env<'_>,
        mut ids: Ids,
        dry_run: bool,
        report: &mut Report,
    ) -> Result<Ids, AuthzFileError> {
        let spec = &self.spec;
        let db = env.db;
        let mut txn: Option<sea_orm::DatabaseTransaction> = None;
        let f = AuthzFileError::failed;
        for (name, s) in &spec.sites {
            let hostnames = json!(s.hostnames);
            match ids.sites.get(name) {
                None => {
                    report.changes.push(format!("+ site {name}"));
                    let doc = json!({ "hostnames": hostnames });
                    if !dry_run {
                        if txn.is_none() {
                            txn = Some(db.begin().await.map_err(f)?);
                        }
                        let t = txn.as_ref().unwrap();
                        let inserted = site::ActiveModel {
                            name: Set(name.clone()),
                            display_name: Set(s.display_name.clone()),
                            is_default: Set(s.default),
                            doc_hash: Set(Some(doc_hash(&doc))),
                            doc: Set(doc),
                            ..Default::default()
                        }
                        .insert(t)
                        .await
                        .map_err(f)?;
                        ids.sites.insert(inserted.name.clone(), inserted);
                    }
                }
                Some(row) => {
                    let mut doc = row.doc.clone();
                    if !doc.is_object() {
                        doc = json!({});
                    }
                    doc["hostnames"] = hostnames;
                    let display = s.display_name.clone().or(row.display_name.clone());
                    if row.is_default != s.default || row.doc != doc || row.display_name != display
                    {
                        report.changes.push(format!("~ site {name}"));
                        if !dry_run {
                            if txn.is_none() {
                                txn = Some(db.begin().await.map_err(f)?);
                            }
                            let t = txn.as_ref().unwrap();
                            let mut am: site::ActiveModel = row.clone().into();
                            am.is_default = Set(s.default);
                            am.display_name = Set(display);
                            am.doc_hash = Set(Some(doc_hash(&doc)));
                            am.doc = Set(doc);
                            let updated = am.update(t).await.map_err(f)?;
                            ids.sites.insert(updated.name.clone(), updated);
                        }
                    }
                }
            }
        }
        for (name, r) in &spec.roles {
            match ids.roles.get(name) {
                None => {
                    report.changes.push(format!("+ role {name}"));
                    if !dry_run {
                        if txn.is_none() {
                            txn = Some(db.begin().await.map_err(f)?);
                        }
                        let t = txn.as_ref().unwrap();
                        let inserted = role::ActiveModel {
                            name: Set(name.clone()),
                            enabled: Set(r.enabled),
                            ..Default::default()
                        }
                        .insert(t)
                        .await
                        .map_err(f)?;
                        ids.roles.insert(inserted.name.clone(), inserted);
                    }
                }
                Some(row) if row.enabled != r.enabled => {
                    report.changes.push(format!(
                        "~ role {name} (enabled: {} -> {})",
                        row.enabled, r.enabled
                    ));
                    if !dry_run {
                        if txn.is_none() {
                            txn = Some(db.begin().await.map_err(f)?);
                        }
                        let t = txn.as_ref().unwrap();
                        let mut am: role::ActiveModel = row.clone().into();
                        am.enabled = Set(r.enabled);
                        let updated = am.update(t).await.map_err(f)?;
                        ids.roles.insert(updated.name.clone(), updated);
                    }
                }
                Some(_) => {}
            }
        }
        for sr in &spec.site_roles {
            let (site_id, role_id) = (ids.site(&sr.site), ids.role(&sr.role));
            let label = format!("{}/{}", sr.site, sr.role);
            let existing = site_id.zip(role_id).and_then(|k| ids.site_roles.get(&k));
            match existing {
                None => {
                    report.changes.push(format!(
                        "+ site role {label}{}",
                        if sr.default { " (default)" } else { "" }
                    ));
                    if !dry_run {
                        let (Some(site_id), Some(role_id)) = (site_id, role_id) else {
                            return Err(AuthzFileError::one(
                                "site_roles",
                                format!("`{label}`: unknown site or role"),
                            ));
                        };
                        if txn.is_none() {
                            txn = Some(db.begin().await.map_err(f)?);
                        }
                        let t = txn.as_ref().unwrap();
                        let doc = json!({});
                        let inserted = site_role::ActiveModel {
                            site_id: Set(site_id),
                            role_id: Set(role_id),
                            is_default: Set(sr.default),
                            doc_hash: Set(Some(doc_hash(&doc))),
                            doc: Set(doc),
                            ..Default::default()
                        }
                        .insert(t)
                        .await
                        .map_err(f)?;
                        ids.site_roles
                            .insert((inserted.site_id, inserted.role_id), inserted);
                    }
                }
                Some(row) if row.is_default != sr.default => {
                    report.changes.push(format!(
                        "~ site role {label} (default: {} -> {})",
                        row.is_default, sr.default
                    ));
                    if !dry_run {
                        if txn.is_none() {
                            txn = Some(db.begin().await.map_err(f)?);
                        }
                        let t = txn.as_ref().unwrap();
                        let mut am: site_role::ActiveModel = row.clone().into();
                        am.is_default = Set(sr.default);
                        let updated = am.update(t).await.map_err(f)?;
                        ids.site_roles
                            .insert((updated.site_id, updated.role_id), updated);
                    }
                }
                Some(_) => {}
            }
        }
        if let Some(txn) = txn {
            txn.commit().await.map_err(f)?;
        }
        Ok(ids)
    }

    /// The relationships the file implies (with placeholders for ids a dry
    /// run has not created).
    async fn expected(&self, env: &Env<'_>, ids: &Ids) -> Result<BTreeSet<Rel>, AuthzFileError> {
        let spec = &self.spec;
        let mut out = BTreeSet::new();
        let mut p = Problems::default();

        // Batch-resolve every (site_id, path) referenced by role item grants
        // in one Postgres query instead of N+1 SELECTs.
        let mut item_queries: Vec<(i32, String)> = Vec::new();
        let mut seen_items: HashSet<(i32, String)> = HashSet::new();
        let mut first_item_at: Option<String> = None;
        for (name, r) in &spec.roles {
            for (i, item) in r.items.iter().enumerate() {
                let site = match &item.site {
                    Some(s) => s.as_str(),
                    None => spec
                        .site_roles
                        .iter()
                        .find(|x| &x.role == name)
                        .map(|x| x.site.as_str())
                        .unwrap_or_default(),
                };
                if let Some(site_id) = ids.site(site) {
                    if first_item_at.is_none() {
                        first_item_at = Some(format!("roles.{name}.items[{i}]"));
                    }
                    let path = subtree(&item.path).unwrap_or_default();
                    if seen_items.insert((site_id, path.clone())) {
                        item_queries.push((site_id, path));
                    }
                }
            }
        }
        let mut item_ids: HashMap<(i32, String), i32> = HashMap::with_capacity(item_queries.len());
        if !item_queries.is_empty() {
            let at = first_item_at.as_deref().unwrap_or("roles");
            let site_ids: Vec<i32> = item_queries.iter().map(|(s, _)| *s).collect();
            let paths: Vec<String> = item_queries.into_iter().map(|(_, p)| p).collect();
            let rows = query(
                env.db,
                "SELECT i.site_id, i.path, i.id FROM items i \
                 JOIN UNNEST($1::int[], $2::text[]) AS q(site_id, path) \
                   ON i.site_id = q.site_id AND i.path = q.path",
                vec![site_ids.into(), paths.into()],
            )
            .await
            .map_err(|e| AuthzFileError::one(at, format!("cannot read items: {e}")))?;
            for r in rows {
                if let (Ok(sid), Ok(path), Ok(id)) = (
                    r.try_get::<i32>("", "site_id"),
                    r.try_get::<String>("", "path"),
                    r.try_get::<i32>("", "id"),
                ) {
                    item_ids.insert((sid, path), id);
                }
            }
        }

        for (name, r) in &spec.roles {
            let who = Subject::set("role", or_new(ids.role(name), name), "member");
            for (model, grants) in &r.models {
                let models: Vec<String> = if model == "*" {
                    env.registry.models.keys().cloned().collect()
                } else {
                    vec![model.clone()]
                };
                for m in models {
                    for g in grants {
                        // `"*": [mutate]` leaves out the system models: no
                        // role writes them (parton_data::SYSTEM_MODELS)
                        if g == "mutate" && parton_data::is_system_model(&m) {
                            continue;
                        }
                        out.insert(Rel::new(Object::new("model", &m), g, who.clone()));
                    }
                }
            }
            for (field, rules) in &r.fields {
                let id = field.replacen('.', "/", 1);
                for rule in rules {
                    out.insert(Rel::new(Object::new("model_field", &id), rule, who.clone()));
                }
            }
            for f in &r.functions {
                let names: Vec<String> = if f == "*" {
                    env.functions.to_vec()
                } else {
                    vec![f.clone()]
                };
                for n in names {
                    out.insert(Rel::new(
                        Object::new("function", parton_spicedb::function_object_id(&n)),
                        "call",
                        who.clone(),
                    ));
                }
            }
            for (i, item) in r.items.iter().enumerate() {
                let at = format!("roles.{name}.items[{i}]");
                let site = match &item.site {
                    Some(s) => s.clone(),
                    None => spec
                        .site_roles
                        .iter()
                        .find(|x| &x.role == name)
                        .map(|x| x.site.clone())
                        .unwrap_or_default(),
                };
                let path = subtree(&item.path).unwrap_or_default();
                let item_id = ids
                    .site(&site)
                    .and_then(|site_id| item_ids.get(&(site_id, path.clone())).copied());
                let Some(item_id) = item_id else {
                    p.add(&at, format!("no item `{path}` on site `{site}`"));
                    continue;
                };
                // the site's default role is anonymous visitors' (and the
                // role of users with none there): nobody is a member of its
                // site role, and anonymous callers only match `*` sets, so
                // its pages go to everyone
                let default = spec
                    .site_roles
                    .iter()
                    .any(|x| x.site == site && &x.role == name && x.default);
                let sr = if default {
                    Subject::user(EVERYONE)
                } else {
                    Subject::set(
                        "site_role",
                        or_new(ids.site_role(&site, name), &format!("{site}/{name}")),
                        "member",
                    )
                };
                for g in &item.grant {
                    out.insert(Rel::new(Object::new("item", item_id), g, sr.clone()));
                }
            }
        }
        let resolve = |o: &Object| -> Object {
            let id = match o.ty.as_str() {
                "role" => or_new(ids.role(&o.id), &o.id),
                "site" => or_new(ids.site(&o.id), &o.id),
                "site_role" => {
                    let (s, r) = o.id.split_once('/').unwrap_or_default();
                    or_new(ids.site_role(s, r), &o.id)
                }
                _ => o.id.clone(),
            };
            Object::new(o.ty.clone(), id)
        };
        for (_, rel) in &self.relationships {
            out.insert(Rel::new(
                resolve(&rel.resource),
                rel.relation.clone(),
                Subject {
                    object: resolve(&rel.subject.object),
                    relation: rel.subject.relation.clone(),
                },
            ));
        }
        p.into_result()?;
        Ok(out)
    }

    /// Make SpiceDB's owned relationships match `expected`, through the
    /// ledger.
    async fn apply_owned(
        &self,
        env: &Env<'_>,
        expected: &BTreeSet<Rel>,
        dry_run: bool,
        report: &mut Report,
    ) -> Result<(), AuthzFileError> {
        let ledger: BTreeSet<Rel> = query(
            env.db,
            "SELECT rel FROM authz_file_owned WHERE source = $1",
            vec![env.source.into()],
        )
        .await?
        .iter()
        .filter_map(|r| r.try_get::<String>("", "rel").ok())
        .filter_map(|s| s.parse().ok())
        .collect();
        // what SpiceDB has of the (type, relation)s involved
        let pairs: BTreeSet<(String, String)> = expected
            .iter()
            .chain(ledger.iter())
            .map(|r| (r.resource.ty.clone(), r.relation.clone()))
            .collect();
        let read_batches: Vec<Vec<Rel>> = stream::iter(pairs)
            .map(|(ty, rel)| async move {
                let (rels, _) = env
                    .authz
                    .read(&Filter::resource_type(ty).relation(rel), Consistency::Full)
                    .await
                    .map_err(AuthzFileError::failed)?;
                Ok::<_, AuthzFileError>(rels)
            })
            .buffer_unordered(8)
            .try_collect()
            .await?;
        let mut have = BTreeSet::new();
        for rels in read_batches {
            have.extend(rels);
        }
        let stale: BTreeSet<Rel> = ledger.difference(expected).cloned().collect();
        let deletes: BTreeSet<Rel> = stale.intersection(&have).cloned().collect();
        let touches: BTreeSet<Rel> = expected.difference(&have).cloned().collect();
        // deletes first, then touches
        let updates: Vec<Update> = deletes
            .into_iter()
            .map(Update::Delete)
            .chain(touches.into_iter().map(Update::Touch))
            .collect();
        for u in &updates {
            report.changes.push(update_line(u, None));
        }
        let to_record: Vec<String> = expected
            .difference(&ledger)
            .map(|r| r.to_string())
            .collect();
        if dry_run || (updates.is_empty() && to_record.is_empty() && stale.is_empty()) {
            return Ok(());
        }
        // the ledger first holds both (existing `ledger` rows plus newly
        // expected rows), so a failure part way never leaves an owned
        // relationship unrecorded
        for chunk in to_record.chunks(500) {
            let mut values: Vec<sea_orm::Value> = vec![env.source.into()];
            let params: Vec<String> = chunk
                .iter()
                .enumerate()
                .map(|(i, r)| {
                    values.push(r.clone().into());
                    format!("($1, ${})", i + 2)
                })
                .collect();
            query(
                env.db,
                &format!(
                    "INSERT INTO authz_file_owned (source, rel) VALUES {} ON CONFLICT DO NOTHING",
                    params.join(", ")
                ),
                values,
            )
            .await?;
        }
        for chunk in updates.chunks(500) {
            let token = env
                .authz
                .write(chunk)
                .await
                .map_err(AuthzFileError::failed)?;
            parton_spicedb::record_role_writes(env.db, chunk, &token)
                .await
                .map_err(AuthzFileError::failed)?;
        }
        if !stale.is_empty() {
            let stale_strs: Vec<String> = stale.iter().map(|r| r.to_string()).collect();
            for chunk in stale_strs.chunks(500) {
                query(
                    env.db,
                    "DELETE FROM authz_file_owned WHERE source = $1 AND rel = ANY($2)",
                    vec![env.source.into(), chunk.to_vec().into()],
                )
                .await?;
            }
        }
        Ok(())
    }
}

async fn load_table_columns(
    db: &DatabaseConnection,
    tables: &[String],
) -> Result<HashMap<String, HashSet<String>>, AuthzFileError> {
    if tables.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = query(
        db,
        "SELECT c.relname::text AS t, a.attname::text AS c \
         FROM pg_catalog.pg_attribute a \
         JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = current_schema() \
           AND c.relname = ANY($1) \
           AND c.relkind IN ('r', 'p', 'v', 'm', 'f') \
           AND a.attnum > 0 \
           AND NOT a.attisdropped",
        vec![tables.to_vec().into()],
    )
    .await?;
    let mut map: HashMap<String, HashSet<String>> = HashMap::with_capacity(tables.len());
    for r in rows {
        if let (Ok(t), Ok(c)) = (r.try_get::<String>("", "t"), r.try_get::<String>("", "c")) {
            map.entry(t).or_default().insert(c);
        }
    }
    Ok(map)
}

fn check_columns_from(
    table_columns: &HashMap<String, HashSet<String>>,
    p: &mut Problems,
    at: &str,
    table: &str,
    cols: &[String],
) {
    let Some(have) = table_columns.get(table) else {
        p.add(at, format!("no table `{table}`"));
        return;
    };
    for c in cols {
        if !have.contains(c) {
            p.add(at, format!("`{table}` has no column `{c}`"));
        }
    }
}

fn update_line(u: &Update, copy: Option<&str>) -> String {
    let (sign, rel) = match u {
        Update::Touch(r) => ('+', r),
        Update::Delete(r) => ('-', r),
    };
    match copy {
        Some(c) => format!("{sign} {rel} (copy {c})"),
        None => format!("{sign} {rel}"),
    }
}

/// [`AuthzFile::load`] of the file `PARTON_AUTHZ_FILE` named: an error
/// naming the variable and the path.
fn load_named(path: &Path) -> Result<AuthzFile, Error> {
    AuthzFile::load(path).map_err(|e| {
        Error::msg(format!(
            "{AUTHZ_FILE_VAR}: the authorization file `{}` could not be loaded: {e}",
            path.display()
        ))
    })
}

/// The slice name.
pub const NAME: &str = "authz-file";

/// Adds a file's definitions to the SpiceDB schema, applies it on
/// `INITIALIZE`, and adds `authz apply [--dry-run]` to `parton-cli`.
pub struct AuthzFileSlice {
    /// The file given in code (or, with [`AuthzFileSlice::from_env_or`],
    /// the built-in one).
    file: AuthzFile,
    /// Its copy follower ([`AuthzFileSlice::follow_copies`]).
    follow: Option<CopyFollower>,
    /// [`AuthzFileSlice::follow_every`], for a follower made on `LOAD`.
    follow_every: Option<std::time::Duration>,
    /// [`AuthzFileSlice::from_env_or`]: read [`AuthzConfig`] on `LOAD`.
    from_env: bool,
    /// The file `PARTON_AUTHZ_FILE` named, and its follower.
    env_file: OnceLock<(AuthzFile, Option<CopyFollower>)>,
    on_start: bool,
    source: String,
    model_policies: bool,
    base: Arc<dyn Fn(RlsPolicies) -> RlsPolicies + Send + Sync>,
    last: Mutex<Option<Report>>,
    ddl: DdlSettings,
}

#[slice(name = NAME, depends(DataSlice, SpiceDbSlice))]
impl AuthzFileSlice {
    /// Apply `file`. Never reads the environment;
    /// [`AuthzFileSlice::from_env_or`] does.
    pub fn new(file: AuthzFile) -> Self {
        AuthzFileSlice {
            follow_every: None,
            from_env: false,
            env_file: OnceLock::new(),
            on_start: true,
            source: "authz".into(),
            model_policies: true,
            base: Arc::new(|p| p),
            last: Mutex::new(None),
            follow: Some(CopyFollower::new(file.copies())),
            ddl: DdlSettings::default(),
            file,
        }
    }

    /// Apply the file `PARTON_AUTHZ_FILE` (alias `AUTHZ_FILE`) names, read
    /// on `LOAD` from the jam's [`AuthzConfig`]; unset, the built-in
    /// `builtin_yaml` (an error here when it does not parse). A set path
    /// whose file is missing or does not parse fails the load, naming the
    /// variable and the path.
    pub fn from_env_or(builtin_yaml: &str) -> Result<Self, AuthzFileError> {
        Ok(AuthzFileSlice {
            from_env: true,
            ..Self::new(AuthzFile::from_yaml(builtin_yaml)?)
        })
    }

    /// The deadline and allow-stale of the startup DDL an apply runs (the
    /// copy triggers and functions, the row policies), before the process's
    /// (`parton_sea_orm::ddl`).
    pub fn ddl_settings(mut self, s: DdlSettings) -> Self {
        self.ddl = s;
        self
    }

    /// Follow the copies' tables at run time (default on): from `READY`
    /// until `SHUTDOWN`, every write the copy triggers queued (see
    /// [`AuthzFile::apply`]) is synced to SpiceDB, with provisional rows
    /// so row-level security follows at once.
    pub fn follow_copies(mut self, on: bool) -> Self {
        self.follow = on.then(|| CopyFollower::new(self.file.copies()));
        self.follow_every = None;
        self
    }

    /// How often the copy follower polls the queue (default 250 ms); it
    /// also drains it once more at `SHUTDOWN`.
    pub fn follow_every(mut self, every: std::time::Duration) -> Self {
        self.follow = self.follow.map(|f| f.every(every));
        self.follow_every = Some(every);
        self
    }

    /// Apply on `INITIALIZE` (default on). Off for a command-line jam,
    /// which applies through `authz apply`.
    pub fn on_start(mut self, on: bool) -> Self {
        self.on_start = on;
        self
    }

    /// The ledger key (default `authz`): one per file.
    pub fn source(mut self, s: impl Into<String>) -> Self {
        self.source = s.into();
        self
    }

    /// Gate every model table no policy covers by the role's model grants
    /// (default on).
    pub fn model_policies(mut self, on: bool) -> Self {
        self.model_policies = on;
        self
    }

    /// The app's other policies (`parton_items::policies`,
    /// `parton_files::policies`), applied with the file's.
    pub fn base_policies<F>(mut self, f: F) -> Self
    where
        F: Fn(RlsPolicies) -> RlsPolicies + Send + Sync + 'static,
    {
        self.base = Arc::new(f);
        self
    }

    /// The file: after `LOAD`, the one the slice applies (with
    /// [`AuthzFileSlice::from_env_or`], `PARTON_AUTHZ_FILE`'s when set);
    /// before, the one given in code.
    pub fn file(&self) -> &AuthzFile {
        match self.env_file.get() {
            Some((f, _)) => f,
            None => &self.file,
        }
    }

    /// The copy follower of [`AuthzFileSlice::file`], if following.
    fn follower(&self) -> Option<&CopyFollower> {
        match self.env_file.get() {
            Some((_, f)) => f.as_ref(),
            None => self.follow.as_ref(),
        }
    }

    /// With [`AuthzFileSlice::from_env_or`], load the file
    /// `PARTON_AUTHZ_FILE` names (a missing or bad file fails the load).
    #[on(events::LOAD)]
    async fn load_config(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        if !self.from_env {
            return Ok(());
        }
        let Some(path) = loaf.section::<AuthzConfig>()?.file.clone() else {
            return Ok(());
        };
        let file = load_named(&path)?;
        let follow = self.follow.as_ref().map(|_| {
            let f = CopyFollower::new(file.copies());
            match self.follow_every {
                Some(every) => f.every(every),
                None => f,
            }
        });
        let _ = self.env_file.set((file, follow));
        Ok(())
    }

    /// The report of the last apply on `INITIALIZE`.
    pub fn last_report(&self) -> Option<Report> {
        self.last.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Apply the file now against the running app.
    pub async fn apply(&self, loaf: &Loaf, dry_run: bool) -> Result<Report, Error> {
        let db = SeaOrmSlice::from_loaf(loaf)?;
        let spicedb = loaf
            .get::<SpiceDbSlice>()
            .ok_or_else(|| Error::missing("spicedb"))?;
        let authz = spicedb.authz()?;
        let schema = spicedb.schema()?;
        let registry = parton_data::registry(loaf).await?;
        let materializer = loaf.get::<MaterializerSlice>();
        let targets = materializer.as_ref().map(|m| m.targets().to_vec());
        let mut functions = loaf
            .execute(parton_spicedb::AUTHZ_FUNCTIONS, Vec::new(), ())
            .await?;
        functions.sort();
        functions.dedup();
        let env = Env {
            db: &db,
            authz: &authz,
            schema: &schema,
            registry: &registry,
            functions: &functions,
            materialized: targets.as_deref(),
            // before READY the stream (or the rebuild) picks the changes up
            materializer: materializer.as_deref().filter(|m| m.is_ready()),
            base_policies: (self.base)(RlsPolicies::new(parton_data::APP_ROLE)),
            model_policies: self.model_policies,
            source: &self.source,
        };
        let report = parton_sea_orm::ddl::scoped(self.ddl, self.file().apply(&env, dry_run))
            .await
            .map_err(Error::handler)?;
        if !dry_run {
            if let Some(m) = &materializer {
                // the rows own the applied copies' relations (removals held
                // revoked); only once the file is known good
                m.follow_rows(&self.file().copies());
            }
        }
        if !dry_run && !report.is_noop() {
            if let Some(data) = loaf.get::<DataSlice>() {
                data.invalidate();
            }
        }
        Ok(report)
    }

    #[on(SPICEDB_SCHEMA)]
    async fn schema(self: Arc<Self>, s: AuthzSchema) -> Result<AuthzSchema, Error> {
        Ok(self.file().schema(s))
    }

    #[on(events::INITIALIZE)]
    async fn initialize(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        if !self.on_start {
            return Ok(());
        }
        let report = self.apply(&loaf, false).await?;
        tracing::info!("{}", report.to_string().trim_end());
        *self.last.lock().unwrap_or_else(|e| e.into_inner()) = Some(report);
        Ok(())
    }

    /// Starts following the copies (once the app is up).
    #[on(events::READY)]
    async fn ready(self: Arc<Self>, loaf: Loaf) -> Result<(), Error> {
        // in every process: whichever holds the materializer's lease keeps
        // the copies' removals revoked until SpiceDB has them
        if let Some(m) = loaf.get::<MaterializerSlice>() {
            m.follow_rows(&self.file().copies());
        }
        let Some(f) = self.follower() else {
            return Ok(());
        };
        let db = SeaOrmSlice::from_loaf(&loaf)?;
        let authz = loaf
            .get::<SpiceDbSlice>()
            .ok_or_else(|| Error::missing("spicedb"))?
            .authz()?;
        f.start(db, authz, loaf.get::<MaterializerSlice>());
        Ok(())
    }

    /// Stops following, after a last drain of the queue, so a process's
    /// writes are in SpiceDB when it ends (before the database closes: this
    /// slice depends on it, so its `SHUTDOWN` runs first).
    #[on(events::SHUTDOWN)]
    async fn shutdown(self: Arc<Self>) -> Result<(), Error> {
        if let Some(f) = self.follower() {
            f.stop().await;
        }
        Ok(())
    }

    #[on(CLI_CONFIGURE)]
    async fn cli(self: Arc<Self>, cmd: Command) -> Result<Command, Error> {
        Ok(cmd.subcommand(
            Command::new("authz")
                .about("The authorization file")
                .subcommand_required(true)
                .subcommand(
                    Command::new("apply")
                        .about("Apply it to SpiceDB and Postgres")
                        .arg(
                            parton_cli::clap::Arg::new("dry-run")
                                .long("dry-run")
                                .action(parton_cli::clap::ArgAction::SetTrue)
                                .help("Print what would change, change nothing"),
                        ),
                ),
        ))
    }

    #[on(CLI_RUN)]
    async fn run(
        self: Arc<Self>,
        loaf: Loaf,
        m: Arc<ArgMatches>,
        o: CliOutcome,
    ) -> Result<CliOutcome, Error> {
        let Some(("authz", sub)) = m.subcommand() else {
            return Ok(o);
        };
        let Some(("apply", args)) = sub.subcommand() else {
            return Ok(o);
        };
        let report = self.apply(&loaf, args.get_flag("dry-run")).await?;
        print!("{report}");
        Ok(CliOutcome::Exit(0))
    }
}

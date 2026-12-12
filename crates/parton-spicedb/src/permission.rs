//! SpiceDB as ormize's permission plugin.
//!
//! [`SpiceDbPermission`] implements ormize's [`Permission`] for one role:
//! which models the role's GraphQL schema and temporalize calls reach comes
//! from SpiceDB,
//!
//! - `model:<Name>#query@role:<role id>#member`: read the model;
//! - `model:<Name>#mutate@role:<role id>#member`: write it (and run its
//!   mutation class methods);
//!
//! - `model_field:<Model>/<field>#hide@role:<role id>#member`: the field
//!   (or relationship, or instance method) is not in the role's schema at
//!   all: not output, not filterable or sortable, not writable;
//! - `model_field:<Model>/<field>#readonly@role:<role id>#member`: readable,
//!   but not in the role's create / update inputs;
//!
//! and which *rows* is Postgres row-level security's job (so `scope` is
//! unscoped). Everything else follows the model.
//!
//! The [`parton_data::SYSTEM_MODELS`] (`Role`, `Site`, `SiteRole`: the
//! deployment's configuration) are never writable by a role, whatever its
//! grants: a `mutate` grant on them is ignored, so no role's schema offers
//! their mutations (or nested writes into them) and temporalize refuses
//! them. Only the system (not gated) writes them.
//!
//! [`SpiceDbPermissions`] keeps one per role and answers for a request
//! context: the system is not gated, an unknown role gets nothing.
//! [`model_schema`] adds the `model` definition.
//!
//! **Functions** (temporalize's named functions, `<service>.<verb>`): a
//! role may call one with
//!
//! - `function:<service>/<verb>#call@role:<role id>#member`
//!
//! ([`function_object_id`]: SpiceDB object ids have no `.`). Nothing else
//! grants a call (no model grant implies one); the system calls every
//! function. [`function_schema`] adds the `function` definition, and
//! [`SpiceDbPermissions::may_call`] answers for a request context.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock, RwLock};

use futures::stream::{self, StreamExt, TryStreamExt};
use gqlize::ormize::permission::Permission;
use serde_json::Value;

use crate::client::{Authz, AuthzError, Consistency, Subject};
use crate::model::{AuthzSchema, Definition};

/// `definition model { relation query: role#member  relation mutate: role#member }`
/// and `definition model_field { relation hide: role#member  relation readonly: role#member }`.
pub fn model_schema(s: AuthzSchema) -> AuthzSchema {
    s.definition(
        Definition::new("model")
            .relation("query", &["role#member"])
            .relation("mutate", &["role#member"]),
    )
    .definition(
        Definition::new("model_field")
            .relation("hide", &["role#member"])
            .relation("readonly", &["role#member"]),
    )
}

/// `definition function { relation call: role#member }`.
pub fn function_schema(s: AuthzSchema) -> AuthzSchema {
    s.definition(Definition::new("function").relation("call", &["role#member"]))
}

/// A function's SpiceDB object id: its name with `.` as `/`
/// (`user-admin.create` → `user-admin/create`).
pub fn function_object_id(name: &str) -> String {
    name.replace('.', "/")
}

/// The function a SpiceDB object id names (see [`function_object_id`]).
pub fn function_name(object_id: &str) -> String {
    object_id.replace('/', ".")
}

static EMPTY_PERMISSION: LazyLock<Arc<SpiceDbPermission>> =
    LazyLock::new(|| Arc::new(SpiceDbPermission::none()));

fn insert_field_map(map: &mut HashMap<String, HashSet<String>>, spec: &str) {
    if let Some((m, f)) = spec.split_once('/') {
        map.entry(m.to_string()).or_default().insert(f.to_string());
    }
}

fn contains_field(map: &HashMap<String, HashSet<String>>, m: &str, f: &str) -> bool {
    !map.is_empty() && map.get(m).is_some_and(|fs| fs.contains(f))
}

/// One role's permissions, read from SpiceDB.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SpiceDbPermission {
    query: HashSet<String>,
    mutate: HashSet<String>,
    /// `Model -> {field}` (zero-allocation lookups via `&str`)
    hidden: HashMap<String, HashSet<String>>,
    readonly: HashMap<String, HashSet<String>>,
    /// function names (`<service>.<verb>`)
    functions: HashSet<String>,
}

impl SpiceDbPermission {
    /// Nothing.
    pub fn none() -> Self {
        Self::default()
    }

    /// `role`'s models.
    pub async fn load(authz: &Authz, role_id: i64) -> Result<Self, AuthzError> {
        let who = Subject::set("role", role_id, "member");
        let (query, mutate, hidden_raw, readonly_raw, functions) = tokio::try_join!(
            authz.lookup_resources("model", "query", &who, Consistency::Full),
            authz.lookup_resources("model", "mutate", &who, Consistency::Full),
            authz.lookup_resources("model_field", "hide", &who, Consistency::Full),
            authz.lookup_resources("model_field", "readonly", &who, Consistency::Full),
            async {
                // without the `function` definition (no slice serves functions),
                // no function is granted
                match authz
                    .lookup_resources("function", "call", &who, Consistency::Full)
                    .await
                {
                    Ok(f) => Ok(f),
                    Err(e) if e.to_string().contains("not found") => Ok(Vec::new()),
                    Err(e) => Err(e),
                }
            }
        )?;
        let mut hidden = HashMap::new();
        for s in &hidden_raw {
            insert_field_map(&mut hidden, s);
        }
        let mut readonly = HashMap::new();
        for s in &readonly_raw {
            insert_field_map(&mut readonly, s);
        }
        Ok(SpiceDbPermission {
            query: query.into_iter().collect(),
            mutate: mutate.into_iter().collect(),
            hidden,
            readonly,
            functions: functions.iter().map(|f| function_name(f)).collect(),
        })
    }

    /// Also allow calling these functions (tests, tools).
    pub fn call<I, S>(mut self, functions: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.functions.extend(functions.into_iter().map(Into::into));
        self
    }

    /// Whether the role may call the function `name`.
    pub fn may_call(&self, name: &str) -> bool {
        self.functions.contains(name)
    }

    /// From model names (tests, tools).
    pub fn from_models<I, J, S, T>(query: I, mutate: J) -> Self
    where
        I: IntoIterator<Item = S>,
        J: IntoIterator<Item = T>,
        S: Into<String>,
        T: Into<String>,
    {
        SpiceDbPermission {
            query: query.into_iter().map(Into::into).collect(),
            mutate: mutate.into_iter().map(Into::into).collect(),
            ..Default::default()
        }
    }

    /// Also hide `Model/field`s.
    pub fn hide<I, S>(mut self, fields: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        for f in fields {
            insert_field_map(&mut self.hidden, &f.into());
        }
        self
    }

    /// Also make `Model/field`s read-only.
    pub fn readonly<I, S>(mut self, fields: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        for f in fields {
            insert_field_map(&mut self.readonly, &f.into());
        }
        self
    }

    #[inline]
    fn visible(&self, m: &str, f: &str) -> bool {
        self.model(m) && !contains_field(&self.hidden, m, f)
    }

    /// `mutate` granted, and not a system model.
    #[inline]
    fn mutable(&self, m: &str) -> bool {
        self.mutate.contains(m) && !parton_data::is_system_model(m)
    }

    #[inline]
    fn writable(&self, m: &str, f: &str) -> bool {
        self.mutable(m)
            && !contains_field(&self.hidden, m, f)
            && !contains_field(&self.readonly, m, f)
    }
}

impl Permission for SpiceDbPermission {
    fn model(&self, m: &str) -> bool {
        self.query.contains(m) || self.mutable(m)
    }
    fn query(&self, m: &str) -> bool {
        self.query.contains(m)
    }
    fn mutation(&self, m: &str) -> bool {
        self.mutable(m)
    }
    fn mutation_create(&self, m: &str) -> bool {
        self.mutable(m)
    }
    fn mutation_update(&self, m: &str) -> bool {
        self.mutable(m)
    }
    fn mutation_delete(&self, m: &str) -> bool {
        self.mutable(m)
    }
    fn mutation_restore(&self, m: &str) -> bool {
        self.mutable(m)
    }
    fn query_deleted(&self, m: &str) -> bool {
        self.mutable(m)
    }
    fn mutation_csv(&self, m: &str) -> bool {
        self.mutable(m)
    }
    fn query_csv(&self, m: &str) -> bool {
        self.query.contains(m)
    }
    fn field(&self, m: &str, f: &str) -> bool {
        self.visible(m, f)
    }
    fn relationship(&self, m: &str, rel: &str, target: &str) -> bool {
        self.visible(m, rel) && self.model(target)
    }
    fn query_class_methods(&self, m: &str, _method: &str) -> bool {
        self.query.contains(m)
    }
    fn mutation_class_methods(&self, m: &str, _method: &str) -> bool {
        self.mutable(m)
    }
    fn query_instance_methods(&self, m: &str, method: &str) -> bool {
        self.visible(m, method)
    }
    fn mutation_instance_methods(&self, m: &str, method: &str) -> bool {
        self.writable(m, method)
    }
    fn mutation_create_input(&self, m: &str, f: &str) -> bool {
        self.writable(m, f)
    }
    fn mutation_update_input(&self, m: &str, f: &str) -> bool {
        self.writable(m, f)
    }
}

/// One [`SpiceDbPermission`] per role.
#[derive(Clone, Default)]
pub struct SpiceDbPermissions {
    by_role: Arc<RwLock<HashMap<i64, Arc<SpiceDbPermission>>>>,
}

impl std::fmt::Debug for SpiceDbPermissions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SpiceDbPermissions(..)")
    }
}

impl SpiceDbPermissions {
    pub fn new() -> Self {
        Self::default()
    }

    /// Re-read `roles` from SpiceDB (others are dropped).
    pub async fn refresh(&self, authz: &Authz, roles: &[i64]) -> Result<(), AuthzError> {
        let loaded: Vec<(i64, Arc<SpiceDbPermission>)> = stream::iter(roles.iter().copied())
            .map(|r| async move {
                let p = SpiceDbPermission::load(authz, r).await?;
                Ok::<_, AuthzError>((r, Arc::new(p)))
            })
            .buffer_unordered(8)
            .try_collect()
            .await?;
        let map: HashMap<i64, Arc<SpiceDbPermission>> = loaded.into_iter().collect();
        *self.by_role.write().unwrap_or_else(|e| e.into_inner()) = map;
        Ok(())
    }

    /// Set one role's permission (tests, tools).
    pub fn set(&self, role: i64, p: SpiceDbPermission) {
        self.by_role
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(role, Arc::new(p));
    }

    /// `role`'s permission; nothing for an unknown role.
    pub fn role(&self, role: i64) -> Arc<SpiceDbPermission> {
        self.by_role
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&role)
            .cloned()
            .unwrap_or_else(|| Arc::clone(&EMPTY_PERMISSION))
    }

    /// Whether a request context may call the function `name`: the system
    /// always, else when its role is granted `function:<name>#call`
    /// (nothing without a role).
    pub fn may_call(&self, ctx: &Value, name: &str) -> bool {
        if parton_core::is_override(ctx) {
            return true;
        }
        ctx.get("role")
            .and_then(|r| r.get("id"))
            .and_then(Value::as_i64)
            .is_some_and(|r| self.role(r).may_call(name))
    }

    /// For a request context (`PartonContext::to_json`): `None` (not gated)
    /// for the system, else its role's (nothing without a role).
    pub fn for_context(&self, ctx: &Value) -> Option<Arc<dyn Permission>> {
        if parton_core::is_override(ctx) {
            return None;
        }
        let role = ctx
            .get("role")
            .and_then(|r| r.get("id"))
            .and_then(Value::as_i64);
        let p: Arc<dyn Permission> = match role {
            Some(r) => self.role(r),
            None => Arc::clone(&*EMPTY_PERMISSION) as Arc<dyn Permission>,
        };
        Some(p)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn fields_can_be_hidden_or_read_only() {
        let p = SpiceDbPermission::from_models(["User"], ["User"])
            .hide(["User/password"])
            .readonly(["User/userName"]);
        assert!(p.field("User", "email") && !p.field("User", "password"));
        assert!(p.mutation_create_input("User", "email"));
        assert!(!p.mutation_create_input("User", "password"));
        assert!(p.field("User", "userName") && !p.mutation_update_input("User", "userName"));
    }

    #[test]
    fn models_gate_everything_and_unknown_roles_get_nothing() {
        let p = SpiceDbPermission::from_models(["Site", "User"], ["User"]);
        assert!(p.query("Site") && !p.mutation_create("Site"));
        assert!(p.mutation_update("User") && p.field("User", "email"));
        assert!(!p.model("Config") && !p.relationship("Site", "config", "Config"));
        let all = SpiceDbPermissions::new();
        all.set(3, p);
        assert!(all.for_context(&json!({"override": true})).is_none());
        let three = all.for_context(&json!({"role": {"id": 3}})).unwrap();
        assert!(three.query("Site"));
        let unknown = all.for_context(&json!({"role": {"id": 4}})).unwrap();
        assert!(!unknown.model("Site"));
        let anonymous = all.for_context(&json!({})).unwrap();
        assert!(!anonymous.model("Site"));
    }

    #[test]
    fn system_models_are_never_writable() {
        let every = ["Role", "Site", "SiteRole", "User", "Config"];
        let p = SpiceDbPermission::from_models(every, every);
        for m in parton_data::SYSTEM_MODELS {
            assert!(p.model(m) && p.query(m) && p.field(m, "name"), "{m} reads");
            assert!(
                !p.mutation(m)
                    && !p.mutation_create(m)
                    && !p.mutation_update(m)
                    && !p.mutation_delete(m)
                    && !p.mutation_restore(m)
                    && !p.mutation_csv(m)
                    && !p.query_deleted(m)
                    && !p.mutation_class_methods(m, "any")
                    && !p.mutation_instance_methods(m, "any")
                    && !p.mutation_create_input(m, "name")
                    && !p.mutation_update_input(m, "name"),
                "{m} is never written by a role"
            );
        }
        assert!(p.mutation_create("User") && p.mutation_update("Config"));
        // a mutate-only grant on a system model does not even make it readable
        let p = SpiceDbPermission::from_models(Vec::<String>::new(), ["Role"]);
        assert!(!p.model("Role"));
    }
}

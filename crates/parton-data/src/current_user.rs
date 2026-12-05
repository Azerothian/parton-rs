//! `classMethods { User { getCurrentUser { .. } } }`: the signed-in caller's
//! own user (the TS `auth` module's class method, which `@parton/ui`'s
//! `AuthManager` reads).
//!
//! - [`DataSlice`](crate::DataSlice) adds the `getCurrentUser` query class
//!   method to the `User` model (also when an app describes `User` itself
//!   with [`DataSlice::core_model`](crate::DataSlice::core_model)). It
//!   returns a [`CURRENT_USER_TYPE`] object for the context's user, read as
//!   the system (so it works for a role that may not read `users`), with the
//!   context's role; `null` for an anonymous caller or the system.
//! - [`with_current_user`] makes it part of a schema: it adds the
//!   [`CURRENT_USER_TYPE`] / [`CURRENT_USER_ROLE_TYPE`] object types and
//!   wraps the schema's permission in [`CurrentUserGate`], so every role
//!   gets the method, whether or not it may read the `User` model.
//!   `parton-graphql` applies it to every role's schema; a schema built
//!   from [`models`](crate::models) by hand must too (the method names
//!   those types).

use std::sync::{Arc, RwLock};

use gqlize::ormize::definition::{ExposedMethod, MethodType};
use gqlize::ormize::entity::ModelBuilder;
use gqlize::ormize::model::MethodCall;
use gqlize::ormize::permission::{Context, Permission, Scope, ScopeOperation};
use gqlize::ormize::OrmError;
use gqlize::SchemaOptions;
use sea_orm::{DatabaseConnection, EntityTrait};
use serde_json::{json, Value};

use crate::user;

/// The model the method is on.
pub const CURRENT_USER_MODEL: &str = "User";
/// The query class method.
pub const CURRENT_USER_METHOD: &str = "getCurrentUser";
/// `{id: Int!, userName: String!, firstName, lastName, email, disabled:
/// Boolean!, role: CurrentUserRole}`.
pub const CURRENT_USER_TYPE: &str = "CurrentUser";
/// `{id: Int!, name: String!}`: the caller's role on this site.
pub const CURRENT_USER_ROLE_TYPE: &str = "CurrentUserRole";

/// The owner connection the method reads with (set on `DB_READY`).
pub(crate) type DbCell = Arc<RwLock<Option<DatabaseConnection>>>;

/// Adds `getCurrentUser` to the `User` model's description.
pub(crate) fn add_method<E: EntityTrait>(b: ModelBuilder<E>, db: DbCell) -> ModelBuilder<E> {
    b.class_method(
        "query",
        CURRENT_USER_METHOD,
        ExposedMethod::returns(MethodType::gql(CURRENT_USER_TYPE)),
        move |call: MethodCall| {
            let db = db.read().unwrap_or_else(|e| e.into_inner()).clone();
            async move { current_user(db, &call.context).await }
        },
    )
    .class_method_comment(
        CURRENT_USER_METHOD,
        "The signed-in user and their role on this site (null when anonymous).",
    )
}

/// The context's own user, read by id as the owner; `null` without one.
async fn current_user(db: Option<DatabaseConnection>, ctx: &Value) -> Result<Value, OrmError> {
    if parton_core::is_override(ctx) {
        return Ok(Value::Null);
    }
    let Some(id) = parton_core::user_id(ctx).and_then(|id| i32::try_from(id).ok()) else {
        return Ok(Value::Null);
    };
    let db = db.ok_or_else(|| OrmError::msg("getCurrentUser: the database is not ready"))?;
    let found = user::Entity::find_by_id(id).one(&db).await.map_err(|e| {
        tracing::warn!(error = %e, "parton-data: getCurrentUser");
        OrmError::msg("getCurrentUser failed")
    })?;
    let Some(u) = found else {
        return Ok(Value::Null);
    };
    let role = ctx
        .get("role")
        .filter(|r| r.is_object())
        .map(|r| json!({"id": r.get("id"), "name": r.get("name")}));
    Ok(json!({
        "id": u.id,
        "userName": u.user_name,
        "firstName": u.first_name,
        "lastName": u.last_name,
        "email": u.email,
        "disabled": u.disabled,
        "role": role,
    }))
}

/// Makes `getCurrentUser` part of a schema built with `options`: adds its
/// types (once) and wraps the permission (if any) in [`CurrentUserGate`].
pub fn with_current_user(mut options: SchemaOptions) -> SchemaOptions {
    let has = |o: &SchemaOptions, n: &str| {
        o.types.iter().any(|t| match t {
            gqlize::ir::TypeDef::Object { name, .. } => name == n,
            _ => false,
        })
    };
    if !has(&options, CURRENT_USER_ROLE_TYPE) {
        options.types.push(gqlize::schema::json_object_type(
            CURRENT_USER_ROLE_TYPE,
            &[("id", "Int!"), ("name", "String!")],
        ));
    }
    if !has(&options, CURRENT_USER_TYPE) {
        options.types.push(gqlize::schema::json_object_type(
            CURRENT_USER_TYPE,
            &[
                ("id", "Int!"),
                ("userName", "String!"),
                ("firstName", "String"),
                ("lastName", "String"),
                ("email", "String"),
                ("disabled", "Boolean!"),
                ("role", CURRENT_USER_ROLE_TYPE),
            ],
        ));
    }
    if let Some(p) = options.permission.take() {
        options.permission = Some(Arc::new(CurrentUserGate(p)));
    }
    options
}

/// A permission that also allows `classMethods.User.getCurrentUser`, for
/// every role. For a role that may not read `User`, the `User` type is kept
/// with its `id` only (gqlize drops a model with no visible field, and the
/// class method container hangs off the model): no list, no other field,
/// no relationship to or from it, no write. Everything else is the wrapped
/// permission's answer.
pub struct CurrentUserGate(pub Arc<dyn Permission>);

impl CurrentUserGate {
    fn granted(&self) -> bool {
        self.0.model(CURRENT_USER_MODEL)
    }
}

impl Permission for CurrentUserGate {
    fn model(&self, m: &str) -> bool {
        m == CURRENT_USER_MODEL || self.0.model(m)
    }
    fn query(&self, m: &str) -> bool {
        self.0.query(m)
    }
    fn mutation(&self, m: &str) -> bool {
        self.0.mutation(m)
    }
    fn mutation_create(&self, m: &str) -> bool {
        self.0.mutation_create(m)
    }
    fn mutation_update(&self, m: &str) -> bool {
        self.0.mutation_update(m)
    }
    fn mutation_delete(&self, m: &str) -> bool {
        self.0.mutation_delete(m)
    }
    fn mutation_restore(&self, m: &str) -> bool {
        self.0.mutation_restore(m)
    }
    fn query_deleted(&self, m: &str) -> bool {
        self.0.query_deleted(m)
    }
    fn mutation_csv(&self, m: &str) -> bool {
        self.0.mutation_csv(m)
    }
    fn query_csv(&self, m: &str) -> bool {
        self.0.query_csv(m)
    }
    fn query_extension(&self, name: &str) -> bool {
        self.0.query_extension(name)
    }
    fn mutation_extension(&self, name: &str) -> bool {
        self.0.mutation_extension(name)
    }
    fn field(&self, m: &str, f: &str) -> bool {
        if m == CURRENT_USER_MODEL && !self.granted() {
            return f == "id";
        }
        self.0.field(m, f)
    }
    fn relationship(&self, m: &str, rel: &str, target: &str) -> bool {
        if (m == CURRENT_USER_MODEL || target == CURRENT_USER_MODEL) && !self.granted() {
            return false;
        }
        self.0.relationship(m, rel, target)
    }
    fn query_class_methods(&self, m: &str, method: &str) -> bool {
        if m == CURRENT_USER_MODEL && method == CURRENT_USER_METHOD {
            return true;
        }
        self.granted_or_other(m) && self.0.query_class_methods(m, method)
    }
    fn mutation_class_methods(&self, m: &str, method: &str) -> bool {
        self.granted_or_other(m) && self.0.mutation_class_methods(m, method)
    }
    fn query_instance_methods(&self, m: &str, method: &str) -> bool {
        self.granted_or_other(m) && self.0.query_instance_methods(m, method)
    }
    fn mutation_instance_methods(&self, m: &str, method: &str) -> bool {
        self.granted_or_other(m) && self.0.mutation_instance_methods(m, method)
    }
    fn mutation_create_input(&self, m: &str, f: &str) -> bool {
        self.granted_or_other(m) && self.0.mutation_create_input(m, f)
    }
    fn mutation_update_input(&self, m: &str, f: &str) -> bool {
        self.granted_or_other(m) && self.0.mutation_update_input(m, f)
    }
    fn scope(&self, m: &str, op: ScopeOperation, ctx: &Context) -> Scope {
        self.0.scope(m, op, ctx)
    }
    fn has_scope(&self) -> bool {
        self.0.has_scope()
    }
}

impl CurrentUserGate {
    /// Not the `User` model kept only for the method.
    fn granted_or_other(&self, m: &str) -> bool {
        m != CURRENT_USER_MODEL || self.granted()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Only(&'static [&'static str]);
    impl Permission for Only {
        fn model(&self, m: &str) -> bool {
            self.0.contains(&m)
        }
        fn query(&self, m: &str) -> bool {
            self.0.contains(&m)
        }
        fn field(&self, m: &str, _f: &str) -> bool {
            self.0.contains(&m)
        }
        fn relationship(&self, m: &str, _r: &str, t: &str) -> bool {
            self.0.contains(&m) && self.0.contains(&t)
        }
        fn query_class_methods(&self, m: &str, _method: &str) -> bool {
            self.0.contains(&m)
        }
    }

    #[test]
    fn every_role_gets_the_method_and_nothing_else_of_user() {
        let g = CurrentUserGate(Arc::new(Only(&["Site"])));
        assert!(g.model("User") && g.field("User", "id"));
        assert!(!g.field("User", "email") && !g.query("User"));
        assert!(g.query_class_methods("User", "getCurrentUser"));
        assert!(!g.query_class_methods("User", "other"));
        assert!(!g.relationship("Site", "owner", "User"));
        assert!(!g.relationship("User", "role", "Role"));
        assert!(!g.query_instance_methods("User", "x"));
        assert!(g.field("Site", "name") && !g.model("Role"));
        // a role that reads users keeps its own answers
        let g = CurrentUserGate(Arc::new(Only(&["User", "Role"])));
        assert!(g.field("User", "email") && g.relationship("User", "role", "Role"));
        assert!(g.query_class_methods("User", "other"));
    }

    #[test]
    fn types_are_added_once() {
        let o = with_current_user(with_current_user(SchemaOptions::default()));
        assert_eq!(o.types.len(), 2);
        assert!(o.permission.is_none());
    }
}

//! Composable extensions for **any** registered model (core or domain).
//!
//! Unlike [`DataSlice::core_model`](crate::DataSlice::core_model), which lets
//! one app replace a core SeaORM entity, [`DATA_MODEL_EXTENSIONS`] lets any
//! number of independent slice crates extend any model (`User`, `Site`,
//! `Book`, `Order`, ...) with extra columns, relationships, hooks, methods,
//! or field metadata without conflicting:
//!
//! ```ignore
//! use parton_data::{ColumnExt, DataType, ModelExtensions, DATA_MODEL_EXTENSIONS};
//! use serde_json::json;
//!
//! #[on(DATA_MODEL_EXTENSIONS)]
//! async fn extend(self: Arc<Self>, ext: ModelExtensions) -> Result<ModelExtensions, Error> {
//!     Ok(ext.extend("User", |m| {
//!         m.column(
//!             ColumnExt::new("is_booking_target", DataType::new("BOOLEAN"))
//!                 .not_null()
//!                 .default(json!(false)),
//!         )
//!         .has_many("bookings", "Booking", "userId")
//!     }))
//! }
//! ```
//!
//! - **Runtime operations**: models that gain columns via [`ModelExtension::column`]
//!   are upgraded to [`ExtendedEntity`], which preserves the base entity's
//!   `DB_SCHEMA` registration while executing reads and writes through
//!   `ormize::table::TableEntity` across all base + extended columns.
//! - **Schema DDL**: on `DB_READY` (unless disabled via
//!   [`DataSlice::auto_apply_extensions`](crate::DataSlice::auto_apply_extensions)),
//!   [`ModelExtensions::apply_columns`] inspects the database catalog and adds
//!   any missing extension columns idempotently (zero table locks when columns
//!   already exist; lock-timeout guarded on Postgres). Production apps using
//!   `parton-migrate` can also emit the statements via
//!   [`ModelExtensions::alter_statements`].

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::Arc;

use gqlize::ormize::adapter::Backend;
use gqlize::ormize::convert::{column_type, to_db_value};
use gqlize::ormize::definition::{
    DataType, ExposedMethod, FieldDefinition, Relationship, RelationshipKind,
};
use gqlize::ormize::entity::{camel_case, BoxFut, Db, DynEntity, EntityHandle, Find};
use gqlize::ormize::model::{
    Association, FieldMeta, MethodCall, MethodFn, Model, ModelHookFn, Registry,
};
use gqlize::ormize::table::TableEntity;
use gqlize::ormize::OrmError;
use parton_sea_orm::ddl::{
    is_lock_timeout_message, lock_timeout_sql, retry_pause, DDL_ATTEMPTS, DDL_LOCK_TIMEOUT,
};
use sandwich::{Error, Event, Loaf, ResultExt};
use sea_orm::sea_query::{
    Alias, ColumnDef, MysqlQueryBuilder, PostgresQueryBuilder, SqliteQueryBuilder, Table,
    TableCreateStatement,
};
use sea_orm::{
    Condition, ConnectionTrait, DatabaseConnection, DbBackend, Statement, TransactionTrait,
};
use serde_json::{Map, Value};

use crate::CORE_MODELS;

/// Waterfall: slices extend any registered model (core or domain) with extra
/// columns, relationships, hooks, methods, or metadata.
pub const DATA_MODEL_EXTENSIONS: Event<ModelExtensions> = Event::new("data:model-extensions");

/// Collect every slice's model extensions from [`DATA_MODEL_EXTENSIONS`].
pub async fn extensions(loaf: &Loaf) -> Result<ModelExtensions, Error> {
    loaf.execute(DATA_MODEL_EXTENSIONS, ModelExtensions::new(), ())
        .await
}

/// Build the full `ormize::Registry` from [`DATA_MODELS`](crate::DATA_MODELS)
/// with every slice's [`DATA_MODEL_EXTENSIONS`] applied.
pub async fn registry(loaf: &Loaf) -> Result<Registry, Error> {
    let models = crate::models(loaf).await?;
    let mut reg = models.registry().map_err(|e| Error::msg(e.0))?;
    let ext = extensions(loaf).await?;
    ext.apply(&mut reg)?;
    Ok(reg)
}

/// One column added to an existing model's table.
#[derive(Debug, Clone)]
pub struct ColumnExt {
    pub column: String,
    pub field_name: Option<String>,
    pub data_type: DataType,
    pub allow_null: bool,
    pub ddl_not_null: bool,
    pub default_value: Option<Value>,
    pub unique: bool,
    pub description: Option<String>,
    pub writable: Option<bool>,
    pub deprecated: Option<String>,
}

impl ColumnExt {
    /// A nullable column with SQL name `column` (camelCase GraphQL field by
    /// default) and gqlize `data_type` (e.g. `DataType::new("STRING")`,
    /// `DataType::new("BOOLEAN")`, `DataType::new("INTEGER")`,
    /// `DataType::new("JSON")`).
    pub fn new(column: impl Into<String>, data_type: DataType) -> Self {
        ColumnExt {
            column: column.into(),
            field_name: None,
            data_type,
            allow_null: true,
            ddl_not_null: false,
            default_value: None,
            unique: false,
            description: None,
            writable: None,
            deprecated: None,
        }
    }

    /// Override the GraphQL / gqlize field name (defaults to `camelCase` of
    /// the column name).
    pub fn field_name(mut self, name: impl Into<String>) -> Self {
        self.field_name = Some(name.into());
        self
    }

    /// Mark the column `NOT NULL`. When extending a core model (`User`,
    /// `Role`, `Site`, `SiteRole`, `Config`), combine with [`Self::default`]
    /// so core slices can still insert rows without knowing about this column.
    pub fn not_null(mut self) -> Self {
        self.allow_null = false;
        self.ddl_not_null = true;
        self
    }

    /// Default value for the column (makes the field optional on GraphQL
    /// creates and sets a SQL `DEFAULT` in `ALTER TABLE`).
    pub fn default(mut self, value: Value) -> Self {
        self.default_value = Some(value);
        self
    }

    /// Add a `UNIQUE` constraint on the column.
    pub fn unique(mut self) -> Self {
        self.unique = true;
        self
    }

    /// GraphQL field description.
    pub fn description(mut self, text: impl Into<String>) -> Self {
        self.description = Some(text.into());
        self
    }

    /// Explicitly control whether clients can write this field.
    pub fn writable(mut self, yes: bool) -> Self {
        self.writable = Some(yes);
        self
    }

    /// Mark the GraphQL field deprecated.
    pub fn deprecated(mut self, reason: impl Into<String>) -> Self {
        self.deprecated = Some(reason.into());
        self
    }

    /// Resolved gqlize field name.
    pub fn resolved_field_name(&self) -> String {
        self.field_name
            .clone()
            .unwrap_or_else(|| camel_case(&self.column))
    }

    fn column_def(&self) -> Result<ColumnDef, Error> {
        let ty = column_type(&self.data_type);
        let mut def = ColumnDef::new_with_type(Alias::new(&self.column), ty.clone());
        if self.ddl_not_null {
            def.not_null();
        } else {
            def.null();
        }
        if self.unique {
            def.unique_key();
        }
        if let Some(default) = &self.default_value {
            let v = to_db_value(&ty, default).map_err(|e| {
                Error::msg(format!(
                    "model extension: default value for column `{}`: {e}",
                    self.column
                ))
            })?;
            def.default(v);
        }
        Ok(def)
    }

    fn alter_sql(&self, table: &str, backend: DbBackend) -> Result<String, Error> {
        let stmt = Table::alter()
            .table(Alias::new(table))
            .add_column(self.column_def()?)
            .to_owned();
        match backend {
            DbBackend::Postgres => Ok(stmt.to_string(PostgresQueryBuilder)),
            DbBackend::Sqlite => Ok(stmt.to_string(SqliteQueryBuilder)),
            DbBackend::MySql => Ok(stmt.to_string(MysqlQueryBuilder)),
            _ => Err(Error::msg(format!(
                "model extension: unsupported database backend `{backend:?}`"
            ))),
        }
    }
}

/// One relationship added to a model.
#[derive(Debug, Clone)]
struct RelExt {
    name: String,
    kind: RelationshipKind,
    target: String,
    foreign_key: String,
    key: Option<String>,
}

/// One exposed class or instance method added to a model.
#[derive(Clone)]
struct MethodExt {
    class: bool,
    mutation: bool,
    name: String,
    decl: ExposedMethod,
    handler: MethodFn,
}

/// Extensions collected for a single model.
#[derive(Clone, Default)]
pub struct ModelExtension {
    columns: Vec<ColumnExt>,
    relationships: Vec<RelExt>,
    hooks: Vec<(String, ModelHookFn)>,
    methods: Vec<MethodExt>,
    ignore_fields: Vec<String>,
    writable_fields: Vec<(String, bool)>,
    comment: Option<String>,
}

impl ModelExtension {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a column (and its GraphQL/gqlize field) to the model.
    pub fn column(mut self, col: ColumnExt) -> Self {
        self.columns.push(col);
        self
    }

    /// Add a `belongsTo` relationship on this model pointing to `target`, using
    /// `foreign_key_field` (field name on this model, e.g. `"ownerId"`).
    pub fn belongs_to(
        self,
        name: impl Into<String>,
        target: impl Into<String>,
        foreign_key_field: impl Into<String>,
    ) -> Self {
        self.belongs_to_with(name, target, foreign_key_field, None)
    }

    /// Like [`Self::belongs_to`], specifying the target key field (defaults to
    /// the target model's primary key).
    pub fn belongs_to_with(
        mut self,
        name: impl Into<String>,
        target: impl Into<String>,
        foreign_key_field: impl Into<String>,
        target_key: Option<String>,
    ) -> Self {
        self.relationships.push(RelExt {
            name: name.into(),
            kind: RelationshipKind::BelongsTo,
            target: target.into(),
            foreign_key: foreign_key_field.into(),
            key: target_key,
        });
        self
    }

    /// Add a `hasMany` relationship on this model pointing to `target`, where
    /// `foreign_key_field` is the field on `target` (e.g. `"userId"`).
    pub fn has_many(
        self,
        name: impl Into<String>,
        target: impl Into<String>,
        foreign_key_field: impl Into<String>,
    ) -> Self {
        self.has_many_with(name, target, foreign_key_field, None)
    }

    /// Like [`Self::has_many`], specifying the source key field (defaults to
    /// this model's primary key).
    pub fn has_many_with(
        mut self,
        name: impl Into<String>,
        target: impl Into<String>,
        foreign_key_field: impl Into<String>,
        source_key: Option<String>,
    ) -> Self {
        self.relationships.push(RelExt {
            name: name.into(),
            kind: RelationshipKind::HasMany,
            target: target.into(),
            foreign_key: foreign_key_field.into(),
            key: source_key,
        });
        self
    }

    /// Add a `hasOne` relationship on this model pointing to `target`, where
    /// `foreign_key_field` is the field on `target` (e.g. `"userId"`).
    pub fn has_one(
        self,
        name: impl Into<String>,
        target: impl Into<String>,
        foreign_key_field: impl Into<String>,
    ) -> Self {
        self.has_one_with(name, target, foreign_key_field, None)
    }

    /// Like [`Self::has_one`], specifying the source key field (defaults to
    /// this model's primary key).
    pub fn has_one_with(
        mut self,
        name: impl Into<String>,
        target: impl Into<String>,
        foreign_key_field: impl Into<String>,
        source_key: Option<String>,
    ) -> Self {
        self.relationships.push(RelExt {
            name: name.into(),
            kind: RelationshipKind::HasOne,
            target: target.into(),
            foreign_key: foreign_key_field.into(),
            key: source_key,
        });
        self
    }

    /// Add a per-model hook (`beforeValidate`, `beforeCreate`, `beforeUpdate`,
    /// etc.).
    pub fn hook<F>(mut self, event: impl Into<String>, f: F) -> Self
    where
        F: Fn(&mut Value) -> Result<(), OrmError> + Send + Sync + 'static,
    {
        self.hooks.push((event.into(), Arc::new(f)));
        self
    }

    /// Add an exposed GraphQL query class method on this model.
    pub fn class_method<F, Fut>(
        mut self,
        name: impl Into<String>,
        decl: ExposedMethod,
        f: F,
    ) -> Self
    where
        F: Fn(MethodCall) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, OrmError>> + Send + 'static,
    {
        self.methods.push(MethodExt {
            class: true,
            mutation: false,
            name: name.into(),
            decl,
            handler: Arc::new(move |call| Box::pin(f(call))),
        });
        self
    }

    /// Add an exposed GraphQL mutation class method on this model.
    pub fn class_mutation<F, Fut>(
        mut self,
        name: impl Into<String>,
        decl: ExposedMethod,
        f: F,
    ) -> Self
    where
        F: Fn(MethodCall) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, OrmError>> + Send + 'static,
    {
        self.methods.push(MethodExt {
            class: true,
            mutation: true,
            name: name.into(),
            decl,
            handler: Arc::new(move |call| Box::pin(f(call))),
        });
        self
    }

    /// Add an exposed GraphQL query instance method on this model.
    pub fn instance_method<F, Fut>(
        mut self,
        name: impl Into<String>,
        decl: ExposedMethod,
        f: F,
    ) -> Self
    where
        F: Fn(MethodCall) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, OrmError>> + Send + 'static,
    {
        self.methods.push(MethodExt {
            class: false,
            mutation: false,
            name: name.into(),
            decl,
            handler: Arc::new(move |call| Box::pin(f(call))),
        });
        self
    }

    /// Add an exposed GraphQL mutation instance method on this model.
    pub fn instance_mutation<F, Fut>(
        mut self,
        name: impl Into<String>,
        decl: ExposedMethod,
        f: F,
    ) -> Self
    where
        F: Fn(MethodCall) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, OrmError>> + Send + 'static,
    {
        self.methods.push(MethodExt {
            class: false,
            mutation: true,
            name: name.into(),
            decl,
            handler: Arc::new(move |call| Box::pin(f(call))),
        });
        self
    }

    /// Hide a field from GraphQL and temporalize.
    pub fn ignore(mut self, field: impl Into<String>) -> Self {
        self.ignore_fields.push(field.into());
        self
    }

    /// Mark a field writable (e.g. a foreign key field).
    pub fn writable(mut self, field: impl Into<String>) -> Self {
        self.writable_fields.push((field.into(), true));
        self
    }

    /// Mark a field read-only.
    pub fn readonly(mut self, field: impl Into<String>) -> Self {
        self.writable_fields.push((field.into(), false));
        self
    }

    /// Set the model's GraphQL description comment.
    pub fn comment(mut self, text: impl Into<String>) -> Self {
        self.comment = Some(text.into());
        self
    }

    fn merge(&mut self, other: ModelExtension) {
        self.columns.extend(other.columns);
        self.relationships.extend(other.relationships);
        self.hooks.extend(other.hooks);
        self.methods.extend(other.methods);
        self.ignore_fields.extend(other.ignore_fields);
        self.writable_fields.extend(other.writable_fields);
        if other.comment.is_some() {
            self.comment = other.comment;
        }
    }
}

/// All slices' model extensions, keyed by gqlize model name.
#[derive(Clone, Default)]
pub struct ModelExtensions {
    models: BTreeMap<String, ModelExtension>,
}

impl ModelExtensions {
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether no extensions have been registered.
    pub fn is_empty(&self) -> bool {
        self.models.is_empty()
    }

    /// Whether any extension adds database columns.
    pub fn has_columns(&self) -> bool {
        self.models.values().any(|e| !e.columns.is_empty())
    }

    /// Extend `model` (any registered core or domain model name, e.g.
    /// `"User"`, `"Site"`, `"Book"`). Multiple slices may call this for the
    /// same model; their extensions are merged in order.
    pub fn extend<F>(mut self, model: impl Into<String>, f: F) -> Self
    where
        F: FnOnce(ModelExtension) -> ModelExtension,
    {
        let ext = f(ModelExtension::new());
        self.models.entry(model.into()).or_default().merge(ext);
        self
    }

    /// Apply every registered extension to `registry`.
    ///
    /// Pass 1 validates and adds columns, metadata, hooks, and methods (and
    /// upgrades models that gained columns to [`ExtendedEntity`]). Pass 2
    /// resolves and adds relationships so cross-model references can target
    /// columns added by other extensions in Pass 1.
    pub fn apply(&self, registry: &mut Registry) -> Result<(), Error> {
        // Validate target models exist first.
        for model_name in self.models.keys() {
            if !registry.models.contains_key(model_name) {
                return Err(Error::msg(format!(
                    "model extension: unknown model `{model_name}`"
                )));
            }
        }

        // Pass 1: columns, field flags, comments, hooks, methods, and upgraded entity handles.
        for (model_name, ext) in &self.models {
            let is_core = CORE_MODELS.iter().any(|(n, _)| n == model_name);
            let m = registry
                .models
                .get_mut(model_name)
                .expect("validated above");

            let added_columns = !ext.columns.is_empty();
            for col in &ext.columns {
                if !parton_shared::is_plain_ident(&col.column) {
                    return Err(Error::msg(format!(
                        "model extension `{model_name}`: `{}` is not a plain SQL column name",
                        col.column
                    )));
                }
                if is_core && col.ddl_not_null && col.default_value.is_none() {
                    return Err(Error::msg(format!(
                        "model extension `{model_name}.{}`: non-nullable column on a core model must specify a `.default(...)`",
                        col.column
                    )));
                }
                let field_name = col.resolved_field_name();
                if m.fields.contains_key(&field_name) {
                    return Err(Error::msg(format!(
                        "model extension `{model_name}`: field `{field_name}` already exists"
                    )));
                }
                if m.fields.values().any(|f| f.column == col.column) {
                    return Err(Error::msg(format!(
                        "model extension `{model_name}`: column `{}` already exists",
                        col.column
                    )));
                }

                let meta = FieldMeta {
                    name: field_name.clone(),
                    column: col.column.clone(),
                    data_type: col.data_type.clone(),
                    primary_key: false,
                    allow_null: col.allow_null,
                    auto_populated: col.default_value.is_some(),
                    default_value: col.default_value.clone(),
                    foreign_key: false,
                    foreign_target: None,
                    description: col.description.clone(),
                    writable: col.writable,
                    auto_increment: false,
                    ddl_not_null: col.ddl_not_null,
                    unique: col.unique,
                    deprecated: col.deprecated.clone(),
                };
                m.fields.insert(field_name.clone(), meta);

                let fdef = FieldDefinition {
                    data_type: col.data_type.clone(),
                    field: Some(col.column.clone()),
                    allow_null: Some(col.allow_null),
                    default_value: col.default_value.clone(),
                    primary_key: false,
                    auto_increment: false,
                    unique: col.unique.then_some(Value::Bool(true)),
                    description: col.description.clone(),
                    comment: None,
                    writable: col.writable,
                    deprecated: col.deprecated.clone(),
                };
                m.definition.define.insert(field_name, fdef);
            }

            if let Some(comment) = &ext.comment {
                m.definition.comment = Some(comment.clone());
            }

            for field in &ext.ignore_fields {
                if !m.definition.ignore_fields.contains(field) {
                    m.definition.ignore_fields.push(field.clone());
                }
            }

            for (field, writable) in &ext.writable_fields {
                let Some(f) = m.fields.get_mut(field) else {
                    return Err(Error::msg(format!(
                        "model extension `{model_name}`: unknown field `{field}`"
                    )));
                };
                f.writable = Some(*writable);
                if let Some(d) = m.definition.define.get_mut(field) {
                    d.writable = Some(*writable);
                }
            }

            for (event, hook) in &ext.hooks {
                m.methods
                    .hooks
                    .entry(event.clone())
                    .or_default()
                    .push(hook.clone());
            }

            for method in &ext.methods {
                let target_map = match (method.class, method.mutation) {
                    (true, false) => &mut m.definition.expose.class_methods.query,
                    (true, true) => &mut m.definition.expose.class_methods.mutations,
                    (false, false) => &mut m.definition.expose.instance_methods.query,
                    (false, true) => &mut m.definition.expose.instance_methods.mutations,
                };
                if target_map.contains_key(&method.name) {
                    return Err(Error::msg(format!(
                        "model extension `{model_name}`: method `{}` already exists",
                        method.name
                    )));
                }
                target_map.insert(method.name.clone(), method.decl.clone());
                let impls = if method.class {
                    &mut m.methods.class
                } else {
                    &mut m.methods.instance
                };
                impls.insert(method.name.clone(), method.handler.clone());
            }

            if added_columns {
                let base = m.entity.take();
                let table = TableEntity::of(m);
                m.entity = Some(EntityHandle(Arc::new(ExtendedEntity { base, table })));
            }
        }

        // Pass 2: relationships (can reference columns added in Pass 1).
        for (model_name, ext) in &self.models {
            for rel in &ext.relationships {
                if !registry.models.contains_key(&rel.target) {
                    return Err(Error::msg(format!(
                        "model extension `{model_name}.{}`: unknown target model `{}`",
                        rel.name, rel.target
                    )));
                }
                if registry.models[model_name]
                    .associations
                    .contains_key(&rel.name)
                {
                    return Err(Error::msg(format!(
                        "model extension `{model_name}`: relationship `{}` already exists",
                        rel.name
                    )));
                }

                let assoc = match rel.kind {
                    RelationshipKind::BelongsTo => {
                        if !registry.models[model_name]
                            .fields
                            .contains_key(&rel.foreign_key)
                        {
                            return Err(Error::msg(format!(
                                "model extension `{model_name}.{}`: `{model_name}` has no field `{}`",
                                rel.name, rel.foreign_key
                            )));
                        }
                        let target_key = rel
                            .key
                            .clone()
                            .unwrap_or_else(|| registry.models[&rel.target].primary_key.clone());
                        if !registry.models[&rel.target]
                            .fields
                            .contains_key(&target_key)
                        {
                            return Err(Error::msg(format!(
                                "model extension `{model_name}.{}`: `{}` has no key field `{target_key}`",
                                rel.name, rel.target
                            )));
                        }
                        mark_fk(
                            registry.models.get_mut(model_name).expect("source"),
                            &rel.foreign_key,
                            &rel.target,
                        );
                        Association::direct(
                            &rel.name,
                            rel.kind,
                            model_name,
                            &rel.target,
                            rel.foreign_key.clone(),
                            target_key,
                        )
                    }
                    RelationshipKind::HasMany | RelationshipKind::HasOne => {
                        let source_key = rel
                            .key
                            .clone()
                            .unwrap_or_else(|| registry.models[model_name].primary_key.clone());
                        if !registry.models[model_name].fields.contains_key(&source_key) {
                            return Err(Error::msg(format!(
                                "model extension `{model_name}.{}`: `{model_name}` has no key field `{source_key}`",
                                rel.name
                            )));
                        }
                        if !registry.models[&rel.target]
                            .fields
                            .contains_key(&rel.foreign_key)
                        {
                            return Err(Error::msg(format!(
                                "model extension `{model_name}.{}`: `{}` has no field `{}`",
                                rel.name, rel.target, rel.foreign_key
                            )));
                        }
                        mark_fk(
                            registry.models.get_mut(&rel.target).expect("target"),
                            &rel.foreign_key,
                            model_name,
                        );
                        Association::direct(
                            &rel.name,
                            rel.kind,
                            model_name,
                            &rel.target,
                            rel.foreign_key.clone(),
                            source_key,
                        )
                    }
                    RelationshipKind::BelongsToMany => {
                        return Err(Error::msg(format!(
                            "model extension `{model_name}.{}`: belongsToMany is not supported",
                            rel.name
                        )));
                    }
                };

                let m = registry.models.get_mut(model_name).expect("source");
                m.definition.relationships.push(Relationship {
                    kind: rel.kind,
                    model: rel.target.clone(),
                    name: rel.name.clone(),
                    options: Default::default(),
                });
                m.associations.insert(rel.name.clone(), assoc);
            }
        }

        Ok(())
    }

    /// Generate `ALTER TABLE ... ADD COLUMN ...` SQL statements for every
    /// extended column, for use in `parton-migrate` migrations.
    pub fn alter_statements(
        &self,
        registry: &Registry,
        backend: DbBackend,
    ) -> Result<Vec<String>, Error> {
        let mut out = Vec::new();
        for (model_name, ext) in &self.models {
            if ext.columns.is_empty() {
                continue;
            }
            let model = registry.model(model_name).ok_or_else(|| {
                Error::msg(format!("model extension: unknown model `{model_name}`"))
            })?;
            for col in &ext.columns {
                out.push(col.alter_sql(&model.table, backend)?);
            }
        }
        Ok(out)
    }

    /// Idempotently add any missing extension columns to their tables.
    ///
    /// Reads existing columns from the database catalog first, so when every
    /// column is already present (e.g. applied by a migration or a previous
    /// start) this takes **no table locks**. On Postgres, missing columns are
    /// added under `SET LOCAL lock_timeout` with retries.
    pub async fn apply_columns(
        &self,
        db: &DatabaseConnection,
        registry: &Registry,
    ) -> Result<usize, Error> {
        if !self.has_columns() {
            return Ok(0);
        }
        let backend = db.get_database_backend();
        let mut added = 0usize;

        for (model_name, ext) in &self.models {
            if ext.columns.is_empty() {
                continue;
            }
            let model = registry.model(model_name).ok_or_else(|| {
                Error::msg(format!("model extension: unknown model `{model_name}`"))
            })?;
            let existing = existing_columns(db, backend, &model.table).await?;
            for col in &ext.columns {
                if existing.contains(&col.column) {
                    continue;
                }
                let sql = col.alter_sql(&model.table, backend)?;
                exec_alter(db, backend, &sql).await?;
                added += 1;
            }
        }
        Ok(added)
    }
}

fn mark_fk(model: &mut Model, field: &str, target: &str) {
    if let Some(f) = model.fields.get_mut(field) {
        f.foreign_key = true;
        f.foreign_target.get_or_insert_with(|| target.to_string());
    }
}

async fn existing_columns(
    db: &DatabaseConnection,
    backend: DbBackend,
    table: &str,
) -> Result<BTreeSet<String>, Error> {
    let mut out = BTreeSet::new();
    match backend {
        DbBackend::Sqlite => {
            if !parton_shared::is_plain_ident(table) {
                return Err(Error::msg(format!(
                    "model extension: `{table}` is not a plain table name"
                )));
            }
            let rows = db
                .query_all_raw(Statement::from_string(
                    DbBackend::Sqlite,
                    format!("PRAGMA table_info(\"{table}\")"),
                ))
                .await
                .handler_err()?;
            for row in rows {
                if let Ok(name) = row.try_get::<String>("", "name") {
                    out.insert(name);
                }
            }
        }
        DbBackend::Postgres => {
            let rows = db
                .query_all_raw(Statement::from_sql_and_values(
                    DbBackend::Postgres,
                    "SELECT column_name FROM information_schema.columns \
                     WHERE table_schema = current_schema() AND table_name = $1",
                    vec![table.into()],
                ))
                .await
                .handler_err()?;
            for row in rows {
                if let Ok(name) = row.try_get::<String>("", "column_name") {
                    out.insert(name);
                }
            }
        }
        DbBackend::MySql => {
            let rows = db
                .query_all_raw(Statement::from_sql_and_values(
                    DbBackend::MySql,
                    "SELECT column_name FROM information_schema.columns \
                     WHERE table_schema = DATABASE() AND table_name = ?",
                    vec![table.into()],
                ))
                .await
                .handler_err()?;
            for row in rows {
                if let Ok(name) = row.try_get::<String>("", "column_name") {
                    out.insert(name);
                }
            }
        }
        _ => {
            return Err(Error::msg(format!(
                "model extension: unsupported database backend `{backend:?}`"
            )));
        }
    }
    Ok(out)
}

async fn exec_alter(db: &DatabaseConnection, backend: DbBackend, sql: &str) -> Result<(), Error> {
    if backend != DbBackend::Postgres {
        db.execute_unprepared(sql).await.handler_err()?;
        return Ok(());
    }
    let mut last = None;
    for attempt in 1..=DDL_ATTEMPTS {
        let res: Result<(), sea_orm::DbErr> = async {
            let txn = db.begin().await?;
            txn.execute_unprepared(&lock_timeout_sql(DDL_LOCK_TIMEOUT))
                .await?;
            txn.execute_unprepared(sql).await?;
            txn.commit().await
        }
        .await;
        match res {
            Ok(()) => return Ok(()),
            Err(e) if is_lock_timeout_message(&e.to_string()) && attempt < DDL_ATTEMPTS => {
                last = Some(e);
                retry_pause(attempt).await;
            }
            Err(e) => return Err(Error::handler(e)),
        }
    }
    Err(Error::handler(last.expect("at least one attempt ran")))
}

/// Entity handle for a model extended with extra columns: keeps the base
/// SeaORM entity's `DB_SCHEMA` table registration while running all queries
/// and writes via [`TableEntity`] over the full merged column set.
struct ExtendedEntity {
    base: Option<EntityHandle>,
    table: TableEntity,
}

impl DynEntity for ExtendedEntity {
    fn table(&self) -> &str {
        self.table.table()
    }

    fn find<'a>(
        &'a self,
        db: Db<'a>,
        q: Find,
    ) -> BoxFut<'a, Result<Vec<Map<String, Value>>, OrmError>> {
        self.table.find(db, q)
    }

    fn count<'a>(&'a self, db: Db<'a>, condition: Condition) -> BoxFut<'a, Result<u64, OrmError>> {
        self.table.count(db, condition)
    }

    fn columns(&self) -> Vec<gqlize::ormize::adapter::ColumnSpec> {
        self.table.columns()
    }

    fn insert<'a>(
        &'a self,
        db: Db<'a>,
        values: Map<String, Value>,
    ) -> BoxFut<'a, Result<Map<String, Value>, OrmError>> {
        self.table.insert(db, values)
    }

    fn update<'a>(
        &'a self,
        db: Db<'a>,
        values: Map<String, Value>,
        condition: Condition,
    ) -> BoxFut<'a, Result<u64, OrmError>> {
        self.table.update(db, values, condition)
    }

    fn delete<'a>(&'a self, db: Db<'a>, condition: Condition) -> BoxFut<'a, Result<u64, OrmError>> {
        self.table.delete(db, condition)
    }

    fn register_schema(&self, builder: sea_orm::SchemaBuilder) -> sea_orm::SchemaBuilder {
        match &self.base {
            Some(base) => base.0.register_schema(builder),
            None => builder,
        }
    }

    fn create_table(&self, backend: Backend) -> TableCreateStatement {
        self.table.create_table(backend)
    }

    fn try_create_table(&self, backend: Backend) -> Result<TableCreateStatement, OrmError> {
        self.table.try_create_table(backend)
    }
}

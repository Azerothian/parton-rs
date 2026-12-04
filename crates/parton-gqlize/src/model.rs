//! Resolved models: what gqlize reads through ormize's `getFields` /
//! `getAssociations`, rebuilt the way Sequelize builds it.
//!
//! Sequelize decides the shape every generated type follows:
//!
//! - an `id` primary key (`INTEGER`, auto-increment) goes **first** when the
//!   definition declares no primary key;
//! - `createdAt` / `updatedAt` (and `deletedAt` for a paranoid model) are
//!   appended after the declared columns;
//! - a relationship adds its foreign key column afterwards: `belongsTo` on the
//!   source model, `hasOne` / `hasMany` on the target, in definition order.

use indexmap::IndexMap;

use crate::definition::{DataType, Definition, FieldDefinition, RelationshipKind};

/// One column, as gqlize's `DefinitionFieldMeta` describes it.
#[derive(Debug, Clone)]
pub struct FieldMeta {
    pub name: String,
    pub data_type: DataType,
    pub primary_key: bool,
    /// Only `allowNull: true` counts (gqlize reads `attr.allowNull === true`).
    pub allow_null: bool,
    /// Auto-increment, or a default value: optional on create.
    pub auto_populated: bool,
    pub default_value: Option<serde_json::Value>,
    pub foreign_key: bool,
    /// The model a foreign key points at.
    pub foreign_target: Option<String>,
    pub description: Option<String>,
    pub writable: Option<bool>,
    pub auto_increment: bool,
}

/// One relationship, resolved (gqlize's `Association`).
#[derive(Debug, Clone)]
pub struct Association {
    pub name: String,
    pub kind: RelationshipKind,
    pub source: String,
    pub target: String,
    /// The foreign key column: on the source for `belongsTo`, on the target
    /// for `hasOne` / `hasMany`.
    pub foreign_key: String,
    /// The key the foreign key refers to: the target's primary key for
    /// `belongsTo`, the source's for `hasOne` / `hasMany`.
    pub source_key: String,
}

/// A resolved model.
#[derive(Debug, Clone)]
pub struct Model {
    pub name: String,
    pub table: String,
    pub definition: Definition,
    pub fields: IndexMap<String, FieldMeta>,
    pub associations: IndexMap<String, Association>,
    pub primary_key: String,
}

impl Model {
    pub fn field(&self, name: &str) -> Option<&FieldMeta> {
        self.fields.get(name)
    }

    pub fn soft_deletes(&self) -> bool {
        self.definition.options.paranoid
    }
}

/// Every model, in definition order.
#[derive(Debug, Clone, Default)]
pub struct Registry {
    pub models: IndexMap<String, Model>,
}

/// A problem in the definitions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefinitionError(pub String);

impl std::fmt::Display for DefinitionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for DefinitionError {}

impl Registry {
    pub fn new(definitions: Vec<Definition>) -> Result<Registry, DefinitionError> {
        let mut models: IndexMap<String, Model> = IndexMap::new();
        for def in definitions {
            if models.contains_key(&def.name) {
                return Err(DefinitionError(format!(
                    "model `{}` is defined twice",
                    def.name
                )));
            }
            models.insert(def.name.clone(), base_model(def));
        }

        // relationships, in definition order, add their foreign keys
        let names: Vec<String> = models.keys().cloned().collect();
        for source in &names {
            let rels = models[source].definition.relationships.clone();
            for rel in rels {
                if !models.contains_key(&rel.model) {
                    return Err(DefinitionError(format!(
                        "relationship `{source}.{}` targets `{}`, which is not defined",
                        rel.name, rel.model
                    )));
                }
                let assoc = match rel.kind {
                    RelationshipKind::BelongsTo => {
                        let target_pk = models[&rel.model].primary_key.clone();
                        let fk = rel
                            .options
                            .foreign_key
                            .clone()
                            .unwrap_or_else(|| camel_id(&rel.name, &target_pk));
                        add_foreign_key(&mut models, source, &fk, &rel.model, &target_pk);
                        Association {
                            name: rel.name.clone(),
                            kind: rel.kind,
                            source: source.clone(),
                            target: rel.model.clone(),
                            foreign_key: fk,
                            source_key: rel.options.target_key.clone().unwrap_or(target_pk),
                        }
                    }
                    RelationshipKind::HasOne | RelationshipKind::HasMany => {
                        let source_pk = models[source].primary_key.clone();
                        let fk = rel
                            .options
                            .foreign_key
                            .clone()
                            .unwrap_or_else(|| camel_id(source, &source_pk));
                        add_foreign_key(&mut models, &rel.model, &fk, source, &source_pk);
                        Association {
                            name: rel.name.clone(),
                            kind: rel.kind,
                            source: source.clone(),
                            target: rel.model.clone(),
                            foreign_key: fk,
                            source_key: rel.options.source_key.clone().unwrap_or(source_pk),
                        }
                    }
                    RelationshipKind::BelongsToMany => {
                        return Err(DefinitionError(format!(
                            "relationship `{source}.{}`: belongsToMany is not supported yet",
                            rel.name
                        )));
                    }
                };
                models
                    .get_mut(source)
                    .expect("source exists")
                    .associations
                    .insert(rel.name.clone(), assoc);
            }
        }
        Ok(Registry { models })
    }

    pub fn model(&self, name: &str) -> Option<&Model> {
        self.models.get(name)
    }

    /// Primary and foreign keys: the fields minted as global ids.
    pub fn global_keys(&self, model: &str) -> Vec<String> {
        self.models
            .get(model)
            .map(|m| {
                m.fields
                    .values()
                    .filter(|f| f.primary_key || f.foreign_key)
                    .map(|f| f.name.clone())
                    .collect()
            })
            .unwrap_or_default()
    }
}

fn base_model(def: Definition) -> Model {
    let mut fields: IndexMap<String, FieldMeta> = IndexMap::new();
    let declared_pk = def
        .define
        .iter()
        .find(|(_, f)| f.primary_key)
        .map(|(n, _)| n.clone());
    if declared_pk.is_none() {
        fields.insert(
            "id".into(),
            FieldMeta {
                name: "id".into(),
                data_type: DataType::new("INTEGER"),
                primary_key: true,
                allow_null: false,
                auto_populated: true,
                default_value: None,
                foreign_key: false,
                foreign_target: None,
                description: None,
                writable: None,
                auto_increment: true,
            },
        );
    }
    for (name, f) in &def.define {
        fields.insert(name.clone(), field_meta(name, f));
    }
    if def.options.timestamps {
        for name in ["createdAt", "updatedAt"] {
            fields.insert(name.into(), timestamp(name));
        }
        if def.options.paranoid {
            let mut deleted = timestamp("deletedAt");
            deleted.allow_null = true;
            deleted.auto_populated = false;
            fields.insert("deletedAt".into(), deleted);
        }
    }
    let table = def.options.table_name.clone().unwrap_or_else(|| {
        if def.options.freeze_table_name {
            def.name.clone()
        } else {
            pluralize(&def.name)
        }
    });
    Model {
        name: def.name.clone(),
        table,
        primary_key: declared_pk.unwrap_or_else(|| "id".into()),
        definition: def,
        fields,
        associations: IndexMap::new(),
    }
}

fn field_meta(name: &str, f: &FieldDefinition) -> FieldMeta {
    FieldMeta {
        name: name.into(),
        data_type: f.data_type.clone(),
        primary_key: f.primary_key,
        allow_null: f.allow_null == Some(true),
        auto_populated: f.auto_increment || f.default_value.is_some(),
        default_value: f.default_value.clone(),
        foreign_key: false,
        foreign_target: None,
        description: f.description.clone().or_else(|| f.comment.clone()),
        writable: f.writable,
        auto_increment: f.auto_increment,
    }
}

fn timestamp(name: &str) -> FieldMeta {
    FieldMeta {
        name: name.into(),
        data_type: DataType::new("DATE"),
        primary_key: false,
        allow_null: false,
        // Sequelize fills these itself
        auto_populated: true,
        default_value: None,
        foreign_key: false,
        foreign_target: None,
        description: None,
        writable: None,
        auto_increment: false,
    }
}

/// Add (or mark) a foreign key column on `model`, referencing `target`.
fn add_foreign_key(
    models: &mut IndexMap<String, Model>,
    model: &str,
    fk: &str,
    target: &str,
    target_key: &str,
) {
    let key_type = models[target]
        .fields
        .get(target_key)
        .map(|f| f.data_type.clone())
        .unwrap_or_else(|| DataType::new("INTEGER"));
    let m = models.get_mut(model).expect("model exists");
    match m.fields.get_mut(fk) {
        Some(existing) => {
            existing.foreign_key = true;
            existing
                .foreign_target
                .get_or_insert_with(|| target.to_string());
        }
        None => {
            m.fields.insert(
                fk.to_string(),
                FieldMeta {
                    name: fk.to_string(),
                    data_type: key_type,
                    primary_key: false,
                    allow_null: true,
                    auto_populated: false,
                    default_value: None,
                    foreign_key: true,
                    foreign_target: Some(target.to_string()),
                    description: None,
                    writable: None,
                    auto_increment: false,
                },
            );
        }
    }
}

/// Sequelize's default key name: `camelCase(name + "_" + key)`, so `item` +
/// `id` is `itemId` and `Item` + `id` is `itemId`.
fn camel_id(name: &str, key: &str) -> String {
    let mut out = String::new();
    let mut chars = name.chars();
    if let Some(c) = chars.next() {
        out.extend(c.to_lowercase());
    }
    out.extend(chars);
    out.push_str(&capitalize(key));
    out
}

/// `item` → `Item`: what gqlize's `capitalize` does (first character only).
pub fn capitalize(s: &str) -> String {
    let mut chars = s.chars();
    match chars.next() {
        Some(c) => c.to_uppercase().chain(chars).collect(),
        None => String::new(),
    }
}

/// Sequelize's table name for a model (its `inflection.pluralize`), for the
/// common English cases. Not visible on the wire; it only matters when the
/// database is shared with a gqlize deployment. Set `tableName` otherwise.
fn pluralize(name: &str) -> String {
    let lower = name.to_lowercase();
    if lower.ends_with('s')
        || lower.ends_with('x')
        || lower.ends_with("ch")
        || lower.ends_with("sh")
    {
        format!("{name}es")
    } else if lower.ends_with('y')
        && !matches!(
            lower.chars().rev().nth(1),
            Some('a' | 'e' | 'i' | 'o' | 'u')
        )
    {
        format!("{}ies", &name[..name.len() - 1])
    } else {
        format!("{name}s")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_key_names() {
        assert_eq!(camel_id("item", "id"), "itemId");
        assert_eq!(camel_id("Item", "id"), "itemId");
        assert_eq!(pluralize("Item"), "Items");
        assert_eq!(pluralize("Category"), "Categories");
        assert_eq!(pluralize("Box"), "Boxes");
        assert_eq!(capitalize("hasManyTasks"), "HasManyTasks");
    }
}

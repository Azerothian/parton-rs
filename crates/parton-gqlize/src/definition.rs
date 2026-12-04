//! gqlize-style model definitions.
//!
//! The same shape gqlize's `Definition` has, so a gqlize model file translates
//! field for field, and the conformance fixtures (plain JSON) are read by the
//! real gqlize and by this crate alike. Column types are Sequelize `DataTypes`
//! names: `"STRING"`, or `["DECIMAL", 10, 2]` for a parameterised one.

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// One model.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Definition {
    /// The model's name: the GraphQL type name, and the prefix of every type
    /// generated for it.
    pub name: String,
    /// Columns, in order. Order matters: it is the field order of every type
    /// generated from them.
    #[serde(default)]
    pub define: IndexMap<String, FieldDefinition>,
    #[serde(default)]
    pub options: ModelOptions,
    #[serde(default)]
    pub relationships: Vec<Relationship>,
    /// The model type's description.
    #[serde(default)]
    pub comment: Option<String>,
    #[serde(default)]
    pub comments: Comments,
    /// Columns left out of every generated type.
    #[serde(default)]
    pub ignore_fields: Vec<String>,
}

/// A column (gqlize's `DefinitionField`, Sequelize's attribute options).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FieldDefinition {
    #[serde(rename = "type")]
    pub data_type: DataType,
    #[serde(default)]
    pub allow_null: Option<bool>,
    #[serde(default)]
    pub default_value: Option<Value>,
    #[serde(default)]
    pub primary_key: bool,
    #[serde(default)]
    pub auto_increment: bool,
    #[serde(default)]
    pub unique: Option<Value>,
    /// The field's description (`comment` is Sequelize's spelling; this wins).
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub comment: Option<String>,
    /// Lets a client write a primary or foreign key (off by default).
    #[serde(default)]
    pub writable: Option<bool>,
}

/// Sequelize model options.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelOptions {
    /// Adds `createdAt` / `updatedAt` (Sequelize's default: on).
    #[serde(default = "yes")]
    pub timestamps: bool,
    /// Soft delete: adds `deletedAt`.
    #[serde(default)]
    pub paranoid: bool,
    #[serde(default)]
    pub table_name: Option<String>,
    #[serde(default)]
    pub freeze_table_name: bool,
}

impl Default for ModelOptions {
    fn default() -> Self {
        ModelOptions {
            timestamps: true,
            paranoid: false,
            table_name: None,
            freeze_table_name: false,
        }
    }
}

fn yes() -> bool {
    true
}

/// A relationship (gqlize's `Relationship`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Relationship {
    #[serde(rename = "type")]
    pub kind: RelationshipKind,
    /// The target model's name.
    pub model: String,
    /// The relationship's name: its field name.
    pub name: String,
    #[serde(default)]
    pub options: RelationshipOptions,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RelationshipKind {
    BelongsTo,
    HasOne,
    HasMany,
    BelongsToMany,
}

impl RelationshipKind {
    /// The spelling gqlize uses in type names (`hasMany`).
    pub fn as_str(self) -> &'static str {
        match self {
            RelationshipKind::BelongsTo => "belongsTo",
            RelationshipKind::HasOne => "hasOne",
            RelationshipKind::HasMany => "hasMany",
            RelationshipKind::BelongsToMany => "belongsToMany",
        }
    }

    pub fn is_collection(self) -> bool {
        matches!(
            self,
            RelationshipKind::HasMany | RelationshipKind::BelongsToMany
        )
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RelationshipOptions {
    #[serde(default)]
    pub foreign_key: Option<String>,
    #[serde(default)]
    pub source_key: Option<String>,
    #[serde(default)]
    pub target_key: Option<String>,
    #[serde(default)]
    pub through: Option<String>,
    #[serde(default)]
    pub other_key: Option<String>,
}

/// Descriptions kept apart from the declarations they describe.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Comments {
    /// Field and relationship descriptions, by name. Wins over a field's own.
    #[serde(default)]
    pub fields: IndexMap<String, String>,
}

/// A Sequelize data type.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(from = "RawType", into = "RawType")]
pub struct DataType {
    pub name: String,
    pub args: Vec<Value>,
}

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum RawType {
    Name(String),
    WithArgs(Vec<Value>),
}

impl From<RawType> for DataType {
    fn from(r: RawType) -> Self {
        match r {
            RawType::Name(name) => DataType { name, args: vec![] },
            RawType::WithArgs(mut v) => {
                let name = match v.first() {
                    Some(Value::String(s)) => s.clone(),
                    _ => String::new(),
                };
                if !v.is_empty() {
                    v.remove(0);
                }
                DataType { name, args: v }
            }
        }
    }
}

impl From<DataType> for RawType {
    fn from(t: DataType) -> Self {
        if t.args.is_empty() {
            RawType::Name(t.name)
        } else {
            let mut v = vec![Value::String(t.name)];
            v.extend(t.args);
            RawType::WithArgs(v)
        }
    }
}

impl DataType {
    pub fn new(name: &str) -> Self {
        DataType {
            name: name.into(),
            args: vec![],
        }
    }
}

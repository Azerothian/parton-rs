//! The file format (see the crate docs and `docs/specifications.md` for the
//! reference). Every map is ordered by key so plans and diffs are stable.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// The whole file.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileSpec {
    /// Sites the file creates or updates, by name.
    #[serde(default)]
    pub sites: BTreeMap<String, SiteSpec>,
    /// Every role the file grants anything to, by name.
    #[serde(default)]
    pub roles: BTreeMap<String, RoleSpec>,
    /// Which roles each site maps, and its default (anonymous) role.
    #[serde(default)]
    pub site_roles: Vec<SiteRoleSpec>,
    /// SpiceDB definitions merged with the slices' schema, by type name.
    #[serde(default)]
    pub definitions: BTreeMap<String, DefinitionSpec>,
    /// Relationships written as they are (`platform:main#staff@role:admin#member`).
    /// Ids of `role`, `site` and `site_role` objects are names
    /// (`site_role:<site>/<role>`).
    #[serde(default)]
    pub relationships: Vec<String>,
    /// Tables mirrored into SpiceDB relations.
    #[serde(default)]
    pub copies: Vec<CopySpec>,
    /// More permissions to materialize, by type (the policies' own are
    /// added automatically).
    #[serde(default)]
    pub materialize: BTreeMap<String, Vec<String>>,
    /// Row policies, by table.
    #[serde(default)]
    pub policies: BTreeMap<String, PolicySpec>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SiteSpec {
    #[serde(default)]
    pub display_name: Option<String>,
    /// The site that answers hosts no other site lists.
    #[serde(default)]
    pub default: bool,
    /// `doc.hostnames`.
    #[serde(default)]
    pub hostnames: Vec<String>,
}

fn yes() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoleSpec {
    #[serde(default = "yes")]
    pub enabled: bool,
    /// Model name (or `*`: every model) → `query` / `mutate`.
    #[serde(default)]
    pub models: BTreeMap<String, Vec<String>>,
    /// `Model.field` → `hide` / `readonly`.
    #[serde(default)]
    pub fields: BTreeMap<String, Vec<String>>,
    /// Item grants, to the role's site role on the item's site.
    #[serde(default)]
    pub items: Vec<ItemGrantSpec>,
    /// The named functions (`<service>.<verb>`, or `*`: every function)
    /// the role may call: `function:<service>/<verb>#call@role:<id>#member`.
    #[serde(default)]
    pub functions: Vec<String>,
}

impl Default for RoleSpec {
    fn default() -> Self {
        RoleSpec {
            enabled: true,
            models: BTreeMap::new(),
            fields: BTreeMap::new(),
            items: Vec::new(),
            functions: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ItemGrantSpec {
    /// The site (optional when the role is mapped to one site only).
    #[serde(default)]
    pub site: Option<String>,
    /// A subtree: `/folder`, `/folder/**` or `/**`.
    pub path: String,
    /// `viewer`, `editor`, `private_viewer` (relations of `item`).
    pub grant: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SiteRoleSpec {
    pub site: String,
    pub role: String,
    /// The site's role for anonymous visitors and users with no role there.
    #[serde(default)]
    pub default: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DefinitionSpec {
    /// Relation → allowed subjects (`user`, `user:*`, `role#member`).
    #[serde(default)]
    pub relations: BTreeMap<String, Vec<String>>,
    /// Permission → union terms (`member`, `view`, `client->view`).
    #[serde(default)]
    pub permissions: BTreeMap<String, Vec<String>>,
    /// The parent relation of a hierarchy (checked over `ancestor_ids`).
    #[serde(default)]
    pub hierarchy: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CopySpec {
    pub table: String,
    /// The resource type.
    pub resource: String,
    /// The column holding the resource id (default `id`).
    #[serde(default = "id_column")]
    pub column: String,
    pub relation: String,
    /// The subject type.
    pub subject: String,
    /// The column holding the subject id (or `subject_id`).
    #[serde(default)]
    pub subject_column: Option<String>,
    /// One fixed subject id for every row (or `subject_column`).
    #[serde(default)]
    pub subject_id: Option<String>,
    /// A subject set's relation (`member` for `role#member`).
    #[serde(default)]
    pub subject_relation: Option<String>,
    /// Only rows where this trusted SQL holds.
    #[serde(default)]
    pub filter: Option<String>,
}

fn id_column() -> String {
    "id".into()
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicySpec {
    /// The resource type the rows' checks default to.
    pub resource: String,
    /// The column holding the resource id (default `id`).
    #[serde(default)]
    pub id_column: Option<String>,
    /// The id column is a foreign key to the resource (`client_id`):
    /// inserts are checked against it too.
    #[serde(default)]
    pub foreign_key: Option<String>,
    /// An array column of the row's ancestors (a hierarchy).
    #[serde(default)]
    pub ancestors: Option<String>,
    #[serde(default)]
    pub select: Vec<CheckSpec>,
    #[serde(default)]
    pub insert: Vec<CheckSpec>,
    #[serde(default)]
    pub update: Vec<CheckSpec>,
    #[serde(default)]
    pub delete: Vec<CheckSpec>,
    /// Trusted SQL replacing the insert checks.
    #[serde(default)]
    pub insert_check: Option<String>,
}

/// A permission (`view`), or a check with options.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CheckSpec {
    Permission(String),
    Full(FullCheck),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FullCheck {
    pub permission: String,
    /// Another resource type (with `column` or `id`).
    #[serde(default)]
    pub on: Option<String>,
    /// The row's column holding the object id.
    #[serde(default)]
    pub column: Option<String>,
    /// One fixed object id.
    #[serde(default)]
    pub id: Option<String>,
    /// Trusted SQL over the row, AND-ed with the permission.
    #[serde(default)]
    pub when: Option<String>,
}

impl CheckSpec {
    pub fn full(&self) -> FullCheck {
        match self {
            CheckSpec::Permission(p) => FullCheck {
                permission: p.clone(),
                on: None,
                column: None,
                id: None,
                when: None,
            },
            CheckSpec::Full(f) => f.clone(),
        }
    }
}

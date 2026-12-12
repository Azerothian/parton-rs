//! The permission schema, as data: slices declare definitions, the model
//! renders SpiceDB's schema language and tells the materializer what each
//! permission is made of.
//!
//! Only what Postgres row-level security can enforce from materialized sets
//! is accepted: a permission is a **union** of relations, permissions of the
//! same type and arrows (`parent->view`); a relation's subjects are a type
//! (`user`), a wildcard (`user:*`) or a subject set (`role#member`). No
//! intersections, exclusions or caveats.
//!
//! ```
//! use parton_spicedb::model::{AuthzSchema, Definition};
//! let schema = AuthzSchema::new()
//!     .definition(Definition::new("user"))
//!     .definition(Definition::new("role").relation("member", &["user"]))
//!     .definition(
//!         Definition::new("item")
//!             .relation("parent", &["item"])
//!             .relation("viewer", &["user", "user:*", "role#member"])
//!             .permission("view", &["viewer", "parent->view"])
//!             .hierarchy("parent"),
//!     );
//! assert!(schema.to_zed().unwrap().contains("permission view = viewer + parent->view"));
//! ```

use std::collections::{BTreeSet, HashMap};

/// A relation's allowed subject.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum SubjectType {
    /// `user`
    Type(String),
    /// `user:*`
    Wildcard(String),
    /// `role#member`
    Set(String, String),
}

impl SubjectType {
    pub fn parse(s: &str) -> Result<Self, SchemaError> {
        if let Some(t) = s.strip_suffix(":*") {
            return Ok(SubjectType::Wildcard(ident(t)?));
        }
        if let Some((t, r)) = s.split_once('#') {
            return Ok(SubjectType::Set(ident(t)?, ident(r)?));
        }
        Ok(SubjectType::Type(ident(s)?))
    }

    fn zed(&self) -> String {
        match self {
            SubjectType::Type(t) => t.clone(),
            SubjectType::Wildcard(t) => format!("{t}:*"),
            SubjectType::Set(t, r) => format!("{t}#{r}"),
        }
    }

    /// The object type it names.
    pub fn type_name(&self) -> &str {
        match self {
            SubjectType::Type(t) | SubjectType::Wildcard(t) | SubjectType::Set(t, _) => t,
        }
    }
}

/// One term of a permission's union.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Term {
    /// A relation or another permission of the same type.
    Name(String),
    /// `relation->permission`
    Arrow(String, String),
}

impl Term {
    pub fn parse(s: &str) -> Result<Self, SchemaError> {
        match s.split_once("->") {
            Some((r, p)) => Ok(Term::Arrow(ident(r.trim())?, ident(p.trim())?)),
            None => Ok(Term::Name(ident(s.trim())?)),
        }
    }

    fn zed(&self) -> String {
        match self {
            Term::Name(n) => n.clone(),
            Term::Arrow(r, p) => format!("{r}->{p}"),
        }
    }
}

/// A problem in the declared schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaError(pub String);

impl std::fmt::Display for SchemaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for SchemaError {}

fn ident(s: &str) -> Result<String, SchemaError> {
    if parton_shared::is_spicedb_ident(s) {
        Ok(s.to_string())
    } else {
        Err(SchemaError(format!(
            "`{s}` is not a schema identifier (lower case, digits, `_`)"
        )))
    }
}

/// One object type.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Definition {
    pub name: String,
    pub relations: Vec<(String, Vec<String>)>,
    pub permissions: Vec<(String, Vec<String>)>,
    /// The relation that points at an object's parent (`parent`): arrows
    /// through it are checked in SQL over the row's ancestors, not
    /// materialized.
    pub hierarchy: Option<String>,
}

impl Definition {
    pub fn new(name: impl Into<String>) -> Self {
        Definition {
            name: name.into(),
            ..Default::default()
        }
    }

    /// `relation name: a | b#c | d:*`
    pub fn relation(mut self, name: &str, subjects: &[&str]) -> Self {
        self.relations.push((
            name.to_string(),
            subjects.iter().map(|s| s.to_string()).collect(),
        ));
        self
    }

    /// `permission name = a + b + c->d`
    pub fn permission(mut self, name: &str, terms: &[&str]) -> Self {
        self.permissions.push((
            name.to_string(),
            terms.iter().map(|s| s.to_string()).collect(),
        ));
        self
    }

    /// Mark `relation` as the parent link (see [`Definition::hierarchy`]).
    pub fn hierarchy(mut self, relation: &str) -> Self {
        self.hierarchy = Some(relation.to_string());
        self
    }
}

/// What a materialized permission is made of on one object.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Decomposition {
    /// Relations on the object whose subjects grant it directly.
    pub direct: BTreeSet<String>,
    /// `(relation, permission)`: each related object's `permission` set
    /// grants it.
    pub arrows: BTreeSet<(String, String)>,
    /// `(relation, permission)` through the hierarchy relation: checked over
    /// the ancestors in SQL.
    pub hierarchical: BTreeSet<(String, String)>,
}

/// A checked schema.
#[derive(Debug, Clone, Default)]
pub struct AuthzSchema {
    defs: Vec<Definition>,
    /// Lazily compiled & validated schema, shared across clones and invalidated
    /// whenever [`AuthzSchema::definition`] mutates `defs`.
    compiled: std::sync::Arc<std::sync::OnceLock<Result<HashMap<String, Compiled>, SchemaError>>>,
}

#[derive(Debug, Clone)]
struct Compiled {
    relations: HashMap<String, Vec<SubjectType>>,
    permissions: HashMap<String, Vec<Term>>,
    hierarchy: Option<String>,
}

impl AuthzSchema {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a definition. A second definition of the same name merges into
    /// the first (slices can add relations to a shared type); an identical
    /// relation or permission declared twice is kept once.
    pub fn definition(mut self, d: Definition) -> Self {
        match self.defs.iter_mut().find(|x| x.name == d.name) {
            Some(existing) => {
                // the same relation or permission from two slices is one;
                // a different one under the same name is a conflict that
                // `validate` reports
                for r in d.relations {
                    if !existing.relations.contains(&r) {
                        existing.relations.push(r);
                    }
                }
                for p in d.permissions {
                    if !existing.permissions.contains(&p) {
                        existing.permissions.push(p);
                    }
                }
                if d.hierarchy.is_some() {
                    existing.hierarchy = d.hierarchy;
                }
            }
            None => self.defs.push(d),
        }
        self.compiled = std::sync::Arc::new(std::sync::OnceLock::new());
        self
    }

    pub fn definitions(&self) -> &[Definition] {
        &self.defs
    }

    fn compiled(&self) -> Result<&HashMap<String, Compiled>, SchemaError> {
        self.compiled
            .get_or_init(|| self.compile())
            .as_ref()
            .map_err(Clone::clone)
    }

    fn compile(&self) -> Result<HashMap<String, Compiled>, SchemaError> {
        let mut out = HashMap::new();
        for d in &self.defs {
            ident(&d.name)?;
            let mut c = Compiled {
                relations: HashMap::new(),
                permissions: HashMap::new(),
                hierarchy: d.hierarchy.clone(),
            };
            for (r, subjects) in &d.relations {
                ident(r)?;
                let parsed = subjects
                    .iter()
                    .map(|s| SubjectType::parse(s))
                    .collect::<Result<Vec<_>, _>>()?;
                if c.relations.insert(r.clone(), parsed).is_some() {
                    return Err(SchemaError(format!("`{}#{r}` is declared twice", d.name)));
                }
            }
            for (p, terms) in &d.permissions {
                ident(p)?;
                if c.relations.contains_key(p) {
                    return Err(SchemaError(format!(
                        "`{}#{p}` is both a relation and a permission",
                        d.name
                    )));
                }
                let parsed = terms
                    .iter()
                    .map(|t| Term::parse(t))
                    .collect::<Result<Vec<_>, _>>()?;
                if c.permissions.insert(p.clone(), parsed).is_some() {
                    return Err(SchemaError(format!("`{}#{p}` is declared twice", d.name)));
                }
            }
            if let Some(h) = &c.hierarchy {
                if !c.relations.contains_key(h) {
                    return Err(SchemaError(format!(
                        "`{}`'s hierarchy relation `{h}` is not a relation",
                        d.name
                    )));
                }
            }
            out.insert(d.name.clone(), c);
        }
        // every name a term or subject refers to exists
        for (t, c) in &out {
            let has = |ty: &str, name: &str| {
                out.get(ty).is_some_and(|x| {
                    x.relations.contains_key(name) || x.permissions.contains_key(name)
                })
            };
            for (r, subjects) in &c.relations {
                for s in subjects {
                    if !out.contains_key(s.type_name()) {
                        return Err(SchemaError(format!(
                            "`{t}#{r}` allows `{}`, which is not defined",
                            s.zed()
                        )));
                    }
                    if let SubjectType::Set(ty, rel) = s {
                        if !has(ty, rel) {
                            return Err(SchemaError(format!(
                                "`{t}#{r}` allows `{ty}#{rel}`, which is not defined"
                            )));
                        }
                    }
                }
            }
            for (p, terms) in &c.permissions {
                for term in terms {
                    match term {
                        Term::Name(n) => {
                            if !has(t, n) {
                                return Err(SchemaError(format!(
                                    "`{t}#{p}` uses `{n}`, which `{t}` does not define"
                                )));
                            }
                        }
                        Term::Arrow(r, q) => {
                            let Some(subjects) = c.relations.get(r) else {
                                return Err(SchemaError(format!(
                                    "`{t}#{p}` walks `{r}`, which is not a relation of `{t}`"
                                )));
                            };
                            for s in subjects {
                                if !has(s.type_name(), q) {
                                    return Err(SchemaError(format!(
                                        "`{t}#{p}` walks `{r}->{q}`, but `{}` has no `{q}`",
                                        s.type_name()
                                    )));
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(out)
    }

    /// Check the schema (names, references).
    pub fn validate(&self) -> Result<(), SchemaError> {
        self.compiled().map(|_| ())
    }

    /// The schema in SpiceDB's schema language.
    pub fn to_zed(&self) -> Result<String, SchemaError> {
        self.compiled()?;
        let mut out = String::new();
        for d in &self.defs {
            if d.relations.is_empty() && d.permissions.is_empty() {
                out.push_str(&format!("definition {} {{}}\n\n", d.name));
                continue;
            }
            out.push_str(&format!("definition {} {{\n", d.name));
            for (r, subjects) in &d.relations {
                out.push_str(&format!("    relation {r}: {}\n", subjects.join(" | ")));
            }
            for (p, terms) in &d.permissions {
                let terms: Vec<String> = terms
                    .iter()
                    .map(|t| Term::parse(t).map(|t| t.zed()).unwrap_or_default())
                    .collect();
                out.push_str(&format!("    permission {p} = {}\n", terms.join(" + ")));
            }
            out.push_str("}\n\n");
        }
        Ok(out)
    }

    /// The subjects `ty#relation` allows (`None`: no such relation).
    pub fn relation_subjects(&self, ty: &str, relation: &str) -> Option<Vec<SubjectType>> {
        let d = self.defs.iter().find(|d| d.name == ty)?;
        let (_, subjects) = d.relations.iter().find(|(r, _)| r == relation)?;
        subjects
            .iter()
            .map(|s| SubjectType::parse(s).ok())
            .collect()
    }

    /// Every type name.
    pub fn types(&self) -> Vec<String> {
        self.defs.iter().map(|d| d.name.clone()).collect()
    }

    /// What `ty#permission` is made of (permissions of the same type are
    /// expanded). An unknown type or permission is an error.
    pub fn decompose(&self, ty: &str, permission: &str) -> Result<Decomposition, SchemaError> {
        let compiled = self.compiled()?;
        let c = compiled
            .get(ty)
            .ok_or_else(|| SchemaError(format!("unknown type `{ty}`")))?;
        if !c.permissions.contains_key(permission) && !c.relations.contains_key(permission) {
            return Err(SchemaError(format!("`{ty}` has no `{permission}`")));
        }
        let mut out = Decomposition::default();
        let mut seen: std::collections::HashSet<&str> = std::collections::HashSet::new();
        let mut stack: Vec<&str> = vec![permission];
        while let Some(name) = stack.pop() {
            if !seen.insert(name) {
                continue;
            }
            if c.relations.contains_key(name) {
                out.direct.insert(name.to_string());
                continue;
            }
            for term in c.permissions.get(name).into_iter().flatten() {
                match term {
                    Term::Name(n) => stack.push(n.as_str()),
                    Term::Arrow(r, q) => {
                        let pair = (r.clone(), q.clone());
                        if c.hierarchy.as_deref() == Some(r.as_str()) {
                            out.hierarchical.insert(pair);
                        } else {
                            out.arrows.insert(pair);
                        }
                    }
                }
            }
        }
        Ok(out)
    }

    /// Every `(type, relation)` whose relationships can change who is in
    /// `ty#name` (relations it reads directly, through subject sets and
    /// through arrows, transitively).
    pub fn depends_on(
        &self,
        ty: &str,
        name: &str,
    ) -> Result<BTreeSet<(String, String)>, SchemaError> {
        let compiled = self.compiled()?;
        let mut out = BTreeSet::new();
        let mut seen: std::collections::HashSet<(&str, &str)> = std::collections::HashSet::new();
        let mut stack: Vec<(&str, &str)> = vec![(ty, name)];
        while let Some((t, n)) = stack.pop() {
            if !seen.insert((t, n)) {
                continue;
            }
            let Some(c) = compiled.get(t) else { continue };
            if let Some(subjects) = c.relations.get(n) {
                out.insert((t.to_string(), n.to_string()));
                for s in subjects {
                    if let SubjectType::Set(st, sr) = s {
                        stack.push((st.as_str(), sr.as_str()));
                    }
                }
                continue;
            }
            for term in c.permissions.get(n).into_iter().flatten() {
                match term {
                    Term::Name(x) => stack.push((t, x.as_str())),
                    Term::Arrow(r, q) => {
                        out.insert((t.to_string(), r.clone()));
                        for s in c.relations.get(r).into_iter().flatten() {
                            stack.push((s.type_name(), q.as_str()));
                        }
                    }
                }
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema() -> AuthzSchema {
        AuthzSchema::new()
            .definition(Definition::new("user"))
            .definition(Definition::new("role").relation("member", &["user"]))
            .definition(
                Definition::new("site")
                    .relation("admin", &["user", "role#member"])
                    .relation("viewer", &["user", "user:*", "role#member"])
                    .permission("manage", &["admin"])
                    .permission("view", &["viewer", "manage"]),
            )
            .definition(
                Definition::new("item")
                    .relation("site", &["site"])
                    .relation("parent", &["item"])
                    .relation("viewer", &["user", "user:*", "role#member"])
                    .relation("editor", &["user", "role#member"])
                    .permission("edit", &["editor", "parent->edit", "site->manage"])
                    .permission("view", &["viewer", "edit", "parent->view", "site->view"])
                    .hierarchy("parent"),
            )
    }

    #[test]
    fn renders_zed() {
        let zed = schema().to_zed().unwrap();
        assert!(zed.contains("definition user {}"), "{zed}");
        assert!(
            zed.contains("relation viewer: user | user:* | role#member"),
            "{zed}"
        );
        assert!(zed.contains("permission view = viewer + edit + parent->view + site->view"));
    }

    #[test]
    fn decomposes_into_direct_arrows_and_hierarchy() {
        let d = schema().decompose("item", "view").unwrap();
        assert_eq!(d.direct, ["editor", "viewer"].map(String::from).into());
        assert_eq!(
            d.arrows,
            [("site", "manage"), ("site", "view")]
                .map(|(a, b)| (a.to_string(), b.to_string()))
                .into()
        );
        assert_eq!(
            d.hierarchical,
            [("parent", "edit"), ("parent", "view")]
                .map(|(a, b)| (a.to_string(), b.to_string()))
                .into()
        );
    }

    #[test]
    fn dependencies_follow_sets_and_arrows() {
        let deps = schema().depends_on("site", "view").unwrap();
        assert!(deps.contains(&("site".into(), "viewer".into())));
        assert!(deps.contains(&("site".into(), "admin".into())));
        assert!(deps.contains(&("role".into(), "member".into())));
        assert!(!deps.contains(&("item".into(), "viewer".into())));
    }

    #[test]
    fn identical_declarations_merge() {
        let s = AuthzSchema::new()
            .definition(Definition::new("user"))
            .definition(Definition::new("doc").relation("owner", &["user"]))
            .definition(Definition::new("doc").relation("owner", &["user"]));
        s.validate().unwrap();
        let conflict = s.definition(Definition::new("doc").relation("owner", &["doc"]));
        assert!(conflict.validate().is_err());
    }

    #[test]
    fn rejects_bad_schemas() {
        let unknown =
            AuthzSchema::new().definition(Definition::new("doc").relation("owner", &["user"]));
        assert!(unknown.validate().is_err());
        let bad_arrow = AuthzSchema::new()
            .definition(Definition::new("user"))
            .definition(
                Definition::new("doc")
                    .relation("owner", &["user"])
                    .permission("view", &["owner->view"]),
            );
        assert!(bad_arrow.validate().is_err());
        let not_ident = AuthzSchema::new().definition(Definition::new("Doc"));
        assert!(not_ident.validate().is_err());
    }
}

//! Builds the schema from the models, as gqlize's `createSchemaObjects` does:
//! the same type names, field and argument order, and descriptions.
//!
//! Each builder names the gqlize source it follows (gqlize `1da6332`).

use indexmap::IndexMap;

use crate::definition::{DataType, RelationshipKind};
use crate::ir::{EnumValue, Field, InputValue, SchemaIr, TypeDef, TypeRef};
use crate::model::{capitalize, Association, Model, Registry};

/// What resolves a field. The executor reads it; the printer ignores it.
#[derive(Debug, Clone, PartialEq)]
pub enum Resolve {
    /// `RootQuery.models`, `Mutation.models`: an object to hang fields off.
    Container,
    /// `RootQuery.node(id)`.
    Node,
    /// A model connection: the root list (`parent: None`) or a hasMany list.
    Connection {
        name: String,
        model: String,
        parent: Option<(String, String)>,
    },
    /// `pageInfo`, `total`, `edges` on a connection; `node`, `cursor` on an edge;
    /// the four `PageInfo` fields.
    ConnectionPart(&'static str),
    /// A primary or foreign key, as a global id of `type_name`.
    GlobalId { field: String, type_name: String },
    /// A plain column.
    Column { field: String },
    /// A `belongsTo` / `hasOne` relationship.
    Single { model: String, relationship: String },
    /// `MutationModels.<Model>`.
    MutationModel { model: String },
    /// `Node.id` (the interface field: never resolved itself).
    Interface,
}

pub type Schema = SchemaIr<Resolve>;
type F = Field<Resolve>;

/// Builder options (gqlize's `createSchema` options, the subset supported).
#[derive(Debug, Clone, Default)]
pub struct SchemaOptions {}

pub fn build(registry: &Registry, _options: &SchemaOptions) -> Schema {
    let mut b = Builder {
        registry,
        types: IndexMap::new(),
    };
    b.build()
}

struct Builder<'a> {
    registry: &'a Registry,
    types: IndexMap<String, TypeDef<Resolve>>,
}

fn field(name: &str, ty: TypeRef, resolve: Resolve) -> F {
    Field {
        name: name.into(),
        description: None,
        args: vec![],
        ty,
        deprecation: None,
        resolve,
    }
}

fn with_desc(mut f: F, d: impl Into<String>) -> F {
    f.description = Some(d.into());
    f
}

const CORE_VALUE_FUNCS: &[&str] = &[
    "eq",
    "ne",
    "gt",
    "gte",
    "lte",
    "lt",
    "not",
    "is",
    "like",
    "notLike",
    "iLike",
    "notILike",
    "startsWith",
    "endsWith",
    "substring",
];
const SQL_ARRAY_FUNCS: &[&str] = &["or", "and"];
const SQL_ARRAY_VALUES: &[&str] = &[
    "in",
    "notIn",
    "contains",
    "contained",
    "between",
    "notBetween",
    "overlap",
    "adjacent",
    "strictLeft",
    "strictRight",
    "noExtendRight",
    "noExtendLeft",
];

impl Builder<'_> {
    fn add(&mut self, t: TypeDef<Resolve>) -> String {
        let name = t.name().to_string();
        self.types.entry(name.clone()).or_insert(t);
        name
    }

    fn has(&self, name: &str) -> bool {
        self.types.contains_key(name)
    }

    fn model(&self, name: &str) -> &Model {
        self.registry.model(name).expect("model exists")
    }

    fn build(&mut self) -> Schema {
        // graphql/utils/create-node-interface.ts (graphql-relay nodeDefinitions)
        self.add(TypeDef::Interface {
            name: "Node".into(),
            description: Some("An object with an ID".into()),
            fields: vec![with_desc(
                field("id", TypeRef::named("ID").non_null(), Resolve::Interface),
                "The id of the object.",
            )],
        });

        let names: Vec<String> = self.registry.models.keys().cloned().collect();
        for name in &names {
            self.model_type(name);
        }

        // QueryModels: one root connection per model (graphql/index.ts createListObjects)
        let mut query_models = Vec::new();
        for name in &names {
            query_models.push(self.list_field(name, name, "", "", None));
        }
        let mut root = vec![Field {
            name: "node".into(),
            description: Some("Fetches an object given its ID".into()),
            args: vec![
                InputValue::new("id", TypeRef::named("ID").non_null()).desc("The ID of an object")
            ],
            ty: TypeRef::named("Node"),
            deprecation: None,
            resolve: Resolve::Node,
        }];
        if !query_models.is_empty() {
            self.add(TypeDef::Object {
                name: "QueryModels".into(),
                description: None,
                interfaces: vec![],
                fields: query_models,
            });
            root.push(field(
                "models",
                TypeRef::named("QueryModels"),
                Resolve::Container,
            ));
        }
        self.add(TypeDef::Object {
            name: "RootQuery".into(),
            description: None,
            interfaces: vec![],
            fields: root,
        });

        // mutation inputs, then MutationModels (graphql/index.ts)
        for name in &names {
            self.mutation_inputs(name);
        }
        let mut mutation_models = Vec::new();
        for name in &names {
            mutation_models.push(self.mutation_model(name));
        }
        let mut mutation = None;
        if !mutation_models.is_empty() {
            self.add(TypeDef::Object {
                name: "MutationModels".into(),
                description: None,
                interfaces: vec![],
                fields: mutation_models,
            });
            self.add(TypeDef::Object {
                name: "Mutation".into(),
                description: None,
                interfaces: vec![],
                fields: vec![field(
                    "models",
                    TypeRef::named("MutationModels"),
                    Resolve::Container,
                )],
            });
            mutation = Some("Mutation".to_string());
        }

        Schema {
            query: "RootQuery".into(),
            mutation,
            types: std::mem::take(&mut self.types),
        }
    }

    // ----- output types --------------------------------------------------------

    /// graphql/create-model-type.ts + create-basic-fields.ts + create-related-fields.ts
    fn model_type(&mut self, name: &str) {
        let model = self.model(name).clone();
        let def = &model.definition;
        let mut fields = Vec::new();
        for (key, f) in &model.fields {
            if def.ignore_fields.contains(key) {
                continue;
            }
            if f.primary_key || f.foreign_key {
                let type_name = f.foreign_target.clone().unwrap_or_else(|| name.to_string());
                let ty = TypeRef::named("ID");
                fields.push(with_desc(
                    field(
                        key,
                        if f.allow_null { ty } else { ty.non_null() },
                        Resolve::GlobalId {
                            field: key.clone(),
                            type_name,
                        },
                    ),
                    "The ID of an object",
                ));
            } else {
                let ty = TypeRef::named(self.map_type(&f.data_type, name, key));
                let mut fl = field(
                    key,
                    if f.allow_null { ty } else { ty.non_null() },
                    Resolve::Column { field: key.clone() },
                );
                fl.description = def
                    .comments
                    .fields
                    .get(key)
                    .cloned()
                    .or_else(|| f.description.clone());
                fields.push(fl);
            }
        }
        for (rel_name, assoc) in &model.associations {
            match assoc.kind {
                RelationshipKind::BelongsTo | RelationshipKind::HasOne => {
                    fields.push(Field {
                        name: rel_name.clone(),
                        description: def.comments.fields.get(rel_name).cloned(),
                        args: vec![InputValue::new("required", TypeRef::named("Boolean")).desc(
                            "When true, the relation is eager-loaded as an INNER JOIN so parents without a matching related row are excluded.",
                        )],
                        ty: TypeRef::named(&assoc.target),
                        deprecation: None,
                        resolve: Resolve::Single {
                            model: name.to_string(),
                            relationship: rel_name.clone(),
                        },
                    });
                }
                _ => {
                    let suffix = format!("{}{}", assoc.kind.as_str(), capitalize(rel_name));
                    let mut f = self.list_field(
                        rel_name,
                        &assoc.target,
                        "",
                        &suffix,
                        Some((name.to_string(), rel_name.clone())),
                    );
                    f.description = def.comments.fields.get(rel_name).cloned();
                    fields.push(f);
                }
            }
        }
        let interfaces = if fields.iter().any(|f| f.name == "id") {
            vec!["Node".to_string()]
        } else {
            vec![]
        };
        self.types.insert(
            name.to_string(),
            TypeDef::Object {
                name: name.to_string(),
                description: def.comment.clone(),
                interfaces,
                fields,
            },
        );
    }

    /// graphql/create-list-object.ts: a connection field named `field_name`
    /// over `target`, its type `<prefix><Target><Suffix>List`.
    fn list_field(
        &mut self,
        field_name: &str,
        target: &str,
        prefix: &str,
        suffix: &str,
        parent: Option<(String, String)>,
    ) -> F {
        let name = format!(
            "{}{}{}",
            capitalize(prefix),
            capitalize(target),
            capitalize(suffix)
        );
        let list_name = format!("{name}List");
        let edge_name = format!("{name}Edge");
        if !self.has("PageInfo") {
            self.add(TypeDef::Object {
                name: "PageInfo".into(),
                description: None,
                interfaces: vec![],
                fields: vec![
                    field(
                        "hasNextPage",
                        TypeRef::named("Boolean").non_null(),
                        Resolve::ConnectionPart("hasNextPage"),
                    ),
                    field(
                        "hasPreviousPage",
                        TypeRef::named("Boolean").non_null(),
                        Resolve::ConnectionPart("hasPreviousPage"),
                    ),
                    field(
                        "startCursor",
                        TypeRef::named("String"),
                        Resolve::ConnectionPart("startCursor"),
                    ),
                    field(
                        "endCursor",
                        TypeRef::named("String"),
                        Resolve::ConnectionPart("endCursor"),
                    ),
                ],
            });
        }
        if !self.has(&list_name) {
            self.add(TypeDef::Object {
                name: edge_name.clone(),
                description: Some(format!("{name} edge")),
                interfaces: vec![],
                fields: vec![
                    field(
                        "node",
                        TypeRef::named(target),
                        Resolve::ConnectionPart("node"),
                    ),
                    field(
                        "cursor",
                        TypeRef::named("String").non_null(),
                        Resolve::ConnectionPart("cursor"),
                    ),
                ],
            });
            self.add(TypeDef::Object {
                name: list_name.clone(),
                description: None,
                interfaces: vec![],
                fields: vec![
                    with_desc(
                        field(
                            "pageInfo",
                            TypeRef::named("PageInfo").non_null(),
                            Resolve::ConnectionPart("pageInfo"),
                        ),
                        "Pager object for cursor based operations",
                    ),
                    with_desc(
                        field(
                            "total",
                            TypeRef::named("Int"),
                            Resolve::ConnectionPart("total"),
                        ),
                        "Total amount of records available",
                    ),
                    with_desc(
                        field(
                            "edges",
                            TypeRef::named(&edge_name).non_null().list().non_null(),
                            Resolve::ConnectionPart("edges"),
                        ),
                        format!("List of edges for {name}"),
                    ),
                ],
            });
        }
        let mut args = vec![
            InputValue::new("after", TypeRef::named("String"))
                .desc("If provided it will return results after the provided cursor"),
            InputValue::new("first", TypeRef::named("Int")).desc(
                "If provided the results will be the first ${amount} of records from provided cursor, if a cursor is not provided the results will be the first ${amount} of records.",
            ),
            InputValue::new("before", TypeRef::named("String"))
                .desc("If provided it will return results before the provided cursor"),
            InputValue::new("last", TypeRef::named("Int")).desc(
                "If provided the results will be the first ${amount} of records from provided cursor, if a cursor is not provided  the results will be the last ${amount} of records.",
            ),
            InputValue::new("required", TypeRef::named("Boolean")).desc(
                "When true and this is a nested relationship, the relation is eager-loaded as an INNER JOIN so parents without a matching related row are excluded.",
            ),
        ];
        if let Some(order) = self.order_by_type(target) {
            args.push(
                InputValue::new("orderBy", TypeRef::named(order).list()).desc(
                    "If provided this will sort the results by the supplied column and direction",
                ),
            );
        }
        args.extend(self.default_list_args(target));
        Field {
            name: field_name.to_string(),
            description: None,
            args,
            ty: TypeRef::named(list_name),
            deprecation: None,
            resolve: Resolve::Connection {
                name,
                model: target.to_string(),
                parent,
            },
        }
    }

    // ----- filter / order / include (graphql-types adapter-args.ts, query.ts) ----

    /// graphql-types `getDefaultListArgs`: `where`, then `include`.
    fn default_list_args(&mut self, model: &str) -> Vec<InputValue> {
        let mut args = vec![InputValue::new(
            "where",
            TypeRef::named(self.filter_type(model)),
        )];
        if let Some(include) = self.include_type(model) {
            args.push(InputValue::new("include", TypeRef::named(include).list()));
        }
        args
    }

    /// `GQLTQuery<Model>Where` (sequelize adapter `queryConfigFor` + `createQueryType`).
    fn filter_type(&mut self, model: &str) -> String {
        let main = format!("GQLTQuery{model}Where");
        if self.has(&main) {
            return main;
        }
        // reserve the name first: the type refers to itself through and/or
        self.types.insert(
            main.clone(),
            TypeDef::Input {
                name: main.clone(),
                description: None,
                fields: vec![],
            },
        );
        let m = self.model(model).clone();
        let mut fields = Vec::new();
        let mut filterable: IndexMap<String, String> = IndexMap::new();
        for (key, f) in &m.fields {
            // `isFieldExposed`: ignored fields are neither filterable nor sortable
            if m.definition.ignore_fields.contains(key) {
                continue;
            }
            let ty = if f.primary_key || f.foreign_key {
                "ID".to_string()
            } else {
                self.map_type(&f.data_type, &format!("GQLTWhere{model}"), key)
            };
            filterable.insert(key.clone(), ty);
        }
        for (key, ty) in &filterable {
            let inner_name = format!("{main}{key}");
            if !self.has(&inner_name) {
                let mut inner = Vec::new();
                for op in CORE_VALUE_FUNCS {
                    inner.push(InputValue::new(*op, TypeRef::named(ty)));
                }
                for op in SQL_ARRAY_VALUES {
                    inner.push(InputValue::new(*op, TypeRef::named(ty).list()));
                }
                self.add(TypeDef::Input {
                    name: inner_name.clone(),
                    description: None,
                    fields: inner,
                });
            }
            fields.push(InputValue::new(key.clone(), TypeRef::named(inner_name)));
        }
        for op in SQL_ARRAY_FUNCS {
            fields.push(InputValue::new(*op, TypeRef::named(&main).list()));
        }
        self.types.insert(
            main.clone(),
            TypeDef::Input {
                name: main.clone(),
                description: None,
                fields,
            },
        );
        main
    }

    /// `<Model>OrderBy` (graphql-types `getOrderByGraphQLType`).
    fn order_by_type(&mut self, model: &str) -> Option<String> {
        let name = format!("{model}OrderBy");
        if !self.has(&name) {
            let m = self.model(model);
            let mut values = Vec::new();
            for key in m.fields.keys() {
                if m.definition.ignore_fields.contains(key) {
                    continue;
                }
                for dir in ["ASC", "DESC"] {
                    values.push(EnumValue {
                        name: format!("{key}{dir}"),
                        description: None,
                        deprecation: None,
                    });
                }
            }
            if values.is_empty() {
                return None;
            }
            self.add(TypeDef::Enum {
                name: name.clone(),
                description: None,
                values,
            });
        }
        Some(name)
    }

    /// `GQLT<Model>IncludeObject` (graphql-types `getIncludeGraphQLType`), or
    /// `None` when the model declares no relationship.
    fn include_type(&mut self, model: &str) -> Option<String> {
        let name = format!("GQLT{model}IncludeObject");
        if self.has(&name) {
            return Some(name);
        }
        let m = self.model(model).clone();
        let rels = &m.definition.relationships;
        if rels.is_empty() {
            return None;
        }
        // reserve: include types recurse through their targets
        self.types.insert(
            name.clone(),
            TypeDef::Input {
                name: name.clone(),
                description: None,
                fields: vec![],
            },
        );
        let mut fields = Vec::new();
        for rel in rels {
            let rel_type = format!("GQLT{model}Include{}Object", rel.name);
            if !self.has(&rel_type) {
                self.types.insert(
                    rel_type.clone(),
                    TypeDef::Input {
                        name: rel_type.clone(),
                        description: None,
                        fields: vec![],
                    },
                );
                let mut inner = vec![
                    InputValue::new("required", TypeRef::named("Boolean")),
                    InputValue::new("separate", TypeRef::named("Boolean")),
                    InputValue::new("where", TypeRef::named(self.filter_type(&rel.model))),
                ];
                if let Some(order) = self.order_by_type(&rel.model) {
                    inner.push(InputValue::new("orderBy", TypeRef::named(order).list()));
                }
                if let Some(nested) = self.include_type(&rel.model) {
                    inner.push(InputValue::new("include", TypeRef::named(nested).list()));
                }
                self.types.insert(
                    rel_type.clone(),
                    TypeDef::Input {
                        name: rel_type.clone(),
                        description: None,
                        fields: inner,
                    },
                );
            }
            fields.push(InputValue::new(rel.name.clone(), TypeRef::named(rel_type)));
        }
        self.types.insert(
            name.clone(),
            TypeDef::Input {
                name: name.clone(),
                description: None,
                fields,
            },
        );
        Some(name)
    }

    // ----- mutations (create-mutation-input.ts, create-mutation-model.ts) -------

    fn mutation_inputs(&mut self, model: &str) {
        // `<Model>RequiredInput` / `<Model>OptionalInput`; the relationship
        // inputs they refer to are built with them
        for optional in [false, true] {
            let name = format!(
                "{model}{}",
                if optional {
                    "OptionalInput"
                } else {
                    "RequiredInput"
                }
            );
            if self.has(&name) {
                continue;
            }
            self.types.insert(
                name.clone(),
                TypeDef::Input {
                    name: name.clone(),
                    description: Some(String::new()),
                    fields: vec![],
                },
            );
        }
        for optional in [false, true] {
            let name = format!(
                "{model}{}",
                if optional {
                    "OptionalInput"
                } else {
                    "RequiredInput"
                }
            );
            let fields = self.input_fields(model, optional);
            self.types.insert(
                name.clone(),
                TypeDef::Input {
                    name,
                    description: Some(String::new()),
                    fields,
                },
            );
        }
        let filter = self.filter_type(model);
        for (suffix, where_d, limit_d, input_d) in [
            (
                "UpdateInput",
                "If provided this will restrict to changes to only the elements that match",
                "If provided this will restrict the changes to only the first amount of ${limit}",
                "This is the input for the data",
            ),
            (
                "SelectInput",
                "Filter used to find the existing elements to run relationship mutations on",
                "If provided this will restrict the selection to only the first amount of ${limit}",
                "Relationship mutations to run on the selected elements. Scalar fields are ignored — the selected elements are not modified",
            ),
        ] {
            self.add(TypeDef::Input {
                name: format!("{model}{suffix}"),
                description: Some(String::new()),
                fields: vec![
                    InputValue::new("where", TypeRef::named(&filter)).desc(where_d),
                    InputValue::new("limit", TypeRef::named("Int")).desc(limit_d),
                    InputValue::new("input", TypeRef::named(format!("{model}OptionalInput"))).desc(input_d),
                ],
            });
        }
    }

    /// `generateInputFields`: writable columns, then relationship inputs.
    fn input_fields(&mut self, model: &str, optional: bool) -> Vec<InputValue> {
        let m = self.model(model).clone();
        let mut fields = Vec::new();
        for (key, f) in &m.fields {
            if m.definition.ignore_fields.contains(key) {
                continue;
            }
            let structurally_writable =
                f.writable == Some(true) || !(f.primary_key || f.foreign_key);
            if !structurally_writable {
                continue;
            }
            let comment = m
                .definition
                .comments
                .fields
                .get(key)
                .cloned()
                .or_else(|| f.description.clone());
            if f.primary_key || f.foreign_key {
                fields
                    .push(InputValue::new(key.clone(), TypeRef::named("ID")).desc(
                        comment.unwrap_or_else(|| format!("This a primary key for {model}")),
                    ));
                continue;
            }
            let suffix = if optional { "Optional" } else { "Required" };
            let ty =
                TypeRef::named(self.map_type(&f.data_type, model, &format!("{key}{suffix}Input")));
            let required = !(f.allow_null || f.auto_populated || optional);
            fields.push(
                InputValue::new(key.clone(), if required { ty.non_null() } else { ty })
                    .maybe_desc(comment),
            );
        }
        for (rel_name, assoc) in &m.associations {
            if let Some(f) = self.relationship_input(model, rel_name, assoc) {
                fields.push(f);
            }
        }
        fields
    }

    /// The input object a relationship field takes in a create/update input.
    fn relationship_input(
        &mut self,
        model: &str,
        rel_name: &str,
        assoc: &Association,
    ) -> Option<InputValue> {
        let target = &assoc.target;
        let filter = self.filter_type(target);
        let create_input = format!("{target}RequiredInput");
        let optional_input = format!("{target}OptionalInput");
        let update_name = format!("{model}{}Update", capitalize(rel_name));
        let select_name = format!("{model}{}Select", capitalize(rel_name));
        self.add(TypeDef::Input {
            name: update_name.clone(),
            description: Some(String::new()),
            fields: vec![
                InputValue::new("where", TypeRef::named(&filter)).desc("This will apply a filter to your mutation"),
                InputValue::new("input", TypeRef::named(&optional_input))
                    .desc("This will update the items that you targeted with the filter in the where element"),
            ],
        });
        self.add(TypeDef::Input {
            name: select_name.clone(),
            description: Some(String::new()),
            fields: vec![
                InputValue::new("where", TypeRef::named(&filter))
                    .desc("Filter used to find the existing related elements to run relationship mutations on"),
                InputValue::new("input", TypeRef::named(&optional_input)).desc(
                    "Relationship mutations to run on the selected elements. Scalar fields are ignored — the selected elements are not modified",
                ),
            ],
        });
        let collection = assoc.kind.is_collection();
        let list = |t: &str| TypeRef::named(t).list();
        let one = |t: &str| TypeRef::named(t);
        let mut verbs = Vec::new();
        let verb = |name: &str, ty: TypeRef, d: String| InputValue::new(name, ty).desc(d);
        if collection {
            verbs.push(verb(
                "create",
                list(&create_input),
                format!(
                    "This will create a new element with a relationship to the current {model}"
                ),
            ));
            verbs.push(verb("update", list(&update_name), format!("This will update any matching elements that have a relationship to the current {model}")));
            verbs.push(verb("add", list(&filter), format!("This will add any matching elements with a relationship to the current {model}")));
            verbs.push(verb("set", list(&filter), format!("This will replace the entire {rel_name} set with the matching existing elements")));
            verbs.push(verb("remove", list(&filter), format!("This will remove the relationship from any matching elements from the current {model}")));
            verbs.push(verb("delete", list(&filter), format!("This will delete any matching elements that have a relationship with the current {model}")));
            verbs.push(verb("restore", list(&filter), format!("This will restore any soft-deleted matching elements related to the current {model}")));
            verbs.push(verb("select", list(&select_name), "This will find matching related elements and run relationship mutations on them without modifying the elements themselves".to_string()));
        } else {
            verbs.push(verb(
                "create",
                one(&create_input),
                format!(
                    "This will create a new element with a relationship to the current {model}"
                ),
            ));
            verbs.push(verb("update", one(&update_name), format!("This will update any matching elements that have a relationship to the current {model}")));
            verbs.push(verb(
                "set",
                one(&filter),
                format!(
                    "This will associate an existing matching element with the current {model}"
                ),
            ));
            verbs.push(verb(
                "remove",
                one("Boolean"),
                format!(
                    "When true, this will disassociate the current {rel_name} from the {model}"
                ),
            ));
            verbs.push(verb("delete", one(&filter), format!("This will delete any matching elements that have a relationship with the current {model}")));
            verbs.push(verb(
                "restore",
                one(&filter),
                format!(
                    "This will restore the soft-deleted {rel_name} related to the current {model}"
                ),
            ));
            verbs.push(verb("select", one(&select_name), format!("This will find the matching related {rel_name} and run relationship mutations on it without modifying the element itself")));
        }
        let object = format!(
            "{model}{}{}",
            capitalize(rel_name),
            capitalize(assoc.kind.as_str())
        );
        let input_name = format!("{object}Input");
        self.add(TypeDef::Input {
            name: input_name.clone(),
            description: Some(String::new()),
            fields: verbs,
        });
        Some(
            InputValue::new(rel_name, TypeRef::named(input_name))
                .desc(format!("This is the mutation object for {object}")),
        )
    }

    fn mutation_model(&mut self, model: &str) -> F {
        let filter = self.filter_type(model);
        Field {
            name: model.to_string(),
            description: None,
            args: vec![
                InputValue::new("create", TypeRef::named(format!("{model}RequiredInput")).list())
                    .desc(format!("This will create a new element for {model}")),
                InputValue::new("update", TypeRef::named(format!("{model}UpdateInput")).list())
                    .desc(format!("This will update a new element for {model}")),
                InputValue::new("select", TypeRef::named(format!("{model}SelectInput")).list()).desc(format!(
                    "This will find elements for {model} and run relationship mutations on them without modifying the elements themselves"
                )),
                InputValue::new("delete", TypeRef::named(filter).list())
                    .desc(format!("This will delete a new element for {model}")),
            ],
            ty: TypeRef::named(model).list(),
            deprecation: None,
            resolve: Resolve::MutationModel { model: model.to_string() },
        }
    }

    // ----- the data type mapper (sequelize adapter type-mapper.ts) --------------

    /// The GraphQL type of a column, as the Sequelize adapter maps it.
    /// `model` and `field` name a generated enum: `<Model><Field>Enum`.
    fn map_type(&mut self, t: &DataType, model: &str, field: &str) -> String {
        match t.name.as_str() {
            "BOOLEAN" => "Boolean".into(),
            "FLOAT" | "REAL" | "DOUBLE" => "Float".into(),
            "DATE" | "NOW" => self.scalar(
                "GQLTDate",
                "A special custom Scalar type for Dates that converts to a ISO formatted string ",
            ),
            "CHAR" | "STRING" | "TEXT" | "CITEXT" | "UUID" | "UUIDV4" | "UUIDV1" | "DATEONLY" | "TIME"
            | "BIGINT" | "DECIMAL" | "MACADDR" | "CIDR" | "INET" => "String".into(),
            "INTEGER" | "TINYINT" | "SMALLINT" | "MEDIUMINT" => "Int".into(),
            "JSON" | "JSONB" | "GEOMETRY" => {
                self.scalar("GQLTJson", "The `JSON` scalar type represents raw JSON as values.")
            }
            "BLOB" => self.scalar(
                "GQLTUpload",
                "The `Upload` scalar type represents a file upload promise that resolves an object containing `stream`, `filename`, `mimetype` and `encoding`.",
            ),
            "ENUM" => {
                let name = format!("{}{}Enum", capitalize(model), capitalize(field));
                let values = t
                    .args
                    .iter()
                    .filter_map(|v| v.as_str())
                    .map(|v| EnumValue {
                        name: sanitize_enum_value(v),
                        description: None,
                        deprecation: None,
                    })
                    .collect();
                self.add(TypeDef::Enum {
                    name,
                    description: None,
                    values,
                })
            }
            other => {
                tracing::warn!(data_type = other, "gqlize: unknown data type; mapping it to String");
                "String".into()
            }
        }
    }

    fn scalar(&mut self, name: &str, description: &str) -> String {
        self.add(TypeDef::Scalar {
            name: name.into(),
            description: Some(description.into()),
        })
    }
}

/// graphql-types `sanitizeEnumValue`.
fn sanitize_enum_value(value: &str) -> String {
    let replaced: String = value
        .trim()
        .chars()
        .map(|c| match c {
            '¼' => "frac14".to_string(),
            '½' => "frac12".to_string(),
            '¾' => "frac34".to_string(),
            c if c == '_' || c.is_ascii_alphanumeric() => c.to_string(),
            _ => " ".to_string(),
        })
        .collect();
    let mut out = String::new();
    for (i, part) in replaced.split(' ').enumerate() {
        if i == 0 {
            out.push_str(part);
        } else {
            out.push_str(&capitalize(part));
        }
    }
    if out.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        out.insert(0, '_');
    }
    out
}

//! Parsing and the checks that need no services.

use parton_authz::AuthzFile;
use parton_spicedb::{AuthzSchema, Command, Ids};

fn problems(yaml: &str) -> Vec<String> {
    match AuthzFile::from_yaml(yaml) {
        Ok(_) => Vec::new(),
        Err(e) => e.0.iter().map(|p| p.to_string()).collect(),
    }
}

#[test]
fn the_parton_server_file_parses() {
    let f =
        AuthzFile::from_yaml(include_str!("../../../examples/parton-server/authz.yaml")).unwrap();
    assert_eq!(f.spec().roles.len(), 2);
    assert!(f
        .materialized()
        .contains(&("model".to_string(), "query".to_string())));
}

#[test]
fn problems_name_their_place_in_the_file() {
    let p = problems(
        r#"
roles:
  client:
    models: { Location: [query, read] }
    fields: { email: [hide], User.name: [hidden] }
    items: [{ path: "/a/*", grant: [] }]
    functions: [notes.archive, Notes.x, nodot, "*"]
site_roles:
  - { site: main, role: clinet }
  - { site: main, role: client, default: true }
  - { site: main, role: client }
relationships:
  - "not a relationship"
copies:
  - { table: user_clients, resource: client, column: client_id, relation: member, subject: user }
policies:
  locations:
    resource: client
    foreign_key: client_id
    select: [{ permission: view, when: "state <> 'Hidden'; drop table x" }]
"#,
    );
    let want = [
        "roles.client.models.Location: unknown model grant `read` (use query, mutate)",
        "roles.client.fields.email: a field is `Model.field`",
        "roles.client.fields.User.name: unknown field rule `hidden` (use hide, readonly)",
        "roles.client.items[0].path: `/a/*` is not a subtree",
        "roles.client.items[0].grant: no relation to grant",
        "roles.client.functions.Notes.x: a function is `<service>.<verb>` (or `*`)",
        "roles.client.functions.nodot: a function is `<service>.<verb>` (or `*`)",
        "site_roles[0].role: unknown role `clinet`",
        "site_roles[2]: `main/client` is listed twice",
        "relationships[0]: `not a relationship` is not",
        "copies[0]: give one of `subject_column` and `subject_id`",
        "policies.locations.select[0]: condition",
    ];
    for w in want {
        assert!(
            p.iter().any(|x| x.starts_with(w)),
            "missing `{w}` in {p:#?}"
        );
    }
}

#[test]
fn no_role_is_granted_mutate_on_a_system_model() {
    let p = problems(
        r#"
roles:
  admin:
    models: { "*": [query, mutate], Role: [query, mutate], Site: [mutate], SiteRole: [query, mutate], User: [mutate] }
"#,
    );
    for m in ["Role", "Site", "SiteRole"] {
        let want = format!("roles.admin.models.{m}: `{m}` is the deployment's configuration");
        assert!(
            p.iter().any(|x| x.starts_with(&want)),
            "missing `{want}` in {p:#?}"
        );
    }
    assert_eq!(p.len(), 3, "only the system models: {p:#?}");
    assert!(
        problems("roles:\n  admin:\n    models: { Role: [query], \"*\": [query, mutate] }\n")
            .is_empty()
    );
}

#[test]
fn unknown_keys_and_bad_yaml_are_refused() {
    let p = problems("roles:\n  admin:\n    modles: {}\n");
    assert!(p[0].contains("unknown field `modles`"), "{p:?}");
    let p = problems("roles: [");
    assert!(p[0].starts_with("not a valid file"), "{p:?}");
}

#[test]
fn copies_and_relationships_may_not_overlap() {
    let p = problems(
        r#"
relationships:
  - client:1#member@user:2
copies:
  - { table: user_clients, resource: client, column: client_id, relation: member, subject: user, subject_column: user_id }
  - { table: other, resource: client, column: client_id, relation: member, subject: user, subject_column: user_id }
"#,
    );
    assert!(
        p.iter().any(|x| x
            .starts_with("relationships[0]: `client:1#member@user:2` is in `client#member@user`")),
        "{p:#?}"
    );
    assert!(
        p.iter()
            .any(|x| x == "copies[1]: another copy already owns `client#member@user`"),
        "{p:#?}"
    );
}

#[test]
fn definitions_policies_and_materialization() {
    let f = AuthzFile::from_yaml(
        r#"
definitions:
  client:
    relations: { member: [user] }
    permissions: { view_published: [member] }
policies:
  locations:
    resource: client
    foreign_key: client_id
    select: [view, { permission: view_published, when: "state <> 'Hidden'" }]
    insert: [view]
  documents:
    resource: location
    foreign_key: location_id
    select: [{ permission: staff, on: platform, id: main }]
materialize:
  client: [edit]
"#,
    )
    .unwrap();
    let schema = f.schema(AuthzSchema::new());
    assert!(schema.definitions().iter().any(|d| d.name == "client"));
    let m = f.materialized();
    for want in [
        ("client", "view"),
        ("client", "view_published"),
        ("client", "edit"),
        ("platform", "staff"),
        ("model", "mutate"),
    ] {
        assert!(
            m.contains(&(want.0.to_string(), want.1.to_string())),
            "{want:?} not in {m:?}"
        );
    }
    let p = f.policies(parton_spicedb::RlsPolicies::new("parton_app"));
    let loc = p.tables.iter().find(|t| t.table == "locations").unwrap();
    assert!(loc.foreign_key);
    assert_eq!(loc.rules.len(), 3);
    assert_eq!(loc.rules[1].0, Command::Select);
    assert_eq!(
        loc.rules[1].1.condition.as_deref(),
        Some("state <> 'Hidden'")
    );
    let doc = p.tables.iter().find(|t| t.table == "documents").unwrap();
    assert_eq!(doc.rules[0].1.ids, Ids::Literal("main".into()));
    let sql = p.sql().unwrap();
    assert!(sql.contains("(parton_can('client', ARRAY[\"locations\".\"client_id\"::text], 'view_published') AND (state <> 'Hidden'))"), "{sql}");
}

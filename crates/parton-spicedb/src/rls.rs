//! Postgres row-level security over the materialized tables.
//!
//! [`RlsPolicies::sql`] produces idempotent DDL:
//!
//! - the role requests run as (`SET LOCAL ROLE`, through ormize's
//!   `RlsConfig`): no login, no `BYPASSRLS`, granted to the connecting role;
//! - `parton_can(type, ids, permission)`: whether the caller
//!   (`current_setting('app.user_id')`, or nobody) is in a set that holds
//!   `permission` on any of `ids`. `SECURITY DEFINER`, so the request role
//!   never reads `authz_*` itself;
//! - for each mapped table, `ENABLE` and `FORCE ROW LEVEL SECURITY` and a
//!   policy per command, the OR of the command's [`Check`]s. A check names a
//!   permission, the objects it is tested on (the row's own, a foreign key
//!   column's, or one fixed object) and optionally a trusted SQL condition
//!   on the row. A hierarchy table passes the row's ancestors with its id,
//!   so a grant on a folder covers everything under it, and a new row is
//!   checked against its ancestors (`INSERT ... WITH CHECK`);
//! - `parton_role_can(type, id, permission)`: whether the caller's role on
//!   the site (`current_setting('app.role_id')`) holds `permission` on the
//!   object, i.e. whether `role:<id>#member` is a set with that grant;
//! - model tables ([`RlsPolicies::model`]): tables with no row-level
//!   authorization of their own (parton's core tables, an app's plain
//!   models) are gated by the model-level grants SpiceDB's permission plugin
//!   reads (`model:<Name>#query` / `#mutate` for `role:<id>#member`): rows
//!   are readable with `query` and writable with `mutate`, so RLS enforces
//!   the same rule the schema shows;
//! - locked tables: RLS forced and no policy, so the request role sees and
//!   writes nothing (fail closed).
//!
//! The system override does not `SET ROLE`: it runs as the connecting role,
//! which must own the tables with `BYPASSRLS` (or be a superuser).

/// A command a policy covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Command {
    Select,
    Insert,
    Update,
    Delete,
}

impl Command {
    /// Every command, in policy order.
    pub const ALL: [Command; 4] = [
        Command::Select,
        Command::Insert,
        Command::Update,
        Command::Delete,
    ];

    fn sql(self) -> &'static str {
        match self {
            Command::Select => "SELECT",
            Command::Insert => "INSERT",
            Command::Update => "UPDATE",
            Command::Delete => "DELETE",
        }
    }
}

/// Which object ids a [`Check`] tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ids {
    /// The table's own key ([`TablePolicy::id_column`]), with the
    /// ancestors when the table has a hierarchy.
    Row,
    /// The value of this column of the row (a foreign key to an object of
    /// the check's type).
    Column(String),
    /// One fixed object id (`platform:main`).
    Literal(String),
}

/// One way to pass a command's policy: the caller holds `permission` on
/// the objects `ids` names (of `resource_type`, default the table's), and,
/// if given, the row satisfies `condition`.
///
/// The checks of a command are OR-ed. A condition attached to one
/// permission lets the relation that granted access decide what is seen:
/// with `view = platform->staff` and `view_published = member + view`, the
/// checks `view` and `view_published when state <> 'Hidden'` show staff
/// every row and members only the rows that are not hidden.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Check {
    /// `None`: the table's resource type.
    pub resource_type: Option<String>,
    pub ids: Ids,
    pub permission: String,
    /// A SQL boolean over the row's columns, AND-ed with the permission.
    /// **Trusted SQL**: it comes from the application's code or its
    /// authorization file, never from request input.
    pub condition: Option<String>,
}

impl Check {
    /// `permission` on the row's own object(s).
    pub fn new(permission: &str) -> Self {
        Check {
            resource_type: None,
            ids: Ids::Row,
            permission: permission.into(),
            condition: None,
        }
    }

    /// Check objects of another type (with [`Check::column`] or
    /// [`Check::literal`]).
    pub fn on(mut self, resource_type: &str) -> Self {
        self.resource_type = Some(resource_type.into());
        self
    }

    /// The object id is the row's `column` (a foreign key).
    pub fn column(mut self, column: &str) -> Self {
        self.ids = Ids::Column(column.into());
        self
    }

    /// The object id is `id` (one fixed object).
    pub fn literal(mut self, id: &str) -> Self {
        self.ids = Ids::Literal(id.into());
        self
    }

    /// Only rows where `sql` holds (trusted SQL, see [`Check::condition`]).
    pub fn when(mut self, sql: &str) -> Self {
        self.condition = Some(sql.into());
        self
    }
}

/// One table's policies.
#[derive(Debug, Clone)]
pub struct TablePolicy {
    pub table: String,
    pub resource_type: String,
    pub id_column: String,
    /// An array column of the row's ancestors' ids (root first), for a
    /// hierarchy.
    pub ancestors_column: Option<String>,
    /// The id column is a foreign key to another resource's object
    /// ([`TablePolicy::foreign_key`]): it is set before the row exists, so
    /// an `INSERT` is checked against it.
    pub foreign_key: bool,
    /// Per command, the checks that pass it (OR-ed). A command with no
    /// check has no policy: the request role cannot run it.
    pub rules: Vec<(Command, Check)>,
    /// A SQL boolean for `INSERT ... WITH CHECK` that replaces the insert
    /// checks (without it, a table with neither a hierarchy nor a foreign
    /// key checks `false` for its own ids: inserts only through the system).
    pub insert_check: Option<String>,
}

impl TablePolicy {
    /// `table` holds objects of `resource_type`, keyed by `id`.
    pub fn new(table: &str, resource_type: &str) -> Self {
        TablePolicy {
            table: table.into(),
            resource_type: resource_type.into(),
            id_column: "id".into(),
            ancestors_column: None,
            foreign_key: false,
            rules: Vec::new(),
            insert_check: None,
        }
    }

    pub fn id_column(mut self, c: &str) -> Self {
        self.id_column = c.into();
        self
    }

    /// The rows belong to the `resource_type` object their column `c`
    /// names (`locations.client_id` → `client`): reads, updates and deletes
    /// check it, and so do inserts (the new row's value).
    pub fn foreign_key(mut self, c: &str) -> Self {
        self.id_column = c.into();
        self.foreign_key = true;
        self
    }

    pub fn ancestors(mut self, c: &str) -> Self {
        self.ancestors_column = Some(c.into());
        self
    }

    /// `command` needs `permission`.
    pub fn rule(self, command: Command, permission: &str) -> Self {
        self.check(command, Check::new(permission))
    }

    /// `command` passes with `permission` on rows where `condition` holds
    /// (trusted SQL, see [`Check::condition`]).
    pub fn rule_when(self, command: Command, permission: &str, condition: &str) -> Self {
        self.check(command, Check::new(permission).when(condition))
    }

    /// `command` passes with `check` (OR-ed with the command's other
    /// checks).
    pub fn check(mut self, command: Command, check: Check) -> Self {
        self.rules.push((command, check));
        self
    }

    /// See [`TablePolicy::insert_check`]. Trusted SQL: never built from
    /// input.
    pub fn insert_check(mut self, sql: &str) -> Self {
        self.insert_check = Some(sql.into());
        self
    }

    /// Every `(resource type, permission)` the policies check: what the
    /// materializer must materialize for them.
    pub fn checked(&self) -> Vec<(String, String)> {
        self.rules
            .iter()
            .map(|(_, c)| {
                (
                    c.resource_type
                        .clone()
                        .unwrap_or_else(|| self.resource_type.clone()),
                    c.permission.clone(),
                )
            })
            .collect()
    }
}

/// A bad identifier in the mapping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RlsError(pub String);

impl std::fmt::Display for RlsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for RlsError {}

fn ident(s: &str) -> Result<&str, RlsError> {
    let ok = !s.is_empty()
        && s.len() <= 63
        && s.chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        && !s.starts_with(|c: char| c.is_ascii_digit());
    if ok {
        Ok(s)
    } else {
        Err(RlsError(format!("`{s}` is not a plain identifier")))
    }
}

/// A model name in a policy (a SQL string literal): `[A-Za-z_][A-Za-z0-9_]*`.
fn model_name(s: &str) -> Result<&str, RlsError> {
    let ok = !s.is_empty()
        && s.len() <= 63
        && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !s.starts_with(|c: char| c.is_ascii_digit());
    if ok {
        Ok(s)
    } else {
        Err(RlsError(format!("`{s}` is not a plain model name")))
    }
}

/// A fixed object id in a policy (a SQL string literal): SpiceDB's object
/// id characters, `[A-Za-z0-9/_|=+-]`.
pub fn object_id(s: &str) -> Result<&str, RlsError> {
    let ok = !s.is_empty()
        && s.len() <= 128
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '/' | '_' | '|' | '=' | '+' | '-'));
    if ok {
        Ok(s)
    } else {
        Err(RlsError(format!("`{s}` is not an object id")))
    }
}

/// A trusted SQL condition: not empty, one expression (no `;`), balanced
/// parentheses outside string literals. A guard against slips, not a
/// sanitizer: conditions never come from input.
pub fn condition(s: &str) -> Result<&str, RlsError> {
    let bad = |why: &str| Err(RlsError(format!("condition `{s}`: {why}")));
    if s.trim().is_empty() {
        return bad("empty");
    }
    let (mut depth, mut quoted) = (0i32, false);
    for c in s.chars() {
        match c {
            '\'' => quoted = !quoted,
            ';' if !quoted => return bad("`;` is not allowed"),
            '(' if !quoted => depth += 1,
            ')' if !quoted => {
                depth -= 1;
                if depth < 0 {
                    return bad("unbalanced parentheses");
                }
            }
            _ => {}
        }
    }
    if quoted {
        return bad("unterminated string");
    }
    if depth != 0 {
        return bad("unbalanced parentheses");
    }
    if s.contains("--") || s.contains("/*") {
        return bad("comments are not allowed");
    }
    Ok(s)
}

/// The model-level permissions [`RlsPolicies::model`] policies check
/// (materialize them: `MaterializerSlice::materialize("model", &MODEL_PERMISSIONS)`).
pub const MODEL_PERMISSIONS: [&str; 2] = ["query", "mutate"];

/// The policies for an app. See the [module docs](self).
#[derive(Debug, Clone)]
pub struct RlsPolicies {
    pub app_role: String,
    pub tables: Vec<TablePolicy>,
    /// `(table, model)`: rows gated by the model-level grants.
    pub models: Vec<(String, String)>,
    pub locked: Vec<String>,
}

fn policy_name(table: &str, cmd: Command) -> String {
    format!("{table}_parton_{}", cmd.sql().to_ascii_lowercase())
}

/// Drop every command's policy, so a command no longer listed loses its
/// policy (and the request role the command).
fn drop_policies(out: &mut String, table: &str) {
    for cmd in Command::ALL {
        let name = policy_name(table, cmd);
        out.push_str(&format!(
            "DROP POLICY IF EXISTS \"{name}\" ON \"{table}\";\n"
        ));
    }
}

impl RlsPolicies {
    /// Requests run as `app_role` (default in parton: `parton_app`).
    pub fn new(app_role: &str) -> Self {
        RlsPolicies {
            app_role: app_role.into(),
            tables: Vec::new(),
            models: Vec::new(),
            locked: Vec::new(),
        }
    }

    /// `table` holds the rows of gqlize model `model` and has no row-level
    /// authorization of its own: the caller's role reads its rows with
    /// `model:<model>#query` and writes them with `#mutate`.
    pub fn model(mut self, table: &str, model: &str) -> Self {
        self.models.push((table.into(), model.into()));
        self
    }

    pub fn table(mut self, t: TablePolicy) -> Self {
        self.tables.push(t);
        self
    }

    /// Force RLS on `table` with no policy: nothing for the request role.
    pub fn lock(mut self, table: &str) -> Self {
        self.locked.push(table.into());
        self
    }

    /// Whether a table already has policies here (a row policy, a model
    /// policy or a lock).
    pub fn covers(&self, table: &str) -> bool {
        self.tables.iter().any(|t| t.table == table)
            || self.models.iter().any(|(t, _)| t == table)
            || self.locked.iter().any(|t| t == table)
    }

    /// The DDL (idempotent; run it as the tables' owner).
    pub fn sql(&self) -> Result<String, RlsError> {
        let role = ident(&self.app_role)?;
        let mut out = String::new();
        out.push_str(&format!(
            "DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{role}') THEN \
             CREATE ROLE \"{role}\" NOLOGIN NOBYPASSRLS; END IF; END $$;\n"
        ));
        out.push_str(&format!("GRANT \"{role}\" TO CURRENT_USER;\n"));
        out.push_str(&format!("GRANT USAGE ON SCHEMA public TO \"{role}\";\n"));
        out.push_str(
            "CREATE OR REPLACE FUNCTION parton_can(rtype text, rids text[], perm text) \
             RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER \
             SET search_path = pg_catalog, public AS $$ \
             SELECT EXISTS (SELECT 1 FROM authz_grant g JOIN authz_member m ON m.set_id = g.set_id \
             WHERE g.resource_type = rtype AND g.resource_id = ANY (rids) AND g.permission = perm \
             AND m.user_id IN (COALESCE(NULLIF(current_setting('app.user_id', true), ''), '*'), '*')) $$;\n",
        );
        out.push_str("REVOKE ALL ON FUNCTION parton_can(text, text[], text) FROM PUBLIC;\n");
        out.push_str(&format!(
            "GRANT EXECUTE ON FUNCTION parton_can(text, text[], text) TO \"{role}\";\n"
        ));
        out.push_str(
            "CREATE OR REPLACE FUNCTION parton_role_can(rtype text, rid text, perm text) \
             RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER \
             SET search_path = pg_catalog, public AS $$ \
             SELECT EXISTS (SELECT 1 FROM authz_grant g \
             WHERE g.resource_type = rtype AND g.resource_id = rid AND g.permission = perm \
             AND g.set_id = 'role:' || NULLIF(current_setting('app.role_id', true), '') || '#member') $$;\n",
        );
        out.push_str("REVOKE ALL ON FUNCTION parton_role_can(text, text, text) FROM PUBLIC;\n");
        out.push_str(&format!(
            "GRANT EXECUTE ON FUNCTION parton_role_can(text, text, text) TO \"{role}\";\n"
        ));
        out.push_str(&format!(
            "GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO \"{role}\";\n"
        ));
        for t in &self.tables {
            let table = ident(&t.table)?;
            let own_type = ident(&t.resource_type)?;
            let id = ident(&t.id_column)?;
            let own = format!("ARRAY[\"{table}\".\"{id}\"::text]");
            let (rows, parents) = match &t.ancestors_column {
                Some(a) => {
                    let a = ident(a)?;
                    (
                        format!("(COALESCE(\"{table}\".\"{a}\"::text[], '{{}}') || \"{table}\".\"{id}\"::text)"),
                        Some(format!("COALESCE(\"{table}\".\"{a}\"::text[], '{{}}')")),
                    )
                }
                // a foreign key exists before the row: inserts check it
                None if t.foreign_key => (own.clone(), Some(own)),
                None => (own, None),
            };
            // one check's expression; `inserting`: the row does not exist
            // yet, so its own ids are its ancestors (or nothing)
            let expr = |c: &Check, inserting: bool| -> Result<String, RlsError> {
                let rtype = match &c.resource_type {
                    Some(r) => ident(r)?,
                    None => own_type,
                };
                let perm = ident(&c.permission)?;
                let ids = match &c.ids {
                    Ids::Row if inserting => match &parents {
                        Some(p) => p.clone(),
                        None => return Ok("false".into()),
                    },
                    Ids::Row => rows.clone(),
                    Ids::Column(col) => format!("ARRAY[\"{table}\".\"{}\"::text]", ident(col)?),
                    Ids::Literal(l) => format!("ARRAY['{}']", object_id(l)?),
                };
                let can = format!("parton_can('{rtype}', {ids}, '{perm}')");
                Ok(match &c.condition {
                    Some(sql) => format!("({can} AND ({}))", condition(sql)?),
                    None => can,
                })
            };
            out.push_str(&format!(
                "GRANT SELECT, INSERT, UPDATE, DELETE ON \"{table}\" TO \"{role}\";\n\
                 ALTER TABLE \"{table}\" ENABLE ROW LEVEL SECURITY;\n\
                 ALTER TABLE \"{table}\" FORCE ROW LEVEL SECURITY;\n"
            ));
            drop_policies(&mut out, table);
            for cmd in Command::ALL {
                let checks: Vec<&Check> = t
                    .rules
                    .iter()
                    .filter(|(c, _)| *c == cmd)
                    .map(|(_, check)| check)
                    .collect();
                if checks.is_empty() {
                    continue;
                }
                let any = |inserting: bool| -> Result<String, RlsError> {
                    let parts = checks
                        .iter()
                        .map(|c| expr(c, inserting))
                        .collect::<Result<Vec<_>, _>>()?;
                    Ok(parts.join(" OR "))
                };
                let body = match cmd {
                    Command::Select | Command::Delete => format!("USING ({})", any(false)?),
                    Command::Update => {
                        let e = any(false)?;
                        format!("USING ({e}) WITH CHECK ({e})")
                    }
                    Command::Insert => {
                        let check = match &t.insert_check {
                            Some(sql) => sql.clone(),
                            None => any(true)?,
                        };
                        format!("WITH CHECK ({check})")
                    }
                };
                let name = policy_name(table, cmd);
                out.push_str(&format!(
                    "CREATE POLICY \"{name}\" ON \"{table}\" FOR {} TO \"{role}\" {body};\n",
                    cmd.sql()
                ));
            }
        }
        for (table, model) in &self.models {
            let table = ident(table)?;
            let model = model_name(model)?;
            out.push_str(&format!(
                "GRANT SELECT, INSERT, UPDATE, DELETE ON \"{table}\" TO \"{role}\";\n\
                 ALTER TABLE \"{table}\" ENABLE ROW LEVEL SECURITY;\n\
                 ALTER TABLE \"{table}\" FORCE ROW LEVEL SECURITY;\n"
            ));
            drop_policies(&mut out, table);
            let can = |perm: &str| format!("parton_role_can('model', '{model}', '{perm}')");
            for (cmd, body) in [
                (Command::Select, format!("USING ({})", can("query"))),
                (Command::Insert, format!("WITH CHECK ({})", can("mutate"))),
                (
                    Command::Update,
                    format!("USING ({}) WITH CHECK ({})", can("mutate"), can("mutate")),
                ),
                (Command::Delete, format!("USING ({})", can("mutate"))),
            ] {
                let name = policy_name(table, cmd);
                out.push_str(&format!(
                    "CREATE POLICY \"{name}\" ON \"{table}\" FOR {} TO \"{role}\" {body};\n",
                    cmd.sql()
                ));
            }
        }
        for t in &self.locked {
            let t = ident(t)?;
            out.push_str(&format!(
                "ALTER TABLE \"{t}\" ENABLE ROW LEVEL SECURITY;\nALTER TABLE \"{t}\" FORCE ROW LEVEL SECURITY;\n"
            ));
            drop_policies(&mut out, t);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hierarchy_tables_check_ancestors() {
        let sql = RlsPolicies::new("parton_app")
            .table(
                TablePolicy::new("items", "item")
                    .ancestors("ancestor_ids")
                    .rule(Command::Select, "view")
                    .rule(Command::Insert, "edit")
                    .rule(Command::Update, "edit"),
            )
            .lock("users")
            .sql()
            .unwrap();
        assert!(sql.contains("CREATE POLICY \"items_parton_select\" ON \"items\" FOR SELECT TO \"parton_app\" USING (parton_can('item', (COALESCE(\"items\".\"ancestor_ids\"::text[], '{}') || \"items\".\"id\"::text), 'view'))"), "{sql}");
        assert!(sql.contains("FOR INSERT TO \"parton_app\" WITH CHECK (parton_can('item', COALESCE(\"items\".\"ancestor_ids\"::text[], '{}'), 'edit'))"), "{sql}");
        assert!(sql.contains("ALTER TABLE \"users\" FORCE ROW LEVEL SECURITY;"));
        // a command without a rule loses any policy it had
        assert!(sql.contains("DROP POLICY IF EXISTS \"items_parton_delete\" ON \"items\";"));
        assert!(!sql.contains("CREATE POLICY \"items_parton_delete\""));
    }

    #[test]
    fn model_tables_follow_the_role_model_grants() {
        let sql = RlsPolicies::new("parton_app")
            .model("site_roles", "SiteRole")
            .sql()
            .unwrap();
        assert!(sql.contains("CREATE POLICY \"site_roles_parton_select\" ON \"site_roles\" FOR SELECT TO \"parton_app\" USING (parton_role_can('model', 'SiteRole', 'query'))"), "{sql}");
        assert!(sql.contains("FOR INSERT TO \"parton_app\" WITH CHECK (parton_role_can('model', 'SiteRole', 'mutate'))"), "{sql}");
        assert!(sql.contains("ALTER TABLE \"site_roles\" FORCE ROW LEVEL SECURITY;"));
        assert!(RlsPolicies::new("parton_app")
            .model("sites", "Site'); --")
            .sql()
            .is_err());
    }

    #[test]
    fn checks_are_ored_with_their_conditions() {
        let sql = RlsPolicies::new("parton_app")
            .table(
                TablePolicy::new("locations", "client")
                    .foreign_key("client_id")
                    .rule(Command::Select, "view")
                    .rule_when(Command::Select, "view_published", "state <> 'Hidden'")
                    .check(
                        Command::Select,
                        Check::new("staff").on("platform").literal("main"),
                    )
                    .rule(Command::Insert, "edit")
                    .rule(Command::Update, "edit"),
            )
            .sql()
            .unwrap();
        assert!(sql.contains("CREATE POLICY \"locations_parton_select\" ON \"locations\" FOR SELECT TO \"parton_app\" USING (parton_can('client', ARRAY[\"locations\".\"client_id\"::text], 'view') OR (parton_can('client', ARRAY[\"locations\".\"client_id\"::text], 'view_published') AND (state <> 'Hidden')) OR parton_can('platform', ARRAY['main'], 'staff'))"), "{sql}");
        // a foreign key exists before the row: inserts check it
        assert!(sql.contains("FOR INSERT TO \"parton_app\" WITH CHECK (parton_can('client', ARRAY[\"locations\".\"client_id\"::text], 'edit'))"), "{sql}");
        assert!(sql.contains("FOR UPDATE TO \"parton_app\" USING (parton_can('client', ARRAY[\"locations\".\"client_id\"::text], 'edit')) WITH CHECK (parton_can('client', ARRAY[\"locations\".\"client_id\"::text], 'edit'))"), "{sql}");
        // a column of another type
        let sql = RlsPolicies::new("parton_app")
            .table(
                TablePolicy::new("documents", "document")
                    .check(
                        Command::Select,
                        Check::new("view").on("location").column("location_id"),
                    )
                    .rule(Command::Insert, "edit"),
            )
            .sql()
            .unwrap();
        assert!(sql.contains("USING (parton_can('location', ARRAY[\"documents\".\"location_id\"::text], 'view'))"), "{sql}");
        // own ids without a hierarchy or a foreign key: inserts only as the system
        assert!(
            sql.contains("FOR INSERT TO \"parton_app\" WITH CHECK (false)"),
            "{sql}"
        );
    }

    #[test]
    fn identifiers_are_checked() {
        let bad = RlsPolicies::new("parton_app")
            .table(TablePolicy::new("items; drop table x", "item").rule(Command::Select, "view"));
        assert!(bad.sql().is_err());
        let bad_perm = RlsPolicies::new("parton_app")
            .table(TablePolicy::new("items", "item").rule(Command::Select, "view'); --"));
        assert!(bad_perm.sql().is_err());
        let bad_literal =
            RlsPolicies::new("parton_app").table(TablePolicy::new("items", "item").check(
                Command::Select,
                Check::new("view").on("site").literal("x'); --"),
            ));
        assert!(bad_literal.sql().is_err());
        for c in [
            "",
            "a; drop table x",
            "(a",
            "a)",
            "'a",
            "a -- b",
            "a /* b */",
        ] {
            let p = RlsPolicies::new("parton_app")
                .table(TablePolicy::new("items", "item").rule_when(Command::Select, "view", c));
            assert!(p.sql().is_err(), "{c:?} accepted");
        }
        assert!(condition("state <> 'a;b' AND (x OR y)").is_ok());
    }
}

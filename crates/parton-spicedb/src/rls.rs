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
//!   policy per command. A hierarchy table passes the row's ancestors with
//!   its id, so a grant on a folder covers everything under it, and a new
//!   row is checked against its ancestors (`INSERT ... WITH CHECK`);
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Command {
    Select,
    Insert,
    Update,
    Delete,
}

impl Command {
    fn sql(self) -> &'static str {
        match self {
            Command::Select => "SELECT",
            Command::Insert => "INSERT",
            Command::Update => "UPDATE",
            Command::Delete => "DELETE",
        }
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
    pub rules: Vec<(Command, String)>,
    /// A SQL boolean for `INSERT ... WITH CHECK` on a table without a
    /// hierarchy (default `false`: inserts only through the system).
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
            rules: Vec::new(),
            insert_check: None,
        }
    }

    pub fn id_column(mut self, c: &str) -> Self {
        self.id_column = c.into();
        self
    }

    pub fn ancestors(mut self, c: &str) -> Self {
        self.ancestors_column = Some(c.into());
        self
    }

    /// `command` needs `permission`.
    pub fn rule(mut self, command: Command, permission: &str) -> Self {
        self.rules.push((command, permission.into()));
        self
    }

    /// See [`TablePolicy::insert_check`]. Trusted SQL: never built from
    /// input.
    pub fn insert_check(mut self, sql: &str) -> Self {
        self.insert_check = Some(sql.into());
        self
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
            let rtype = ident(&t.resource_type)?;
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
                None => (own, None),
            };
            out.push_str(&format!(
                "GRANT SELECT, INSERT, UPDATE, DELETE ON \"{table}\" TO \"{role}\";\n\
                 ALTER TABLE \"{table}\" ENABLE ROW LEVEL SECURITY;\n\
                 ALTER TABLE \"{table}\" FORCE ROW LEVEL SECURITY;\n"
            ));
            for (cmd, perm) in &t.rules {
                let perm = ident(perm)?;
                let name = format!("{table}_parton_{}", cmd.sql().to_ascii_lowercase());
                let can = |rids: &str| format!("parton_can('{rtype}', {rids}, '{perm}')");
                let body = match cmd {
                    Command::Select | Command::Delete => format!("USING ({})", can(&rows)),
                    Command::Update => {
                        format!("USING ({}) WITH CHECK ({})", can(&rows), can(&rows))
                    }
                    Command::Insert => {
                        let check = match (&parents, &t.insert_check) {
                            (_, Some(sql)) => sql.clone(),
                            (Some(p), None) => can(p),
                            (None, None) => "false".into(),
                        };
                        format!("WITH CHECK ({check})")
                    }
                };
                out.push_str(&format!(
                    "DROP POLICY IF EXISTS \"{name}\" ON \"{table}\";\n\
                     CREATE POLICY \"{name}\" ON \"{table}\" FOR {} TO \"{role}\" {body};\n",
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
                let name = format!("{table}_parton_{}", cmd.sql().to_ascii_lowercase());
                out.push_str(&format!(
                    "DROP POLICY IF EXISTS \"{name}\" ON \"{table}\";\n\
                     CREATE POLICY \"{name}\" ON \"{table}\" FOR {} TO \"{role}\" {body};\n",
                    cmd.sql()
                ));
            }
        }
        for t in &self.locked {
            let t = ident(t)?;
            out.push_str(&format!(
                "ALTER TABLE \"{t}\" ENABLE ROW LEVEL SECURITY;\nALTER TABLE \"{t}\" FORCE ROW LEVEL SECURITY;\n"
            ));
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
    fn identifiers_are_checked() {
        let bad = RlsPolicies::new("parton_app")
            .table(TablePolicy::new("items; drop table x", "item").rule(Command::Select, "view"));
        assert!(bad.sql().is_err());
        let bad_perm = RlsPolicies::new("parton_app")
            .table(TablePolicy::new("items", "item").rule(Command::Select, "view'); --"));
        assert!(bad_perm.sql().is_err());
    }
}

//! Requests under Postgres row-level security.
//!
//! RLS is the enforcement (`parton-spicedb` writes the policies and the
//! tables they read). A request runs in a transaction that has
//! `SET LOCAL ROLE <app role>` and the settings the policies read:
//! `app.user_id` (empty for anonymous), `app.site_id` and `app.role_id` (the
//! caller's role on the site, empty without one). The system override sets
//! no role: it runs as the connecting role, which bypasses RLS.
//!
//! - [`rls_config`]: the same, for gqlize and temporalize (ormize's
//!   `RlsConfig`), from the request context JSON;
//! - [`request_txn`]: a SeaORM transaction for code that queries directly;
//! - [`SystemDb`]: the connection as the system, by name, so bypassing RLS is
//!   visible in the code.

use std::sync::Arc;

use gqlize::ormize::rls::runtime::{RlsConfig, SettingValue};
use parton_core::{is_override, PartonContext};
use parton_sea_orm::SeaOrmSlice;
use sandwich::{Error, FromCall, Loaf};
use sea_orm::{
    ConnectionTrait, DatabaseConnection, DatabaseTransaction, DbBackend, DbErr, Statement,
    TransactionTrait,
};
use serde_json::Value;

/// The role requests run as, by default.
pub const APP_ROLE: &str = "parton_app";

fn plain(role: &str) -> bool {
    !role.is_empty()
        && role
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        && !role.starts_with(|c: char| c.is_ascii_digit())
}

fn id_text(v: Option<&Value>) -> String {
    match v {
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::String(s)) => s.clone(),
        _ => String::new(),
    }
}

/// ormize's `RlsConfig` for parton's request context
/// ([`PartonContext::to_json`]): `app_role` unless it is the system,
/// `app.user_id`, `app.site_id` and `app.role_id`.
pub fn rls_config(app_role: &str) -> RlsConfig {
    let role = app_role.to_string();
    RlsConfig {
        role: Arc::new(move |ctx: &Value| (!is_override(ctx)).then(|| role.clone())),
        settings: Arc::new(|ctx: &Value| {
            vec![
                (
                    "app.user_id".to_string(),
                    SettingValue::Text(id_text(ctx.get("user").and_then(|u| u.get("id")))),
                ),
                (
                    "app.site_id".to_string(),
                    SettingValue::Text(id_text(ctx.get("site").and_then(|s| s.get("id")))),
                ),
                (
                    "app.role_id".to_string(),
                    SettingValue::Text(id_text(ctx.get("role").and_then(|r| r.get("id")))),
                ),
            ]
        }),
        soft_delete_flag: None,
    }
}

/// A transaction for `ctx` under RLS: `SET LOCAL ROLE app_role` and the
/// settings. The system gets a plain transaction. Postgres only: on another
/// backend a non-system request fails (there is nothing to enforce with).
pub async fn request_txn(
    db: &DatabaseConnection,
    ctx: &PartonContext,
    app_role: &str,
) -> Result<DatabaseTransaction, DbErr> {
    let txn = db.begin().await?;
    if ctx.override_ {
        return Ok(txn);
    }
    if db.get_database_backend() != DbBackend::Postgres {
        return Err(DbErr::Custom(
            "row-level security needs Postgres: refusing a request transaction".into(),
        ));
    }
    if !plain(app_role) {
        return Err(DbErr::Custom(format!(
            "`{app_role}` is not a plain role name"
        )));
    }
    txn.execute_unprepared(&format!("SET LOCAL ROLE \"{app_role}\""))
        .await?;
    let user = ctx
        .user
        .as_ref()
        .map(|u| u.id.to_string())
        .unwrap_or_default();
    let site = ctx
        .site
        .as_ref()
        .map(|s| s.id.to_string())
        .unwrap_or_default();
    let role = ctx
        .role
        .as_ref()
        .map(|r| r.id.to_string())
        .unwrap_or_default();
    settings(&txn, user, site, role).await?;
    Ok(txn)
}

/// [`request_txn`] for a GraphQL / ormize context ([`PartonContext::to_json`]),
/// as an extension resolver gets it.
pub async fn request_txn_json(
    db: &DatabaseConnection,
    ctx: &Value,
    app_role: &str,
) -> Result<DatabaseTransaction, DbErr> {
    let txn = db.begin().await?;
    if is_override(ctx) {
        return Ok(txn);
    }
    if db.get_database_backend() != DbBackend::Postgres {
        return Err(DbErr::Custom(
            "row-level security needs Postgres: refusing a request transaction".into(),
        ));
    }
    if !plain(app_role) {
        return Err(DbErr::Custom(format!(
            "`{app_role}` is not a plain role name"
        )));
    }
    txn.execute_unprepared(&format!("SET LOCAL ROLE \"{app_role}\""))
        .await?;
    let user = id_text(ctx.get("user").and_then(|u| u.get("id")));
    let site = id_text(ctx.get("site").and_then(|s| s.get("id")));
    let role = id_text(ctx.get("role").and_then(|r| r.get("id")));
    settings(&txn, user, site, role).await?;
    Ok(txn)
}

/// The settings the policies read, local to the transaction, as bound
/// parameters.
async fn settings(
    txn: &DatabaseTransaction,
    user: String,
    site: String,
    role: String,
) -> Result<(), DbErr> {
    txn.execute_raw(Statement::from_sql_and_values(
        DbBackend::Postgres,
        "SELECT set_config('app.user_id', $1, true), set_config('app.site_id', $2, true), \
         set_config('app.role_id', $3, true)",
        [user.into(), site.into(), role.into()],
    ))
    .await?;
    Ok(())
}

/// The connection as the system (no RLS role): a handler parameter, so that
/// bypassing row-level security is spelled out where it happens.
#[derive(Clone, Debug)]
pub struct SystemDb(pub DatabaseConnection);

impl std::ops::Deref for SystemDb {
    type Target = DatabaseConnection;
    fn deref(&self) -> &DatabaseConnection {
        &self.0
    }
}

impl<A: Send + Sync + 'static> FromCall<A> for SystemDb {
    fn from_call(loaf: &Loaf, _args: &Arc<A>) -> Result<Self, Error> {
        SeaOrmSlice::from_loaf(loaf).map(SystemDb)
    }
}

/// ormize RLS options marking a model's table as under row-level security.
/// The policies themselves come from `parton-spicedb`.
pub fn enforced() -> gqlize::ormize::rls::RlsOptions {
    gqlize::ormize::rls::RlsOptions {
        enabled: true,
        ..Default::default()
    }
}

/// Mark every model of `registry` as under row-level security (keeping any
/// policies a model declares). gqlize and temporalize open the request's
/// RLS transaction only when some model is enabled; parton calls this
/// whenever an app role is configured, so every request runs as that role
/// and none depends on a model opting in.
pub fn enforce_all(registry: &mut gqlize::Registry) {
    for m in registry.models.values_mut() {
        match &mut m.definition.options.rls {
            Some(r) => r.enabled = true,
            None => m.definition.options.rls = Some(enforced()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn every_model_is_marked_under_rls() {
        let mut r = crate::data_models(gqlize::Models::new())
            .registry()
            .unwrap();
        assert!(r
            .models
            .values()
            .all(|m| m.definition.options.rls.is_none()));
        enforce_all(&mut r);
        assert!(r.models.values().all(|m| m
            .definition
            .options
            .rls
            .as_ref()
            .is_some_and(|o| o.enabled)));
    }

    #[test]
    fn requests_get_the_role_and_settings_the_system_does_not() {
        let c = rls_config(APP_ROLE);
        let ctx = json!({"user": {"id": 7}, "site": {"id": 2}, "override": false});
        assert_eq!((c.role)(&ctx).as_deref(), Some("parton_app"));
        let s = (c.settings)(&ctx);
        assert_eq!(s[0], ("app.user_id".into(), SettingValue::Text("7".into())));
        assert_eq!(s[1], ("app.site_id".into(), SettingValue::Text("2".into())));
        assert_eq!(
            s[2],
            ("app.role_id".into(), SettingValue::Text(String::new()))
        );
        let with_role = (c.settings)(&json!({"role": {"id": 3}}));
        assert_eq!(
            with_role[2],
            ("app.role_id".into(), SettingValue::Text("3".into()))
        );
        assert_eq!((c.role)(&json!({"override": true})), None);
        let anon = (c.settings)(&json!({"user": null}));
        assert_eq!(anon[0].1, SettingValue::Text(String::new()));
    }
}

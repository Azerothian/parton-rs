//! The revision of the last role-membership write per user
//! ([`crate::roles::record_role_writes`]): [`crate::SpiceDbRoles`] reads that
//! user's role at least as fresh as it, so a role change applies to every
//! following request on every replica.

use sea_orm::entity::prelude::*;

#[sea_orm::model]
#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "authz_role_token")]
pub struct Model {
    /// The SpiceDB user id.
    #[sea_orm(primary_key, auto_increment = false)]
    pub user_id: String,
    /// The ZedToken the write returned.
    #[sea_orm(column_type = "Text")]
    pub token: String,
    /// When it was recorded (unix seconds).
    pub written_at: i64,
}

impl ActiveModelBehavior for ActiveModel {}

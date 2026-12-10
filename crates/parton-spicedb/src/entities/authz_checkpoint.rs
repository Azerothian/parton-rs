//! The materializer's position in SpiceDB's change stream, and its lease.

use sea_orm::entity::prelude::*;

#[sea_orm::model]
#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "authz_checkpoint")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false)]
    pub id: i32,
    /// The last revision applied; `None`: rebuild.
    pub revision: Option<String>,
    /// The instance holding the lease.
    pub owner: Option<String>,
    /// When the lease was last renewed (unix seconds).
    pub heartbeat_at: i64,
}

impl ActiveModelBehavior for ActiveModel {}

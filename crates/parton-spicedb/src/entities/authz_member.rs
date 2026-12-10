//! Who is in each subject set: `role:3#member` → users; `user:7` → 7;
//! `*` → `*` (everyone, anonymous included).

use sea_orm::entity::prelude::*;

#[sea_orm::model]
#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "authz_member")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false)]
    pub set_id: String,
    #[sea_orm(primary_key, auto_increment = false)]
    pub user_id: String,
    /// Written by an application transaction ahead of SpiceDB (unix
    /// seconds); `None` once the materializer has confirmed it.
    pub provisional_at: Option<i64>,
}

impl ActiveModelBehavior for ActiveModel {}

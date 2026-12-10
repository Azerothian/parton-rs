//! Fences the materializer has applied ([`crate::MaterializerSlice::wait_materialized`]):
//! a fence relationship's id, once the materialized tables include every
//! change up to the revision it was written at.

use sea_orm::entity::prelude::*;

#[sea_orm::model]
#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "authz_fence")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false)]
    pub id: String,
    /// When it was applied (unix seconds).
    pub seen_at: i64,
}

impl ActiveModelBehavior for ActiveModel {}

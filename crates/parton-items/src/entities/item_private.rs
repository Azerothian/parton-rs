//! An item's private template values (their own policy).

use sea_orm::entity::prelude::*;

#[sea_orm::model]
#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "item_private_values")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false)]
    pub item_id: i32,
    pub ancestor_ids: Vec<i32>,
    pub values: Json,
}

impl ActiveModelBehavior for ActiveModel {}

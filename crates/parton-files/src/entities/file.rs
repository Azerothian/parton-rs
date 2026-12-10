//! A stored file.

use sea_orm::entity::prelude::*;

#[sea_orm::model]
#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "files")]
pub struct Model {
    #[sea_orm(primary_key)]
    pub id: i32,
    pub item_id: i32,
    /// The item's ancestors, then the item: what RLS checks.
    pub ancestor_ids: Vec<i32>,
    /// The object's key in the bucket.
    pub key: String,
    pub name: String,
    pub content_type: String,
    pub size: i64,
}

impl ActiveModelBehavior for ActiveModel {}

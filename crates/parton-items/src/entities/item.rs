//! One item.

use sea_orm::entity::prelude::*;

#[sea_orm::model]
#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "items")]
pub struct Model {
    #[sea_orm(primary_key)]
    pub id: i32,
    pub site_id: i32,
    pub parent_id: Option<i32>,
    /// Root first.
    pub ancestor_ids: Vec<i32>,
    /// `/news/a`; unique per site.
    pub path: String,
    pub name: String,
    pub item_type: String,
    pub template_id: Option<i32>,
    pub index: i32,
    pub values: Json,
}

impl ActiveModelBehavior for ActiveModel {}

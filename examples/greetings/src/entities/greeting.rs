//! The `greeting` table: one row per completed workflow.

use sea_orm::entity::prelude::*;
use serde::Serialize;

#[sea_orm::model]
#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel, Serialize)]
#[sea_orm(table_name = "greeting")]
pub struct Model {
    #[sea_orm(primary_key)]
    pub id: i32,
    pub name: String,
    pub message: String,
    pub workflow_id: String,
}

impl ActiveModelBehavior for ActiveModel {}

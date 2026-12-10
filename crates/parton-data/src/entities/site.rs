//! A site. `doc.hostnames` (an array of host names) picks it for a request;
//! the `is_default` site answers every other host.

use sea_orm::entity::prelude::*;

#[sea_orm::model]
#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "sites")]
pub struct Model {
    #[sea_orm(primary_key)]
    pub id: i32,
    #[sea_orm(unique)]
    pub name: String,
    pub display_name: Option<String>,
    pub is_default: bool,
    pub doc: Json,
    pub doc_hash: Option<String>,
    #[sea_orm(has_many)]
    pub site_roles: HasMany<super::site_role::Entity>,
}

impl ActiveModelBehavior for ActiveModel {}

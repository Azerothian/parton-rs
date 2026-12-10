//! A file sent with every email of a template: an attachment, or an inline
//! part the body references as `cid:<name>`.

use sea_orm::entity::prelude::*;

#[sea_orm::model]
#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "email_template_attachments")]
pub struct Model {
    #[sea_orm(primary_key)]
    pub id: i32,
    pub template_id: i32,
    /// The file name (attachments) or the content id (inline parts).
    pub name: String,
    /// `attachment` or `inline` (the old `PDF` / `Image` are
    /// attachments, `CIDEmbed` is inline).
    pub kind: String,
    pub content_type: String,
    /// Text content (the old app kept a PDF's source here); not sent.
    #[sea_orm(column_type = "Text", nullable)]
    pub contents: Option<String>,
    /// The bytes sent. Not exposed through GraphQL.
    #[sea_orm(nullable)]
    pub data: Option<Vec<u8>>,
    #[sea_orm(belongs_to, from = "template_id", to = "id", on_delete = "Cascade")]
    pub template: HasOne<super::email_template::Entity>,
}

impl ActiveModelBehavior for ActiveModel {}

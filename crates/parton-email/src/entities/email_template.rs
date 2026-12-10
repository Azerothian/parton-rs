//! A template: an MJML body and a subject, with `{{ name }}` placeholders.

use sea_orm::entity::prelude::*;

#[sea_orm::model]
#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "email_templates")]
pub struct Model {
    #[sea_orm(primary_key)]
    pub id: i32,
    /// What callers ask for (`forgot-password`); the seed file's name.
    #[sea_orm(unique)]
    pub name: String,
    /// A free-form category (`generic` by default), as the old `type`.
    pub kind: String,
    /// Plain text with placeholders.
    pub subject: String,
    /// MJML with placeholders.
    #[sea_orm(column_type = "Text")]
    pub body: String,
    /// The fields an editor offers (the old app's `fields` document);
    /// `[]` when a create leaves it out, as the old model's default.
    #[sea_orm(default_expr = "Expr::cust(\"'[]'\")")]
    pub fields: Json,
    /// What seeding last wrote (a SHA-256 of the subject, body, type,
    /// fields and attachments), so a later seed knows whether an admin
    /// has edited the template since; `None`: not seeded (or seeded
    /// before this was kept). Not exposed through GraphQL.
    #[sea_orm(nullable)]
    pub seeded_hash: Option<String>,
    #[sea_orm(has_many)]
    pub attachments: HasMany<super::email_template_attachment::Entity>,
    #[sea_orm(has_many)]
    pub emails: HasMany<super::email::Entity>,
}

impl ActiveModelBehavior for ActiveModel {}

//! The tables `EmailSlice` owns: `email_templates`,
//! `email_template_attachments` and `emails` (the queue).

/// A template: an MJML body and a subject, with `{{ name }}` placeholders.
pub mod email_template {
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
}

/// A file sent with every email of a template: an attachment, or an inline
/// part the body references as `cid:<name>`.
pub mod email_template_attachment {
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
}

/// One email in the queue.
pub mod email {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "emails")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        /// The recipient (`a@b.c` or `Name <a@b.c>`).
        #[sea_orm(column_type = "Text")]
        pub to: String,
        /// The parton user it is for, if any (kept for the record; the
        /// address is `to`). Set to null when the user is deleted, as the
        /// old app's foreign key did.
        pub user_id: Option<i32>,
        /// Its template; set to null when the template is deleted (the
        /// email stays in the history, as the old app's foreign key kept
        /// it). An unsent email without one is never sent.
        pub template_id: Option<i32>,
        /// The placeholders' values.
        pub data: Json,
        /// Values that must not stay in the database (a reset link): used
        /// for rendering, cleared once the email is sent or has failed, and
        /// not exposed through GraphQL.
        pub secret_data: Option<Json>,
        /// Send at (not before) this time; `None`: now.
        pub schedule: Option<DateTimeUtc>,
        pub sent: bool,
        pub failed: bool,
        /// SMTP attempts so far.
        pub attempts: i32,
        /// The last failure (for operators; never shown to the recipient).
        #[sea_orm(column_type = "Text", nullable)]
        pub error: Option<String>,
        pub sent_at: Option<DateTimeUtc>,
        pub created_at: DateTimeUtc,
        #[sea_orm(belongs_to, from = "template_id", to = "id", on_delete = "SetNull")]
        pub template: HasOne<super::email_template::Entity>,
        #[sea_orm(belongs_to, from = "user_id", to = "id", on_delete = "SetNull")]
        pub user: HasOne<parton_data::user::Entity>,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

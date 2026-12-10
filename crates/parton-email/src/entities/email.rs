//! One email in the queue.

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

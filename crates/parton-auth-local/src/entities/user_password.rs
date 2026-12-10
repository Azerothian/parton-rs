//! A user's local password: one per user.

use sea_orm::entity::prelude::*;

#[sea_orm::model]
#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "user_passwords")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false)]
    pub user_id: i32,
    /// A PHC string: `$argon2id$...`, or a legacy bcrypt `$2b$...`
    /// until the user's next login replaces it.
    #[sea_orm(column_type = "Text")]
    pub hash: String,
    pub updated_at: DateTimeUtc,
    /// The user's local sessions are valid only while this is the
    /// generation their login recorded: a password change (a reset,
    /// `setPassword`, [`crate::set_password`]) moves it, ending every
    /// one of them. A login's own rehash does not.
    #[sea_orm(default_value = 0)]
    pub session_generation: i64,
}

impl ActiveModelBehavior for ActiveModel {}

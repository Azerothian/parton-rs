//! A password reset: single use, expiring; only the token's SHA-256 is
//! kept.

use sea_orm::entity::prelude::*;

#[sea_orm::model]
#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "password_resets")]
pub struct Model {
    #[sea_orm(primary_key)]
    pub id: i32,
    pub user_id: i32,
    /// Hex SHA-256 of the token mailed to the user.
    #[sea_orm(unique)]
    pub token_hash: String,
    pub created_at: DateTimeUtc,
    pub expires_at: DateTimeUtc,
    pub used_at: Option<DateTimeUtc>,
    /// The address the link was mailed to: the reset is refused unless
    /// it is still the user's (trimmed, case-insensitive). `None` only
    /// for rows written before the column existed: refused.
    #[sea_orm(column_type = "Text", nullable)]
    pub sent_to: Option<String>,
}

impl ActiveModelBehavior for ActiveModel {}

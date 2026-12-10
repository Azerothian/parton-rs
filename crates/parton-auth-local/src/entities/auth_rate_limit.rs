//! Rate limit windows (failed logins, reset requests), shared by every
//! replica and kept across restarts.

use sea_orm::entity::prelude::*;

#[sea_orm::model]
#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "auth_rate_limits")]
pub struct Model {
    /// `login:a:<account>`, `login:i:<address>`, `forgot:i:<address>`, ...
    #[sea_orm(primary_key, auto_increment = false)]
    pub rate_key: String,
    /// Events in the current window.
    pub count: i32,
    /// When the window started (unix milliseconds).
    pub window_start: i64,
    pub window_ms: i64,
    /// The limit the key was counted against.
    pub max_count: i32,
}

impl ActiveModelBehavior for ActiveModel {}

//! The tables `AuthLocalSlice` owns. None is a gqlize model, and the
//! request role (`parton_app`) is granted nothing on them: only the system
//! (the connecting owner) reads or writes them.

/// A user's local password: one per user.
pub mod user_password {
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
}

/// A password reset: single use, expiring; only the token's SHA-256 is
/// kept.
pub mod password_reset {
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
}

/// Rate limit windows (failed logins, reset requests), shared by every
/// replica and kept across restarts.
pub mod auth_rate_limit {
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
}

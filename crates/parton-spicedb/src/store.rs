//! The tables the materializer writes and row-level security reads.

/// Who is in each subject set: `role:3#member` → users; `user:7` → 7;
/// `*` → `*` (everyone, anonymous included).
pub mod authz_member {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "authz_member")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub set_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub user_id: String,
        /// Written by an application transaction ahead of SpiceDB (unix
        /// seconds); `None` once the materializer has confirmed it.
        pub provisional_at: Option<i64>,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

/// Which sets hold a permission on an object (direct grants and arrows;
/// the hierarchy is checked over the row's ancestors).
pub mod authz_grant {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "authz_grant")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub resource_type: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub resource_id: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub permission: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub set_id: String,
        pub provisional_at: Option<i64>,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

/// The materializer's position in SpiceDB's change stream, and its lease.
pub mod authz_checkpoint {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "authz_checkpoint")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        /// The last revision applied; `None`: rebuild.
        pub revision: Option<String>,
        /// The instance holding the lease.
        pub owner: Option<String>,
        /// When the lease was last renewed (unix seconds).
        pub heartbeat_at: i64,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

/// Fences the materializer has applied ([`crate::MaterializerSlice::wait_materialized`]):
/// a fence relationship's id, once the materialized tables include every
/// change up to the revision it was written at.
pub mod authz_fence {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "authz_fence")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: String,
        /// When it was applied (unix seconds).
        pub seen_at: i64,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

/// The revision of the last role-membership write per user
/// ([`crate::roles::record_role_writes`]): [`crate::SpiceDbRoles`] reads that
/// user's role at least as fresh as it, so a role change applies to every
/// following request on every replica.
pub mod authz_role_token {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "authz_role_token")]
    pub struct Model {
        /// The SpiceDB user id.
        #[sea_orm(primary_key, auto_increment = false)]
        pub user_id: String,
        /// The ZedToken the write returned.
        #[sea_orm(column_type = "Text")]
        pub token: String,
        /// When it was recorded (unix seconds).
        pub written_at: i64,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

pub(crate) fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or_default()
}

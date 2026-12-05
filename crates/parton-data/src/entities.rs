//! The tables `DataSlice` owns: `roles`, `users`, `sites`, `site_roles`,
//! `configs`.

/// A role: a name. What it may do is SpiceDB's (`parton-spicedb`).
pub mod role {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "roles")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        #[sea_orm(unique)]
        pub name: String,
        pub enabled: bool,
        #[sea_orm(has_many)]
        pub users: HasMany<super::user::Entity>,
        #[sea_orm(has_many)]
        pub site_roles: HasMany<super::site_role::Entity>,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

/// A user. Credentials live with the auth slices, not here.
pub mod user {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "users")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        #[sea_orm(unique)]
        pub user_name: String,
        /// The identity provider's stable id (OIDC `sub`), for users who
        /// sign in through it.
        #[sea_orm(unique)]
        pub subject: Option<String>,
        pub email: Option<String>,
        pub first_name: Option<String>,
        pub last_name: Option<String>,
        pub disabled: bool,
        pub role_id: Option<i32>,
        #[sea_orm(belongs_to, from = "role_id", to = "id", on_delete = "SetNull")]
        pub role: HasOne<super::role::Entity>,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

/// A site. `doc.hostnames` (an array of host names) picks it for a request;
/// the `is_default` site answers every other host.
pub mod site {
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
}

/// A role's settings on a site. The site's `is_default` site role gives
/// anonymous callers their role.
pub mod site_role {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "site_roles")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub site_id: i32,
        pub role_id: i32,
        pub is_default: bool,
        pub doc: Json,
        pub doc_hash: Option<String>,
        #[sea_orm(belongs_to, from = "site_id", to = "id", on_delete = "Cascade")]
        pub site: HasOne<super::site::Entity>,
        #[sea_orm(belongs_to, from = "role_id", to = "id", on_delete = "Cascade")]
        pub role: HasOne<super::role::Entity>,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

/// App configuration documents, one per `kind`.
pub mod config {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "configs")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        #[sea_orm(unique)]
        pub kind: String,
        pub config: Json,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

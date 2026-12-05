//! A library catalogue served as gqlize GraphQL: authors and their books.
//!
//! Books are scoped to their owner: a request's `x-user-id` header becomes
//! the context's `user`, and a role-based `scope` rule lets each user read
//! every book but write only their own (creates are stamped with the
//! caller's id).

use std::sync::Arc;

use gqlize::ormize::describe;
use gqlize::ormize::permission::{Permission, RoleBased, RoleBasedOptions};
use gqlize::{Models, SchemaOptions};
use parton_gqlize::GqlizeSlice;
use serde_json::{json, Value};

pub mod author {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "authors")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub name: String,
        #[sea_orm(has_many)]
        pub books: HasMany<super::book::Entity>,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

pub mod book {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "books")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub title: String,
        pub year: i32,
        pub owner_id: Option<i32>,
        pub author_id: Option<i32>,
        #[sea_orm(belongs_to, from = "author_id", to = "id", on_delete = "SetNull")]
        pub author: HasOne<super::author::Entity>,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

/// The gqlize models, described from the SeaORM entities.
pub fn models() -> Models {
    Models::new()
        .model(
            describe::<author::Entity>("Author")
                .comment("Someone who writes books")
                .has_many("books", author::Relation::Book),
        )
        .model(
            describe::<book::Entity>("Book")
                .belongs_to("author", book::Relation::Author)
                .ignore("ownerId"),
        )
}

/// Everyone may read; a user writes only their own books.
pub fn permission() -> Arc<dyn Permission> {
    let rules = json!({
        "member": {
            "scope": { "Book": { "read": "none", "write": { "own": "ownerId" } } }
        }
    });
    Arc::new(RoleBased::new(
        "member",
        &rules,
        RoleBasedOptions {
            default_deny: false,
            ..Default::default()
        },
    ))
}

/// The slice: GraphQL at `/graphql`, GraphiQL for browsers, the user from
/// `x-user-id`.
pub fn slice() -> GqlizeSlice {
    GqlizeSlice::new(models())
        .expect("the library models are valid")
        .options(SchemaOptions {
            permission: Some(permission()),
            ..Default::default()
        })
        .graphiql(true)
        .context(|parts| {
            let user = parts
                .headers
                .get("x-user-id")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse::<i64>().ok())
                .map(|id| json!({ "id": id }))
                .unwrap_or(Value::Null);
            json!({ "user": user })
        })
}

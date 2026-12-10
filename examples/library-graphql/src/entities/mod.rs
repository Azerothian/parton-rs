//! The library entities and their gqlize model descriptions.

use gqlize::ormize::describe;
use gqlize::Models;

pub mod author;
pub mod book;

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

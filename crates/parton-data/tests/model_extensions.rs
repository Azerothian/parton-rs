//! Composable model extensions across independent slices, for both core
//! models (`User`, `Site`, ...) and domain models (`Book`, ...).

use std::sync::Arc;

use gqlize::engine::Engine;
use gqlize::exec::{Executor, Request};
use gqlize::ormize::definition::{ExposedMethod, MethodType};
use gqlize::ormize::describe;
use gqlize::{Models, SchemaOptions};
use parton_core::PartonContext;
use parton_data::{
    extensions, registry, user, ColumnExt, DataSlice, DataType, ModelExtensions, DATA_MODELS,
    DATA_MODEL_EXTENSIONS,
};
use parton_sea_orm::{SchemaMode, SeaOrmSlice, DB_SCHEMA};
use sandwich::{slice, Error, Jam};
use sea_orm::{ActiveModelTrait, DbBackend, SchemaBuilder, Set};
use serde_json::{json, Value};

mod booking {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "bookings")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub title: String,
        pub user_id: i32,
        #[sea_orm(belongs_to, from = "user_id", to = "id", on_delete = "Cascade")]
        pub user: HasOne<parton_data::user::Entity>,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

mod book {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "books")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub title: String,
        pub internal_code: Option<String>,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

mod review {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "reviews")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub body: String,
        pub book_id: i32,
        #[sea_orm(belongs_to, from = "book_id", to = "id", on_delete = "Cascade")]
        pub book: HasOne<super::book::Entity>,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

/// Slice 1: adds `Booking` and extends `User` with a column + `has_many`.
struct BookingsSlice;

#[slice(name = "bookings", depends(SeaOrmSlice, DataSlice))]
impl BookingsSlice {
    #[on(DB_SCHEMA)]
    async fn schema(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
        Ok(b.register(booking::Entity))
    }

    #[on(DATA_MODELS)]
    async fn models(self: Arc<Self>, m: Models) -> Result<Models, Error> {
        Ok(m.model(
            describe::<booking::Entity>("Booking")
                .belongs_to("user", booking::Relation::User)
                .writable("userId"),
        ))
    }

    #[on(DATA_MODEL_EXTENSIONS)]
    async fn extend(self: Arc<Self>, ext: ModelExtensions) -> Result<ModelExtensions, Error> {
        Ok(ext.extend("User", |m| {
            m.column(
                ColumnExt::new("is_booking_target", DataType::new("BOOLEAN"))
                    .not_null()
                    .default(json!(false))
                    .description("Whether this user accepts bookings"),
            )
            .has_many("bookings", "Booking", "userId")
        }))
    }
}

/// Slice 2: independently extends `User` with `bio` + a `beforeValidate` hook.
struct ProfilesSlice;

#[slice(name = "profiles", depends(DataSlice))]
impl ProfilesSlice {
    #[on(DATA_MODEL_EXTENSIONS)]
    async fn extend(self: Arc<Self>, ext: ModelExtensions) -> Result<ModelExtensions, Error> {
        Ok(ext.extend("User", |m| {
            m.column(ColumnExt::new("bio", DataType::new("TEXT")).description("Short biography"))
                .hook("beforeValidate", |v| {
                    if let Some(bio) = v.get("bio").and_then(Value::as_str) {
                        v["bio"] = Value::String(bio.trim().to_string());
                    }
                    Ok(())
                })
        }))
    }
}

/// Slice 3: owns a domain model `Book`.
struct CatalogSlice;

#[slice(name = "catalog", depends(SeaOrmSlice, DataSlice))]
impl CatalogSlice {
    #[on(DB_SCHEMA)]
    async fn schema(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
        Ok(b.register(book::Entity))
    }

    #[on(DATA_MODELS)]
    async fn models(self: Arc<Self>, m: Models) -> Result<Models, Error> {
        Ok(m.model(describe::<book::Entity>("Book")))
    }
}

/// Slice 4: extends the domain model `Book` owned by `CatalogSlice`.
struct ReviewsSlice;

#[slice(name = "reviews", depends(SeaOrmSlice, DataSlice, CatalogSlice))]
impl ReviewsSlice {
    #[on(DB_SCHEMA)]
    async fn schema(self: Arc<Self>, b: SchemaBuilder) -> Result<SchemaBuilder, Error> {
        Ok(b.register(review::Entity))
    }

    #[on(DATA_MODELS)]
    async fn models(self: Arc<Self>, m: Models) -> Result<Models, Error> {
        Ok(m.model(
            describe::<review::Entity>("Review")
                .belongs_to("book", review::Relation::Book)
                .writable("bookId"),
        ))
    }

    #[on(DATA_MODEL_EXTENSIONS)]
    async fn extend(self: Arc<Self>, ext: ModelExtensions) -> Result<ModelExtensions, Error> {
        Ok(ext.extend("Book", |m| {
            m.column(ColumnExt::new("rating_avg", DataType::new("INTEGER")))
                .has_many("reviews", "Review", "bookId")
                .ignore("internalCode")
                .comment("A catalog book")
                .class_method(
                    "featuredCount",
                    ExposedMethod::returns(MethodType::gql("Int!")),
                    |_call| async { Ok(json!(42)) },
                )
        }))
    }
}

#[tokio::test]
async fn multiple_slices_extend_core_and_domain_models() {
    let (loaf, report) = Jam::new("model-ext")
        .slice(SeaOrmSlice::from_url("sqlite::memory:").schema_mode(SchemaMode::Apply))
        .slice(DataSlice::new())
        .slice(BookingsSlice)
        .slice(ProfilesSlice)
        .slice(CatalogSlice)
        .slice(ReviewsSlice)
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();

    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();
    let reg = Arc::new(registry(&loaf).await.unwrap());
    let ext = extensions(&loaf).await.unwrap();

    // Re-applying columns is a no-op (catalog check skips existing columns).
    assert_eq!(ext.apply_columns(&db, &reg).await.unwrap(), 0);

    // Migration SQL helper generates valid statements for Postgres and SQLite.
    let pg_sql = ext.alter_statements(&reg, DbBackend::Postgres).unwrap();
    assert_eq!(pg_sql.len(), 3);
    assert!(pg_sql.iter().any(|s| s.contains("is_booking_target")));
    assert!(pg_sql.iter().any(|s| s.contains("bio")));
    assert!(pg_sql.iter().any(|s| s.contains("rating_avg")));

    // Core SeaORM entity still inserts cleanly while extended columns default.
    let ann = user::ActiveModel {
        user_name: Set("ann".into()),
        disabled: Set(false),
        ..Default::default()
    }
    .insert(&db)
    .await
    .unwrap();

    let schema = gqlize::try_build(
        &reg,
        &parton_data::with_current_user(SchemaOptions::default()),
    )
    .unwrap();
    let sdl = schema.sdl();
    assert!(!sdl.contains("internalCode"), "ignored field leaked: {sdl}");

    let ex = Executor::new(schema, Arc::new(Engine::new(reg, db.clone())));

    // Create a user with columns from BOTH BookingsSlice and ProfilesSlice
    // (ProfilesSlice's beforeValidate hook trims `bio`).
    let created_user = ex
        .execute(
            Request::new(
                "mutation { models { User(create: [{ userName: \"bob\", disabled: false, isBookingTarget: true, bio: \"  hello world  \" }]) { id userName isBookingTarget bio } } }",
            )
            .context(PartonContext::system().to_json()),
        )
        .await
        .to_json();
    let bob = &created_user["data"]["models"]["User"][0];
    assert_eq!(bob["userName"], json!("bob"), "{created_user}");
    assert_eq!(bob["isBookingTarget"], json!(true));
    assert_eq!(bob["bio"], json!("hello world"));
    let bob_id = bob["id"].as_str().unwrap();

    // Create a booking for Bob and traverse the extended `User.bookings` relation.
    let created_booking = ex
        .execute(
            Request::new(format!(
                "mutation {{ models {{ Booking(create: [{{ title: \"Intro\", userId: \"{bob_id}\" }}]) {{ id title userId }} }} }}"
            ))
            .context(PartonContext::system().to_json()),
        )
        .await
        .to_json();
    assert_eq!(
        created_booking["data"]["models"]["Booking"][0]["title"],
        json!("Intro"),
        "{created_booking}"
    );

    let queried_users = ex
        .execute(
            Request::new(
                "query { models { User(orderBy: [idASC]) { edges { node { id userName isBookingTarget bio bookings { edges { node { title } } } } } } } }",
            )
            .context(PartonContext::system().to_json()),
        )
        .await
        .to_json();
    let users = queried_users["data"]["models"]["User"]["edges"]
        .as_array()
        .unwrap_or_else(|| panic!("unexpected users query result: {queried_users}"));
    assert_eq!(users.len(), 2, "{queried_users}");
    let ann_row = &users[0]["node"];
    let bob_row = &users[1]["node"];
    assert_eq!(ann_row["userName"], json!("ann"));
    assert_eq!(ann_row["isBookingTarget"], json!(false));
    assert_eq!(ann_row["bio"], Value::Null);
    assert_eq!(bob_row["userName"], json!("bob"));
    assert_eq!(
        bob_row["bookings"]["edges"][0]["node"]["title"],
        json!("Intro")
    );
    let _ = ann;

    // Create a Book (domain model extended by ReviewsSlice) + Review, and call
    // the extended class method `Book.featuredCount`.
    let created_book = ex
        .execute(
            Request::new(
                "mutation { models { Book(create: [{ title: \"Dune\", ratingAvg: 5 }]) { id title ratingAvg } } }",
            )
            .context(PartonContext::system().to_json()),
        )
        .await
        .to_json();
    let book_id = created_book["data"]["models"]["Book"][0]["id"]
        .as_str()
        .unwrap();
    assert_eq!(
        created_book["data"]["models"]["Book"][0]["ratingAvg"],
        json!(5),
        "{created_book}"
    );

    let _ = ex
        .execute(
            Request::new(format!(
                "mutation {{ models {{ Review(create: [{{ body: \"Classic\", bookId: \"{book_id}\" }}]) {{ id }} }} }}"
            ))
            .context(PartonContext::system().to_json()),
        )
        .await
        .to_json();

    let book_query = ex
        .execute(
            Request::new(
                "query { models { Book { edges { node { title ratingAvg reviews { edges { node { body } } } } } } } classMethods { Book { featuredCount } } }",
            )
            .context(PartonContext::system().to_json()),
        )
        .await
        .to_json();
    assert_eq!(
        book_query["data"]["models"]["Book"]["edges"][0]["node"]["reviews"]["edges"][0]["node"]
            ["body"],
        json!("Classic"),
        "{book_query}"
    );
    assert_eq!(
        book_query["data"]["classMethods"]["Book"]["featuredCount"],
        json!(42),
        "{book_query}"
    );

    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn extension_validation_rejects_bad_definitions() {
    let (loaf, _) = Jam::new("model-ext-validation")
        .slice(SeaOrmSlice::from_url("sqlite::memory:").schema_mode(SchemaMode::Apply))
        .slice(DataSlice::new())
        .load()
        .await
        .unwrap();
    loaf.start().await.unwrap();

    // Unknown model
    let mut reg = parton_data::models(&loaf)
        .await
        .unwrap()
        .registry()
        .unwrap();
    let err = ModelExtensions::new()
        .extend("DoesNotExist", |m| {
            m.column(ColumnExt::new("foo", DataType::new("STRING")))
        })
        .apply(&mut reg)
        .unwrap_err()
        .to_string();
    assert!(err.contains("unknown model"), "{err}");

    // Non-nullable without default on a core model
    let mut reg = parton_data::models(&loaf)
        .await
        .unwrap()
        .registry()
        .unwrap();
    let err = ModelExtensions::new()
        .extend("User", |m| {
            m.column(ColumnExt::new("required_col", DataType::new("STRING")).not_null())
        })
        .apply(&mut reg)
        .unwrap_err()
        .to_string();
    assert!(err.contains("must specify a `.default(...)`"), "{err}");

    // Invalid column name
    let mut reg = parton_data::models(&loaf)
        .await
        .unwrap()
        .registry()
        .unwrap();
    let err = ModelExtensions::new()
        .extend("User", |m| {
            m.column(ColumnExt::new("bad-col", DataType::new("STRING")))
        })
        .apply(&mut reg)
        .unwrap_err()
        .to_string();
    assert!(err.contains("not a plain SQL column name"), "{err}");

    // Duplicate column across two slices extending the same model
    let mut reg = parton_data::models(&loaf)
        .await
        .unwrap()
        .registry()
        .unwrap();
    let err = ModelExtensions::new()
        .extend("User", |m| {
            m.column(ColumnExt::new("nickname", DataType::new("STRING")))
        })
        .extend("User", |m| {
            m.column(ColumnExt::new("nickname", DataType::new("STRING")))
        })
        .apply(&mut reg)
        .unwrap_err()
        .to_string();
    assert!(err.contains("already exists"), "{err}");

    // Duplicate relationship / unknown target
    let mut reg = parton_data::models(&loaf)
        .await
        .unwrap()
        .registry()
        .unwrap();
    let err = ModelExtensions::new()
        .extend("User", |m| m.has_many("ghosts", "Ghost", "userId"))
        .apply(&mut reg)
        .unwrap_err()
        .to_string();
    assert!(err.contains("unknown target model"), "{err}");

    loaf.shutdown().await.unwrap();
}

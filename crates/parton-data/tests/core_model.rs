//! An app adds a column to a core model (`users.is_booking_target`).

use std::sync::Arc;

use gqlize::engine::Engine;
use gqlize::exec::{Executor, Request};
use gqlize::ormize::describe;
use gqlize::SchemaOptions;
use parton_core::PartonContext;
use parton_data::{user, DataSlice};
use parton_sea_orm::{SchemaMode, SeaOrmSlice};
use sandwich::Jam;
use sea_orm::{ActiveModelTrait, EntityTrait, Set};
use serde_json::json;

/// The app's `users`: every core column, plus its own.
mod app_user {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "users")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        #[sea_orm(unique)]
        pub user_name: String,
        #[sea_orm(unique)]
        pub subject: Option<String>,
        pub email: Option<String>,
        pub first_name: Option<String>,
        pub last_name: Option<String>,
        pub disabled: bool,
        pub role_id: Option<i32>,
        #[sea_orm(belongs_to, from = "role_id", to = "id", on_delete = "SetNull")]
        pub role: HasOne<parton_data::role::Entity>,
        /// The app's column.
        #[sea_orm(default_value = false)]
        pub is_booking_target: bool,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

/// Missing a core column.
mod bad_user {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "users")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub user_name: String,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

#[tokio::test]
async fn an_app_adds_a_column_to_a_core_model() {
    let (loaf, report) = Jam::new("core-model")
        .slice(SeaOrmSlice::from_url("sqlite::memory:").schema_mode(SchemaMode::Apply))
        .slice(DataSlice::new().core_model("User", || {
            describe::<app_user::Entity>("User").belongs_to("role", app_user::Relation::Role)
        }))
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    loaf.start().await.unwrap();
    let db = SeaOrmSlice::from_loaf(&loaf).unwrap();

    // the core entity still works on the table (the new column defaults)
    let ann = user::ActiveModel {
        user_name: Set("ann".into()),
        disabled: Set(false),
        ..Default::default()
    }
    .insert(&db)
    .await
    .unwrap();
    let row = app_user::Entity::find_by_id(ann.id)
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    assert!(!row.is_booking_target);

    // the gqlize model has the field, reads and writes it
    let registry = Arc::new(
        parton_data::models(&loaf)
            .await
            .unwrap()
            .registry()
            .unwrap(),
    );
    let model = registry.model("User").unwrap();
    assert!(model.fields.contains_key("isBookingTarget"));
    assert!(model.associations.contains_key("role"));
    let schema = gqlize::try_build(
        &registry,
        &parton_data::with_current_user(SchemaOptions::default()),
    )
    .unwrap();
    let ex = Executor::new(
        schema,
        Arc::new(Engine::new(
            registry,
            SeaOrmSlice::from_loaf(&loaf).unwrap(),
        )),
    );
    let out = ex
        .execute(
            Request::new(
                "mutation { models { User(create: [{ userName: \"bob\", disabled: false, isBookingTarget: true }]) { userName isBookingTarget } } }",
            )
            .context(PartonContext::system().to_json()),
        )
        .await
        .to_json();
    assert_eq!(
        out["data"]["models"]["User"][0],
        json!({"userName": "bob", "isBookingTarget": true}),
        "{out}"
    );
    // and the core entity reads the row the app wrote
    let users = user::Entity::find().all(&db).await.unwrap();
    assert_eq!(users.len(), 2);
    loaf.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_core_model_entity_must_keep_the_core_columns() {
    let (loaf, report) = Jam::new("core-model-bad")
        .slice(SeaOrmSlice::from_url("sqlite::memory:").schema_mode(SchemaMode::Apply))
        .slice(DataSlice::new().core_model("User", || describe::<bad_user::Entity>("User")))
        .load()
        .await
        .unwrap();
    assert!(report.failures.is_empty());
    let e = loaf.start().await.unwrap_err().to_string();
    assert!(e.contains("lacks the core column(s)"), "{e}");
    assert!(e.contains("subject"), "{e}");
    loaf.shutdown().await.ok();

    let (loaf, _) = Jam::new("core-model-unknown")
        .slice(SeaOrmSlice::from_url("sqlite::memory:").schema_mode(SchemaMode::Apply))
        .slice(DataSlice::new().core_model("Item", || describe::<app_user::Entity>("Item")))
        .load()
        .await
        .unwrap();
    let e = loaf.start().await.unwrap_err().to_string();
    assert!(e.contains("`Item` is not a core model"), "{e}");
    loaf.shutdown().await.ok();
}

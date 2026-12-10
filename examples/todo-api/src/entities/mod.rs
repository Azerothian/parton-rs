//! The tables `TodosSlice` owns.

use sea_orm::SchemaBuilder;

pub mod todo;

pub fn register_schema(b: SchemaBuilder) -> SchemaBuilder {
    b.register(todo::Entity)
}

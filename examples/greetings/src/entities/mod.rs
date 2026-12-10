//! The tables `GreetingsSlice` owns.

use sea_orm::SchemaBuilder;

pub mod greeting;

pub fn register_schema(b: SchemaBuilder) -> SchemaBuilder {
    b.register(greeting::Entity)
}

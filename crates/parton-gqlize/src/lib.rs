//! # parton-gqlize
//!
//! A Rust port of [gqlize](https://github.com/Azerothian/gqlize): the same
//! GraphQL schema, byte for byte, and the same answers on the wire, from
//! gqlize-style model definitions, on top of the parton SeaORM and axum
//! slices.
//!
//! Conformance is proven against the real gqlize: the fixtures under
//! `tests/conformance/fixtures` run through gqlize (`conformance/regen.sh`) to
//! produce the golden SDL and responses under `tests/conformance/golden`, and
//! the tests compare this crate's output with them.

pub mod definition;
pub mod ir;
pub mod model;
pub mod schema;

pub use definition::Definition;
pub use model::{DefinitionError, Registry};
pub use schema::{build, Schema, SchemaOptions};

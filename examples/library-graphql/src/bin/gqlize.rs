//! The `gqlize` command line over this app's models (`build`, `print`,
//! `check`, `rls:sql`): `cargo run --bin gqlize -- check`.

use gqlize::cli::{CliConfig, Profile};
use gqlize::SchemaOptions;

fn main() {
    let registry = library_graphql::models().registry().expect("models");
    let options = SchemaOptions {
        permission: Some(library_graphql::permission()),
        ..Default::default()
    };
    let profile = Profile {
        options,
        permission_profile: Some("library-v1".into()),
        ..Default::default()
    };
    gqlize::cli::main(CliConfig::new(registry).profile(profile));
}

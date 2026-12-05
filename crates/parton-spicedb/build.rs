//! Compiles the vendored SpiceDB v1 protos (`proto/`) into a tonic client.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protos = [
        "proto/authzed/api/v1/permission_service.proto",
        "proto/authzed/api/v1/schema_service.proto",
        "proto/authzed/api/v1/watch_service.proto",
    ];
    tonic_prost_build::configure()
        .build_server(false)
        .compile_protos(&protos, &["proto"])?;
    println!("cargo:rerun-if-changed=proto");
    Ok(())
}

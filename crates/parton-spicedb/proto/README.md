# Vendored protos

The SpiceDB v1 API and the protos it imports, copied unchanged (Apache-2.0)
and compiled by `build.rs` (tonic, client only). The imported options
(validation, HTTP and OpenAPI annotations) do not change the wire format;
they are here so `protoc` can resolve the imports.

| Path | Source | Commit |
| --- | --- | --- |
| `authzed/api/v1/*.proto` | github.com/authzed/api | e89c0a673a7e234081ed186bd91dd8a30e3e2b03 |
| `google/api/{annotations,http}.proto`, `google/rpc/status.proto` | github.com/googleapis/googleapis | b7ee64375aa4341ae9906acad7f5e7b4a848d696 |
| `buf/validate/validate.proto` | github.com/bufbuild/protovalidate (`proto/protovalidate`) | 48b1d1ffb6b30431d68a67ce165016dc715c6ac7 |
| `validate/validate.proto` | github.com/bufbuild/protoc-gen-validate | 414042a5ff2e98dc47f8161937316a25b1da5bba |
| `protoc-gen-openapiv2/options/*.proto` | github.com/grpc-ecosystem/grpc-gateway | 5edf4e6823adf9d96e52bd4351ce694cade225b0 |

To update: copy the same files from newer commits and update this table.

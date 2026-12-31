#!/usr/bin/env bash
# Regenerates the BigQuery Storage API client code that
# crates/source-bigquery/src/proto/ checks in, so a build needs no protoc.
# Pin GOOGLEAPIS to the commit the files came from; bump it in the same pull
# request as the regenerated files.
#
# Usage: scripts/gen-bigquery-storage-protos.sh   (needs protoc on PATH)
set -euo pipefail

GOOGLEAPIS=376e6be375320fe2b5c3539e2de10752406fff4b
TONIC=0.14
here=$(cd "$(dirname "$0")/.." && pwd)
out=$here/crates/source-bigquery/src/proto
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

protos=(
  google/cloud/bigquery/storage/v1/storage.proto
  google/cloud/bigquery/storage/v1/stream.proto
  google/cloud/bigquery/storage/v1/arrow.proto
  google/cloud/bigquery/storage/v1/avro.proto
  google/cloud/bigquery/storage/v1/table.proto
  google/cloud/bigquery/storage/v1/protobuf.proto
  google/api/annotations.proto
  google/api/client.proto
  google/api/field_behavior.proto
  google/api/field_info.proto
  google/api/http.proto
  google/api/launch_stage.proto
  google/api/resource.proto
  google/rpc/status.proto
)
for p in "${protos[@]}"; do
  mkdir -p "$work/protos/$(dirname "$p")"
  curl -sfL -o "$work/protos/$p" "https://raw.githubusercontent.com/googleapis/googleapis/$GOOGLEAPIS/$p"
done

mkdir -p "$work/gen/src" "$work/out"
cat >"$work/gen/Cargo.toml" <<TOML
[package]
name = "gen"
version = "0.0.0"
edition = "2024"
[dependencies]
tonic-prost-build = "$TONIC"
TOML
cat >"$work/gen/src/main.rs" <<'RS'
fn main() {
    let a: Vec<String> = std::env::args().collect();
    tonic_prost_build::configure()
        .build_server(false)
        .build_client(true)
        .out_dir(&a[2])
        .compile_protos(&[format!("{}/google/cloud/bigquery/storage/v1/storage.proto", a[1])], &[a[1].clone()])
        .expect("compile the protos");
}
RS
cargo run -q --manifest-path "$work/gen/Cargo.toml" -- "$work/protos" "$work/out"
cp "$work/out/google.cloud.bigquery.storage.v1.rs" "$work/out/google.rpc.rs" "$out/"
echo "regenerated $out from googleapis $GOOGLEAPIS"

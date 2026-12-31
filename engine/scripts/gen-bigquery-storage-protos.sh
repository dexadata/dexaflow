#!/usr/bin/env bash
# Regenerates the BigQuery Storage API client code that
# crates/source-bigquery/src/proto/ checks in, so a build needs no protoc.
# Pin GOOGLEAPIS to the commit the files came from; bump it in the same pull
# request as the regenerated files.
#
# Usage:
#   scripts/gen-bigquery-storage-protos.sh           regenerate the files
#   scripts/gen-bigquery-storage-protos.sh --check   fail if they differ
#
# It fetches protoc (Linux x86_64) and the protos itself, so it needs only
# curl, unzip-capable python3 and cargo.
set -euo pipefail

GOOGLEAPIS=376e6be375320fe2b5c3539e2de10752406fff4b
PROTOC=33.2
TONIC=0.14.11
here=$(cd "$(dirname "$0")/.." && pwd)
out=$here/crates/source-bigquery/src/proto
check=${1:-}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

curl -sfL -o "$work/protoc.zip" \
  "https://github.com/protocolbuffers/protobuf/releases/download/v$PROTOC/protoc-$PROTOC-linux-x86_64.zip"
python3 -m zipfile -e "$work/protoc.zip" "$work/protoc"
chmod +x "$work/protoc/bin/protoc"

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
tonic-prost-build = "=$TONIC"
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
PROTOC="$work/protoc/bin/protoc" PROTOC_INCLUDE="$work/protoc/include" \
  cargo run -q --manifest-path "$work/gen/Cargo.toml" -- "$work/protos" "$work/out"

# The generated code derives from googleapis, Apache-2.0 like this crate:
# keep its notice at the top of each file.
mkdir -p "$work/final"
for f in google.cloud.bigquery.storage.v1.rs google.rpc.rs; do
  {
    echo "// Generated from https://github.com/googleapis/googleapis at $GOOGLEAPIS"
    echo "// by engine/scripts/gen-bigquery-storage-protos.sh (tonic-prost-build $TONIC, protoc $PROTOC)."
    echo "// Do not edit by hand."
    echo "//"
    echo "// Copyright Google LLC. Licensed under the Apache License, Version 2.0:"
    echo "// https://www.apache.org/licenses/LICENSE-2.0"
    cat "$work/out/$f"
  } >"$work/final/$f"
done

if [ "$check" = "--check" ]; then
  diff -u "$work/final/google.cloud.bigquery.storage.v1.rs" "$out/google.cloud.bigquery.storage.v1.rs"
  diff -u "$work/final/google.rpc.rs" "$out/google.rpc.rs"
  echo "the checked in BigQuery Storage API code matches googleapis $GOOGLEAPIS"
else
  cp "$work/final/"*.rs "$out/"
  echo "regenerated $out from googleapis $GOOGLEAPIS"
fi

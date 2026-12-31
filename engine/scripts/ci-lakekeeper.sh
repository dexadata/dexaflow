#!/usr/bin/env bash
# Starts Lakekeeper on the host network over the engine test Postgres and
# the LocalStack bucket, with a warehouse named lake under the key prefix wh.
# A second warehouse, vend, places its tables itself and vends short lived
# keys for them: it sits on a MinIO server on port 9010 (LocalStack does
# not enforce the session policy Lakekeeper checks the keys against).
set -euo pipefail
image="mirror.gcr.io/vakamo/lakekeeper:v0.13.9@sha256:e5a0e9d3ffecf0c09b2c0bcd2258e9adc2274bf88c1127b2ca08ea02966b5f48"
image="${LAKEKEEPER_IMAGE:-$image}"
pg_container="${PG_CONTAINER:-engine-pg}"
minio="docker.io/pgsty/minio@sha256:b6bfe7239bfc83fb90d31612d9704d86039dd714f7904b3f1ad68f211e602372"
minio="${MINIO_IMAGE:-$minio}"
docker run -d --name engine-minio --network host -e MINIO_ROOT_USER=minioadmin \
  -e MINIO_ROOT_PASSWORD=minioadmin "$minio" server /data --address :9010 \
  --console-address :9011 >/dev/null
for _ in $(seq 1 30); do
  if curl -fsS http://127.0.0.1:9010/minio/health/live >/dev/null; then break; fi
  sleep 1
done
# Lakekeeper assumes roles as a user that is not the root one.
docker exec engine-minio sh -c 'mc alias set m http://127.0.0.1:9010 minioadmin minioadmin >/dev/null &&
  mc mb -p m/vend-lake >/dev/null && mc admin user add m lakekeeper lakekeeper-ci-only >/dev/null &&
  mc admin policy attach m readwrite --user lakekeeper >/dev/null'
docker exec "$pg_container" psql -U postgres -h 127.0.0.1 -c 'CREATE DATABASE lakekeeper' >/dev/null
db="postgres://postgres:postgres@127.0.0.1:5432/lakekeeper"
envs=(-e "LAKEKEEPER__PG_DATABASE_URL_READ=$db" -e "LAKEKEEPER__PG_DATABASE_URL_WRITE=$db"
  -e "LAKEKEEPER__PG_ENCRYPTION_KEY=engine-ci-only-not-a-secret-0001" -e "LAKEKEEPER__PG_SSL_MODE=disable")
docker run --rm --network host "${envs[@]}" "$image" migrate >/dev/null
docker run -d --name lakekeeper --network host "${envs[@]}" "$image" serve >/dev/null
for _ in $(seq 1 30); do
  if curl -fsS http://127.0.0.1:8181/health >/dev/null; then break; fi
  sleep 2
done
curl -fsS -X POST http://127.0.0.1:8181/management/v1/bootstrap \
  -H 'Content-Type: application/json' -d '{"accept-terms-of-use":true}'
curl -fsS -X POST http://127.0.0.1:8181/management/v1/warehouse -H 'Content-Type: application/json' -d '{
  "warehouse-name": "lake",
  "storage-profile": {"type": "s3", "bucket": "engine-lake", "key-prefix": "wh",
    "endpoint": "http://127.0.0.1:4566", "region": "us-east-1", "path-style-access": true,
    "flavor": "s3-compat", "sts-enabled": false},
  "storage-credential": {"type": "s3", "credential-type": "access-key",
    "aws-access-key-id": "test", "aws-secret-access-key": "test"}}' >/dev/null
curl -fsS -X POST http://127.0.0.1:8181/management/v1/warehouse -H 'Content-Type: application/json' -d '{
  "warehouse-name": "vend",
  "storage-profile": {"type": "s3", "bucket": "vend-lake", "key-prefix": "vend",
    "endpoint": "http://127.0.0.1:9010", "region": "us-east-1", "path-style-access": true,
    "flavor": "s3-compat", "sts-enabled": true},
  "storage-credential": {"type": "s3", "credential-type": "access-key",
    "aws-access-key-id": "lakekeeper", "aws-secret-access-key": "lakekeeper-ci-only"}}' >/dev/null
curl -fsS 'http://127.0.0.1:8181/catalog/v1/config?warehouse=lake' >/dev/null
curl -fsS 'http://127.0.0.1:8181/catalog/v1/config?warehouse=vend' >/dev/null

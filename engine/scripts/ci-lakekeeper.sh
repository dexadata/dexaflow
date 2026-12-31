#!/usr/bin/env bash
# Starts Lakekeeper on the host network over the engine test Postgres and
# the LocalStack bucket, with a warehouse named lake under the key prefix wh.
set -euo pipefail
image="mirror.gcr.io/vakamo/lakekeeper:v0.13.9@sha256:e5a0e9d3ffecf0c09b2c0bcd2258e9adc2274bf88c1127b2ca08ea02966b5f48"
image="${LAKEKEEPER_IMAGE:-$image}"
pg_container="${PG_CONTAINER:-engine-pg}"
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
curl -fsS 'http://127.0.0.1:8181/catalog/v1/config?warehouse=lake' >/dev/null

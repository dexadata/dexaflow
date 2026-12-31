# dexaflow-sink-bigquery

The BigQuery sink of Dexa Engine. A stream's data tasks stage Parquet files
in Cloud Storage. Its commit task loads them into a stage table with a load
job, then publishes them into the target in one BigQuery transaction. The
same transaction moves the target's head row (commit id, cursor and the
identity of the stream) and appends to its log, so `replace` and `append`
are exactly once (ADR 0127). Partitioning and clustering use dbt's names
(ADR 0134).

## Log capture streams

A log capture stream (`capture: log`) loads each source table's changelog
into its own target with the same publish, as an `append` whose cursor is
the table's log head (position, change sequence, schema version, snapshot
progress). The publish moves the head only from the head the attempt
planned from, so a changelog row is published exactly once, and a kill at
any step neither loses nor repeats one (`tests/kill_injection.rs`). The
changelog columns (`_op`, `_seq`, `_position`, `_xid`, `_commit_ts`,
`_unchanged`) arrive as STRING, INT64, STRING, STRING, TIMESTAMP and
STRING.

The stream's own head (the lowest position every table reached, the
attempt epoch, the time up to which every table is complete) is one row of
a table of its own beside the targets,
`_dexaflow_stream_<stream>_<hash>_head`, written after the tables'
publishes. `BigQueryStreamHeads` writes it in one transaction that applies
only if the row still has the version the attempt read and no newer
epoch; a write whose reply was lost is asked again under the same job id
and read back, never repeated. Each table is exactly once; tables are not
consistent with each other at an instant, and the stream head's time is
the one up to which all of them are.

## Credentials and scopes

The sink takes its OAuth token from the Google Cloud connection's
credentials, the same ones the Cloud Storage staging uses. Every token must
carry a scope that covers both Cloud Storage and BigQuery:

| Credentials | Scope the token gets | Works for BigQuery |
|---|---|---|
| Service account key file | `https://www.googleapis.com/auth/cloud-platform`, which the credential client asks for | yes |
| GKE Workload Identity | `cloud-platform` | yes |
| Compute Engine metadata server | the instance's access scopes | only if they include `cloud-platform` or `bigquery`; the default Compute Engine scopes do not |
| Application default credentials of a user (`gcloud auth application-default login`) | `cloud-platform` | yes |

A token without a BigQuery scope fails the first query with HTTP 403
`ACCESS_TOKEN_SCOPE_INSUFFICIENT`, as a store error. The live suite has not
been run yet against a real project with a key file and with the metadata
server, so the table above comes from the credential code, not from a live
run.

The service account needs `roles/bigquery.jobUser` on the billing project,
`roles/bigquery.dataEditor` on the dataset, and `roles/storage.objectAdmin`
on the staging prefix.

## Cost

- Load jobs from Cloud Storage run in the free shared pool.
- Each publish is a query: it reads the stage, plus the target for a
  `replace`, and is billed by bytes read on demand, with a 10 MB minimum
  per table. The free tier is 1 TiB of queries a month per billing account.
- The commit task sets `dexaflow.sink.bytes_billed` and
  `dexaflow.sink.slot_ms` on its span, from the statistics of the publish
  job, so the cost of each commit shows in the traces.
- The stage table expires after seven days, and the commit drops it once
  published. Staged Parquet that no publish took, from a run that never
  reached its commit, is deleted by the commit task's maintenance once it
  is older than the retention (a week).
- A stream head write is one small query on a one row table (10 MB billed
  minimum each), once per publish round of a log capture stream.

## Types

The sink stages the Parquet the Parquet sink writes (see the sink type
table in the engine README), and refuses at plan time the columns that
table refuses. The load job picks the BigQuery type of each column, with
one setting of its own: decimals load as `NUMERIC` when they fit
`NUMERIC(38, 9)` and as `BIGNUMERIC` otherwise, so every decimal the
staging writes loads.

## Live suite

`tests/live.rs` runs against a real project when
`DEXAFLOW_ENGINE_TEST_BIGQUERY="project=... dataset=... bucket=... location=..."`
is set and application default credentials are available. Otherwise it
skips. One run fits the free tier.

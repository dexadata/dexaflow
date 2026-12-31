# dexaflow-sink-bigquery

The BigQuery sink of Dexa Engine. A stream's data tasks stage Parquet files
in Cloud Storage. Its commit task loads them into a stage table with a load
job, then publishes them into the target in one BigQuery transaction. The
same transaction moves the target's head row (commit id, cursor and the
identity of the stream) and appends to its log, so `replace`, `append`
and `merge` are exactly once (ADR 0127). Partitioning and clustering use dbt's names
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
and read back, never repeated. A write that lost to a concurrent one is a
conflict: the attempt replans instead of retrying. An equal epoch may
write, since within one attempt the version read decides: a second head
from a stale read conflicts on the version. The table's name hashes the
stream's whole identity, so the same stream name in another DAG or tenant
never shares a head. When a stream is removed from its DAG, its head table
stays until `BigQueryStreamHeads::remove` drops it; nothing calls that yet,
so drop the table by hand until the stream sweep does. Each table is exactly once; tables are not
consistent with each other at an instant, and the stream head's time is
the one up to which all of them are.

## Merge by key

`mode: merge` with `key` (dbt's `unique_key`) runs a `MERGE` into the
target inside the same publish transaction, after the head moved, so a
commit already in the log merges nothing again (ADR 0127 amendment of
2026-12-31).

- A batch stream updates the rows whose key it holds and inserts the
  others; it never deletes. A run whose rows hold one key twice fails the
  commit as a contract error, naming a sample key, with the target
  untouched.
- A log capture stream keeps, per key, the change with the highest `_seq`,
  applies it only over a row holding a lower `_seq` (a row never moves
  backward), and a winning `delete` removes the row. A column named in
  `_unchanged` keeps the value of the latest earlier change of the same
  commit, else the target's; a change keeping a value for a key the
  target does not hold fails as a contract error and never writes a null.
  The target holds the source columns with `_seq` and `_commit_ts`;
  `_op`, `_position`, `_xid` and `_unchanged` stay in the stage.
- A null in a key column fails the commit as a contract error.
- BigQuery has no unique constraint. A target the sink created starts
  with one row per key; a target found with rows is checked once, on the
  first merge, and refused if it holds a key twice.
- A partitioned target is merged only over the partitions the rows fall
  in when no row can move: the partition column is in `key`, or
  `partition_by.immutable: true`. The bounds are script variables, so
  BigQuery prunes before it reads. A run with a row lacking the partition
  value merges over the whole table, and the commit task logs a WARN with
  the table and the bytes billed (`dexaflow.sink.merge_unpruned` on the
  commit span). Under Postgres's default replica identity a delete carries
  only its key, so with `immutable: true` alone every commit holding a
  delete scans the whole table. The fix is the partition column in `key`
  (every change then carries it), or `REPLICA IDENTITY FULL` on the source.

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
- A merge reads the target as well as the stage, so it bills the bytes
  of the key and changed columns over the whole target, or over the
  partitions its rows fall in when it prunes (see Merge by key). A log
  capture stream that merges should publish at most every 15 minutes. Not
  enforced yet: the capture driver enforces a floor through
  `TableSinks::min_publish_interval`, and this crate does not implement
  that trait yet (#3190, which stays open until it does).
- A log capture stream pays this per table and per publish round, and its
  head write once per round, so the round interval sets the cost. Each
  publish references four tables (stage, target, head, log), so it bills at
  least 40 MB; a head write bills at least 10 MB. With one round a minute,
  a table costs 1,440 load jobs and about 58 GB billed a day (about 1.6 TiB
  a month), and the head about 14 GB a day; with one round every 5 seconds,
  17,280 load jobs and about 690 GB a day per table. Two quotas bound the
  interval: 100,000 load jobs per project a day (about 69 tables at one
  round a minute) and 25 DML statements per table every 10 seconds. The
  commit span carries `dexaflow.sink.bytes_billed` and
  `dexaflow.sink.slot_ms` for each publish, and
  `BigQueryStreamHeads::write_attributes` gives the same for each head
  write. List prices and quotas as of December 2026: US$ 6.25 per TiB on
  demand, the first TiB a month free.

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

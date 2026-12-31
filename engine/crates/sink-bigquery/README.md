# dexaflow-sink-bigquery

The BigQuery sink of Dexa Engine. A stream's data tasks stage Parquet files
in Cloud Storage. Its commit task loads them into a stage table with a load
job, then publishes them into the target in one BigQuery transaction. The
same transaction moves the target's head row (commit id, cursor and the
identity of the stream) and appends to its log, so `replace` and `append`
are exactly once (ADR 0127). Partitioning and clustering use dbt's names
(ADR 0134).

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
  job, so the cost of each commit shows in the traces. The commit's
  `stream committed` log line carries the same two numbers.
- The stage table expires after seven days, and the commit drops it once
  published. Staged Parquet that no publish took, from a run that never
  reached its commit, is deleted by the commit task's maintenance once it
  is older than the retention (a week).

## Job ids and table expiration

Every load and publish job id ends with a token drawn when the sink is
built, after the commit id, try, epoch and run. The commit, try and epoch
repeat across two installs writing to one project, and after a reset of
the Dexaflow database, while BigQuery keeps job ids for months. Without
the token, a reused id would be answered by another sink's job. A lost
reply is asked again under the same id by the same sink.

The target never takes the stage's seven day expiration. It does take the
dataset's default table expiration, when the dataset has one, as every
table created in that dataset does. A dataset of the BigQuery sandbox
(no billing account) has a 60 day default, so a target there expires
unless that default is removed.

## Load job quotas

Each commit with rows runs one load job, of all its files, into a stage
table of its own, and one publish, a DML script from the stage into the
target. A commit with no files runs no load. BigQuery's limits on load
jobs, from its quotas page, are fixed and cannot be raised:

| Limit | Value | What it means for the sink |
|---|---|---|
| Load jobs per project per day | 100,000, failed ones included, refilled over a rolling 24 hours | The limit that binds: every stream whose jobs run under the project shares it |
| Load jobs per table per day | 1,500, failed ones included | Not reached: each load goes to the stage of one commit |
| Table modifications per table per day | 1,500 | DML is excluded, so the publish does not count |
| Source URIs per load job | 10,000 | A commit of more than 10,000 files fails its load |
| Size per load job | 15 TB | A commit larger than that fails its load |

The quota belongs to the project that runs the jobs, not to the dataset.
A stream that commits every `m` minutes runs `1440 / m` loads a day, so one
project holds at most:

| Commit interval | Loads per table per day | Tables at the limit | Tables with half the quota spare |
|---|---|---|---|
| 1 hour | 24 | 4,166 | 2,083 |
| 15 minutes | 96 | 1,041 | 520 |
| 5 minutes | 288 | 347 | 173 |
| 1 minute | 1,440 | 69 | 34 |

Keep a margin for loads that fail and for other tools loading into the
same project. A load that fails with `rateLimitExceeded` is asked again,
up to four runs, and each run counts as a job. A load refused with
`quotaExceeded` is not retried: the commit fails with that error. Streams
that all commit on the same minute send their loads in one burst;
spreading their schedules keeps the burst under the refill rate. Past
these numbers, run the jobs of some streams under another project.

## Types

The sink stages the Parquet the Parquet sink writes (see the sink type
table in the engine README), and refuses at plan time the columns that
table refuses. The load job picks the BigQuery type of each column, with
one setting of its own: decimals load as `NUMERIC` when they fit
`NUMERIC(38, 9)` and as `BIGNUMERIC` otherwise, so every decimal the
staging writes loads.

The plan compares the stream's columns with the target's before any row is
read: the same names, and for each column the type the load gives it. A
zoneless timestamp loads as `TIMESTAMP`, its value read as UTC, as does a
timestamp with a zone; a target column of type `DATETIME` is refused. A
widening the load would accept, such as
`INT64` into a `NUMERIC` column, is refused for now.

## Live suite

`tests/live.rs` runs against a real project when
`DEXAFLOW_ENGINE_TEST_BIGQUERY="project=... dataset=... bucket=... location=..."`
is set and application default credentials are available. Otherwise it
skips. One run fits the free tier.

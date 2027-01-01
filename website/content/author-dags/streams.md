---
title: Streams (experimental)
linkTitle: Streams
weight: 35
description: Declare extract and load streams in dexaflow.yaml; a project with only streams compiles with no Python.
---

> **Experimental.** Streams run on Dexa Engine, a native runtime beside the
> Python runtime ([ADR 0126](/project/adrs/0126-native-engine-runtime/)).
> They are off by default, may change without notice or a deprecation
> period, and are outside the compatibility promises of a release. Set
> `DEXAFLOW_EXPERIMENTAL_ENGINE=1` where you run `dexaflow`; the server
> needs the same setting to accept them.

A stream moves data from a source connection to a sink connection, with an
optional SQL transform in between. You declare it under `streams:` in
`dexaflow.yaml`; the name of each entry is the stream's name.

```yaml
dag_id: lake_load
dag:
  schedule: "@hourly"
  start_date: "2026-01-01"
streams:
  orders:
    source:
      connection: warehouse_pg
      table: public.orders
    sink:
      connection: lake
      path: orders/
```

Each stream compiles to a task group named after it, holding three tasks
that run one after the other: `orders.plan`, `orders.data` and
`orders.commit` (a stream with [several data tasks](#parallel-data-tasks)
has `orders.data_0`, `orders.data_1` and so on) ([ADR 0127](/project/adrs/0127-stream-commit-and-retry/)).
Only the commit task changes what a reader of the sink sees. The graph and
the grid show the group as one node that expands to the three tasks, and
`tasks:` overrides address them by these ids (for example `orders.data`).
The commit task shows as `commit · merge`, `commit · append` or
`commit · replace`, after the stream's mode: a merge runs inside it, with no
task of its own.

## Fields

| Field | Required | Meaning |
|---|---|---|
| `source.connection` | yes | Managed connection the stream reads. |
| `source.table` or `source.query` | exactly one | What it reads. |
| `transform.sql` or `transform.sql_file` | no | The SQL applied to the rows read. See [the SQL of a stream](#the-sql-of-a-stream). |
| `sink.connection` | yes | Managed connection the stream loads into. |
| `sink.path` | with `parquet` and `bigquery` | Location inside the sink, such as a prefix of a bucket. With `format: bigquery`, the prefix where the load files stage. Refused by `postgres`. |
| `sink.format` | no | `parquet` (the default), `bigquery` or `postgres`. See [loading into BigQuery](#loading-into-bigquery) and [loading into Postgres](#loading-into-postgres). |
| `sink.table` | with `bigquery` and `postgres` | The BigQuery table, `dataset.table` or `project.dataset.table`, or the Postgres table, `schema.table`. Refused by `parquet`. |
| `sink.partition_by` | no | `{field, granularity}`: partitions the BigQuery table by a date or timestamp column, by `hour`, `day` (default), `month` or `year`. Only with `bigquery`. |
| `sink.cluster_by` | no | Up to four columns that cluster the BigQuery table. Only with `bigquery`. |
| `sink.catalog` | no | An Iceberg REST catalog that publishes the table: `connection`, `namespace` (levels separated by dots, so a level cannot itself hold a dot) and `table`. See [publishing through a catalog](#publishing-through-an-iceberg-rest-catalog). Only with `parquet`. |
| `mode` | no | `replace` (default), `append` or `merge` (Postgres only). The engine runs `append` only with `cursor_column`: an append without a cursor would add the whole table on every run. |
| `unique_key` | with `merge` | Columns a merge matches rows on, dbt's name ([ADR 0134](/project/adrs/0134-stream-configs-use-dbt-names/)). Refused by the other modes. `key`, its earlier name, is still accepted; set one of the two. |
| `cursor_column` | no | Makes the stream incremental: each run reads past the cursor the sink stored when the previous run published. An integer, `timestamp` or `timestamptz` column. A run with nothing past the cursor publishes nothing: its data and commit tasks show as skipped. Only with `append` or `merge`. |
| `safety_lag_seconds` | no | Longest time a source transaction may stay open, so a row whose transaction is still open is read by the next run instead of skipped ([ADR 0128](/project/adrs/0128-stream-read-consistency-and-types/)). A time cursor's window ends this long before the source's clock; an integer cursor waits up to this long for the transactions writing to the table to end, and the plan fails past it. Default `60`. Only with `cursor_column`. |
| `on_schema_change` | no | What a new plan does when the source schema changed: `fail` (default), `add_columns` or `ignore` (dbt's name; `ignore_new` is still accepted). `add_columns` adds each new column to the Iceberg table as a nullable column at the end; rows published before read it as null. A dropped or retyped column, or a required one that became nullable, fails the plan under every setting. |
| `unknown_types` | no | What a plan does with a column whose type has no mapping in the source's or the sink's type table: `text` (default) reads it as the source's own text, with the source type recorded in the column's metadata, and `fail` refuses the column at plan time, naming it and a cast ([ADR 0128](/project/adrs/0128-stream-read-consistency-and-types/)). |
| `on_bad_value` | no | What a read does with a value its column cannot hold, such as a Postgres `'infinity'` date or a `NaN` in a `numeric(p,s)` column: `fail` stops the data task naming the column and the row, and a retry fails the same way; `rescue` keeps the row, leaves the column null and puts the value's text in the `_rescued_data` column, a JSON object of column name to text, counted in the task's `values_rescued` metric and in one warning line. The default is the source's: `fail` for Postgres. `rescue` adds `_rescued_data` to the sink's schema, so set it before a stream's first load: turning it on or off for a table already published fails the plan, and a new sink path is the way out; a transform that wants the rescued values selects that column ([ADR 0128](/project/adrs/0128-stream-read-consistency-and-types/)). |
| `data_tasks` | no | How many data tasks read the stream in parallel pods, `1` (default) to `64`. See [parallel data tasks](#parallel-data-tasks). |

Both connections are declared for the stream's tasks by the compiler, so
you do not need to list them under `connections:`. The sink decides what a
mode can promise: a sink that can only deliver at least once refuses
`merge` and `cursor_column` at compile. Parquet, the first sink, publishes
each load in one conditional write, so `replace` and `append` are exactly
once for a reader that follows its log. It has no merge by key yet, so a
`merge` stream to Parquet is refused at compile with
`there is no sink for format "parquet" in mode "merge"`. Postgres merges
by key in the publish transaction: a run whose rows hold one key twice, or
a null key, fails its commit with the target untouched, and a batch merge
never deletes a row.

That conditional write is a create only put (`If-None-Match: *` on S3),
so the sink's store must refuse to create an object that already exists.
Every plan checks it before reading a row: it creates a small probe
object under the sink path's `_dexaflow/probe/` twice, deletes it, and
fails when the store accepted the second create, since such a store would
let two commits both publish and one would be lost. A probe a failed plan
leaves behind goes with the retention sweep. Stores known to pass
the check: Amazon S3, Google Cloud Storage, a local folder, RustFS and
LocalStack. Any other S3 compatible store passes or fails it on its first
plan. A sink that publishes through an [Iceberg REST
catalog](#publishing-through-an-iceberg-rest-catalog) writes no metadata
file: the catalog's commit is the conditional write, so its store gets no
probe.

Clearing a stream's plan task starts a new load. What that load does is the
mode's rule: `replace` swaps the previous load's data, `merge` is
idempotent by key, and `append` plans from the cursor the sink holds, so a
cleared plan whose run already published reads only what arrived since,
and one whose run had not yet published replaces that run's load before it
lands: the older plan's commit is refused
([ADR 0127](/project/adrs/0127-stream-commit-and-retry/)). A window
starts at the stored cursor and rereads nothing, for a time cursor too: the
safety lag holds back only its upper bound
([ADR 0128](/project/adrs/0128-stream-read-consistency-and-types/)).

The sink records which stream published last, with its mode and cursor
column, and a plan refuses to start from what another one stored: a stream
switched from `replace` to `append`, a new `cursor_column`, or a second
stream writing to the same `sink.path` would load rows twice or never. The
run fails with a message naming both, and the fix is a new `sink.path`. A
full refresh (`mode: replace` with no cursor) of the same stream may follow
any mode, because it replaces everything and reads no cursor. `dexaflow compile` and
`dexaflow validate` refuse a stream that breaks a rule above and name the
field, for example `streams.orders.unique_key is required when mode is merge`.

**An integer cursor is safe only when the insert itself takes the value.**
Before it reads, the plan waits for the transactions that are writing to
the table, so a row whose `INSERT` is still open is read by the next run.
That covers an identity column and a column whose default calls
`nextval()`: the value is taken inside the `INSERT`, after it locked the
table. A value taken before the `INSERT` is not covered: `nextval()`
called on its own first (the way several ORMs allocate ids), ids handed
out in blocks by a pool, or ids made by the application. Such a row can
commit below the cursor a run already stored, and no later run loads it.
For a table whose ids are allocated that way, use a time cursor, a
`timestamptz` column the insert or update sets, with a
`safety_lag_seconds` longer than the longest transaction.

## Loading into BigQuery

`format: bigquery` loads a stream into a BigQuery table through a Google
Cloud connection (`google_cloud_platform`). Data tasks write Parquet files
under `sink.path` in the connection's bucket, and the commit loads them into
a staging table with a load job, then publishes them into `sink.table` in
one BigQuery transaction that also records the commit and the cursor, so
`replace` and `append` are exactly once
([ADR 0127](/project/adrs/0127-stream-commit-and-retry/)). Load jobs from
Cloud Storage use the free shared pool; the publish is a query, billed by
the bytes it reads.

```yaml
streams:
  orders:
    source:
      connection: warehouse_pg
      table: public.orders
    sink:
      connection: gcp
      path: staging/orders/
      format: bigquery
      table: lake.orders
      partition_by:
        field: created_at
        granularity: day
      cluster_by: [customer_id]
    mode: append
    cursor_column: updated_at
```

The connection gives the billing project (`project` extra, or the project of
`sink.table` when it names one) and the dataset location (`location`).
`partition_by` and `cluster_by` use dbt's names
([ADR 0134](/project/adrs/0134-stream-configs-use-dbt-names/)) and lay the
table out when the first publish creates it; the column type comes from the
rows, so there is no `data_type`. A table that already exists with another
layout fails the commit and is left as it is: use a new table to change it.

A source `timestamp` without a time zone lands in BigQuery as a `TIMESTAMP`,
its value read as UTC: a wall clock value such as `2026-12-31 09:00` in a
Sao Paulo database shows as `09:00 UTC`, not as local time. Convert it in
the source query, or store `timestamptz`, when the zone matters. A table
that already holds such a column as `DATETIME` is refused at plan time.

## Publishing through an Iceberg REST catalog

Without a catalog, the table is the Iceberg metadata files in the bucket,
which engines that accept a table location or a metadata file read. Engines
that only open tables through a catalog (Polaris, Lakekeeper, Nessie and
the managed catalogs of the warehouses) need the table in that catalog. Name
it under `sink.catalog`:

```yaml
streams:
  orders:
    source:
      connection: warehouse_pg
      table: public.orders
    sink:
      connection: lake
      path: sales/orders
      catalog:
        connection: lake_catalog
        namespace: sales
        table: orders
```

The catalog's connection has `conn_type` `iceberg_rest`. Its host is the
catalog's base URI (the part before `/v1`), its login and password are an
OAuth2 client id and secret, or its `token` extra is a bearer token. Other
extras: `warehouse`, `scope`, `oauth2_server_uri`, `sslrootcert` (the PEM
text of a private CA), `maintenance` (`engine` or `catalog`), `catalog`
(the catalog's profile, see below), `billing_project` (BigLake only, sent
as `x-goog-user-project`), `location` and `credentials` (both below), and
`unreferenced_days` (below).

A catalog that gets a credential (a token, a client id and secret, AWS
keys) is reached over `https` only, and so is its `oauth2_server_uri`;
plain `http` is allowed to a loopback address (`127.0.0.0/8`, `::1`,
`localhost`) for an emulator. The same holds for the storage endpoint a
catalog vends keys for.

With a catalog, the catalog is the only pointer to the table. The plan task
creates the table in the catalog when it does not exist, at the location the
sink connection and `sink.path` name (or where the catalog chooses, see
below), before any data is written there, and proves it can commit to it. The commit task publishes each load in one
catalog commit that holds only if the table is still at the snapshot the
plan saw, so `replace` and `append` stay exactly once. A commit whose answer
is lost (a timeout, or a 500, 502 or 504) is read back from the catalog
before it is retried, so it is never applied twice.

`location` says where a new table goes: `sink`, at the sink connection and
`sink.path`, or `catalog`, where the catalog chooses (the create then names
no location, and every task after the plan writes under the location the
catalog records). The catalog's profile decides when it is absent.

`credentials` says whose keys write the data files: `connection`, the
default, the sink connection's keys, which must reach the table's location
(with `location: catalog`, the catalog must place it in the sink
connection's bucket); or `vended`, short lived keys the catalog vends for
the table (`X-Iceberg-Access-Delegation: vended-credentials`), fetched again
before they expire, so a stream runs past their lifetime. Vended keys are
read for S3 locations in this build.

`glue` and `s3tables` take no token: every request is signed with AWS
SigV4 (signing name `glue` or `s3tables`). The login and password are the
access key pair, with the `aws_session_token` extra for temporary keys;
without them, the pod's keys apply (EKS web identity, the container
credentials endpoint or the instance metadata, as for an S3 sink). The
region comes from the host (`glue.<region>.amazonaws.com`), or from the
`region_name` extra.

Each credential goes only to a host the connection names:

| Credential | Sent to |
| --- | --- |
| `token`, or the token from the client id and secret | the catalog host, and only the catalog host |
| client id and secret | the token endpoint: `oauth2_server_uri`, else the catalog host |
| AWS keys, the connection's or the pod's | the catalog host, as SigV4 signatures |
| keys the catalog vends | the storage endpoint the catalog names for those keys |
| the sink connection's keys | the sink connection's own store |

The engine takes no host from a catalog answer for its own credentials: the
configuration answer sets only the path prefix and the endpoint list, and a
store the catalog names gets only the keys the catalog vended for it.

`maintenance` says who expires old snapshots and removes the files they no
longer name. With `engine`, the commits expire snapshots past the retention
and the engine's cleanup removes unreferenced files; do not turn on the
catalog's own snapshot expiry or orphan file removal for the table. With
`catalog` (for a catalog that does not let outside writers remove files, or
whose operator runs maintenance), the engine expires nothing and deletes no
file under the table. When `maintenance` is absent, the catalog's profile
decides: `catalog` where the catalog runs maintenance itself, `engine`
elsewhere.

### Catalog profiles

Each catalog refuses different things, so the plan task checks the stream
against the catalog's profile and fails before any data is written. The
profile comes from the catalog's URI, or from the `catalog` extra when the
URI is not the vendor's own (a private endpoint, a proxy). A `catalog`
extra that contradicts the profile the URI shows (`generic` on a Unity
Catalog URI, say) is refused:

| `catalog` | Found from | Maintenance | Names | Namespace levels | Refused types | Row level deletes | Sign in |
|---|---|---|---|---|---|---|---|
| `generic` (Polaris, Lakekeeper, Nessie) | any other URI | `engine` by default | as given | any | none | all | none, token, client id and secret |
| `horizon` (Snowflake Horizon Catalog) | `*.snowflakecomputing.com/polaris/api/catalog` | `catalog` only | upper case | one | none | position, deletion vectors | token, client id and secret with scope `session:role:<ROLE>` |
| `unity` (Databricks Unity Catalog) | `/api/2.1/unity-catalog/iceberg-rest` | `catalog` only | lower case | one | `uuid`, `fixed`, `time` | deletion vectors | token, client id and secret |
| `glue` (AWS Glue) | `glue.*.amazonaws.com` | `engine` by default | lower case | one | none | all | AWS SigV4 |
| `s3tables` (Amazon S3 Tables) | `s3tables.*.amazonaws.com` | `catalog` only | lower case | one | none | all | AWS SigV4 |
| `biglake` (Google BigLake) | `biglake.*.googleapis.com` | `engine` by default | as given | one | none | all | token |

Limits of this build, which the plan names when a stream meets them:

- `horizon`, `unity`, `s3tables` and `biglake` choose the location of a new
  table themselves (Horizon refuses one in the create, BigLake adds a random
  suffix), so `location: sink` is refused there; `glue` needs one in the
  create, so `location: catalog` is refused there.
- Vended keys are read for S3 only; a table on Google Cloud Storage or Azure
  needs `credentials: connection` for now. `s3tables` vends none.

A catalog that removes unreferenced files on its own schedule may remove a
data task's files before the commit names them. For those catalogs the
commit publishes no file older than half that age, and fails the attempt
instead (a rerun writes the files again), so the catalog never removes a
file the table names. The age is the documented default: 3 days for
`s3tables`, 7 days for `unity` (`delta.deletedFileRetentionDuration`), 14
days for `horizon` (the lowest minimum file age of its orphan file
deletion). Set `unreferenced_days` on the connection when the table is
configured otherwise, or for another catalog that removes such files. A
cursor longer than 4 KiB is kept in a sink record that no snapshot names,
so the plan refuses it on those catalogs before any data task runs. A
table that already holds such a cursor, from a build before this check,
fails the next plan once the catalog removed that record: reset the
stream's cursor (a replace, or a new table).

## Source connections

A Postgres source requires TLS and checks the server: the connection's
`sslmode` extra is `verify-full` (the default, the certificate must chain to
a trusted root and name the host), `verify-ca`, or `disable` for a network
you trust. `require`, `prefer` and `allow` encrypt without checking who
answers, so they are refused. The trusted roots are the public ones unless
the `sslrootcert` extra names others, as the PEM text itself (the way a
Google key travels in `keyfile_dict`) or as the path of a file inside the
task's pod.

A managed Postgres usually presents a certificate from its provider's own
CA, which the public roots do not know. Put that CA in the connection:

```json
{
  "sslmode": "verify-full",
  "sslrootcert": "-----BEGIN CERTIFICATE-----\nMIIE...\n-----END CERTIFICATE-----\n"
}
```

- **Amazon RDS and Aurora**: the certificate names the instance endpoint,
  so connect by the endpoint's host name with `verify-full` and the RDS CA
  bundle for the region, from the AWS guide to SSL/TLS with RDS.
- **Google Cloud SQL**: download the instance's server CA certificate
  (`server-ca.pem`). Connect with `verify-full` by a host name the
  certificate holds; when it names no host you can connect by, as with a
  private IP address, use `verify-ca`.
- **Azure Database for PostgreSQL**: connect by the server's host name with
  `verify-full` and the root certificates Microsoft lists for the service.

`verify-ca` checks that the certificate chains to the CA you gave, its
dates and signatures, but not the host name, so it needs `sslrootcert`:
with the provider's own CA only that provider's servers pass, where with
the public roots any site's certificate would.

## Loading into Postgres

`format: postgres` loads a stream into a table on a Postgres connection
(`postgres`). Each data task copies its rows with binary `COPY` into an
unlogged stage table of its own beside `sink.table`, and the commit
publishes them in one transaction that also records the commit and the
cursor, so every mode is exactly once
([ADR 0127](/project/adrs/0127-stream-commit-and-retry/)). There is no
`sink.path`.

```yaml
streams:
  orders:
    source:
      connection: app_pg
      table: public.orders
    sink:
      connection: analytics_pg
      format: postgres
      table: analytics.orders
    mode: merge
    key: [id]
    cursor_column: updated_at
```

The first publish creates the table from the rows' columns and, for
`merge`, a unique index on `key`. A table that already exists keeps its
own definition: the plan refuses it when a column is missing, extra, or of
a type that would lose values (a narrower integer or scale, `timestamptz`
into `timestamp`, a bounded `varchar`), and a `merge` into one without a
unique index on exactly the key columns fails the commit. The sink keeps
its head, log and marker tables in the same schema, named
`_dexaflow_<table>_<hash>_...`, and the stage tables there too unless the
connection's `stage_schema` extra names another schema; the connection's
role needs `USAGE` and `CREATE` on those schemas and `SELECT`, `INSERT`,
`UPDATE` and `DELETE` on the table. Stages left by runs that never
committed are dropped after the connection's `retention_hours` (a week by
default).

Stage tables are unlogged, so a crash or a failover of the server empties
them: the commit then fails as stale and the plan runs again, never
publishing part of a run. `replace` deletes and inserts in one transaction,
so readers never see an empty table, but it writes write ahead log of about
three times the data and leaves the old rows for autovacuum.

## Parallel data tasks

`data_tasks: N` gives a stream N data tasks instead of one, fixed when the
DAG compiles, so the scheduler sees ordinary tasks and needs no change
([ADR 0126](/project/adrs/0126-native-engine-runtime/)):

```yaml
streams:
  orders:
    source:
      connection: warehouse_pg
      table: public.orders
    sink:
      connection: lake
      path: orders/
    mode: append
    cursor_column: updated_at
    data_tasks: 4
```

The stream's group then holds `orders.plan`, `orders.data_0` to
`orders.data_3` and `orders.commit`. Each data task waits for the plan, and
the commit waits for all of them. At run time the plan cuts the source into
splits and spreads them over the data tasks, the largest first to the least
loaded one. A data task the plan gave no split skips itself and shows as
skipped; the commit runs once none of its data tasks failed
(`none_failed_min_one_success`), checks that every data task that got
splits returned its files, and publishes all of them in the sink's one
atomic step, so a reader that follows the sink's log sees the load whole or
not at all ([ADR 0127](/project/adrs/0127-stream-commit-and-retry/)). A
failed data task stops the commit.

Every data task reads the one view the plan fixed
([ADR 0128](/project/adrs/0128-stream-read-consistency-and-types/)).
Spreading splits over pods is only safe when that view can be read from any
pod and any retry: a durable snapshot, a bounded window on `cursor_column`,
or files listed at plan time. A retry of a data task then reads the same
view. A view that lives in one database transaction (a session snapshot)
cannot leave its pod or survive a retry: the stream then reads on one data
task, as ADR 0128 says. The plan gives every split to `orders.data_0`, which
reads them over parallel connections inside its transaction, the other data
tasks skip, and a retry takes a new snapshot, which the commit protocol
keeps consistent. Which view a run gets is the source connector's choice,
made at plan time; for the Postgres source a full refresh (no
`cursor_column`) is a session snapshot, so `data_tasks` above 1 only adds
pods that start and skip. An incremental stream with `data_tasks` above 1
reads a bounded window instead, cut into key ranges of an integer cursor, so
its splits spread over the data tasks. A split is about a gigabyte, so a
small window still reads on one data task; a time cursor is no split key,
so its window reads on one data task too.

Each data task holds its own source connections, so N data tasks can open N
times the connections of one. In `dexaflow local`, which has no pools, the
plan spreads the splits over at most as many data tasks as the connection's
limit allows and splits the limit between them, so together they never open
more than it. `pool` and `pool_slots` set on `stream(...)` reach every data
task, and a `tasks:` override of `orders.data` applies to each of them
before an override of one of them by its own id, such as `orders.data_2`.

Changing `data_tasks` renames the data tasks: going from 1 to 4 turns
`orders.data` into `orders.data_0` and adds three new ids, which start
without history in the grid. For a stream placed with
`stream(...)` and `depends_on_past=True`, a new data task waits forever on
its missing instance in the previous run unless
`ignore_first_depends_on_past=True` is set too, so set it before you change
the count. Do not mark a held data task success by hand: it would
return no files, and the commit refuses to publish without them.

## The SQL of a stream

The transform is optional, and it can come from one of three places:

1. inline, as `transform.sql`;
2. a file relative to `dexaflow.yaml`, as `transform.sql_file`;
3. by convention, the file `streams/<name>.sql` next to `dexaflow.yaml`,
   when the stream has no `transform` block.

Giving the SQL in two places at once (a `transform` block and a
`streams/<name>.sql` file) is a compile error, so a reader of the project
always knows which SQL runs. The compiler reads the file and carries its
text in `dag.json`, in the stream's definition, which `dag.json` stores once
per stream:
changing it makes a new DAG version, and nothing reads the project again at
run time. A file must stay inside the project (a link
that leads out of it is refused), must not be empty, and is limited to
256 KiB. The same limit applies to inline `transform.sql` and to
`source.query`.

The SQL is one `SELECT` over the table `source`, which holds the rows the
source reads, for example:

```sql
SELECT id, amount * 100 AS amount_cents, lower(email) AS email
FROM source
WHERE status <> 'deleted'
```

It runs row by row: projections, filters, casts, scalar functions, aliases
and nested selects of those. A stream reads its table in splits, in any
order and in batches of any size, so a query that needs several rows at
once (an aggregate, `DISTINCT`, a window function, `ORDER BY`, `LIMIT`, a
join, a union or a subquery) is refused when the plan task runs; compute it
in a view the source reads, or in a task after the stream over the table
it published. A function whose result is not fixed by its arguments, such
as `random()` or `now()`, is refused too, because the retry of a data task
must load the same rows. The plan task
checks the SQL against the source's columns, so a query that cannot run
fails the run before any row is read.

## A project with only streams

A project with streams and no `dag.py` is complete: its streams are the DAG,
in name order and independent of each other. `dexaflow compile` builds its
`dag.json` in Go, with no Python parser, so it compiles and deploys on a
machine with no Python installed. The DAG fields a `dag.py` would declare go
in the `dag:` block of `dexaflow.yaml`:

| Field | Default | Meaning |
|---|---|---|
| `dag.schedule` | none (run on demand) | A cron expression or a preset such as `@daily`. |
| `dag.start_date` | none | `YYYY-MM-DD` (midnight UTC) or an RFC 3339 timestamp. |
| `dag.catchup` | `false` | Whether missed schedule slots run. |
| `dag.max_active_runs` | `1` | Two active runs of one stream cannot both commit, so a second one would only fail at its commit. More than 1 is refused when a stream is incremental. |

The `dag:` block is refused in a project that has a `dag.py` or a `dbt:`
block, which declare these fields their own way (`DAG(schedule=...)`,
`dbt.schedule`). A top-level `schedule:` is still an unknown key. The UI's Code view of a
streams-only DAG shows its `dexaflow.yaml`.

## Streams inside a dag.py

A `dag.py` places a stream with `stream(name)`, the way it places a dbt
project with `dbt_group(name)`:

```python
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from dexaflow import stream

with DAG("mixed", schedule="@daily"):
    prepare = BashOperator(task_id="prepare", bash_command="echo ready")
    report = BashOperator(task_id="report", bash_command="echo done")
    prepare >> stream("orders") >> report
```

The compiler replaces `stream("orders")` with the stream's tasks: the
plan waits for `prepare`, and `report` waits for the commit. Of what you set
on `stream(...)`, the trigger rule goes to the plan, `pool` and `pool_slots`
go to every data task, each of which opens its own source connections, and the retries,
retry delays, execution timeout, `depends_on_past`, `wait_for_downstream`
and `ignore_first_depends_on_past` go to all three. Nothing else set on it
is carried; use `tasks.<name>.<role>` in `dexaflow.yaml` for the rest. A
task `on_failure_callback` (often inherited from `default_args`) cannot run
on a stream task, which runs no Python, so `dexaflow compile` prints a
warning for it; the DAG's own `on_failure_callback` and `alerts:` still
fire when a stream task fails.

Two active runs of one stream cannot both commit, so a DAG file that sets no
`max_active_runs` and places a stream gets 1, and one that sets more than 1
is refused when any stream it places is incremental (`cursor_column`). Every stream in `streams:` must be placed exactly once,
and every placed stream must be declared, so a stream never drops out of a
DAG unnoticed.

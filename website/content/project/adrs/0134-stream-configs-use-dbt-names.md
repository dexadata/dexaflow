---
title: "ADR 0134: stream and model settings use dbt's names where the concept is the same"
linkTitle: "0134 · dbt names for settings"
weight: 1340
description: "ADR 0134: a setting of a stream (and of any later model kind) that means what a dbt model config means takes dbt's name and shape. The first settings under this rule are the BigQuery sink's partition_by and cluster_by. Dataform's free SQL partitionBy is not adopted."
---

**Status:** Accepted (2026-12-30)
**Date:** 2026-12-30
**Relates:** ADR 0112 (dbt artifacts), ADR 0126 (Dexa Engine), ADR 0127 (stream commit and retry), #2959

## Context

Streams ([ADR 0126](/project/adrs/0126-native-engine-runtime/)) are declared in
`dexaflow.yaml`, and the people who write them often write dbt models in the
same project ([ADR 0112](/project/adrs/0112-dbt-artifacts-with-the-dag-version/)). The BigQuery sink
(#2959) needs to say how the table it creates is partitioned and clustered.
dbt and Dataform already have settings for this, with different shapes:

- dbt BigQuery: `partition_by: {field, data_type, granularity}` and
  `cluster_by` (a column or a list of up to four), checked fields.
- Dataform: `bigquery.partitionBy`, a free SQL expression, and
  `clusterBy`, a list.

A third set of names would make a reader of both files translate between
them, and a free SQL expression cannot be checked before the warehouse runs
it.

## Decision

1. A setting of a stream that means what a dbt model config means takes
   dbt's name and shape. A setting dbt has no concept for (such as
   `cursor_column` or `safety_lag_seconds`) keeps a name of its own.
2. Where the engine can learn a part of the dbt setting itself, that part is
   left out instead of asked for, and is never a second source of truth.
3. The BigQuery sink takes, under `sink`:
   - `partition_by: {field, granularity}`, with `granularity` one of
     `hour`, `day` (the default), `month`, `year`. dbt's `data_type` is not
     taken: the type of `field` comes from the rows the stream loads (a
     `DATE` or a `TIMESTAMP`/`DATETIME`), and a column of another type, a
     column the rows do not have, or hour partitions of a date are refused
     before any load job runs.
   - `cluster_by: [column, ...]`, one to four columns.

   Both lay the table out when the first publish creates it. A table that
   already exists laid out otherwise fails the commit with a message naming
   both layouts; the sink never alters or recreates a table.
4. Dataform's free SQL `partitionBy` is not adopted.
5. The stream settings that already exist and diverge from dbt are
   aligned as follows, each in its own change while streams are
   experimental, with the current spelling kept as an alias:

   | Today | dbt | Change |
   |---|---|---|
   | `on_schema_change: add_columns` | `append_new_columns` | keep `add_columns`: dbt's value also keeps a column dropped at the source and fills it with nulls, while ours fails on a dropped or retyped column; adopt the dbt name only with the change that tolerates dropped columns |
   | `on_schema_change: ignore_new` | `ignore` | rename, keep `ignore_new` as an alias |
   | `on_schema_change` default `fail` | default `ignore` | keep `fail`: a stream that silently drops a new column loses data |
   | `on_schema_change: sync_all_columns` | exists | refused until a sink can drop columns |
   | `key` | `unique_key` | accept `unique_key`, keep `key` as an alias |
   | `mode: append`, `mode: merge` | `incremental_strategy` values of the same names | keep the values; `mode` is not renamed, because it also holds `replace` |
   | `mode: replace` | no strategy: a `table` materialization | keep, documented as dbt's `table` |

   `cursor_column` and `safety_lag_seconds` keep their names: dbt's
   closest settings (`event_time`, `lookback` of microbatch) mean a time
   column and a count of batches, while a cursor may be an integer and the
   lag is a duration.

## Consequences

- A dbt user reads a stream's BigQuery layout without a table of
  translations, and a layout mistake is caught by `dexaflow compile` or by
  the plan instead of by the warehouse.
- Integer range partitioning, ingestion time partitioning, `copy_partitions`,
  `partition_expiration_days`, `require_partition_filter` and a single
  string for `cluster_by` are not supported yet; when they are, they take
  dbt's names and shapes (`range: {start, end, interval}`,
  `time_ingestion_partitioning` and the option names).
- Changing a stream's layout needs a new table: the sink reports the
  mismatch and leaves the old table as it is.

---
title: "ADR 0136: a stream's commit returns a small public value that names where the rows landed, and the plan and data values stay internal"
linkTitle: "0136 · Stream return values"
weight: 1360
description: "ADR 0136: the return values of a stream's tasks. Rows never pass through XCom; the commit value is a closed, versioned, public record of the publish (destination, rows, cursor, outcome); the plan and data values are internal; a run with nothing new commits nothing and succeeds; every value has a byte limit."
---

**Status:** Proposed
**Date:** 2026-12-31
**Relates:** ADR 0127 (changes the commit's skip and edges; dated notes there point here), ADR 0006 (XCom store, size limit and lifetime), ADR 0048 (the control plane interprets no user supplied value), ADR 0099 (public contracts and deprecation), ADR 0126 (engine runtime, a stream is a task group), ADR 0127 (commit protocol, return values as the only channel), ADR 0128 (read consistency and types), ADR 0129 (connector contract), ADR 0134 (dbt vocabulary)

## Context

ADR 0127 items 2 and 4 made return values the only channel between a
stream's tasks: the plan returns its generation and the connector's plan,
each data task returns its done marker, the commit reads both. The code
follows it (`engine/crates/dexaflow-engine/src/stream/values.rs`: one
JSON object per task tagged `dexaflow_stream`, with one `VALUE_VERSION`
shared by the three, and data and commit refuse a value of another
version). Rows are never in a return value; they go to staging in the
sink's own storage.

What ADR 0127 left open is what a task **after** the stream may rely on:

- **The commit does not say where it wrote.** `CommitOutput` holds the
  stream name, the commit id, `applied` or `already_applied`, the rows and
  a count of cleaned objects. A Python, dbt or SQL task downstream must
  already know the bucket, the table or the metadata file to read, and
  cannot read the snapshot the commit just made.
- **No field is marked public.** The three values are shown in the UI's
  XCom tab like any other, so users will read the plan's splits or the
  data markers, and every change to those becomes a break nobody planned.
- **A run with nothing new skips downstream.** When nothing is past the
  stored cursor the plan returns `publish: false` and the data and commit
  tasks exit 99 as skipped. The compiler wires the stream's downstream
  tasks to the commit (`internal/streams/compile.go`), so every downstream
  task with the default `all_success` rule is skipped too: a report or a
  dbt model after an incremental stream silently does not run on a quiet
  hour.
- **The stream's task id returns nothing.** In `dag.py` the stream is the
  placeholder `stream("orders")`, whose task id is `orders` (or
  `grp.orders` inside a task group). The compiler replaces it with
  `<id>.plan`, `<id>.data` (or `<id>.data_0` to `_N-1`) and `<id>.commit`,
  and rewrites only the dependency edges to the commit:
  `xcom_pull(task_ids="orders")` and `stream("orders").output` find no
  value.
- **No byte limit of its own.** The control plane refuses an XCom value
  over 256 KiB (`internal/xcom`, ADR 0006). The plan value grows with the
  connector's plan and its `assignment`, which lists every split index: a
  Postgres plan has at most one split per reader, but an object storage
  source that lists files, or a CDC snapshot that lists chunks, can pass
  the store's limit and fail the plan late, with a storage error instead
  of a contract error.

## Decision

1. **Rows never pass through XCom.** A stream task's return value carries
   control information only: ids, locations, counts, cursors, times and
   outcomes. No row, sample value, column statistic, credential, token,
   signed URL, URI with user info, query string or fragment, or catalog
   endpoint is ever part of one. The single exception is the cursor of
   item 7, a value of the cursor column, which the stream can reduce to a
   digest. The value is visible to anyone who may read the DAG's XCom (the
   UI's XCom tab, the REST API), so bucket, path and table names are too;
   that is why the field set of item 4 is closed.

2. **Three values, two audiences.** The plan, data and commit values keep
   the shape of `values.rs`: one JSON object tagged
   `dexaflow_stream: plan | data | commit`, with a `version`.
   - The **plan** and **data** values are **internal**: the engine writes
     and reads them, and nothing else may. They may change in any minor
     (item 8). The reference page says so, and the UI shows them like any
     XCom.
   - The **commit** value is **public**: the record of what the stream
     published, for tasks downstream. Its fields are a closed set
     (item 4), documented in the reference, and changed only under item 8.

3. **The stream's task id reads the commit value.** This is a Dexaflow
   extension; Airflow resolves no such alias.
   - The alias is keyed by the placeholder's task id (`orders`, or
     `grp.orders` inside a task group), never by the bare stream name.
   - One value is stored, under `<id>.commit`. The compiler records the
     alias in `dag.json`, and its expansion rewrites the task's XCom input
     mapping and XCom ancestors to `<id>.commit` along with the dependency
     edges, so `stream("orders").output` passed to a task works. This is a
     structural rewrite of the compiled DAG, done from `dag.json`; no
     component reads the value to resolve it (item 11).
   - At run time `xcom_pull(task_ids="<id>")` reads the value of
     `<id>.commit`: the alias is resolved when the value is read, for a
     single id, for each id of a list and for ids built at run time. Only
     the key `return_value` has the alias; another key under `<id>` finds
     nothing. The REST API and the UI show the value only under
     `<id>.commit`.
   - A `trigger_rule` the user sets on the placeholder applies to the
     plan task; the commit's rule is fixed by item 5.
   - The compiler warns when a string literal in `xcom_pull` names a plan
     or data task of a stream.

4. **The public commit value.** It carries exactly these fields:

   | Field | Type | Meaning |
   |---|---|---|
   | `dexaflow_stream` | `"commit"` | The role tag. |
   | `version` | integer | The public value's version (item 8). |
   | `stream` | string | The stream's name in `dexaflow.yaml`. |
   | `outcome` | `applied`, `already_applied`, `nothing_new` | What this attempt did (items 5 and 6). |
   | `superseded` | boolean | A later generation has published since the publish this value describes. |
   | `commit_id` | string | The generation's deterministic commit id (ADR 0127 item 5). |
   | `mode` | `replace`, `append` | The load mode of the publish. A mode a sink adds later (`merge`) adds its value here. |
   | `rows`, `files`, `bytes` | integer | What the generation added to the destination, never the table's total; `0` for `nothing_new`. For mode `merge`, `rows` counts the rows the generation inserted, updated and deleted together (deletes only with log capture); separate counts, if added later, are new fields. |
   | `committed_at` | string | RFC 3339 UTC time of the publish (Iceberg snapshot `timestamp-ms`, BigQuery head row commit time); for `nothing_new`, that of the head the plan read. |
   | `cursor` | object or null | Incremental streams only (item 7); null for a full refresh. |
   | `destination` | object | Where a reader finds the data (below). |
   | `watermark` | string or null | RFC 3339 UTC time up to which the destination is complete, set only by captures and sinks that know it (item 9). |

   `destination` is a closed object per sink format. Every one has
   `format` and `address`, the one string a reader passes to its own
   client. Iceberg snapshot ids are 63 bit integers, so they are decimal
   **strings**, which JSON readers in JavaScript or Go `interface{}` do
   not round.

   | `format` | `address` | Other keys |
   |---|---|---|
   | `iceberg` (Parquet files, the create only metadata pointer of ADR 0127) | URI of the metadata file of the publish | `location` (table root URI), `snapshot_id`, `parent_snapshot_id` (string or null), `schema_id` |
   | `iceberg` through a REST catalog | the dotted identifier `ns1.ns2.table` that Spark and Trino take | `connection` (the Dexaflow connection id), `warehouse`, `namespace` (array of levels, the unambiguous form), `table`, `location`, `snapshot_id`, `parent_snapshot_id`, `schema_id` |
   | `bigquery` | `project.dataset.table`, unquoted; SQL quotes the whole address in backticks | `project`, `dataset`, `table`, `region` (the BigQuery location) |

   A sink added later adds its row to this table in its ADR or connector
   page before it ships. A URI is the storage URI the sink connection
   resolves (`gs://`, `s3://`, `file://`). The commit value of today moves
   to this shape; `cleaned` leaves it and stays a log field and span
   attribute.

5. **Nothing new is a successful commit.** When the plan finds nothing
   past the stored cursor it still returns `publish: false`, records the
   head it read in its value, and the data tasks still skip with exit 99.
   The commit task does not skip: it reads the sink's head, publishes
   nothing, does not move the head or the cursor, and succeeds with
   `outcome: nothing_new`, `rows: 0` and the destination and cursor of
   the head the plan read (`cursor.from` equals `cursor.to`). If the
   sink's head moved since the plan read it (another run published, or the
   commit was cleared days later), the commit still succeeds, describes
   the head the plan read and sets `superseded: true`: it publishes
   nothing, so nothing can be lost or repeated. ADR 0127 item 6's conflict
   error stays for a generation with `publish: true` only.

   For this the commit depends on the plan directly as well as on every
   data task, and its trigger rule is `none_failed_min_one_success` for
   every stream (today it is the default rule with one data task):
   - plan succeeded, data tasks skipped: the commit runs (`nothing_new`);
   - plan skipped by a branch upstream: every upstream skipped, so the
     commit skips and passes the skip on, as today;
   - any upstream failed: the commit is `upstream_failed`.
   With `publish: true` the marker check of ADR 0127 item 4 still refuses
   a missing marker. A downstream task that should run only on new rows
   branches on `rows` or `outcome`; skipping is its choice, never a side
   effect.

6. **Outcomes after a retry or a clear.**
   - `applied`: this attempt published; `superseded` is false.
   - `already_applied`: an earlier attempt of the same generation
     published (ADR 0127 item 6). The value describes **that** publish,
     not the head now. Its `rows`, `files`, `bytes` and `committed_at`
     come from the sink's own record of that commit, so every sink stores
     them with the commit id in its atomic step (the Iceberg snapshot
     summary, the BigQuery log row); the closed set test of item 13 checks
     that a sink does. For Iceberg the snapshot id follows from the commit
     id, and the metadata file is the one whose snapshot carries the
     commit id in its summary. If the head has moved past it, `superseded`
     is true. If the snapshot has expired, only the snapshot fields are
     null (`snapshot_id`, `parent_snapshot_id`, `schema_id`, and the
     metadata file `address` of the path pointer); a catalog identifier or
     a BigQuery table name is a table name and stays.
   - `nothing_new`: item 5.
   Any other ending is a failed task, not a value.

7. **Cursor.** `cursor` holds `column`, `from` (the head the plan read)
   and `to` (the head the commit stored), as text exactly as the sink's
   head stores them. A cursor longer than 4096 bytes is not inlined: as in
   the Iceberg head (`CURSOR_INLINE_MAX`), the value carries `from_sha256`
   and `to_sha256` in place of the text. A stream that treats its cursor
   values as sensitive sets `return_cursor: digest` and always gets the
   digests only.

8. **Versions and upgrades.**
   - **Two versions.** The public commit value gets its own
     `PUBLIC_VERSION`; the plan and data values keep the internal
     `VALUE_VERSION`. A stream task decodes only the plan and data values
     of its own stream and skips commit values, so a stream downstream of
     another stream never breaks on the other's public value.
   - **Public value.** Adding a field keeps the version, and readers
     ignore fields they do not know. Removing or renaming a field, or
     changing what one means, raises the version, happens only in a minor
     and is announced one minor ahead with a `Deprecated` changelog entry,
     the rule ADR 0099 sets for `pkg/`; during that minor the commit
     writes both the old and the new field.
   - **Internal values.** A change an older engine would misread raises
     the internal version. An engine reads its own version and the one
     before it, so a run in flight across an upgrade (plan by the old
     engine, data or commit by the new one) finishes. Anything else, a
     downgrade mid run included, fails the task as a contract error
     (exit 3) whose message says to clear the plan task, which starts a
     new generation (ADR 0127 item 2).

9. **Capture streams.** A stream that reads a change log
   (`capture: log`) returns the same commit value from each commit, with
   `watermark` taken from its stream head (the time every table is
   complete to). A log position is not a time: the continuous replication
   ADR may add a `position` field, additively, and decides which value a
   DAG downstream of a continuous capture reads, and when.

10. **Byte limits.** The engine checks each value before it writes the
    result file:
    - the commit value is at most 16 KiB, a data value at most 4 KiB (its
      marker is a URI); over either is a contract error, which only a
      sink bug can cause;
    - a plan value is at most 64 KiB. When the fields that grow with the
      source (the connector's plan, the `assignment`, and the table schema
      a sink fixes at plan time for its data tasks) make it larger, the
      plan task writes all of them, together, to staging under its
      generation
      (`<staging>/<stream>/<generation>/plan.json`, create only; a plan
      retry is a new generation, so the create never meets an older
      `plan.json`), and the
      value carries `plan_ref` with its URI, `sha256` and `bytes` in their
      place. Data and commit tasks verify the hash before they use it.
      The object lives and dies with the generation's staging, so the
      commit's cleanup and the retention sweep of ADR 0127 item 9 reclaim
      it. A data task cleared after the commit cleaned that staging fails
      as a contract error saying the generation is committed and to clear
      the plan for a new one.
    The limits keep every stream value far below the store's 256 KiB, and
    a commit's upstream (one plan and up to 64 data values) rides in the
    engine's task file, which has no environment limit.

11. **The control plane does not interpret them.** It stores and forwards
    stream values like any XCom (ADR 0048): it reads no field and makes no
    decision on `outcome`. Only the compiler (the alias of item 3) and the
    engine know their shape. XCom's lifetime applies (seven days by
    default, ADR 0006): a stream task cleared after its upstream values
    expired finds no plan value and fails as a contract error, which the
    reference documents.

12. **Lineage and telemetry.** The reference maps `destination` to
    OpenLineage dataset names (namespace = the storage URI's scheme and
    bucket for Iceberg, `bigquery` for BigQuery; name = the table path or
    `project.dataset.table`), so a lineage or Airflow Asset integration
    uses those names. Emitting an Asset event per commit waits until
    Dexaflow serves Assets; when it does, the event's `extra` is this
    value. The commit span carries the public fields as attributes
    (`dexaflow.commit.outcome`, `dexaflow.commit.rows`,
    `dexaflow.destination.format`, `dexaflow.destination.address`, and so
    on), never the cursor text. A counter
    `dexaflow.stream.commits` counts commits by `outcome` and
    `destination.format`, with no address and no attribute beyond those
    the engine's metrics already carry, so green runs that loaded nothing
    show on a dashboard without opening a value.

13. **Proof.**
    - A Rust test fails the build when the serialized commit value has a
      field outside item 4's tables for its `destination.format`, or lacks
      one: the closed set is checked, not read. The same test runs each
      sink's `already_applied` path and fails when the sink cannot return
      the rows, files, bytes and publish time it stored with the commit id.
    - A golden file per sink format holds a commit value; the engine's
      tests write it and the agent's Go tests read it through the upstream
      map, so a change on either side fails one of them.
    - Compile tests: a placeholder inside a task group used through
      `.output` and through `xcom_pull`; a branch that skips the plan
      skips the commit and its downstream.
    - The kill injection suite of ADR 0127 item 13 also asserts the commit
      value of the surviving attempt: `outcome`, `rows` and `destination`
      agree with what the sink holds, and a late `already_applied` after a
      newer generation is `superseded`.
    - A plan with an `assignment` over 64 KiB spills, and its data and
      commit tasks read it back.
    - An end to end test on Local runs an incremental stream twice with no
      new rows and a Python task after it: the second commit is
      `nothing_new`, and the Python task runs and reads the value through
      `xcom_pull(task_ids="<id>")`.

## Alternatives considered

- **Return the rows, or a sample, for small loads.** Convenient for tests
  and tiny tables, and it puts user data in the control plane's database,
  in the UI and in every backup, past every retention the sink applies.
- **Make every value public.** Nothing to decide, and the plan and data
  values could never change, while they are exactly what each new
  connector and the CDC work change.
- **Keep skipping the commit when nothing is new.** Matches a sensor's
  skip, and a downstream task is skipped by default with no message about
  why. The project's rule for schedules is that a silent skip is not
  acceptable; the same holds here.
- **Rule `none_failed` on the commit without the plan edge.** Lets the
  commit run when a branch skipped the whole stream, and it then fails for
  want of a plan value: a skip turns into a failure.
- **Report the sink's current head for every outcome.** Simple, and a
  retry or a clear hours later reports a snapshot and a cursor its own
  run never published.
- **One open `destination` map with any keys a sink likes.** Easier to
  extend, and nothing stops a sink from adding a signed URL or a token
  without review. A closed set per format makes every new key a reviewed
  change.
- **Let the control plane read `rows` and skip downstream tasks when it
  is zero.** A product feature in the wrong place: it makes the control
  plane interpret a value the engine writes (ADR 0048), and the DAG
  already has branching for it.
- **Raise the XCom limit for large plans.** It moves the problem to every
  backend of the XCom store, and the plan is data the engine alone reads.

## Consequences

- A task after a stream reads the address of the data, the snapshot, the
  rows and the cursor from one documented value, under the placeholder's
  task id, with no knowledge of the generated task ids.
- A quiet run of an incremental stream is green with a visible
  `nothing_new`, and its downstream tasks run unless they choose not to.
  This changes behavior for anyone relying on the skip; streams are
  experimental and on `engine-next`, so no release ships the old one.
- Every new sink format defines its `destination` row and passes the
  closed set test before it ships; ADR 0129's connector checklist gains
  that line.
- Code that follows: `CommitReport` grows the destination and publish
  time the sink reads from its head or from the snapshot of the commit
  id, and every sink stores the counts and time with the commit id; the
  plan value records the head it read; two version constants and
  an N-1 read in `check_version`; `Upstream::of` skips commit values; the
  compiler adds the plan edge, the trigger rule and the alias with its
  XCom mapping rewrite; the XCom read resolves the alias from `dag.json`;
  the commits counter;
  the plan spill; the `return_cursor` setting.
- The reference gets a page "Stream return values" with item 4's tables,
  the lifetime note and the lineage mapping; `engine/README.md` points to
  it.
- The continuous replication ADR, the Iceberg REST catalog sink and the
  BigQuery sink use these names.

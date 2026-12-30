---
title: "ADR 0128: a stream reads one consistent view of its source and maps types by a written table, so splits and retries agree on the data"
linkTitle: "0128 · Stream read consistency and types"
weight: 1280
description: "ADR 0128: how a stream's plan task fixes what every data task reads (a snapshot or a bounded window), how splits are cut so the source is not overloaded, and the rule that every source and sink ships a type mapping table and a schema change policy."
---

**Status:** Accepted (2026-12-26)
**Date:** 2026-12-26
**Relates:** ADR 0066 (pools and slots), ADR 0126, ADR 0127, ADR 0129

## Context

A stream may read its source from several data tasks, each on its own
connection, and any of them may be retried minutes later. If each read
sees the source as it is at that moment, a row updated in between appears
twice or not at all, and no commit protocol (ADR 0127) can repair that.

The source is usually a production database that Dexaflow does not own.
A measurement on a prototype, on one machine and one table shape, showed
Postgres spending more CPU serving the extract than the engine spent
processing it, and sixteen small key range splits doubling the wall time
because each became an index scan. How the
plan cuts the work is a cost paid by someone else's database.

Types are the other quiet source of wrong data: a numeric that loses
precision, a timestamp that changes time zone, a JSON value flattened to
text.

## Decision

1. **The plan fixes the view.** The plan task records in the manifest the
   view every data task and every retry must read. A source connector
   supports at least one of:
   - *durable snapshot*: an identifier that outlives the plan pod and that
     any later connection can read at (a system change number, a table
     version, a time travel timestamp). All data tasks and retries read
     at it. If it has expired the data task fails without retry, and a
     new plan requires clearing the stream.
   - *session snapshot*: a snapshot that lives only as long as the
     transaction that exported it, as in Postgres. It cannot cross pods
     or survive a retry. A stream in this mode has one data task, which
     holds the exporting transaction and reads its splits on parallel
     connections inside it. A retry takes a new snapshot; the commit
     publishes only the winning attempt (ADR 0127), so the result is one
     consistent view.
   - *bounded window*: an upper bound fixed once at plan time on the
     cursor column (item 3). Reads select only rows at or below it. Rows
     changed while the read runs may be seen in their old or new version;
     incremental streams converge on the next run.
   - *immutable input*: files or objects listed with their versions or
     checksums at plan time.
   A connector with none of these supports one data task only.
2. **Snapshot cost is bounded.** A snapshot that pins the source (holds
   back cleanup) has a maximum age set per connection, with a conservative
   default. The plan estimates the read time and refuses a plan that
   cannot finish inside it: an incremental stream falls back to the
   bounded window, and a full refresh, which has no cursor, fails at plan
   time with the estimate.
3. **Cursor rules.** An incremental stream states its cursor column and
   one setting, the *safety lag*: the longest time a source transaction
   may stay open. The upper bound is the smaller of the highest cursor
   value seen and the source's clock minus the safety lag, so a row whose
   transaction is still open is left for the next run instead of being
   skipped forever. Each run starts at the previous bound (amended
   2026-12-30, see below). The window is exclusive at the bottom and
   inclusive at the top. Deletes at the source are not
   seen by a cursor and the documentation says so.
4. **Splits respect the source.** The plan prefers few large ranges, and
   physical ranges where the source has them, over many small key ranges.
   It never plans more concurrent reads than the connection allows. The
   limit is a pool named for the connection, which this ADR introduces as
   a convention on top of the weighted slots of ADR 0066: a data task
   takes as many slots as the connections it opens. Where pools do not
   exist (the Local edition) the limit is enforced inside the task.
   Skewed, sparse,
   null or non numeric split keys fall back to a single read rather than
   to a guess.
5. **Source cost is reported.** Where the source exposes it, the plan and
   data tasks report the source side cost of the extract next to the
   engine's own CPU and memory.
6. **A type table per connector.** Every source and sink documents a
   mapping between its types and Arrow types, covering at least: exact
   numerics and their precision and scale, timestamps with and without
   time zone, dates and times, binary, JSON, arrays and nested types,
   NaN and infinities, and invalid text encoding. A type with no lossless
   mapping is refused at plan time unless the stream names a cast.
7. **Schema is fixed at plan time.** The plan records the source schema.
   A data task that meets a different schema fails; it never guesses. What
   a new plan does with a changed schema is the stream's `on_schema_change`
   setting: `fail` (default), `add_columns`, or `ignore_new`. Dropping or
   retyping a column in the sink is never automatic.

## Consequences

- Parallel reads across pods are safe only on a durable snapshot, a
  bounded window or immutable input. The first source, Postgres,
  implements the session snapshot (one data task, parallel connections)
  and the bounded window.
- Some streams will run on one data task because their source offers
  nothing better. That is slower and correct.
- The type table is part of the connector conformance kit (ADR 0129):
  a connector passes only if every row of its table round trips.
- Long extracts from a busy database are limited by the snapshot age and
  surface as a planning error, not as source bloat.

## Amendment (2026-12-30): a sink widens types losslessly, in its own table

Item 6 holds per sink: the source maps its types to Arrow as they are, and
each sink owns the table from Arrow to its own type system, since the
answer differs per target (Iceberg has no unsigned integers; another
warehouse maps the same Arrow type its own way). A sink may widen an Arrow
type it has no exact match for to a wider one that holds every value
(for the Parquet sink: `UInt8` and `UInt16` to `int`, `UInt32` to `long`,
`UInt64` to `decimal(20, 0)`, `Decimal32` and `Decimal64` to
`decimal(p, s)`), with a checked cast, and never narrows. The schema change
rule of item 7 compares the source's Arrow types the plan recorded, never
the widened ones, so a source column that goes from `UInt32` to `Int64` is
still a retype. The engine README's sink type table is the single written
mapping, one column per sink.

## Alternatives considered

- **Independent reads per split.** It is what the prototype did, and it
  is wrong under concurrent writes.
- **Always one snapshot, no limit.** Correct, and it can hold back cleanup
  on the source for hours.
- **Share a Postgres exported snapshot across pods.** It dies with the
  exporting transaction, and the plan pod is gone before the data tasks
  start.
- **Best effort type coercion.** It hides data loss until someone
  reconciles totals.

## Amendment (2026-12-30): the safety lag is applied once

Item 3 first had each run reread from the previous bound minus the safety
lag. With the upper bound already at the source clock minus the lag, that
reread finds no new row: a row whose cursor is at or below the previous
bound was written by a transaction that began at least one lag before that
plan, so by the lag's definition it had committed and was read. The reread
only repeated the last lag of rows on every run (60 repeats per run for one
row a minute and a one hour lag), and no sink can merge them away yet.

The window of every cursor kind now starts at the previous bound,
exclusive, and the lag holds back only the upper bound. A writer whose
transactions outlast the lag, or whose clock is behind the source's, breaks
the setting either way; raise the lag for it. A second margin for clock
skew, if one is ever needed, is a separate setting that requires `merge`.
A stored cursor of another kind than the cursor column (the column's type
changed) is refused at plan time.


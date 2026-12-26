---
title: "ADR 0128: a stream reads one consistent view of its source and maps types by a written table, so splits and retries agree on the data"
linkTitle: "0128 · Stream read consistency and types"
weight: 1280
description: "ADR 0128: how a stream's plan task fixes what every data task reads (a snapshot or a bounded window), how splits are cut so the source is not overloaded, and the rule that every source and sink ships a type mapping table and a schema change policy."
---

**Status:** Proposed
**Date:** 2026-12-26
**Relates:** ADR 0066 (pools and slots), ADR 0126, ADR 0127, ADR 0129

## Context

A stream may read its source from several data tasks, each on its own
connection, and any of them may be retried minutes later. If each read
sees the source as it is at that moment, a row updated in between appears
twice or not at all, and no commit protocol (ADR 0127) can repair that.

The source is usually a production database that Dexaflow does not own.
A measurement on Postgres showed the source spending more CPU serving the
extract than the engine spent processing it, and sixteen small key range
splits doubling the wall time because each became an index scan. How the
plan cuts the work is a cost paid by someone else's database.

Types are the other quiet source of wrong data: a numeric that loses
precision, a timestamp that changes time zone, a JSON value flattened to
text.

## Decision

1. **The plan fixes the view.** The plan task records in the manifest the
   view every data task and every retry must read. A source connector
   supports at least one of:
   - *snapshot*: an identifier all reads attach to (an exported snapshot,
     a system change number, a table version). It has a lifetime; a data
     task that finds it expired fails the stream with a clear error, and
     the stream restarts from a new plan.
   - *bounded window*: an upper bound taken once at plan time on the
     cursor column, with a stated tolerance for transactions that commit
     late. Reads select only rows at or below the bound.
   - *immutable input*: files or objects listed with their versions or
     checksums at plan time.
   A connector with none of these supports one data task only.
2. **Snapshot cost is bounded.** A snapshot that pins the source (holds
   back cleanup) has a maximum age set per connection, with a conservative
   default. The plan estimates the read time and refuses a split plan that
   cannot finish inside it, falling back to the bounded window.
3. **Cursor rules.** An incremental stream states its cursor column, that
   the bound is inclusive at the top and exclusive at the bottom, and a
   lookback interval reread on every run to catch late commits; reread
   rows are deduplicated by key in the sink's merge or are documented as
   repeats in append mode. Deletes at the source are not seen by a cursor
   and the documentation says so.
4. **Splits respect the source.** The plan prefers few large ranges, and
   physical ranges where the source has them, over many small key ranges.
   It never plans more concurrent reads than the connection's pool allows
   (ADR 0066 pools are the limit; one pool per connection). Skewed, sparse,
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

- Parallel reads are safe only on connectors that implement a view; the
  first source, Postgres, implements snapshot and bounded window.
- Some streams will run on one data task because their source offers
  nothing better. That is slower and correct.
- The type table is part of the connector conformance kit (ADR 0129):
  a connector passes only if every row of its table round trips.
- Long extracts from a busy database are limited by the snapshot age and
  surface as a planning error, not as source bloat.

## Alternatives rejected

- **Independent reads per split.** It is what the prototype did, and it
  is wrong under concurrent writes.
- **Always one snapshot, no limit.** Correct, and it can hold back cleanup
  on the source for hours.
- **Best effort type coercion.** It hides data loss until someone
  reconciles totals.

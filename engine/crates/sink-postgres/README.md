# dexaflow-sink-postgres

The Postgres sink of Dexa Engine, class *transactional* in ADR 0127. A
stream names it with `sink.format: postgres` and `sink.table:
schema.table` (or `table`, in the connection's `public` schema), on a
Postgres connection.

## How a run publishes

1. Each data task attempt copies its rows with binary `COPY` into an
   unlogged stage table of its own, beside the target, and writes its done
   marker (row count, bytes, CRC32C) into the sink's marker table.
2. The commit task checks that every stage the markers list exists and
   holds the rows its marker says. A missing stage fails the commit as
   stale, and the plan runs again.
3. In one transaction, the commit task locks the head row, checks the
   precondition (the head it planned against), publishes the rows into the
   target, moves the head (commit id, cursor, stream identity) and appends
   the commit to the log. A commit id the log already holds changes
   nothing, so a retried or replayed commit task publishes once.
4. The commit task drops the generation's stage tables. A stage left by an
   attempt that never reached a commit is dropped by maintenance once its
   marker is seven days old.

Modes:

- `replace` deletes the target's rows and inserts the run's rows;
- `append` inserts them;
- `merge` upserts them by `unique_key` with `INSERT ... ON CONFLICT`. The
  target needs a unique index on exactly the key columns: the sink creates
  it with a target it creates, and refuses a target it finds without one.
  A run whose rows repeat a key, or hold a null key, fails before it writes
  anything.

A merge of a change capture (`capture: log`) is not built yet (#3190).

## Tables the sink keeps

In the target's schema, named after the target with a hash of its full
name so two targets never share them:

| Table | Holds |
| --- | --- |
| `_dexaflow_<table>_<hash>_head` | one row: commit id, cursor, stream identity |
| `_dexaflow_<table>_<hash>_log` | one row per commit id published |
| `_dexaflow_<table>_<hash>_marker` | one row per data task attempt |
| `_dexaflow_<hash>_s_<attempt>` | an attempt's staged rows, until its commit |

The role needs `CREATE` on the schema, and `INSERT`, `UPDATE`, `DELETE`
on the target.

## Types

| Arrow | Postgres |
| --- | --- |
| Boolean | `boolean` |
| Int8, Int16, UInt8 | `smallint` |
| Int32, UInt16 | `integer` |
| Int64, UInt32 | `bigint` |
| Float32, Float64 | `real`, `double precision` |
| Utf8 | `text` |
| Binary | `bytea` |
| Date32 | `date` |
| Time64 (microseconds) | `time` |
| Timestamp (seconds to microseconds), with and without zone | `timestamptz`, `timestamp` |
| Decimal128(p, s), s >= 0 | `numeric(p, s)` |

A column of any other type (UInt64, nanosecond times, a negative scale)
fails the commit with a message that names it and the cast to use.

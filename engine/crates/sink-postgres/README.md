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
   holds the rows its marker says. A missing or short stage fails the
   commit as stale, and the plan runs again.
3. In one transaction, the commit task locks the head row, checks the
   precondition (the head it planned against), counts the stages again
   (which locks them until the commit), publishes the rows into the
   target, moves the head (commit id, cursor, stream identity) and appends
   the commit to the log. A commit id the log already holds changes
   nothing, so a retried or replayed commit task publishes once.
4. The commit task drops the generation's stage tables. A stage left by an
   attempt that never reached a commit is dropped by maintenance once its
   marker is older than the retention (`retention_hours` on the
   connection, as for the other sinks: a week by default, a day at least).
   A commit holds an advisory lock on its generation while it runs, and
   maintenance skips a generation whose lock it cannot take alone, so it
   never drops the stages of a commit in flight.

Modes:

- `replace` deletes the target's rows and inserts the run's rows;
- `append` inserts them;
- `merge` upserts them by `unique_key` with `INSERT ... ON CONFLICT`. The
  target needs a unique index on exactly the key columns: the sink creates
  it with a target it creates, and refuses a target it finds without one.
  A run whose rows repeat a key, or hold a null key, fails before it writes
  anything.

A log capture (`capture: log`) loads its changes in two ways. `append`
keeps the change log itself: every change is a row, with the change
columns `_op`, `_seq`, `_position`, `_xid`, `_commit_ts` and `_unchanged`.
`merge` mirrors the source table by `unique_key`: within a commit the last
change of a key by `_seq` wins, a winning delete removes the row, and a
change applies only over a row with a lower `_seq`, so a snapshot row read
before a later change never overwrites it. A column a change left
unchanged (a large value Postgres did not log again) keeps the value of an
earlier change in the commit or of the target; when neither holds it, the
commit fails and the target is untouched. The merged table keeps the
source columns, `_seq` and `_commit_ts`.

### What `replace` costs

`replace` is a `DELETE` and an `INSERT` in the one transaction, so a reader
sees the old rows or the new ones, never an empty table. The price is write
ahead log and dead rows. Measured on Postgres 16 (4 vCPU, local SSD, an
indexed target of 5 million rows, 596 MB of heap, replaced by as many new
rows): 2.0 GB of WAL, about 3.4 times the heap, and 11.8 s for the
transaction. At that rate 10 GB of rows writes about 34 GB of WAL and takes
about 3.5 minutes; more indexes, slower disks and a checkpoint during the
run (full page writes) cost more. Replicas and WAL archiving receive all of
it. The deleted rows stay on disk as dead rows until vacuum reclaims them,
so the table takes up to twice its size between two loads, and on a large
table whose autovacuum cannot keep up between runs the table and its
indexes keep growing: schedule a `VACUUM` after the load or tune the
table's autovacuum thresholds. A `TRUNCATE` based
replace, which writes little WAL but locks readers out for the swap, is
later work.

### Unlogged stages

Stage tables are `UNLOGGED`: the rows are not written twice to the WAL, and
replicas never receive them. A crash of the server empties them on
recovery, and a promoted standby has them empty. The marker, head and log
tables are logged, so after a crash or a failover the commit finds a stage
shorter than its marker (or gone) and fails as stale: the plan runs again
and reads the source again. It never publishes a short stage. The sink's
tests stage a run, crash the server (`pg_ctl -m immediate restart`) and
check exactly that.

## Tables the sink keeps

In the target's schema, named after the target with a hash of its full
name so two targets never share them:

| Table | Holds |
| --- | --- |
| `_dexaflow_<table>_<hash>_head` | one row: commit id, cursor, stream identity |
| `_dexaflow_<table>_<hash>_log` | one row per commit id published |
| `_dexaflow_<table>_<hash>_marker` | one row per data task attempt |
| `_dexaflow_<hash>_s_<attempt>` | an attempt's staged rows, until its commit |

The stage tables go to the target's schema unless the connection's
`stage_schema` extra names another one, which must exist; the head, log and
marker tables always stay beside the target.

Privileges the connection's role needs:

| Where | Privilege | For |
| --- | --- | --- |
| target's schema | `USAGE`, `CREATE` | the head, log and marker tables, and the target on the first publish |
| stage schema, when set | `USAGE`, `CREATE` | the stage tables |
| target | `SELECT`, `INSERT`, `UPDATE`, `DELETE` | the publish (`UPDATE` for a merge, `DELETE` for a replace) |
| database | `CONNECT` | the sessions; advisory locks need nothing more |

The role owns the tables it creates. A target created beforehand by
someone else only needs the table privileges above; a merge into it also
needs a unique index on exactly the key columns.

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

Postgres `text` cannot hold a NUL byte, so a string value with one fails
the data task's `COPY` (SQLSTATE 22021) and the run fails; strip or replace
the byte in a transform, or load the column as `Binary` into `bytea`.

A table that already exists takes the stream's columns when the names
match and each type is the same or a lossless widening: a wider integer,
an integer or decimal into a `numeric` that holds every value of it, `real`
into `double precision`, `text` into an unbounded `character varying`.
Anything else (a narrower integer, a smaller scale, `timestamptz` into
`timestamp`, a bounded `varchar`) is refused when the run plans, before any
data task reads, with a message naming the column and both types: an
assignment cast would round or drop the zone without a word.

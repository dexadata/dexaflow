---
title: "Spec 0002: type and name rules for every Dexa Engine sink"
linkTitle: "0002 · Sink types and names"
weight: 20
description: "The rows every sink type table covers, the target table each planned sink implements (Postgres, Snowflake, Databricks, Redshift, ClickHouse, Iceberg catalogs), how column names are folded, quoted and refused, and what each target accepts for on_schema_change; the conformance kit checks every row."
---

**Status:** Draft
**Issue:** #3196
**Related ADRs:** ADR 0128 (item 6 and its amendments: lossless widening, unknown types as text, rescued values), ADR 0129 (contract and conformance kit), ADR 0135 (tiers, levels, capability declaration)
**Target release:** v1.2.0 (engine work on `engine-next`; nothing reaches `main` before the 1.0.0 GA)

## Problem

The engine has two sinks today, Parquet files with Iceberg metadata and
BigQuery. Each documents its own mapping from Arrow, in the engine README and
in its crate. The plan after 1.1 adds Postgres, Snowflake, Databricks,
Redshift and ClickHouse as sinks, and Iceberg through several REST catalogs.
Without one list of the cases to cover, each sink will cover the cases its
author thought of, and the quiet losses ADR 0128 warns about (a timestamp
that drops its nanoseconds, a decimal over 38 digits, a name Postgres
truncates at 63 bytes) will be found by users.

## Scope

In scope:

- the rows every sink type table covers, which the conformance kit (#2965)
  round trips;
- the target table of each planned sink, for its implementing change to
  start from;
- column name rules per target, to be implemented in
  `engine/crates/core/src/naming.rs` with the conformance kit (#2965);
- what each target accepts for `on_schema_change: add_columns`.

Out of scope: the sinks themselves (#3199 to #3201, #3206, #3212), table and
schema names (each sink takes them from its connection and its `sink.path`,
checked by the same rules), and source type tables (each source keeps its own
at the top of its `types.rs`).

## Design

### Outcomes

Each cell of a sink table is one of:

- **native**: the target has the type; every value round trips.
- **widened**: the target holds every value in a wider type (ADR 0128 item 6,
  first amendment). The field records the Arrow type it came from.
- **text**: no lossless mapping, so the value is written as text by default
  and refused at plan with `unknown_types: fail` (ADR 0128 item 6, second
  amendment). The field records the Arrow type.
- **bounded**: native, but the target caps one value's size. A larger value
  fails the stream naming the column and the row, or is rescued where the
  source's `on_bad_value` is `rescue`.

### The rows every table covers

| Row | Arrow |
|---|---|
| R01 boolean | `Boolean` |
| R02 small signed | `Int8`, `Int16`, `Int32` |
| R03 big signed | `Int64` |
| R04 small unsigned | `UInt8`, `UInt16` |
| R05 `UInt32` | `UInt32` |
| R06 `UInt64` | `UInt64` |
| R07 float | `Float32`, `Float64`, with NaN, both infinities and negative zero |
| R08 decimal up to 38 | `Decimal32`, `Decimal64`, `Decimal128(p, s)` with p up to 38 |
| R09 decimal over 38 | `Decimal256(p, s)` with p over 38 |
| R10 negative scale | any decimal with s below 0 |
| R11 date | `Date32`, at the Arrow minimum and maximum |
| R12 time in microseconds | `Time64(Microsecond)` |
| R13 time in nanoseconds | `Time64(Nanosecond)` |
| R14 timestamp without zone, microseconds | `Timestamp(Microsecond)` |
| R15 timestamp with zone, microseconds | `Timestamp(Microsecond, zone)` |
| R16 timestamp in nanoseconds | `Timestamp(Nanosecond, zone or none)` |
| R17 interval | `Interval(MonthDayNano)` |
| R18 text | `Utf8`, `LargeUtf8`, with a NUL character and a value at the size cap |
| R19 binary | `Binary`, `LargeBinary`, with a value at the size cap |
| R20 fixed binary | `FixedSizeBinary(n)` |
| R21 UUID | `FixedSizeBinary(16)` with the `arrow.uuid` extension |
| R22 JSON | `Utf8` with the `arrow.json` extension |
| R23 list | `List` of a native type, empty, null and with null elements |
| R24 struct | `Struct` with a null struct and a null field |
| R25 map | `Map` with an empty map |

Every row runs with a null and with the values at the edges of its range.
For dates and timestamps (R11, R14 to R16) the edges are Arrow's, far wider
than any target's: a cell marked native holds every value inside the
target's own range, and a value outside it fails the stream naming the
column and the row, or is rescued as the source declares; it is never
clamped or wrapped. Each sink's change lists its target's range, and the kit
writes one value just inside and one just outside it.

### Target tables

Parquet with Iceberg v2 and BigQuery keep their tables where they are (the
engine README column and the BigQuery crate docs); the kit checks them against
the rows above. The planned sinks implement these:

| Row | Postgres (#3206) | Snowflake (#3199) | Databricks (#3200) | Redshift (#3201) | ClickHouse (#3212) |
|---|---|---|---|---|---|
| R01 | `boolean` | `BOOLEAN` | `BOOLEAN` | `BOOLEAN` | `Bool` |
| R02 | `smallint`, `integer` | `NUMBER(38,0)` | `TINYINT`, `SMALLINT`, `INT` | `SMALLINT`, `INTEGER` | `Int8`, `Int16`, `Int32` |
| R03 | `bigint` | `NUMBER(38,0)` | `BIGINT` | `BIGINT` | `Int64` |
| R04 | `smallint`, `integer`, widened | `NUMBER(38,0)` | `SMALLINT`, `INT`, widened | `SMALLINT`, `INTEGER`, widened | `UInt8`, `UInt16` |
| R05 | `bigint`, widened | `NUMBER(38,0)` | `BIGINT`, widened | `BIGINT`, widened | `UInt32` |
| R06 | `numeric(20,0)`, widened | `NUMBER(20,0)`, widened | `DECIMAL(20,0)`, widened | `DECIMAL(20,0)`, widened | `UInt64` |
| R07 | `real`, `double precision` | `FLOAT` (`Float32` widened) | `FLOAT`, `DOUBLE` | `REAL`, `DOUBLE PRECISION` | `Float32`, `Float64` |
| R08 | `numeric(p,s)` | `NUMBER(p,s)` | `DECIMAL(p,s)` | `DECIMAL(p,s)` | `Decimal(p,s)` |
| R09 | `numeric(p,s)` | text | text | text | `Decimal(p,s)` up to 76 digits, text above |
| R10 | widened to `numeric(p-s,0)` | widened to `NUMBER(p-s,0)` up to 38 digits, text above | as Snowflake, `DECIMAL` | as Snowflake, `DECIMAL` | widened to `Decimal(p-s,0)` |
| R11 | `date` | `DATE` | `DATE` | `DATE` | `Date32` |
| R12 | `time` | `TIME(6)` | `TIME(6)` where preflight finds it, text otherwise | `TIME` | `Time64(6)` where the server has it, text otherwise |
| R13 | text | `TIME(9)` | text | text | `Time64(9)` where the server has it, text otherwise |
| R14 | `timestamp` | `TIMESTAMP_NTZ(6)` | `TIMESTAMP_NTZ` | `TIMESTAMP` | `DateTime64(6)` |
| R15 | `timestamptz` | `TIMESTAMP_TZ(6)` | `TIMESTAMP` | `TIMESTAMPTZ` | `DateTime64(6, 'UTC')` |
| R16 | text | `TIMESTAMP_NTZ(9)`, `TIMESTAMP_TZ(9)` | text | text | `DateTime64(9)` |
| R17 | text | text | text | text | text |
| R18 | `text`, bounded at 1 GB; a NUL is a bad value | `VARCHAR(134217728)`, bounded at 128 MiB | `STRING` | `VARCHAR(65535)`, bounded at 65,535 bytes | `String` |
| R19 | `bytea`, bounded at 1 GB | `BINARY(67108864)`, bounded at 64 MiB | `BINARY` | `VARBYTE(16777216)`, bounded at 16 MiB | `String` |
| R20 | `bytea`, widened | `BINARY(n)` | `BINARY` | `VARBYTE(n)` | `FixedString(n)` |
| R21 | `uuid` | `VARCHAR(36)`, canonical text | `STRING`, canonical text | `CHAR(36)`, canonical text | `UUID` |
| R22 | `jsonb` | `VARIANT` | `VARIANT` | `SUPER`, bounded at 16 MiB | `JSON` |
| R23 | array of the element type; text when the element is not native | `ARRAY`, the element type in the column comment | `ARRAY<element>` | `SUPER` | `Array(element)` |
| R24 | `jsonb` | `OBJECT` | `STRUCT<...>` | `SUPER` | `Tuple(...)` |
| R25 | `jsonb` | `OBJECT` | `MAP<key, value>` | `SUPER` | `Map(key, value)` |

Notes the implementing changes must keep:

- **Postgres `jsonb`** reorders keys and drops duplicate keys. R22 from a
  source that keeps the text exactly (a Postgres `json` column) maps to `json`
  instead; the kit checks the text round trips.
- **Postgres arrays** must be rectangular; a ragged list of lists goes to
  `jsonb`.
- **Snowflake semi-structured values** (`VARIANT`, `ARRAY`, `OBJECT`) hold a
  number as `NUMBER` or `DOUBLE`: a list of `Decimal` keeps its scale only in
  the column comment. The kit checks the values, not the element type.
- **Snowflake `FLOAT`** is double precision; `Float32` values widen exactly.
- **Databricks `VARIANT`** needs a runtime that supports it, and `TIME` is
  in beta (Databricks SQL or Runtime 18 and later, Delta table feature
  `timeType`); the sink's preflight checks both and falls back to `STRING`
  with the Arrow type recorded.
- **Snowflake and Redshift lengths** are always declared: a bare `VARCHAR`
  is 16 MiB in Snowflake and `BINARY` 8 MiB, a bare `VARBYTE` 64,000 bytes in
  Redshift.
- **Redshift `SUPER`** holds 16 MB per value, but a string inside it is
  capped at 65,535 bytes unless the cluster sets
  `enable_large_strings_opt_in`; R22 to R25 are bounded by the smaller cap
  the preflight finds.
- **ClickHouse `Time64`** exists from server 25.6; the preflight checks it.
- **ClickHouse `Nullable`** cannot wrap `Array` or `Map`, nor `Tuple`
  without an experimental setting. A nested column that holds a null goes
  to `JSON`.
- **Iceberg catalogs** narrow the Iceberg table per profile (#3194): Unity
  Catalog refuses `uuid`, `time`, `fixed` and a nested struct with required
  fields, so R12, R20 and R21 become text there and struct fields are
  written optional; Snowflake Horizon takes external writes into
  Snowflake managed tables only. The profile lists
  every row it narrows, and the kit runs against each profile.
- A value at the size cap round trips; one byte over fails or is rescued, as
  the source declares (ADR 0128 amendment, item 4).

### Column names

Each target's rules become data in `engine/crates/core/src/naming.rs`
(`IdentifierRules`), one constant per target, added with the conformance kit
(#2965):

| Target | Unquoted name stored as | Names that differ in case | Longest name | Refused even quoted |
|---|---|---|---|---|
| Parquet | as written | distinct | no limit | control characters |
| Iceberg | as written | collide (readers resolve without case) | no limit | control characters |
| Iceberg through Unity Catalog, Glue, S3 Tables | lower case | collide | 255 characters | control characters |
| Iceberg through Snowflake Horizon | upper case | collide | 255 characters | control characters |
| BigQuery | as written | collide | 300 characters | ``!"$()*,./;?@[\]^`{}~``, prefixes `_TABLE_`, `_FILE_`, `_PARTITION` and the other reserved ones |
| Postgres | lower case | distinct when quoted | 63 bytes | control characters |
| Redshift | lower case, even quoted | collide | 127 bytes | control characters |
| Snowflake | upper case | distinct when quoted | 255 characters | control characters |
| Databricks | as written | collide | 255 characters | space and `,;{}()=` (Delta without column mapping) |
| ClickHouse | as written | distinct | no limit | control characters |
| MySQL | as written | collide | 64 characters | control characters |
| SQL Server | as written | collide (default collation) | 128 characters | control characters |
| Oracle | upper case | distinct when quoted | 128 bytes | `"` |

Rules for every sink:

- Every name is quoted in every statement, so reserved words need no list.
- By default a name is folded as the target folds an unquoted one, so a user
  finds `order_id` in Snowflake as `ORDER_ID` without quotes. A stream
  setting `names: preserve` keeps the source's case, except in Redshift.
- A name is never truncated or rewritten. A name the target cannot hold, and
  two columns that land on one name, are refused at plan time, naming the
  columns; the stream renames them in its select.
- The engine's own columns (`_rescued_data`, the change columns of #3190)
  pass the same rules for every target.

### `on_schema_change: add_columns` per target

ADR 0128 item 7 never retypes or drops a column automatically, and the plan
applies the policy from the previous columns (#3150). `Sink::accepts(schema)`
means: the sink can take rows of this schema, evolving its table first if it
has to; it fails naming the columns when it cannot.

Most targets cannot add a column inside the transaction that publishes the
data, so the rule is the same for every sink:

- Adding a column is its own step, **before** the data commit, never after
  it and never as part of it.
- The step is idempotent: `ADD COLUMN IF NOT EXISTS` where the target has it,
  otherwise a read of the table's columns first.
- The column is nullable and has no default, so adding it rewrites nothing and
  every existing row reads null.
- If the data commit then fails, the table keeps one empty nullable column.
  Readers see nulls, and the retry finds the column and goes on.
- The commit records the column list it published (the manifest's schema);
  the step that added the column is not part of the commit's atomic unit and
  needs no commit id of its own.
- A sink that cannot add a column at all says so in `Sink::accepts`, and the
  plan refuses `add_columns` for it.

| Target | Statement | Inside the data transaction | Source |
|---|---|---|---|
| Postgres | `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` | possible (transactional DDL), not needed | PostgreSQL `ALTER TABLE` |
| Redshift | `ALTER TABLE ... ADD COLUMN`, one column per statement, after reading the columns (no `IF NOT EXISTS`) | possible on a regular table; the docs restrict only external tables and `ALTER COLUMN`; the live run confirms | [Redshift ALTER TABLE](https://docs.aws.amazon.com/redshift/latest/dg/r_ALTER_TABLE.html) |
| Snowflake | `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` | no: DDL commits the open transaction and runs in its own | [Snowflake transactions](https://docs.snowflake.com/en/sql-reference/transactions) |
| BigQuery | `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`, a job before the commit script | no: transactions take no DDL on permanent tables | [BigQuery multi-statement transactions](https://docs.cloud.google.com/bigquery/docs/transactions) |
| Databricks | `ALTER TABLE ... ADD COLUMNS`, after reading the columns | no: a Delta metadata commit of its own | Databricks `ALTER TABLE` |
| ClickHouse | `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` | no: metadata only, outside any data transaction | ClickHouse `ALTER TABLE` |
| Iceberg | a schema update, its own catalog commit before the data commit | no | not implemented: the writer cannot evolve a table yet; the REST catalog front adds it after #3164 |

No sink adds a column today: #3150 applies the policy at plan time and adds
`Sink::published_columns` and `Sink::accepts`; each sink above implements the
step in its own change.

## Compatibility and safety

Nothing ships to users: the engine is experimental and off by default, and
this lands on `engine-next`. The naming module arrives with the kit, its first caller.
The `names` stream setting is added with the first sink that needs it.

## Test plan

- `naming.rs` unit tests: folding, preserve, byte and character limits,
  refused characters, reserved prefixes, collisions naming both columns,
  quoting with the closing quote doubled (written first; all mutants caught).
- The conformance kit (#2965) gets one case per row R01 to R25, run against a
  real instance of each sink: write, commit, read back, compare every value
  and the target type, and the field metadata for widened and text columns.
- Each sink's change adds its column to the kit's expectations before its
  code.

## Rollout

Each sink moves its column from this spec into the engine README type table
when it merges, and the spec moves to `Implemented` when the five sinks have.

## Open questions

- Snowflake semi-structured versus structured types (`ARRAY(NUMBER)`,
  `OBJECT(...)`) for R23 to R25: structured types keep the element type but
  are not accepted everywhere `VARIANT` is. Decided by #3199 with a live run.
- Redshift `VARCHAR(65535)` caps text at 65,535 bytes; longer text could go to
  `SUPER` with large strings enabled (16 MB). Decided by #3201.

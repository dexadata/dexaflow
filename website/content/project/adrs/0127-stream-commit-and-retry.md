---
title: "ADR 0127: a stream publishes through one idempotent commit, so a retry or a late pod never duplicates or loses rows"
linkTitle: "0127 · Stream commit and retry"
weight: 1270
description: "ADR 0127: the commit protocol of a stream task. Data tasks write attempt scoped staging files, one commit task publishes a manifest under a deterministic commit id in a step the sink makes atomic, the publish is a compare and set on the sink's stored cursor, and the kill injection suite is the proof."
---

**Status:** Accepted (2026-12-26)
**Date:** 2026-12-26
**Amended:** 2026-12-30 (an Iceberg REST catalog as the pointer)
**Relates:** ADR 0022 (per run staging volume), ADR 0031 (the database is the truth), ADR 0051 (attempt epoch fence), ADR 0123 (SIGTERM and grace), ADR 0124 (task state store), ADR 0126, ADR 0128, ADR 0129

## Context

A stream (ADR 0126) reads a source in one or more data tasks and loads a
sink. Dexaflow retries tasks, can place the same try again after an
infrastructure failure (same try number, higher attempt epoch, ADR 0051),
and can lose a node without a signal. A pod whose attempt was superseded
may keep running until its next heartbeat. Any of these, met by a naive
writer, duplicates rows or publishes half a load.

Two systems are involved in every load: the sink and Dexaflow's own
database. No transaction spans both, and a task process cannot ask the
control plane "am I still the live attempt" and then act on the answer
atomically. So correctness cannot rest on a check in Dexaflow followed by
a write in the sink. It has to rest on one atomic step in the sink.

## Decision

1. **Three roles.** A stream compiles to a plan task, one or more data
   tasks, and one commit task. Only the commit task changes what a reader
   of the sink can see.
2. **Generation.** A generation is one plan: the triple (DAG run id, try
   number of the plan attempt, attempt epoch of the plan attempt). The
   plan task returns it, with the manifest location, as its return value,
   and the data and commit tasks read it from there. Clearing the plan
   task starts a new generation. Clearing only a data task or only the
   commit task keeps the generation, so a rerun commit finds its id
   applied and changes nothing. No clear counter is added to the control
   plane.

   > **Note (2026-12, ADR 0136).** ADR 0136 makes the commit value the
   > public record of a publish and the plan and data values internal, and
   > a generation with nothing to publish ends in a successful commit
   > (`nothing_new`) instead of a skipped one.
3. **Staging is attempt scoped.** A data task writes only under
   `<staging>/<stream>/<generation>/<task>/<try>.<epoch>/`. Try and epoch
   together are unique per pod; the agent exports the epoch to the engine
   (an additive change). The task's last act is a small done marker
   listing its files, row counts and checksums. A file without a marker is
   never read.
4. **Which attempt wins.** A data task returns the path of its done marker
   as its return value. That push is already fenced by the attempt epoch,
   so only the live attempt's marker is recorded. The commit task reads
   those return values and no directory listing: the manifest holds the
   files of exactly those markers, and every other file is an orphan.

   > **Note (2026-12, ADR 0136).** Under ADR 0136 the commit also depends
   > on the plan task directly, with the trigger rule
   > `none_failed_min_one_success` for every stream, and the byte limits of
   > the three values are set there.
5. **Commit id.** The commit id is a deterministic hash of (tenant, DAG,
   stream, generation). The sink records it in the same atomic step that
   publishes the data.
6. **The publish is a compare and set.** The manifest carries
   `cursor_from` (the sink's cursor the plan read) and `cursor_to`. The
   publish step applies only if, atomically: the commit id is not already
   recorded, and the sink's stored cursor equals `cursor_from`. Then:
   - commit id already recorded: the commit task succeeds without
     applying, and still performs items 8 and 9;
   - stored cursor differs: another generation published first. The commit
     task fails without retry and the run needs a new plan. This is what
     stops two active runs, or an old run cleared after a newer one, from
     publishing the same window twice or moving the cursor backward.
   A full refresh has no cursor; its compare is on the commit id of the
   generation it replaces.
7. **Sink classes.** A sink connector declares one class per load mode:
   - *transactional*: data, commit id and cursor are written in one
     transaction (a database, a table format snapshot with properties).
   - *idempotent*: the publish is one conditional write that carries the
     commit id (a manifest object written with a create only
     precondition, a load job whose id is derived from the commit id and
     the try, since a failed job id cannot be reused).
   - *at least once*: neither. The connector must say so, the compiler
     warns, merge and incremental modes are refused on it, and a
     superseded commit attempt can apply twice.
   The guarantee of this ADR is the sink's atomic step and nothing else.
8. **Cursor cache.** The sink's stored cursor is the truth. Dexaflow keeps
   a copy written by the commit task after the publish. The **plan** task
   of every run reads the cursor from the sink, repairs the copy if the
   two differ, and plans from the sink's value.
9. **Orphans.** After a successful publish, or after finding its commit id
   applied, the commit task deletes the staging of its generation. A
   retention job deletes staging older than a fixed age. Nothing in
   staging is ever part of a result.
10. **Early exit, not a fence.** Before the publish the commit task makes
    one fenced write to its task state store (ADR 0124 item 4) and stops
    if the write is refused because the attempt is no longer live. This
    saves work and narrows the window; it is not what makes the protocol
    correct.
11. **Clear after commit.** Clearing the plan of a committed stream makes
    a new generation. What that rerun does is the load mode's rule:
    replace modes swap the previous generation's files or partition;
    merge modes are idempotent by key; append mode adds the rows again,
    and the documentation says that clearing an append stream repeats its
    window.
12. **Stop.** On SIGTERM (ADR 0123) a data task finishes or abandons the
    file it is writing, writes no marker, and exits. An abandoned
    multipart upload is aborted on a best effort basis and expires by
    bucket lifecycle.
13. **Proof.** A kill injection suite runs each sink class with a process
    kill before and after every step above, with two commit attempts
    racing, with a data task retried after the commit, and with two runs
    of the same stream active at once. It asserts the exact row multiset
    of the planned view in the sink and a cursor that never moves
    backward. No sink ships without passing it.

## Consequences

- Exactly once visibility is a property of the sink class, stated in the
  documentation per sink and per load mode, not a blanket promise.
- Staging needs object storage or the per run staging volume (ADR 0022,
  opt in, needs a shared volume); a stream cannot run without one.
- A load holds up to twice its data size while staging and sink both
  exist.
- The first sink, Parquet files on object storage, is *idempotent* and
  publishes an Apache Iceberg table (format version 2). Final files stay
  where the data tasks wrote them. The publish is one table metadata file
  written with a create only precondition: metadata version N+1 exists
  only if no other commit created it, which is the compare and set of
  item 6. That file names the snapshot, carries the commit id and the
  cursor in the table properties and in the snapshot summary, and is the
  only thing that changes what a reader sees. The per generation manifest
  of item 4 stays as the engine's own record under a reserved prefix that
  table readers ignore.
- The engine writes the Iceberg metadata itself, for the subset it needs
  (append and full replace, no partitions or identity partitions), behind
  the sink contract of ADR 0129. Conformance is a gate: the kill
  injection suite reads the table back with two independent Iceberg
  readers. The Rust Iceberg library replaces this writer once it can
  replace data and shares the engine's Arrow version.
- The pointer is a seam. The first pointer is the create only metadata
  file, which needs no catalog and is read directly by engines that
  accept a table location or a metadata file. A catalog commit with a
  requirement on the current snapshot is the same compare and set done
  by the catalog, and is added as a second pointer for the engines that
  only read through a catalog.
- A reader that lists the prefix instead of reading the table sees
  orphans and files of unpublished generations, and the documentation
  says so. The table lists every snapshot it keeps, so the sink expires
  old snapshots and merges manifests; the retention job of item 9 deletes
  a replaced file only after no kept snapshot names it.
- Two active runs of one incremental stream cannot both commit. Streams
  default to one active run.

## Amendment (2026-12-30): an Iceberg REST catalog as the pointer

**Relates:** #3164, #3194

The Consequences above name the pointer as a seam and a catalog commit
as a second pointer. This amendment fixes how a sink with a catalog
publishes, who deletes what, and what a commit does when it cannot tell
whether the catalog applied it.

1. **With a catalog, the catalog is the only pointer.** A sink whose
   stream names an Iceberg REST catalog connection (`sink.catalog`) moves
   the table only through the catalog's commit endpoint
   (`POST /v1/{prefix}/namespaces/{namespace}/tables/{table}`). It writes
   no `vN.metadata.json` and no version hint: the catalog writes the
   metadata file, and its `metadata-location` is the head. Without a
   catalog nothing changes: the create only metadata file of item 6 stays
   the pointer. A table is never published through both at once, because
   two pointers can disagree and neither would be wrong.
2. **The compare and set is the commit's requirements.** Every commit
   carries `assert-table-uuid` (the table the plan saw, not one recreated
   under the same name) and `assert-ref-snapshot-id` on `main` with the
   snapshot id the precondition was checked against (`null` before the
   first snapshot). The updates are `add-snapshot`, `set-snapshot-ref`
   for `main`, `set-properties` and `remove-properties` for the sink head
   (commit id, cursor or cursor digest), and `remove-snapshots` for
   expiry when the engine owns it (item 5). The sink head travels in the
   same commit as the snapshot, in the table properties and in the
   snapshot summary, exactly as in the metadata file case, so the replay
   check (`made_by`) and the cursor precondition read the same keys
   wherever the head is. A cursor over 4096 bytes is still recorded by its
   SHA-256 and read back from the engine manifest.
3. **The plan creates the table; a commit never does.** When the catalog
   has no such table, the plan task creates the namespace if missing and
   the table, empty, with the schema the data tasks will write, an
   unpartitioned spec, the table location the sink writes under, and
   `format-version` 2, before any data task writes a file. A catalog may
   refuse to create a table at a location that already holds files
   (Lakekeeper does), and a catalog that picks the location itself must
   tell the sink where to write, so creating at the first commit is too
   late. A create that finds the table already there (409) is a lost
   race: the plan loads it and checks it. Only an empty table, or one that
   carries this stream's head, is taken. The engine is the only writer of
   a table it publishes: a table with snapshots and no engine head, or
   with the head of another stream (the stream identity of the sink head),
   is refused at plan time with a contract error, and a foreign snapshot
   that appears on `main` later fails the commit with a contract error; it
   is never adopted. The table must carry the field ids the data files are
   written with and sit at the location the sink writes under; anything
   else is a contract error, never a silent remap. A commit that finds no
   table fails with a contract error: a table dropped after the plan is
   not recreated by its commit.
4. **Commit state unknown is read back, never guessed.** A 409
   (`CommitFailedException`) is a lost race. A 500, 502 or 504, a timeout
   or a dropped connection after the request was sent is "commit state
   unknown" (the REST specification's own words): the sink reloads the
   table and looks for its commit id in the kept snapshots' summaries
   before it does anything else. Found, the commit is `AlreadyApplied`;
   absent, the commit goes through the race loop again with the head it
   just read, so a commit that did not apply is retried on the current
   table and one that did is never applied twice. The order matters when
   the first request is still in flight: the retry carries
   `assert-ref-snapshot-id` with the snapshot of the head it just read,
   and every turn of the race loop checks `made_by` on that head before it
   sends anything. So a first request that lands after the read back
   moves `main`, the retry gets a 409, and the reload after it finds the
   commit id: `AlreadyApplied`, never a second snapshot. A 503 or 429 is retried
   with backoff without reading back first, since the catalog says it did
   nothing. Any other 4xx fails the commit with the catalog's error type
   and message (never the request body).
5. **One expirer, one deleter, named by the catalog's profile.** Each
   catalog connection has a maintenance owner. `engine` (the default, and
   what Polaris, Lakekeeper and Nessie get): the engine expires snapshots
   older than the retention through `remove-snapshots` in its own commits,
   and the sweep of item 9 is the only process that deletes files. The
   catalog must not run its own expiry or orphan removal on the table;
   the setup docs say so. `catalog` (Unity Catalog, where outside writers
   cannot expire or remove files, and any catalog whose operator runs
   maintenance): the engine never sends `remove-snapshots`, and the
   catalog's own orphan removal deletes replaced and expired files. The
   engine's sweep still deletes the files of its own attempts that no
   committed engine manifest names (staging of failed or superseded data
   tasks), and its `_dexaflow/` records past the retention; it never
   deletes a file that the head references, even one inside its staging
   prefix. Two expirers are refused, not tolerated.
6. **The sweep keeps what the catalog's head names.** With a catalog the
   sweep reads the head from the catalog, never from the version hint or
   a listing of `metadata/`. It keeps the current metadata file and every
   file of the head's metadata log, every manifest list, manifest and data
   file a kept snapshot names, and deletes the rest under the same age
   rules as before. A file the catalog still references is never deleted.
7. **Plan time proves the commit path.** `Sink::check_publish` with a
   catalog proves the catalog, not the store: the configuration endpoint
   answers, the table loads (or its namespace can hold a new one), the
   catalog lists the commit endpoint when it advertises endpoints at all,
   and, for a table that exists, a commit with the two requirements of
   item 2 and no updates succeeds, which proves the token may commit
   without changing the table. For a table that does not exist yet the
   right to create and commit stays unproven until the first publish,
   which fails with the catalog's error before any snapshot is visible.
   The store check of create only
   writes still runs for the data and manifest files the sink writes.
8. **The catalog is a typed connection.** `conn_type` `iceberg_rest`: the
   host is the catalog URI, the login and password are an OAuth2 client
   id and secret (client credentials grant, token refreshed before it
   expires), or the `token` extra is a bearer token. Extras: `warehouse`,
   `scope`, `oauth2_server_uri`, `sslrootcert` (a private CA as PEM
   text, the same name and form as the Postgres source) and the profile
   name. TLS is verified. Tokens, secrets and vended
   credentials never appear in logs, span attributes, errors or the
   engine manifest. Credential vending (`X-Iceberg-Access-Delegation`) is
   the next step (#3194): until then the data files are written with the
   sink store's own credentials, which must reach the location the
   catalog records.
9. **A catalog that removes unnamed files.** S3 Tables, Unity Catalog
   and Snowflake remove, on their own schedule, files under the table
   that no snapshot names, past an age (3, 7 and 14 days at their
   documented defaults; the connection's `unreferenced_days` for a table
   configured otherwise). A data task's files and the engine manifest are
   such files until the commit. A commit publishes no file or manifest
   older than half the retention of the decision's item 9; for these
   catalogs the limit is half the shorter of that age and the retention,
   so the commit names no file the catalog may already have removed and
   fails the attempt as stale instead. A cursor longer than the inline limit
   lives only in the engine manifest, so these catalogs refuse it at
   plan, before any data task, and again at commit. A secret, a token or vended keys go to the catalog, its token
   endpoint or the vended store over `https`, or plain `http` to a
   loopback emulator; a `catalog` extra may name the profile of a host
   the URI does not tell, never contradict the one it does.
10. **Proof.** The kill injection suite runs against a REST catalog in CI
   (Lakekeeper with an S3 compatible store), with a process kill before
   and after the commit request, two commits racing, and a fault proxy
   that answers 500, 502 and 504 after forwarding the commit, so "commit
   state unknown" is exercised both when the commit applied and when it
   did not, and that holds the first commit past the client timeout and
   lets it apply only after the read back, so the retry meets a 409 and
   ends `AlreadyApplied`. The table is read back through the catalog by two independent
   readers.

Not decided here: schema evolution (`add-schema`, add column only) comes
in its own change right after this one, for both pointers at once;
catalog capability profiles (#3194) decide per catalog which delete kinds,
format versions and types are allowed and refuse a stream at compile
time.

## Amendment (2026-12-31): a new column

The only schema change the sink makes is adding a nullable column, for
both pointers, when the stream's `on_schema_change` is `add_columns`
(ADR 0128 item 7). Everything else still fails the plan.

1. **The plan fixes the ids, the data tasks stamp them.** The plan checks
   that the published table can take the new schema: every table column
   is still there with its type, and each new column comes after the
   existing ones. Nullability goes one way only: a required or optional
   source column fits an optional table column, but an optional source
   column never fits a required one. The plan then puts the table schema
   the files are written under in its return value (`table_schema`): the
   table's field ids by name and, for each new column, the next id past
   `last-column-id`. A data task stamps its files from that value and
   never reads the head itself, because the head can move between the
   plan and the retry of one data task, and two tasks of a generation
   would then stamp different ids. A data task whose columns differ from
   the ones its plan fixed fails before it writes a file. A new column is
   optional in the table even when the source says it is never null, so
   rows written before it read as null.
2. **The commit adds the schema before the snapshot.** The next metadata
   holds the new schema as current and the snapshot names its id. Through
   a catalog the commit sends `add-schema` and `set-current-schema` (with
   `-1`, the schema it adds) before `add-snapshot`, and adds the
   requirements `assert-current-schema-id` and
   `assert-last-assigned-field-id` to the two it always sends. A writer
   that changed the schema between the plan and the commit makes the
   catalog answer 409; the sink reloads, and since the files' ids now name
   another column, the commit fails with a schema mismatch and publishes
   nothing. The metadata file pointer refuses the same way: a table that
   holds another schema under the id the files were written for refuses
   the commit.
3. **A transform's new column follows the same policy.** A SELECT list
   that names a column the table lacks fails the plan unless the policy
   is `add_columns`. Once added, a column is a published column: under
   `ignore_new` the source reads it like any other, and nothing drops it.
   A source that drops it fails the plan under every policy.
4. **Proof.** The sink tests add a column through both pointers and check
   the metadata (two schemas, the new one current, the next field id,
   optional) and the field ids in the new files; a fault proxy holds the
   commit while another writer adds its own column, and the commit must
   fail; another generation takes the next id between a plan and its
   data task, and the data task still stamps its plan's ids and the
   commit refuses them. DuckDB and PyIceberg read the evolved table through the catalog
   and see null in the new column for the old rows. The stream tests run
   `add_columns` end to end on a file table and on a catalog table.

## Alternatives considered

- **Write straight into the sink from each data task.** Fast and simple,
  and every retry is a duplicate.
- **Rename a temporary directory.** Rename is not atomic on object
  storage.
- **Keep the cursor only in Dexaflow's database.** A crash between the
  sink commit and the cursor write then repeats or skips a window, and
  nothing detects it.
- **Fence the commit by asking the control plane first.** A check
  followed by a write in another system is not atomic; the superseded pod
  can pass the check and publish after it lost the attempt.
- **A pointer format of our own for the first sink.** The smallest
  code, and no engine can read the table: a listing of the prefix returns
  orphans and replaced files as rows. Kept only as the engine's internal
  record.
- **Delta Lake for the first sink.** Its log entry is the same create
  only write and it needs no catalog in any reader. Not chosen: Iceberg
  is the table format this project standardizes on, and a second format
  can be added later as another sink behind the same contract.
- **The Rust Iceberg library for the first sink.** Today it appends only,
  keeps the pointer in a catalog, and brings a second copy of Arrow.
- **A clear counter per stream as the generation.** It needs a change in
  the clear path of the control plane; the plan attempt's identity gives
  the same property with what exists.

## Amendment (2026-12-30): the head records the stream that wrote it

The sink's head (item 8) recorded only the commit id and the cursor, so a
plan could start from a cursor another stream, mode or cursor column
stored, and lose or repeat rows with a successful exit: a stream switched
from replace to append appended every row again, a new cursor column
reused the old column's bound and never loaded the new rows, and a second
stream on the same sink path inherited the first's cursor and loaded
nothing.

Every publish now records, next to the commit id and the cursor, the
stream's identity: the stream reference (tenant, DAG, stream), the mode and
the cursor column. A plan whose head records another identity fails as a
contract error naming both, and never plans from that cursor. Two cases
are taken:

- a full refresh (replace, no cursor) of the same stream follows any mode,
  because it replaces everything and reads no cursor;
- a head written before this change, with no identity, is taken when what
  it implies agrees with the stream: a stored cursor means an incremental
  stream, none means a full refresh.

A deliberate change of mode or cursor column on a sink path that already
holds data needs a new sink path until an explicit reset exists. Each sink
stores the identity in its own atomic step: the Parquet sink in the table
properties and snapshot summary (`dexaflow.stream`), the BigQuery sink in
its head table.

## Amendment (2026-12-31): merge by key

Streams load with `replace` or `append` only. A table that mirrors its
source by key (a batch stream that updates rows, a log capture stream that
applies its changes) needs a third mode, `merge`, with `unique_key` (the
names of ADR 0134, dbt's `incremental_strategy: merge`). It is one mode in
core for both kinds of stream, `LoadMode::Merge`, and the key columns are
part of the stream's identity (amendment of 2026-12-30): a stream whose
key changes is another stream, and its head is refused like a change of
mode.

1. **Class.** Merge is offered only by a sink that changes the target and
   moves its head in one atomic step: the *transactional* sinks of item 7
   (BigQuery, Postgres). An *idempotent* or *at least once* sink refuses it
   at plan time. The table format family gets merge later, as one snapshot
   commit carrying its delete files (position deletes or deletion vectors,
   never equality deletes; log capture ADR item 17).
2. **Replay is a no op.** The merge runs inside the publish transaction of
   item 6, after the commit id check: a commit whose id the log already
   records answers `already_applied` and changes nothing, so a commit task
   retried after a lost reply, or a commit rerun by clearing only the
   commit task, merges nothing twice. A new generation (item 11, a plan
   cleared after its commit) merges its rows again to the same values:
   merge is idempotent by key for batch streams; a log capture stream
   plans from its head, so a new generation never holds changes already
   published.
3. **Precondition.** The same compare and set as append (item 6): the
   head's cursor (a log capture table head, or the cursor of an
   incremental stream) equals the one the plan read. A batch merge without
   a cursor compares the last commit id, as a full refresh does, so an
   older generation never overwrites rows a newer one merged.
4. **Two rows of one key in one commit.**
   - Log capture: the change with the highest `_seq` wins. `_seq` alone
     orders the changes of a table, across generations and attempts. The
     merge also applies a change to a row only when its `_seq` is greater
     than the `_seq` the row holds, so a row never moves backwards even if
     the precondition had a hole.
   - A change of the key itself is a delete of the old key and an insert
     of the new one, at one position and so in one commit. The old key
     comes from the source's log: on Postgres the replica identity (the
     primary key by default, the whole row with `REPLICA IDENTITY FULL`),
     on MySQL the before image of the row event.
   - Initial snapshot rows (`_op = read`) are emitted at the end of their
     chunk's window, after every log change up to the window's high
     watermark, so they carry a `_seq` below every later change, and a key
     changed inside the window has its snapshot row dropped (the window
     rule of the log capture ADR). A delete during the snapshot is
     therefore never resurrected; the `_seq` guard covers updates, not
     deleted keys, since a hard delete keeps no tombstone.
   - Batch: the publish checks the stage for duplicate keys before it
     changes the target and fails as a contract error (no retry) naming
     the key and a sample value, since the data tasks cannot know it
     before reading every row. The target is untouched. A setting that
     picks the last row per key by an order (`merge_order_by`) is later
     work; no schema or document offers it yet.
5. **Deletes.** Only log capture deletes, and deletes are hard: when the
   winning change of a key is `_op = delete`, the target row goes. A soft
   delete column is later work. A batch merge never deletes; a row missing
   from a batch stays. Columns named in `_unchanged` keep the value the
   target holds; a change with `_unchanged` columns for a key the target
   does not hold fails the publish as a contract error, since the value is
   unknown, and never writes a null.
   A `TRUNCATE` in the source log stops the stream as a contract error
   (exit 3) naming the table; a setting to apply it may come later.
6. **What the target holds.** A log capture merge target has the source
   columns plus `_seq` and `_commit_ts` of the change that wrote the row;
   `_op`, `_position`, `_xid` and `_unchanged` stay in the stage. A stream
   that wants both the history and the mirror runs two streams.
7. **Keys.** Key columns are not null in the stage; a null key fails the
   publish as a contract error. Postgres needs a unique index on the key:
   the sink creates it with the target, and refuses a target it finds
   without one. BigQuery has no unique constraint; a merge keeps one row
   per key only if the target starts with one, which holds for a target
   the sink created. A target the stream did not create is checked once,
   before its first merge, for duplicate keys (one grouped query), and
   refused naming a duplicated key.
8. **Cost.** A merge reads the target, so:
   - a partitioned target (`partition_by`) is merged with a predicate on
     its partition column bounded by the stage's minimum and maximum,
     computed first in the same script, only when no row can change
     partition: every partition column is in `unique_key`, or the stream
     declares it immutable (`partition_by.immutable: true`). Otherwise the
     merge reads the whole target and the plan logs why. A test moves a
     row to another partition and checks that its key stays single; the
     live suite checks the bytes billed of a pruned merge;
   - the minimum interval between merges of ADR 0135 item 6 applies to the
     rounds of a log capture stream, with a default per sink (BigQuery: 15
     minutes, Postgres: none); a scheduled batch stream merges on its
     schedule;
   - every publish reports its bytes billed on the commit span
     (`dexaflow.sink.bytes_billed`), the log row records them, and the plan
     logs what the previous publish billed.
   - For the stream's return values (ADR 0136), the rows of a merge
     generation are the rows it inserted, updated and deleted, together.
9. **Proof.** The kill injection suite of item 13 runs merge on each sink
   with a kill at every step: the target equals the source replayed by key
   (log capture) or the last row per key (batch), with no lost or doubled
   key, and a replayed commit changes nothing.

## Amendment (2026-12-31): BigQuery job ids belong to one sink instance

Item 7 named a load job "whose id is derived from the commit id and the
try" as an idempotent publish. The first run against BigQuery showed the
id is not unique: the commit id, the try and the attempt epoch repeat
across two installs writing to one project and after a reset of the
Dexaflow database, and BigQuery keeps a job id for months, so a load was
answered by an old job that had loaded another table.

Every BigQuery job id now ends with a token the sink draws when it is
built. The id lets one sink ask for its own job again after a lost reply,
and nothing more. Exactly once rests on the commit id, as for every sink:

- the target changes only in the publish transaction, which checks the
  head first (item 6) and records the commit id with the rows. A commit
  attempt killed after BigQuery accepted its publish is retried under a
  new try, a new sink and new job ids; the retry finds the commit id in
  the head and publishes nothing (the kill injection suite of the sink);
- a load job writes only the stage table of its commit, never the target.
  Every attempt of a commit loads that stage from the same manifest files
  with `WRITE_TRUNCATE`, so a load of a dead attempt that finishes late
  leaves the same rows there.

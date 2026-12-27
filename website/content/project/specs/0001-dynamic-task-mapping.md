---
title: "Spec 0001: dynamic task mapping"
linkTitle: "0001 · Dynamic task mapping"
weight: 10
description: "What ADR 0131 builds: the compiled form of a mapped task, the scheduler's expansion and instance planning, the length records, the agent contract, and the steps it ships in."
---

**Status:** Accepted
**Issue:** #2966
**Related ADRs:** [ADR 0131](/project/adrs/0131-dynamic-task-mapping/), ADR 0051, ADR 0053, ADR 0064, ADR 0066, ADR 0090, ADR 0115, ADR 0126
**Target release:** after 1.0, experimental

## Problem

`expand()` is refused at compile, so an Airflow DAG that fans out over a
run time list cannot move to Dexaflow without being rewritten as a loop in
one task. The scheduler plans one instance per task, keyed by `task_id`.

## Scope

In scope: `@task` `.expand(**kwargs)` and `.partial(**kwargs).expand(**kwargs)`,
over literal lists and over an upstream's whole output, with the cap, per
instance retries, the reduce downstream and the Airflow API for mapped
instances. Out of scope until a later step: classic operator `.partial().expand()`,
`.expand_kwargs()`, chained mapping (mapping over a mapped task's output),
`XComArg.map` and `.zip`, mapped task groups, and `map_index_template`.

## Design

### Compiled form

```json
{
  "task_id": "square",
  "type": "python",
  "depends_on": ["make_items"],
  "call_args": {"factor": 2},
  "mapping": {
    "expand": [
      {"param": "x", "from_task": "make_items"},
      {"param": "y", "values": [1, 2]}
    ]
  }
}
```

Validation (`domain.DAGSpec.Validate`): the task is `python`; `expand` is
not empty; each entry has a unique, non empty `param` and exactly one of
`values` (non empty) or `from_task`; `from_task` is in `depends_on` and is
not itself mapped; a mapped `param` is not also in `call_args` or
`xcom_input`; the product of the literal lengths is at most
`domain.DefaultMaxMapLength` (1024).

### Expansion (pure)

`scheduler.PlanExpansion(mapping, lengths, maxLength)` returns either a
length or a failure note. For each entry, in order, the length is
`len(values)` or `lengths[from_task]`; a source with no record or with an
unmappable kind is a failure, reported for the first such entry. Then the
product is folded left: a zero length makes it zero; otherwise, before each
multiplication, `product > maxLength / n` means the cap is exceeded, so the
fold stops before it can overflow. Cost O(k) for k mapped arguments, no
allocation.

`domain.MapItemIndexes(mapIndex, lengths)` is the inverse used by the agent
and the server: a mixed radix decomposition, last argument fastest:
`idx[k-1] = m mod n[k-1]`, `m = m div n[k-1]`, and so on to the first.
O(k). A property test checks that the N decompositions of 0 to N-1 are
distinct and cover the cartesian product in lexicographic order, which is
`itertools.product` order.

### Length records

Migration: `task_map (tenant_id, dag_run_id, task_id, map_index, kind,
length, source_try, source_epoch, offsets, created_at)`, primary key
`(dag_run_id, task_id, map_index)`. `(source_try, source_epoch)` is the
**source generation** (ADR 0131 item 5): the try number and attempt epoch
of the write. `offsets` is the byte offset of each top level element of an
inline value (`length + 1` int32 values, at most 16 KiB at the 4,096 cap),
empty for a files path value.

The agent RPC that writes a `return_value` writes the row in the same
transaction as the XCom index row when the writing task is a source of a
mapping in its DAG version (the spec marks it). An upsert keyed on the
primary key replaces an older generation. Clear deletes the rows of the
cleared sources, with their XComs.

The length is never found by decoding the value. For an inline value (at
most 256 KiB) the server reads the first token for the kind and walks the
value with a streaming tokenizer: one depth counter, a top level element
boundary recorded in `offsets` each time depth returns to 1, and for an
object the set of top level keys, so a repeated key makes the kind
`other`. O(bytes) time, O(length) memory for the offsets and keys. For a
value on the files path (#2455) the agent runs the same count on the file
and reports `kind` and `length` with the push; the server stores them for
that run only, and the caps apply before any row is inserted.

**Redis datastore** (ADR 0117). The value lives in Redis and its index row
in Postgres, which are not one transaction. The write order is: value to
Redis, then one Postgres transaction with the XCom index row and the
`task_map` row. A crash between the two leaves a value with no row, which
reads as "no value" (the mapped task fails cleanly, item 5), never a row
with no value. The push is acknowledged only after the Postgres
transaction, the agent retries an unacknowledged push, and the agent
reports success only after an accepted push (an undelivered output fails
the upstream), so an upstream in `success` with no `task_map` row cannot
exist. A value that expires or is evicted later is caught by the item
read.

The tick's snapshot query reads the `task_map` rows of its runs' mapped
sources only, without `offsets`.

### Planner

`RunState` gains:

- `MapLengths map[string]MapLength`: per source task, kind, length and
  generation.
- `Instances map[string]MappedTaskState`: for an expanded task, its
  recorded instance count and generation, a count per state of its
  terminal instances, and the rows of its non terminal instances
  (`map_index`, state, try number, dispatch backoff), sorted by
  `map_index`.

Terminal instances never enter the tick read (ADR 0131 item 12): their
counts come from one `GROUP BY` per mapped task, maintained by the
incremental tick from the transitions it already sees.

The graph keeps one node per task. In `planRun`:

1. A mapped task whose placeholder is in `none` is decided by its trigger
   rule as now. When the decision is `scheduled`, the planner emits a
   `PlannedExpansion{TaskID, Length, Generation}` or, when
   `PlanExpansion` fails, a transition of the placeholder to `failed` with
   the note and no retry. Length zero emits the placeholder's move to
   `skipped`. Before emitting an expansion the planner adds its length to
   the run's instance rows (expanded, `removed` included, plus those
   planned this tick) and fails the task when the sum would pass
   `scheduler.max_mapped_instances_per_run`.
2. An expanded task's effective state for its downstream tasks is a count
   per state: a fixed size array indexed by `domain.TaskState`, the
   terminal counts plus the non terminal rows, O(non terminal instances)
   per tick. The trigger rule functions take counts instead of a slice of
   states; an unmapped upstream contributes a count of one, so their
   results for unmapped DAGs are unchanged (the existing trigger rule
   tests run against both shapes). `removed` is not counted.
3. Each instance goes through the existing retry and `scheduled` to
   `queued` steps, in `map_index` order, spending the same headroom, pool
   and per task caps as any task, plus its pacing cap:
   `max_active_tis_per_dagrun` when set, otherwise
   `scheduler.mapped_task_concurrency` (default 32). A
   `PlannedTransition` gains `MapIndex`, `-1` for every unmapped task.

### Expansion writes

`scheduler.lease_fencing` is off by default, so every write is idempotent
on its own (ADR 0131 item 10). A new unique index on `(dag_run_id,
task_id, map_index)` backs them. Its migration first selects duplicates
of that triple (possible today, since the current unique key includes
`try_number`), refuses with them listed when there are any, and builds
the index with `CREATE UNIQUE INDEX CONCURRENTLY` (ADR 0090). Each is one statement in one
transaction:

| Write | Compare and set on | Effect |
|---|---|---|
| Expand | placeholder `(map_index = -1, state = none)` | placeholder becomes `map_index = 0, scheduled`; insert 1 to N-1 from `generate_series`; record count N and generation on the expansion |
| Grow | recorded count C and generation unchanged | insert C to L-1, record L and the new generation |
| Shrink | recorded count C and generation unchanged | indexes L to C-1 to `removed`, record L and the new generation |
| Revive | the row is `removed` and the recorded count unchanged | back to `none` with its next try |

Every statement's `WHERE` also checks both caps against the rows the run
holds, so a stale snapshot or a second leader cannot pass them. Zero rows
written means another writer won or the state moved; nothing is retried
in that tick, and the next tick plans from the new state.

### Clear and re-expansion

Clearing never deletes an instance row (ADR 0131 item 11). A cleared
instance goes to `none` with its next try, as any cleared task does. A
mapped task whose source was cleared with it is re-expanded once the
source's new `task_map` row exists: the planner compares the new length
L with the recorded count C and emits a grow or a shrink, and the
indexes below min(L, C) are planned as usual with the new generation.
`removed` is terminal, is skipped by the trigger rule counts and by the
downstream array, and is undone only by a revive. Clearing one
`map_index` that is out of range of the current length fails the clear
with a message. A running instance that is cleared gets the stop of ADR
0123, and its late reports are refused by the attempt epoch fence.

### Agent contract

`proto/agent.proto` `TaskSpec` gains `map_index` (default `-1`),
`map_source_generation` (per mapped argument from a task, the generation
the expansion used) and `map_lengths` (per mapped argument, its length, in
`expand` order). `FetchXComRequest` gains `item` (default `-1`, the whole
value), `map_index` (the upstream instance, `-1` for an unmapped one) and
`generation`. An item read costs O(item): the server slices
`offsets[i]` to `offsets[i+1]` from the stored bytes, or for a files path
value the agent reads the file once and slices it. The read fails the
instance cleanly, without retry, with a note, when the generation
differs from the source's current `task_map` row, when an index is out of
range, or when the value is missing or expired. A literal item travels in
`call_args`, sliced by the server.

For a mapped downstream input the server assembles the array of the values
the instances wrote, in `map_index` order, leaving out an instance that
wrote none, as Airflow's lazy sequence does: one keyset read in
`map_index` order, O(total bytes). An array above 256 KiB goes through
the files path of #2455.

### The `map_index` surface

Every place a task instance is identified carries `map_index`, in the same
step that first creates a row with `map_index >= 0`:

- state transitions and their guards in `internal/storage` (every
  `WHERE task_id = ...` that targets one instance);
- the agent identity and the attempt token claims (`internal/agentrpc`,
  `internal/auth`), so an instance's token cannot write another's state;
- pod name and labels (`internal/executor`): the name gains the index, the
  labels gain `map_index`, and the warm pool placement keys stay per task;
- log paths and keys (`internal/logs`) and the external log URL;
- XCom, task state store (ADR 0124) and usage event keys;
- the tries endpoint and every `/api/v2/` task instance response.

### API and UI

`/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/listMapped`
and the `{map_index}` paths read the instance rows with keyset pagination
on `map_index`; the grid summary counts a mapped task's instances with one
`GROUP BY task_id, state`; `map_index` is the real index in every task
instance response.

### Configuration

- `DEXAFLOW_EXPERIMENTAL_TASK_MAPPING=1` at compile: the parser emits
  `mapping` instead of refusing.
- `experimental.task_mapping` (server): register a DAG version with a
  mapped task. Off by default. The server refuses to start with it on
  unless `scheduler.incremental_tick` is `on` and `scheduler.lease_fencing`
  is `true` (ADR 0131 item 12). The local edition turns both on with the
  switch, since it is one process.
- `scheduler.max_map_length`: default 1024, at most 4,096 until the
  benchmark below has measured more.
- `scheduler.max_mapped_instances_per_run`: default 10,000.
- `scheduler.mapped_task_concurrency`: default 32, the pacing cap of a
  mapped task with no `max_active_tis_per_dagrun`.

## Compatibility and safety

Every field is additive. A DAG without `mapping` compiles to the same
`dag.json` and plans the same transitions; the trigger rule tests and the
tick benchmarks prove it at each step. An older server refuses a
`dag.json` with `mapping` (unknown field).

**Rollback** (ADR 0131 item 15). Turning `experimental.task_mapping` off
only blocks new registrations of DAG versions with mapped tasks; runs
already expanded keep running. A release from before step 3 would read
rows with `map_index >= 0` as more instances of one task id, so the
upgrade notes say to drain or fail the runs of mapped DAGs before rolling
back past it, and the down migration of `task_map` refuses while such rows
exist. The other migrations are additive.

## Test plan

- Parser: the compiled form for literal, upstream, partial and product
  mappings; each refusal (positional arguments, unknown or repeated
  parameter, empty or non list literal, chained mapping, a form not yet
  supported) with its message; the refusal with its line when the switch
  is off.
- Domain: every validation rule above, and the not yet wired refusal.
- Scheduler: `PlanExpansion` table tests (missing source, unmappable kind,
  zero, cap exactly met and exceeded by one, product overflow), the
  `MapItemIndexes` property test, then per step: expansion decisions, the
  per run cap with `removed` rows, aggregate trigger rules, per instance
  retries, the pacing cap.
- Tick benchmark: N runs, each at the per run cap, on the incremental
  tick; the bar for raising the ceiling of `scheduler.max_map_length`.
- Storage (integration): each expansion write (expand, grow, shrink,
  revive) under two writers and under a stale generation; both caps in the
  statement; the unique index; the `task_map` write in the XCom
  transaction on the Postgres and the Redis datastores, with a crash
  between the Redis write and the Postgres transaction; the streaming count
  and offsets against a full decode on random JSON, repeated keys
  included; clear keeping every instance row and its tries.
- Agent: an item read with a stale generation, an out of range index and
  an expired value each fail the instance without retry.
- End to end on Lite: a DAG mapping over an upstream's list and reducing
  the outputs.

## Rollout

1. ADR, spec, compiled form behind the compile switch, validation that
   still refuses at register, the pure expansion and index functions.
2. An issue for the incremental tick default flip, `task_map` migration
   with generation and offsets, the streaming count,
   its write on both datastores, the XCom `map_index` column, the unique
   index, the server switch with its tick and fencing requirement, and the
   three settings.
3. Planner expansion, the idempotent expansion writes with the caps in the
   statement, aggregate trigger rules over counts, per instance planning
   and pacing, terminal instances out of the tick read, the benchmark.
4. Agent and runtime contract: `map_index` across the whole surface above,
   generation fenced item reads, the assembled downstream array,
   `ti.map_index`.
5. API and UI endpoints, clear and mark of one index, the Lite end to end
   test, docs pages (including the Airflow compatibility note that the
   consumer of an unmappable value fails, not its upstream, and the
   rollback rule in the upgrade notes).
6. Classic operator mapping and `expand_kwargs`.

## Open questions

- Whether `task_map` rows of a finished run are kept for the UI or dropped
  with the run's XComs by retention.

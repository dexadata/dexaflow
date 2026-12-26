---
title: "Spec 0001: dynamic task mapping"
linkTitle: "0001 · Dynamic task mapping"
weight: 10
description: "What ADR 0131 builds: the compiled form of a mapped task, the scheduler's expansion and instance planning, the length records, the agent contract, and the steps it ships in."
---

**Status:** Draft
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

Migration: `task_map (tenant_id, dag_run_id, task_id, map_index, length,
kind, created_at)`, primary key `(dag_run_id, task_id, map_index)`. The
agent RPC that writes a `return_value` writes the row in the same
transaction when the writing task is a source of a mapping in its DAG
version (the spec marks it), with `kind` `list`, `dict` or `other` read from
the first byte of the JSON value and `length` counted by a streaming
tokenizer that does not build the value. Clear deletes the rows of the
cleared sources, so a cleared source is read again when it writes its
new value. The tick's snapshot query reads the rows of its runs' mapped
sources only.

The length is never found by decoding the value. For an inline value the
server reads the first token for the kind and counts top level elements
(or object members) with a streaming tokenizer, depth tracked with one
counter, within the XCom size budget: O(bytes) time, O(1) memory. For a
value on the files path (#2455) the agent reports `kind` and `length` with
the push; the server stores them for that run only and the cap applies
before any row is inserted.

### Planner

`RunState` gains:

- `MapLengths map[string]MapLength`: per source task, length and kind.
- `Instances map[string][]InstanceRow`: for an expanded task, its
  instance rows (`map_index`, state, try number, dispatch backoff), sorted
  by `map_index`.

The graph keeps one node per task. In `planRun`:

1. A mapped task whose placeholder is in `none` is decided by its trigger
   rule as now. When the decision is `scheduled`, the planner emits a
   `PlannedExpansion{TaskID, Length}` or, when `PlanExpansion` fails, a
   transition of the placeholder to `failed` with the note and no retry.
   Length zero emits the placeholder's move to `skipped`. Before emitting
   an expansion the planner adds its length to the run's instance count
   (the rows already expanded plus those planned this tick) and fails the
   task when the sum would pass `scheduler.max_mapped_instances_per_run`.
2. An expanded task's effective state for its downstream tasks is not one
   state but a count per state: a fixed size array indexed by
   `domain.TaskState`, filled once per task per tick in O(instances). The
   trigger rule functions take counts instead of a slice of states; an
   unmapped upstream contributes a count of one, so their results for
   unmapped DAGs are unchanged (the existing trigger rule tests run
   against both shapes).
3. Each instance goes through the existing retry and `scheduled` to
   `queued` steps, in `map_index` order, spending the same headroom, pool
   and per task caps as any task, plus `max_active_tis_per_dagrun`. A
   `PlannedTransition` gains `MapIndex`, `-1` for every unmapped task.

The store applies a `PlannedExpansion` as one statement: update the
placeholder to `map_index = 0, state = scheduled` where it is still
`(map_index = -1, state = none)`, and insert 1 to N-1 from
`generate_series`, in one transaction. Zero rows updated means another
writer won, and the insert is skipped.

### Clear and re-expansion

Clearing never deletes an instance row (ADR 0131 item 10). A cleared
instance goes to `none` with its next try, as any cleared task does. A
mapped task whose source was cleared with it is re-expanded once the
source's new `task_map` row exists: the planner compares the new length
L with the current instance count C. For L > C it inserts indexes C to
L-1; for L < C it moves indexes L to C-1 to `removed`; the indexes below
min(L, C) are planned as usual. `removed` is terminal, is skipped by the
trigger rule counts and by the downstream array, and is undone only by a
later re-expansion that grows past it (the row goes back to `none` with
its next try). A running instance that is cleared gets the stop of ADR
0123, and its late reports are refused by the attempt epoch fence.

### Agent contract

`proto/agent.proto` `TaskSpec` gains `map_index` (default `-1`) and
`map_lengths` (per mapped argument, its source length, in `expand` order).
`FetchXComRequest` gains `item` (default `-1`, the whole value) and
`map_index` (the upstream instance, `-1` for an unmapped one). For a
mapped downstream input the server assembles the array of the values the
instances wrote, in `map_index` order, leaving out an instance that wrote
none, as Airflow's lazy sequence does. A literal item travels in `call_args`, sliced by the server.

### API and UI

`/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/listMapped`
and the `{map_index}` paths read the instance rows; the grid summary
counts a mapped task's instances; `map_index` is the real index in every
task instance response.

### Configuration

- `DEXAFLOW_EXPERIMENTAL_TASK_MAPPING=1` at compile: the parser emits
  `mapping` instead of refusing.
- `experimental.task_mapping` (server): register a DAG version with a
  mapped task. Off by default.
- `scheduler.max_map_length`: default 1024, at most 10,000.
- `scheduler.max_mapped_instances_per_run`: default 10,000.

## Compatibility and safety

Every field is additive. A DAG without `mapping` compiles to the same
`dag.json` and plans the same transitions; the trigger rule tests and the
tick benchmarks prove it at each step. An older server refuses a
`dag.json` with `mapping` (unknown field). The migrations are additive
(new table, new column with a default), so a rollback leaves them unused.

## Test plan

- Parser: the compiled form for literal, upstream, partial and product
  mappings; each refusal (positional arguments, unknown or repeated
  parameter, empty or non list literal, chained mapping, a form not yet
  supported) with its message; the refusal with its line when the switch
  is off.
- Domain: every validation rule above, and the not yet wired refusal.
- Scheduler: `PlanExpansion` table tests (missing source, unmappable kind,
  zero, cap exactly met and exceeded by one, product overflow), the
  `MapItemIndexes` property test, then per step: expansion decisions,
  aggregate trigger rules, per instance retries and caps, the tick
  benchmark with a 1,000 instance task.
- Storage (integration): the guarded expansion under two writers, the
  `task_map` write in the XCom transaction, the streaming length count
  against a full decode on random JSON, clear keeping every instance row
  and its tries, re-expansion growing and shrinking (`removed`).
- End to end on Lite: a DAG mapping over an upstream's list and reducing
  the outputs.

## Rollout

1. ADR, spec, compiled form behind the compile switch, validation that
   still refuses at register, the pure expansion and index functions.
2. `task_map` migration and its write, the XCom `map_index` column, the
   server switch and `scheduler.max_map_length`.
3. Planner expansion, aggregate trigger rules, per instance planning, the
   store's expansion write.
4. Agent and runtime contract: `map_index`, item reads, the assembled
   downstream array, `ti.map_index`.
5. API and UI endpoints, clear and mark of one index, the Lite end to end
   test, docs pages (including the Airflow compatibility note that the
   consumer of an unmappable value fails, not its upstream).
6. Classic operator mapping and `expand_kwargs`.

## Open questions

- Streams are not the first user: Python `expand()` comes first, for the
  1.0 focus on Airflow compatibility, and streams keep their static fan out
  until the amendment that ADR 0131 item 12 names.
- Whether `task_map` rows of a finished run are kept for the UI or dropped
  with the run's XComs by retention.

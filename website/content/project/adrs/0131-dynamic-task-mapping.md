---
title: "ADR 0131: dynamic task mapping, a task expanded at run time into one instance per item, under a cap"
linkTitle: "0131 · Dynamic task mapping"
weight: 1310
description: "ADR 0131: Dexaflow runs Airflow's expand() and partial().expand() on TaskFlow tasks. The scheduler expands a mapped task when its upstreams are done, into one task instance per item, from a length the server recorded when the upstream wrote its value. A cap bounds every expansion, each instance retries alone, and a downstream receives every instance's value in map index order. Experimental and off by default."
---

**Status:** Proposed
**Date:** 2026-12-26
**Relates:** ADR 0003 (a DAG is a `dag.json` and an image), ADR 0004 (thin agent), ADR 0024 (structural shim), ADR 0040 (operator arguments), ADR 0043 (dbt groups expand at compile), ADR 0048 (no user code in the control plane), ADR 0051 (orchestration and execution state machines), ADR 0053 (admission), ADR 0064 (branching and skip), ADR 0066 (pool slots), ADR 0090 (expand and contract migrations), ADR 0101 (mutation testing), ADR 0115 (incremental tick), ADR 0126 (Dexa Engine), ADR 0127 (stream commit), [Spec 0001](/project/specs/0001-dynamic-task-mapping/), #376, #2966

## Context

Airflow's dynamic task mapping lets a DAG decide at run time how many
copies of a task to run: `process.expand(item=list_files())` runs one
`process` per file the upstream returned, each with its own state, log,
retries and `map_index`. It is among the most used Airflow 2.3+ features,
and DAGs written for Airflow 3 use it for fan out over files, partitions,
tables and API pages.

Dexaflow refuses every form of it at compile (`.expand`, `.partial`,
`.expand_kwargs`, `.map`, `.zip`, a mapped task group). The data model was
built for it but never used: `task_instances.map_index` exists, defaults to
`-1` and is part of the unique key `(dag_run_id, task_id, map_index,
try_number)`, while the planner, the XCom store and the agent contract all
key on `task_id` alone. #376 closed it as not planned for 0.x; the 2026-11-09
pattern inventory (AF-40) kept it as the largest gap left.

Dexa Engine needs the same mechanism. ADR 0126 fixes a stream's parallelism
at compile time (N data tasks, the dbt group pattern of ADR 0043) and defers
dynamic mapping to its own ADR, so that a stream's plan task can later
decide how many splits to read. #2966 (phase F4.1) is that ADR.

Three constraints shape the design. The tick talks no SQL and must not
parse user values (ADR 0048, `internal/scheduler/AGENTS.md`): reading an
upstream's XCom to count its items inside the tick would put an unbounded
JSON decode in the hot path. The planner keys every decision on `task_id`,
so instances must not multiply the cost of the tasks that are not mapped.
And a mapped task must not be able to insert an unbounded number of rows:
one bad upstream returning a million items would stall every run behind it.

## Decision

1. **What is supported first.** `.expand(**kwargs)` and
   `.partial(**kwargs).expand(**kwargs)` on a TaskFlow `@task` (also after
   `.override(...)`). Later steps, each with its own refusal until it lands:
   `Operator.partial(task_id=...).expand(...)` on classic and provider
   operators, `.expand_kwargs(...)`, mapping over the output of a mapped
   task, `XComArg.map` and `.zip`, and mapping a task group. A form not yet
   supported keeps its compile refusal with the line of `dag.py` that used
   it, as today.

2. **What a mapped argument may be.** A literal list or tuple of JSON values
   (known at compile time, never empty), or the whole return value of an
   upstream task. An upstream value that is a list maps over its elements;
   a dict maps over its items, each delivered as a `[key, value]` pair in
   the order the upstream wrote them. Several mapped arguments expand to
   their cartesian product in the order the call names them, the last one
   varying fastest, so `map_index` numbers the same items Airflow numbers.
   `partial(...)` arguments, literals or upstream outputs, reach every
   instance unchanged, through the existing `call_args` and `xcom_input`.

3. **The compiled form.** A mapped task carries a `mapping` object in
   `dag.json`: `expand`, an ordered array of `{param, values}` or `{param,
   from_task}`. Everything else about the task is the same as for an
   unmapped one. An older server refuses the unknown field, which is the
   correct failure for a DAG that needs a newer scheduler.

4. **When a task is expanded.** Before expansion a mapped task has one
   placeholder row, `map_index = -1`, as every task has today. When the
   planner would move the placeholder out of `none` to `scheduled`, it
   expands it instead: one guarded write replaces the placeholder with N
   rows, `map_index` 0 to N-1, each in `scheduled`. When the trigger rule
   decides `skipped` or `upstream_failed`, the placeholder takes that state
   and nothing is expanded. A length of zero settles the placeholder as
   `skipped`, as Airflow does. The write is guarded on the placeholder row
   still being in `none`, so two leaders or a replayed tick never expand
   twice.

5. **Where the length comes from.** The tick never reads an XCom value.
   When a task whose output feeds a mapping writes its `return_value`, the
   server records the value's length and kind (list, dict or neither) in a
   `task_map` row in the same write, the role Airflow's `TaskMap` table
   plays. The tick reads those rows with the run's task instances. A
   literal's length is in `dag.json`. For an inline value the server counts
   the top level elements with a streaming tokenizer, within the XCom size
   budget, and never decodes the whole value. A value that travels through
   the files path (#2455) never reaches the server as a value: there the
   agent reports kind and length with the push, and the server trusts that
   report only for that run, and only after the cap of item 6. A source that wrote no value, or a
   value that is neither a list nor a dict, fails the mapped task without
   retry, with a note naming the upstream and the kind it wrote. Airflow
   fails the upstream at push time instead; Dexaflow fails the consumer,
   because the upstream finished and its value is valid for its other
   downstream tasks, and because the agent writes XCom after the task
   process exited.

6. **The cap.** A new server setting, `scheduler.max_map_length`, bounds
   every expansion: default 1024 (Airflow's `core.max_map_length`), at most
   10,000. A product above it fails the mapped task without retry, with the
   length and the setting in the note; the product is computed with an
   early stop, so it never overflows. The compiler refuses a literal
   product above the default. A second setting,
   `scheduler.max_mapped_instances_per_run` (default 10,000), bounds the sum
   of instances across every mapped task of one run: without it 50 mapped
   tasks at 1024 would insert 51,200 rows into one run, and the tenant
   limits count active task instances, not rows. An expansion that would
   pass it fails the same way, with both numbers in the note. Instances count one by one toward
   `max_active_tasks`, `max_active_tis_per_dag`, the pools (ADR 0053, ADR
   0066) and the tenant limits, and `max_active_tis_per_dagrun`, which the
   compiler already carries, starts to bind.

7. **Running one instance.** The agent's task spec gains the instance's
   `map_index` and, per mapped argument, the length of its source. The
   agent turns `map_index` into one item index per argument (mixed radix,
   the last argument fastest) and asks the server for that item only, so N
   instances over a list of N values read N values, not N lists. A literal
   item is sliced from `dag.json` by the server. The runtime sees the item
   as the function's argument, and `ti.map_index` and the Airflow context
   carry the index.

8. **The output of a mapped task.** Each instance writes its own
   `return_value`, keyed by its `map_index`; the XCom store gains the
   column (an expand and contract migration, ADR 0090). A downstream that
   takes a mapped task's output receives one JSON array of the values the
   instances wrote, in `map_index` order. An instance that wrote none
   (skipped, failed under a permissive trigger rule, or `removed`) is left
   out, not given as `null`, because that is what Airflow's lazy sequence
   yields when iterated. The
   existing XCom budgets apply to the assembled array, and above them the
   files path of #2455 takes over.

9. **Trigger rules over instances.** A downstream sees a mapped task as
   the multiset of its instances' states, as Airflow counts each instance:
   `all_success` needs every instance in `success`, `one_failed` fires on
   the first failed instance, and so on. A placeholder settled without
   expansion counts once, in its state. Branching (ADR 0064) skips the
   placeholder, so a mapped task a branch did not follow is never
   expanded.

10. **Retries, clear and marks.** Each instance retries alone, with its own
    `try_number`, and infra re-placement (ADR 0051) is per instance.
    Clearing never deletes instance rows, because each row carries its try
    history and the logs, XComs and usage events of its index: a deleted
    and recreated index 3 would start again at try 1 and collide with them.
    Clearing a mapped task as a whole clears each instance like any task
    (same row, next try). When the mapped task is cleared with the upstream
    that feeds it, the next expansion reconciles against the new length:
    it adds the missing indexes when the length grew and marks the surplus
    `removed` (Airflow's state) when it shrank, and `removed` instances
    count for nothing in trigger rules or in the downstream array. Clearing
    one `map_index` clears that instance only. An instance still running
    when it is cleared is stopped as any cleared task is (ADR 0123), and the
    attempt epoch fence (ADR 0051) refuses its late reports, so it cannot
    overwrite the next try.

11. **API and UI.** The Airflow 3.2 endpoints for mapped task instances
    (`listMapped`, the `{map_index}` paths, the `map_index` query
    parameter) answer from the real rows, and the grid shows a mapped task
    with its instance count and aggregate state, so the embedded UI needs
    no change.

12. **Dexa Engine.** This mechanism is what ADR 0126 deferred. A stream
    keeps its static fan out until an amendment of ADR 0126 and ADR 0127
    says otherwise; the plan task returning its splits as a list and the
    data task mapped over it is the expected shape. No engine code changes
    with this ADR.

13. **Experimental and off by default.** The parser compiles a mapped task
    only when `DEXAFLOW_EXPERIMENTAL_TASK_MAPPING=1` is set for the
    compile, and refuses it otherwise exactly as today. The server registers
    a DAG version with a mapped task only when its experimental switch for
    task mapping is on, next to the engine's (ADR 0126 item 10); until the
    scheduler steps of Spec 0001 land, it refuses every mapped task at
    validation, so nothing compiles into a DAG that would run wrong.

14. **How it is proven.** Tests first (ADR 0011), mutation testing of the
    planner and expansion code (ADR 0101), and an algorithm review of each
    step against this ADR. The expansion and index functions are pure and
    covered with table and property tests; the tick benchmark gains a run
    with a 1,000 instance mapped task; an integration test proves the
    guarded expansion write under two writers; and an end to end test on
    Lite runs a mapped DAG and checks the instances, their outputs and the
    reduce downstream.

## Consequences

- The most common Airflow 3 fan out runs unchanged, with per item retries
  and logs, instead of a refusal.
- The planner gets a second level: tasks stay the graph's nodes, and a
  mapped task's instances are planned under it. Spec 0001 keeps the cost of
  unmapped tasks the same and makes a mapped task cost O(instances) per
  tick, with an aggregate counted once per task.
- The XCom store and the agent contract gain `map_index`. Both are
  additive; a value written before the change reads as `map_index = -1`.
- A new table (`task_map`) and two settings (`scheduler.max_map_length`,
  `scheduler.max_mapped_instances_per_run`).
- Failing the consumer of an unmappable value, not its upstream, differs
  from Airflow; the Airflow compatibility page says so when the feature
  ships.
- Mapped instances multiply rows. The cap bounds one expansion; the
  existing run retention bounds the rest.
- Until the later steps land, users of `expand_kwargs`, classic operator
  mapping and mapped task groups still see refusals.

## Alternatives considered

- **Expand at compile time only**, the dbt group pattern. It works for
  literal lists and is what ADR 0126 does for streams, but the reason to map
  is that the count is known only at run time.
- **One pod loops over every item.** Cheap, but an item cannot retry or be
  cleared alone, the UI shows one log, and the Airflow contract (`map_index`,
  per instance state) breaks.
- **Delete and recreate the instances on clear.** Simpler reconcile, but
  it loses the try history and reuses `(task_id, map_index)` keys that logs,
  XComs and usage events already point at.
- **Materialize every instance at run creation.** The length is unknown
  then for any mapping over an upstream's output.
- **Count items by reading the XCom value in the tick.** Puts a JSON decode
  of a user value, of unbounded size, in the hot path and a SQL read per
  mapped task per tick in a package that talks no SQL.
- **Fail the upstream when it pushes an unmappable value**, as Airflow
  does. The agent writes XCom after the task process exited, and the value
  is valid for the upstream's other consumers.

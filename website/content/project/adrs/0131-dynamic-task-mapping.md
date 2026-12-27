---
title: "ADR 0131: dynamic task mapping, a task expanded at run time into one instance per item, under a cap"
linkTitle: "0131 · Dynamic task mapping"
weight: 1310
description: "ADR 0131: Dexaflow runs Airflow's expand() and partial().expand() on TaskFlow tasks. The scheduler expands a mapped task when its upstreams are done, into one task instance per item, from a length the server recorded when the upstream wrote its value. A cap bounds every expansion, each instance retries alone, and a downstream receives every instance's value in map index order. Experimental and off by default."
---

**Status:** Accepted (2026-12-27)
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
   the order the upstream wrote them, and a JSON object with a repeated key
   cannot be mapped over (item 5). Several mapped arguments expand to their
   cartesian product in the order the call names them, the last one varying
   fastest, so `map_index` numbers the same items Airflow numbers.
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
   expands it instead: one write replaces the placeholder with N rows,
   `map_index` 0 to N-1, each in `scheduled`. When the trigger rule decides
   `skipped` or `upstream_failed`, the placeholder takes that state and
   nothing is expanded. A length of zero settles the placeholder as
   `skipped`, as Airflow does.

5. **Where the length comes from, and the source generation.** The tick
   never reads an XCom value. When a task whose output feeds a mapping
   writes its `return_value`, the server records in a `task_map` row, in
   the same write: the value's kind (list, dict or other), its length, and
   the **source generation**, the upstream's try number and attempt epoch
   (ADR 0051) of the write. This is the role Airflow's `TaskMap` table
   plays. A literal's length is in `dag.json` and its generation is the DAG
   version.
   - For an inline value (at most the 256 KiB XCom limit) the server reads
     the first token for the kind and counts top level elements with a
     streaming tokenizer, one depth counter and the set of top level keys
     for a dict, and never decodes the whole value. An object with a
     repeated top level key is recorded as `other`.
   - A value that travels through the files path (#2455) never reaches the
     server as a value: the agent counts it the same way and reports kind
     and length with the push, and the server trusts that report only for
     that run, after the caps of item 6.
   - **On the Redis datastore** (ADR 0117) the value and its index are not
     one transaction. There the `task_map` row is written in Postgres in
     the transaction that records the XCom's index row, after the value is
     in Redis, so a row never names a value that was not written. A value
     that later expires or is evicted is caught at item read time (item 7),
     not at expansion. If the server dies after the value reached Redis and
     before that transaction, the push was never acknowledged: the agent
     retries an unacknowledged push, and a push that still fails fails the
     upstream with an undelivered output, because the agent reports success
     only after the push was accepted. So an upstream in `success` with no
     `task_map` row cannot exist; the orphan value in Redis expires with its
     key.
   - A source that wrote no value, or a value of kind `other`, fails the
     mapped task without retry, with a note naming the upstream and the
     kind. Airflow fails the upstream at push time instead; Dexaflow fails
     the consumer, because the upstream finished and its value is valid for
     its other downstream tasks, and because the agent writes XCom after
     the task process exited.

6. **The caps, enforced where rows are written.**
   - `scheduler.max_map_length` bounds one expansion: default 1024
     (Airflow's `core.max_map_length`), at most 4,096 until the tick
     benchmark of item 18 has measured more.
   - `scheduler.max_mapped_instances_per_run` (default 10,000) bounds the
     instance rows of one run across every mapped task: 50 mapped tasks at
     1024 would otherwise insert 51,200 rows into one run, and the tenant
     limits count active task instances, not rows. Rows marked `removed`
     count, and a re-expansion that grows counts its new rows.
   - The planner checks both caps and fails the task with both numbers in
     the note, and the store's expansion statement checks them again in its
     own `WHERE`, so a stale snapshot or a second leader cannot pass them.
   - The product is computed with an early stop, so it never overflows.
     The compiler refuses a literal product above the default.
   - **Pacing.** A mapped task with no `max_active_tis_per_dagrun` runs at
     most 32 instances at once per run (`scheduler.mapped_task_concurrency`,
     overridable per task by `max_active_tis_per_dagrun`): the Kubernetes
     client defaults to 5 QPS, and a fan out of 1024 pods at once would
     starve dispatch for every tenant. Instances also count one by one
     toward `max_active_tasks`, `max_active_tis_per_dag`, the pools (ADR
     0053, ADR 0066) and the tenant limits.

7. **Running one instance.** The agent's task spec gains the instance's
   `map_index`, the expansion's source generation, and per mapped argument
   the length of its source. The agent turns `map_index` into one item
   index per argument (mixed radix, the last argument fastest) and asks the
   server for that item only. The read is O(item), not O(value): the server
   records the byte offset of each top level element in the `task_map` row
   when it counts them (inline values), and slices the item from the stored
   bytes; for a files path value the agent reads the file once and slices
   it locally. A literal item is sliced from `dag.json` by the server. The
   read **fails the instance cleanly, without retry**, with a note, when
   the source generation it carries differs from the source's current one
   (the source was cleared and wrote again), when an index is out of range,
   or when the value is missing or expired. The runtime sees the item as
   the function's argument, and `ti.map_index` and the Airflow context
   carry the index.

8. **The output of a mapped task.** Each instance writes its own
   `return_value`, keyed by its `map_index`; the XCom store gains the
   column (an expand and contract migration, ADR 0090). A downstream that
   takes a mapped task's output receives one JSON array of the values the
   instances wrote, in `map_index` order. An instance that wrote none
   (skipped, failed under a permissive trigger rule, or `removed`) is left
   out, not given as `null`, because that is what Airflow's lazy sequence
   yields when iterated. The array is assembled once per downstream
   attempt, with one keyset read in `map_index` order: O(total bytes). When
   it passes the 256 KiB inline XCom limit it goes through the files path
   of #2455, as any large value does.

9. **Trigger rules over instances.** A downstream sees a mapped task as
   the multiset of its instances' states, as Airflow counts each instance:
   `all_success` needs every instance in `success`, `one_failed` fires on
   the first failed instance, and so on. A placeholder settled without
   expansion counts once, in its state, and `removed` instances count for
   nothing. Branching (ADR 0064) skips the placeholder, so a mapped task a
   branch did not follow is never expanded.

10. **Every expansion write is idempotent.** `scheduler.lease_fencing` is off
    by default, so two leaders can plan the same run for a moment. Each
    write (the expansion from the placeholder, a grow, a shrink to
    `removed`, and the revival of a `removed` index) is one statement that
    compares and sets on what it read: the placeholder still `(map_index =
    -1, state = none)`, or the expansion's recorded instance count and
    source generation unchanged. A new unique index on `(dag_run_id,
    task_id, map_index)` makes a duplicate insert fail instead of adding a
    row. Today's unique key also holds `try_number`, so an old database
    could hold more than one row per instance: the migration checks for
    duplicates first, refuses with the offending rows when there are any,
    and builds the index concurrently (ADR 0090). A write that matches nothing did nothing, and the next tick plans
    from the new state.

11. **Retries, clear and marks.** Each instance retries alone, with its own
    `try_number`, and infra re-placement (ADR 0051) is per instance.
    Clearing never deletes instance rows, because each row carries its try
    history and the logs, XComs and usage events of its index: a deleted
    and recreated index 3 would start again at try 1 and collide with them.
    Clearing a mapped task as a whole clears each instance like any task
    (same row, next try). When the mapped task is cleared with the upstream
    that feeds it, the next expansion reconciles against the new length and
    generation: it adds the missing indexes when the length grew, marks the
    surplus `removed` (Airflow's state) when it shrank, and revives a
    `removed` index (back to `none`, next try) when a later length covers it
    again. Clearing one `map_index` clears that instance only, and fails
    cleanly, like an item read, when its index is out of range of the
    current length. An instance still running when it is cleared is stopped
    as any cleared task is (ADR 0123), and the attempt epoch fence (ADR
    0051) refuses its late reports, so it cannot overwrite the next try.

12. **The tick stays bounded.** A run with thousands of instances must not
    make every tick read thousands of rows. Mapped tasks plan only on the
    incremental tick (ADR 0115) with lease fencing on, which reads only the
    runs and rows that changed; the server refuses to turn the task mapping
    switch on otherwise. The tick's read keeps terminal instances out, and
    carries per mapped task counts per state instead, which item 9 needs
    and nothing else does. The local edition (Lite) is one process, so
    fencing there is trivial: turning the switch on in the local edition
    turns the incremental tick and lease fencing on with it, and the end to
    end test of item 18 runs that way.

13. **API and UI.** The Airflow 3.2 endpoints for mapped task instances
    (`listMapped`, the `{map_index}` paths, the `map_index` query
    parameter) answer from the real rows with keyset pagination, and the
    grid shows a mapped task with its instance count and aggregate state
    from one `GROUP BY`, so the embedded UI needs no change.

14. **The whole `map_index` surface.** A task instance is identified by
    `(run, task, map_index)` everywhere it is identified today: the state
    transitions and their guards, the agent's identity and attempt token,
    the pod name and labels, the log paths and keys, the XCom, state store
    (ADR 0124) and usage event keys, and the tries endpoint. Spec 0001 lists
    each place; a step that touches one of them changes all of them, so no
    two instances of one task share a pod name, a log or a token.

15. **Rollback.** Turning the switch off only stops new registrations of
    DAG versions with mapped tasks; runs already expanded keep running.
    The release before the one that expands holds runs with `map_index >=
    0` rows that it would plan as separate tasks with the same id, so the
    upgrade notes say: drain or fail the runs of mapped DAGs before rolling
    back past it, and the down migration of the `task_map` table refuses
    while such rows exist.

16. **Dexa Engine.** This mechanism is what ADR 0126 deferred. Python
    `expand()` is its first user, for the 1.0 focus on Airflow
    compatibility. A stream keeps its static fan out until an amendment of
    ADR 0126 and ADR 0127 says otherwise; the plan task returning its
    splits as a list and the data task mapped over it is the expected
    shape. No engine code changes with this ADR.

17. **Experimental and off by default.** The parser compiles a mapped task
    only when `DEXAFLOW_EXPERIMENTAL_TASK_MAPPING=1` is set for the
    compile, and refuses it otherwise exactly as today. The server registers
    a DAG version with a mapped task only when its experimental switch for
    task mapping is on, next to the engine's (ADR 0126 item 10), and that
    switch requires the incremental tick with lease fencing (item 12).
    Until the scheduler steps of Spec 0001 land, the server refuses every
    mapped task at validation, so nothing compiles into a DAG that would
    run wrong.

18. **How it is proven.** Tests first (ADR 0011), mutation testing of the
    planner and expansion code (ADR 0101), and an algorithm review of each
    step against this ADR. The expansion and index functions are pure and
    covered with table and property tests. The tick benchmark gains N runs
    each at the per run cap, which is the bar for raising the ceiling of
    item 6. Integration tests prove each expansion write under two writers
    and a stale generation, the length record on both datastores, and the
    caps in the store statement. An end to end test on Lite runs a mapped
    DAG and checks the instances, their outputs and the reduce downstream.

## Consequences

- The most common Airflow 3 fan out runs unchanged, with per item retries
  and logs, instead of a refusal.
- The planner gets a second level: tasks stay the graph's nodes, and a
  mapped task's instances are planned under it. Spec 0001 keeps the cost of
  unmapped tasks the same and makes a mapped task cost O(instances) per
  tick, with an aggregate counted once per task.
- The XCom store and the agent contract gain `map_index`. Both are
  additive; a value written before the change reads as `map_index = -1`.
- A new table (`task_map`), a unique index on `(dag_run_id, task_id,
  map_index)` and three settings (`scheduler.max_map_length`,
  `scheduler.max_mapped_instances_per_run`,
  `scheduler.mapped_task_concurrency`).
- Task mapping needs the incremental tick and lease fencing, both off by
  default today, so turning it on is an operator decision with its own
  docs. Because `expand()` is part of Airflow compatibility for 1.0, this
  ties mapping on a cluster to the incremental tick leaving its default of
  off. No issue tracks that flip yet (2026-12-27); step 2 of Spec 0001
  opens it.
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

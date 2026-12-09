"""soak_fanout (cluster): the parallelism shape, with results through XCom.

Shape: 1 generator, 8 independent partition tasks that can all be dispatched in
the same tick, 1 reducer that waits for all 8. `max_active_tasks` is 4 on
purpose, so the scheduler must hold half of the ready siblings: a soak that
never pressures the cap would never notice the cap regressing.

The Lite version passes Parquet files between tasks on a shared disk. Here each
task is its own pod, so each partition computes its share of a deterministic
series and returns the sum through XCom, and the reducer checks the total
against the closed form. A partition that ran twice, ran on the wrong input or
never ran shows as a failed reducer.

Task types exercised: `python` (native).
"""
from __future__ import annotations

import os

from airflow.sdk import DAG, task

PARTITIONS = 8


def soak_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, "") or default)
    except ValueError:
        return default


@task
def generate() -> dict:
    return {"rows": soak_int("SOAK_FANOUT_ROWS", 200000)}


def _partition_body(meta: dict, part: int) -> dict:
    total = 0
    n = 0
    for i in range(part, meta["rows"], PARTITIONS):
        total += i
        n += 1
    return {"part": part, "n": n, "total": total}


@task
def part_0(meta: dict) -> dict:
    return _partition_body(meta, 0)


@task
def part_1(meta: dict) -> dict:
    return _partition_body(meta, 1)


@task
def part_2(meta: dict) -> dict:
    return _partition_body(meta, 2)


@task
def part_3(meta: dict) -> dict:
    return _partition_body(meta, 3)


@task
def part_4(meta: dict) -> dict:
    return _partition_body(meta, 4)


@task
def part_5(meta: dict) -> dict:
    return _partition_body(meta, 5)


@task
def part_6(meta: dict) -> dict:
    return _partition_body(meta, 6)


@task
def part_7(meta: dict) -> dict:
    return _partition_body(meta, 7)


@task
def reduce_all(parts: list) -> dict:
    seen = sorted(p["part"] for p in parts)
    if seen != list(range(PARTITIONS)):
        raise RuntimeError(f"reducer got partitions {seen}, expected 0..{PARTITIONS - 1}")
    rows = sum(p["n"] for p in parts)
    total = sum(p["total"] for p in parts)
    want = rows * (rows - 1) // 2
    if total != want:
        raise RuntimeError(f"reducer: partitions sum to {total} over {rows} rows, the closed form is {want}")
    print(f"reduce: {len(parts)} partitions, {rows} rows, total {total}")
    return {"partitions": len(parts), "rows": rows}


with DAG(
    "soak_fanout",
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=4,
    tags=["soak"],
):
    src = generate()
    reduce_all([part_0(src), part_1(src), part_2(src), part_3(src), part_4(src), part_5(src), part_6(src), part_7(src)])

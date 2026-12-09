"""soak_ingest (cluster): an ingest whose result is checked by a second pod.

The Lite version writes a DuckDB file that the next task reads back from the
same disk. On a cluster the two tasks run in different pods with nothing on
disk in common, so this version keeps the shape without the shared file:
`extract` generates SOAK_ROWS synthetic events from a seed derived from the
run, aggregates them per tenant in an in-memory SQLite database, and returns
the aggregate through XCom. `verify` regenerates the same events from the same
seed, in its own pod, and fails unless both aggregates agree. A lost, replayed
or truncated extract shows as a failed run, not as a green one.

Task types exercised: `python` (native).
"""
from __future__ import annotations

import hashlib
import os
import random
import sqlite3

from airflow.sdk import DAG, task

TENANTS = 16


def soak_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, "") or default)
    except ValueError:
        return default


def _seed(run_id: str) -> int:
    return int(hashlib.sha256(run_id.encode()).hexdigest()[:12], 16)


def _aggregate(seed: int, rows: int) -> dict:
    rng = random.Random(seed)
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE events (tenant INTEGER, amount INTEGER)")
    batch = []
    for _ in range(rows):
        batch.append((rng.randrange(TENANTS), rng.randrange(1, 1000)))
        if len(batch) >= 10000:
            con.executemany("INSERT INTO events VALUES (?, ?)", batch)
            batch.clear()
    if batch:
        con.executemany("INSERT INTO events VALUES (?, ?)", batch)
    per = con.execute(
        "SELECT tenant, COUNT(*), SUM(amount) FROM events GROUP BY tenant ORDER BY tenant"
    ).fetchall()
    con.close()
    digest = hashlib.sha256(repr(per).encode()).hexdigest()
    return {"rows": sum(r[1] for r in per), "tenants": len(per), "checksum": digest}


@task
def extract(**context) -> dict:
    rows = soak_int("SOAK_ROWS", 400000)
    out = _aggregate(_seed(str(context["run_id"])), rows)
    print(f"extract: {out['rows']} rows over {out['tenants']} tenants, checksum {out['checksum'][:12]}")
    return out


@task
def verify(meta: dict, **context) -> dict:
    rows = soak_int("SOAK_ROWS", 400000)
    again = _aggregate(_seed(str(context["run_id"])), rows)
    if again != meta:
        raise RuntimeError(f"verify: extract reported {meta}, an independent recompute gives {again}")
    print(f"verify: {again['rows']} rows agree, checksum {again['checksum'][:12]}")
    return {"rows": again["rows"], "tenants": again["tenants"]}


with DAG("soak_ingest", schedule="*/5 * * * *", catchup=False, max_active_runs=1, tags=["soak"]):
    verify(extract())

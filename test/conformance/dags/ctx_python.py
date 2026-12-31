"""Template context: the keys a @task sees and the values of the ones a run fixes.

Each value is read on its own, so a value the task cannot read shows up as the
name of the error instead of failing the whole probe.
"""

from airflow.sdk import dag, get_current_context, task


def _iso(value):
    return value.isoformat() if value is not None else None


PROBES = {
    "ds": lambda c: c["ds"],
    "ds_nodash": lambda c: c["ds_nodash"],
    "ts": lambda c: c["ts"],
    "ts_nodash": lambda c: c["ts_nodash"],
    "ts_nodash_with_tz": lambda c: c["ts_nodash_with_tz"],
    "run_id": lambda c: c["run_id"],
    "logical_date": lambda c: _iso(c["logical_date"]),
    "data_interval_start": lambda c: _iso(c["data_interval_start"]),
    "data_interval_end": lambda c: _iso(c["data_interval_end"]),
    "dag_id": lambda c: c["dag"].dag_id,
    "dag_owner": lambda c: c["dag"].owner,
    "dag_tags": lambda c: sorted(c["dag"].tags),
    "task_id": lambda c: c["task"].task_id,
    "task_retries": lambda c: c["task"].retries,
    "task_owner": lambda c: c["task"].owner,
    "dag_run_run_type": lambda c: getattr(c["dag_run"].run_type, "value", c["dag_run"].run_type),
    "dag_run_conf": lambda c: dict(c["dag_run"].conf or {}),
    "params": lambda c: dict(c["params"]),
    "try_number": lambda c: c["ti"].try_number,
    "max_tries": lambda c: c["ti"].max_tries,
    "map_index": lambda c: c["ti"].map_index,
    "ti_task_id": lambda c: c["ti"].task_id,
    "ds_add": lambda c: c["macros"].ds_add(c["ds"], 1),
    "var_missing": lambda c: c["var"]["value"].get("conformance_absent", "fallback"),
}


@dag(
    dag_id="ctx_python",
    schedule=None,
    catchup=False,
    params={"size": 3, "label": "default"},
    tags=["conformance"],
    doc_md="Context probe.",
    default_args={"owner": "conformance", "retries": 1, "retry_delay": 1},
)
def build():
    @task
    def probe():
        ctx = get_current_context()
        out = {"keys": {name: True for name in ctx}}
        for name, read in PROBES.items():
            try:
                out[name] = read(ctx)
            except Exception as err:  # noqa: BLE001 - the error name is the observation
                out[name] = f"<error: {type(err).__name__}>"
        return out

    probe()


build()

"""compat.deferrable: synchronous compiles deferrable=True as the synchronous
form instead of refusing it (#2444): an operator runs with deferrable=False in
its pod, a sensor in mode="reschedule" so a long wait holds no pod between
pokes. The task is marked deferrable_downgraded and the compile says so."""

from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from leoflow_parser.compiler import compile_dag

SCHEMA = json.loads((Path(__file__).parents[2] / "docs" / "api" / "dag-schema.json").read_text())

DAG = """
    from airflow.sdk import DAG
    from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
    from airflow.providers.google.cloud.sensors.gcs import GCSObjectsWithPrefixExistenceSensor
    with DAG("g"):
        BigQueryInsertJobOperator(task_id="job", configuration={"query": {"query": "SELECT 1"}},
                                  deferrable=True)
        GCSObjectsWithPrefixExistenceSensor(task_id="files", bucket="b", prefix="p/",
                                            deferrable=True, poke_interval=60)
        BigQueryInsertJobOperator(task_id="plain", configuration={})
"""


def _compile(monkeypatch, tmp_path: Path, compat: dict | None) -> dict:
    config = {"schema_version": "1.0"}
    if compat is not None:
        config["compat"] = compat
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps(config))
    src = tmp_path / "dag.py"
    src.write_text(textwrap.dedent(DAG))
    spec = compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1")
    Draft202012Validator(SCHEMA).validate(spec)
    return {t["task_id"]: t for t in spec["tasks"]}


def test_synchronous_downgrades_operators_and_sensors(monkeypatch, tmp_path, capsys):
    tasks = _compile(monkeypatch, tmp_path, {"deferrable": "synchronous"})
    job, files, plain = tasks["job"], tasks["files"], tasks["plain"]
    assert job["operator_args"]["deferrable"] is False
    assert "mode" not in job["operator_args"]
    assert job["deferrable_downgraded"] is True
    assert files["operator_args"]["deferrable"] is False
    assert files["operator_args"]["mode"] == "reschedule"
    assert files["deferrable_downgraded"] is True
    assert "deferrable_downgraded" not in plain
    err = capsys.readouterr().err
    assert "task 'job': deferrable=True runs synchronously in its pod" in err
    assert (
        "task 'files': deferrable=True runs synchronously in its pod (mode=\"reschedule\")"
    ) in err
    assert "'plain'" not in err


@pytest.mark.parametrize("compat", [None, {}, {"deferrable": "refuse"}])
def test_refused_by_default_with_a_pointer_to_the_setting(monkeypatch, tmp_path, compat):
    with pytest.raises(ValueError) as ei:
        _compile(monkeypatch, tmp_path, compat)
    msg = str(ei.value)
    assert "deferrable=True" in msg
    assert "compat:" in msg and "deferrable: synchronous" in msg

"""Tests for the migration assessment of existing Airflow DAG files."""
from __future__ import annotations

import json
import sys
import textwrap
from pathlib import Path

import pytest

from leoflow_parser.assess import assess_file
from leoflow_parser.cli import main

BASH = "from airflow.providers.standard.operators.bash import BashOperator\n"


def write(tmp_path: Path, body: str, name: str = "flow.py") -> str:
    path = tmp_path / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(textwrap.dedent(body))
    return str(path)


def only(report: dict) -> dict:
    assert len(report["dags"]) == 1, report
    return report["dags"][0]


def codes(dag: dict) -> list[str]:
    return [f["code"] for f in dag["findings"]]


def test_a_supported_dag_is_ready(tmp_path):
    src = write(tmp_path, BASH + """
from airflow.sdk import DAG
with DAG("ok", schedule="@daily"):
    BashOperator(task_id="a", bash_command="true")
""")
    dag = only(assess_file(src))
    assert (dag["dag_id"], dag["status"], dag["tasks"]) == ("ok", "ready", 1)
    assert dag["findings"] == []


def test_every_dag_of_a_file_is_assessed_from_one_load(tmp_path):
    marker = tmp_path / "loads"
    src = write(tmp_path, BASH + f"""
from airflow.sdk import DAG
open({str(marker)!r}, "a").write("x")
for i in range(3):
    with DAG(f"d{{i}}"):
        BashOperator(task_id="a", bash_command="true")
""")
    report = assess_file(src)
    assert [d["dag_id"] for d in report["dags"]] == ["d0", "d1", "d2"]
    assert marker.read_text() == "x"


def test_all_refused_tasks_are_reported_not_only_the_first(tmp_path):
    src = write(tmp_path, BASH + """
from airflow.sdk import DAG
with DAG("bad", fail_fast=True):
    BashOperator(task_id="a", bash_command="true", trigger_rule="one_done")
    BashOperator(task_id="b", bash_command="true", trigger_rule="all_skipped")
""")
    dag = only(assess_file(src))
    assert dag["status"] == "blocked"
    text = " ".join(f["message"] for f in dag["findings"])
    assert "fail_fast" in text and "one_done" in text and "all_skipped" in text


def test_airflow_2_imports_are_an_edit_and_do_not_hide_the_rest(tmp_path):
    src = write(tmp_path, """
        from airflow import DAG
        from airflow.operators.bash import BashOperator
        from airflow.sensors.python import PythonSensor
        def ready(): return True
        with DAG("old"):
            BashOperator(task_id="a", bash_command="true")
            PythonSensor(task_id="s", python_callable=ready)
    """)
    dag = only(assess_file(src))
    assert dag["status"] == "edits"
    assert dag["tasks"] == 2
    assert codes(dag) == ["renamed_import", "renamed_import"]
    assert [f["line"] for f in dag["findings"]] == [3, 4]
    assert "airflow.providers.standard.operators.bash" in dag["findings"][0]["message"]


def test_a_removed_dag_argument_is_reported(tmp_path):
    # The compiler drops an unknown DAG argument, so without this finding a DAG
    # with schedule_interval looks ready and never runs on its own.
    src = write(tmp_path, BASH + """
from airflow.sdk import DAG
with DAG("old", schedule_interval="@daily"):
    BashOperator(task_id="a", bash_command="true")
""")
    dag = only(assess_file(src))
    assert dag["status"] == "edits"
    assert codes(dag) == ["removed_dag_argument"]
    assert "schedule=" in dag["findings"][0]["message"]


def test_dynamic_task_mapping_is_blocked_and_every_call_counted(tmp_path):
    src = write(tmp_path, """
        from airflow.sdk import DAG, task
        @task
        def one(x): return x
        with DAG("mapped"):
            one.expand(x=[1, 2])
            one.expand(x=[3])
    """)
    report = assess_file(src)
    dag = only(report)
    assert dag["dag_id"] is None
    assert dag["status"] == "blocked"
    assert codes(dag) == ["dynamic_task_mapping"]
    assert report["mapped_calls"] == [6, 7]


def test_functools_partial_is_not_task_mapping(tmp_path):
    src = write(tmp_path, BASH + """
import functools
from airflow.sdk import DAG
f = functools.partial(print, 1)
with DAG("ok"):
    BashOperator(task_id="a", bash_command="true")
""")
    assert assess_file(src)["mapped_calls"] == []


def test_a_module_missing_on_this_host_is_an_assumption(tmp_path):
    src = write(tmp_path, """
        import not_installed_xyz as nx
        from not_installed_xyz.sub import helper
        from airflow.sdk import DAG, task
        LIMIT = nx.load("limits")
        with DAG("needs_lib"):
            @task
            def a(): return helper(LIMIT)
            a()
    """)
    report = assess_file(src)
    assert only(report)["status"] == "assumed"
    assert report["missing_modules"] == ["not_installed_xyz"]
    assert not any(n.startswith("not_installed_xyz") for n in sys.modules)


def test_an_operator_of_a_missing_module_is_not_called_ready(tmp_path):
    src = write(tmp_path, """
        from my_company_xyz.operators import LoadOperator
        from airflow.sdk import DAG
        with DAG("custom"):
            LoadOperator(task_id="a")
    """)
    dag = only(assess_file(src))
    assert dag["status"] == "unreadable"
    assert "my_company_xyz" in dag["findings"][0]["message"]
    assert "--python-path" in dag["findings"][0]["message"]


def test_modules_of_the_dags_folder_resolve(tmp_path):
    write(tmp_path, "NAME = 'from_common'\n", "common/names.py")
    write(tmp_path, "", "common/__init__.py")
    src = write(tmp_path, BASH + """
from airflow.sdk import DAG
from common.names import NAME
with DAG(NAME):
    BashOperator(task_id="a", bash_command="true")
""", "team/flow.py")
    before = list(sys.path)
    report = assess_file(src, python_path=[str(tmp_path)])
    assert only(report)["dag_id"] == "from_common"
    assert report["missing_modules"] == []
    assert sys.path == before


@pytest.mark.parametrize("body", ["def broken(:\n", "raise RuntimeError('boom')\n",
                                  "import sys\nsys.exit(3)\n"])
def test_a_file_that_does_not_run_is_unreadable(tmp_path, body):
    dag = only(assess_file(write(tmp_path, body)))
    assert dag["status"] == "unreadable"
    assert codes(dag) == ["dag_file_error"]
    assert dag["findings"][0]["line"] >= 1


def test_an_airflow_name_the_shim_lacks_is_a_gap_not_a_broken_file(tmp_path):
    src = write(tmp_path, """
        from airflow.sdk import DAG
        with DAG("d") as dag:
            dag.not_in_the_shim
    """)
    dag = only(assess_file(src))
    assert dag["status"] == "blocked"
    assert dag["findings"] == [{"code": "unsupported_construct", "line": 4,
                                "message": "DAG.not_in_the_shim is not supported by Dexaflow"}]


@pytest.mark.parametrize(("line", "name"), [
    ("from airflow.providers.common.compat.sdk import TriggerRule as T; T.ALL_DONE",
     "TriggerRule.ALL_DONE"),
    ("import pendulum; pendulum.not_in_the_shim", "pendulum.not_in_the_shim"),
])
def test_a_missing_name_of_a_captured_class_or_module_is_a_gap(tmp_path, line, name):
    dag = only(assess_file(write(tmp_path, line + "\n")))
    assert dag["status"] == "blocked"
    assert dag["findings"][0]["message"] == f"{name} is not supported by Dexaflow"


def test_an_attribute_error_of_the_users_own_class_is_the_files_error(tmp_path):
    dag = only(assess_file(write(tmp_path, "class Mine: pass\nMine.nope\n")))
    assert dag["status"] == "unreadable"


def test_a_message_does_not_repeat_the_place(tmp_path):
    src = write(tmp_path, "from airflow.sdk import not_a_name\n")
    finding = only(assess_file(src))["findings"][0]
    assert finding["line"] == 1
    assert src not in finding["message"].split("(")[0]


def test_a_file_without_dags_reports_none(tmp_path):
    assert assess_file(write(tmp_path, "x = 1\n"))["dags"] == []


def test_engine_candidates(tmp_path):
    src = write(tmp_path, """
        from airflow.sdk import DAG, task
        from airflow.providers.google.cloud.transfers.postgres_to_gcs import PostgresToGCSOperator
        from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
        with DAG("moves"):
            PostgresToGCSOperator(task_id="t", sql="select 1", bucket="b", filename="f")
            BigQueryInsertJobOperator(task_id="w", configuration={})
            @task
            def copy():
                df = hook().get_pandas_df("select 1")
                df.to_parquet("x")
            @task
            def read_only():
                return hook().get_records("select 1")
            copy()
            read_only()
    """)
    dag = only(assess_file(src))
    found = {c["task_id"]: (c["kind"], c["what"]) for c in dag["engine_candidates"]}
    assert found == {
        "t": ("data_movement", "PostgresToGCSOperator"),
        "w": ("remote_wait", "BigQueryInsertJobOperator"),
        "copy": ("data_movement", "get_pandas_df -> to_parquet"),
    }
    assert dag["operators"] == {
        "airflow.providers.google.cloud.operators.bigquery.BigQueryInsertJobOperator": 1,
        "airflow.providers.google.cloud.transfers.postgres_to_gcs.PostgresToGCSOperator": 1,
    }


def test_cli_writes_the_report(tmp_path, capsys):
    src = write(tmp_path, BASH + """
from airflow.sdk import DAG
print("noise from the DAG file")
with DAG("ok"):
    BashOperator(task_id="a", bash_command="true")
""")
    out = tmp_path / "report.json"
    assert main(["assess", "--source", src, "--output", str(out)]) == 0
    report = json.loads(out.read_text())
    assert report["source"] == src
    assert only(report)["status"] == "ready"

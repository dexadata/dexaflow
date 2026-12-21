"""A stopped operator task calls on_kill, as Airflow's task runner does (#2854).

The agent stops a task (pod deletion or Spot preemption, execution_timeout,
mark failed, a clear) by sending its process SIGTERM, then killing its group
once a grace has passed. While execute runs, the runtime must answer SIGTERM by
calling the operator's on_kill once, so an operator that started a job
elsewhere (BigQuery, Dataproc, Databricks, a pod) cancels it, and the attempt
then fails. Airflow-free: a fake operator in a real subprocess.
"""

import json
import os
import signal
import subprocess
import sys
import textwrap
import time

_OPERATOR = textwrap.dedent('''
    import os, time

    class Base:
        template_fields = ()

        def __init__(self, task_id, marker, **_):
            self.marker = marker

        def render_template_fields(self, context, jinja_env=None):
            pass


    class Job(Base):

        def execute(self, context):
            open(self.marker + ".started", "w").close()
            while True:
                time.sleep(0.05)

        def on_kill(self):
            with open(self.marker + ".killed", "a") as f:
                f.write("x")


    class Quick(Base):

        def execute(self, context):
            return "done"

        def on_kill(self):
            open(self.marker + ".killed", "a").close()
''')


def _start(tmp_path, cls):
    (tmp_path / "killops.py").write_text(_OPERATOR)
    marker = str(tmp_path / "job")
    env = {
        **os.environ,
        "PYTHONPATH": os.pathsep.join([str(tmp_path), os.environ.get("PYTHONPATH", "")]),
        "LEOFLOW_RETURN_VALUE_PATH": str(tmp_path / "rv.json"),
        "LEOFLOW_TASK_ID": "t",
        "LEOFLOW_OPERATOR_ARGS": json.dumps({"marker": marker}),
    }
    argv = [sys.executable, "-m", "leoflow_runtime", "--operator", f"killops.{cls}"]
    proc = subprocess.Popen(argv, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)  # noqa: S603
    return proc, marker


def _wait_for(path, proc, timeout=20.0):
    deadline = time.monotonic() + timeout
    while not os.path.exists(path):
        if proc.poll() is not None:
            raise AssertionError(f"the task exited early: {proc.stdout.read().decode()}")
        if time.monotonic() > deadline:
            raise AssertionError(f"{path} never appeared")
        time.sleep(0.05)


def test_sigterm_during_execute_calls_on_kill_once_and_fails(tmp_path):
    proc, marker = _start(tmp_path, "Job")
    _wait_for(marker + ".started", proc)
    proc.send_signal(signal.SIGTERM)
    proc.send_signal(signal.SIGTERM)
    out, _ = proc.communicate(timeout=20)
    assert proc.returncode != 0, out.decode()
    with open(marker + ".killed") as f:
        assert f.read() == "x", "on_kill must run exactly once"
    assert b"SIGTERM" in out


def test_on_kill_is_not_called_on_a_normal_exit(tmp_path):
    proc, marker = _start(tmp_path, "Quick")
    out, _ = proc.communicate(timeout=20)
    assert proc.returncode == 0, out.decode()
    assert not os.path.exists(marker + ".killed")

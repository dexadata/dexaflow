"""The task state store (ADR 0123, #2854).

``context["task_state_store"]`` reaches the agent over the Unix socket named by
DEXAFLOW_TASK_STATE_SOCKET. A fake agent here serves the socket from memory,
so a value set on one try is read back on the next, as the control plane
keeps it across retries. The resumable operator test runs the Task SDK's own
ResumableJobMixin through the runtime's operator entry point.
"""

import json
import os
import socket
import subprocess
import sys
import textwrap
import threading
from datetime import timedelta

import pytest

from leoflow_runtime import task_state


class FakeAgent:
    """Serves the bridge protocol of internal/agent/task_state_bridge.go."""

    def __init__(self, path, unimplemented=False):
        self.values = {}
        self.requests = []
        self.unimplemented = unimplemented
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.bind(path)
        self.sock.listen()
        self.path = path
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self):
        while True:
            try:
                conn, _ = self.sock.accept()
            except OSError:
                return
            with conn:
                f = conn.makefile("rwb")
                for line in f:
                    req = json.loads(line)
                    self.requests.append(req)
                    f.write(json.dumps(self._answer(req)).encode() + b"\n")
                    f.flush()

    def _answer(self, req):
        if self.unimplemented:
            return {"ok": False, "code": "unimplemented", "error": "no store"}
        op, key = req["op"], req.get("key")
        if op == "get":
            if key in self.values:
                return {"ok": True, "found": True, "value": self.values[key]}
            return {"ok": True}
        if op == "set":
            if key == "refused":
                return {"ok": False, "code": "not_live", "error": "task instance is no longer live"}
            self.values[key] = req["value"]
            return {"ok": True}
        if op == "delete":
            self.values.pop(key, None)
            return {"ok": True}
        if op == "clear":
            self.values.clear()
            return {"ok": True}
        return {"ok": False, "code": "invalid", "error": "unknown op"}

    def close(self):
        self.sock.close()


@pytest.fixture
def agent(tmp_path):
    a = FakeAgent(str(tmp_path / "s"))
    yield a
    a.close()


def test_get_set_delete_clear_round_trip(agent):
    store = task_state.TaskStateStore(agent.path)
    assert store.get("job") is None
    assert store.get("job", default="none") == "none"
    store.set("job", {"id": "bq_1", "n": [1, 2]})
    assert store.get("job") == {"id": "bq_1", "n": [1, 2]}
    store.delete("job")
    assert store.get("job") is None
    store.set("a", 1)
    store.set("b", True)
    store.clear()
    assert store.get("a") is None and store.get("b") is None


def test_set_sends_the_retention(agent):
    store = task_state.TaskStateStore(agent.path)
    store.set("k", "v")
    store.set("k", "v", retention=timedelta(hours=6))
    store.set("k", "v", retention=timedelta.max)
    sets = [r for r in agent.requests if r["op"] == "set"]
    assert "retention_seconds" not in sets[0] and "never_expire" not in sets[0]
    assert sets[1]["retention_seconds"] == 6 * 3600
    assert sets[2]["never_expire"] is True


def test_set_refuses_none_and_oversized_values(agent):
    store = task_state.TaskStateStore(agent.path)
    with pytest.raises(ValueError):
        store.set("k", None)
    with pytest.raises(ValueError):
        store.set("k", "x" * (task_state.MAX_VALUE_BYTES + 1))
    assert not agent.requests


def test_a_refused_write_raises(agent):
    with pytest.raises(task_state.TaskStateStoreError, match="not_live"):
        task_state.TaskStateStore(agent.path).set("refused", 1)


def test_an_older_control_plane_keeps_nothing(tmp_path):
    a = FakeAgent(str(tmp_path / "s"), unimplemented=True)
    try:
        store = task_state.TaskStateStore(a.path)
        store.set("k", 1)
        assert store.get("k", default="d") == "d"
    finally:
        a.close()


def test_from_env(monkeypatch):
    monkeypatch.delenv(task_state.SOCKET_ENV, raising=False)
    assert task_state.from_env() is None
    monkeypatch.setenv(task_state.SOCKET_ENV, "/x/s")
    assert isinstance(task_state.from_env(), task_state.TaskStateStore)


_RESUMABLE = textwrap.dedent('''
    import os
    from airflow.sdk import BaseOperator
    from airflow.sdk.bases.resumablejobmixin import ResumableJobMixin


    class Job(ResumableJobMixin, BaseOperator):
        """Submits a job once; the first try dies while it polls, as a
        preempted pod does."""

        def __init__(self, marker, **kwargs):
            super().__init__(**kwargs)
            self.marker = marker

        def execute(self, context):
            return self.execute_resumable(context)

        def submit_job(self, context):
            with open(self.marker + ".submits", "a") as f:
                f.write("x")
            return "job_1"

        def get_job_status(self, external_id, context):
            return "RUNNING"

        def is_job_active(self, status):
            return status == "RUNNING"

        def is_job_succeeded(self, status):
            return status == "DONE"

        def poll_until_complete(self, external_id, context):
            if not os.path.exists(self.marker + ".second"):
                raise RuntimeError("preempted while polling")
            return external_id

        def get_job_result(self, external_id, context):
            return external_id
''')


def _run_operator(tmp_path, agent, marker, try_number):
    env = {
        **os.environ,
        "PYTHONPATH": os.pathsep.join([str(tmp_path), os.environ.get("PYTHONPATH", "")]),
        "LEOFLOW_RETURN_VALUE_PATH": str(tmp_path / "rv.json"),
        "LEOFLOW_DAG_ID": "d",
        "LEOFLOW_TASK_ID": "t",
        "LEOFLOW_TRY_NUMBER": str(try_number),
        "LEOFLOW_OPERATOR_ARGS": json.dumps({"marker": marker}),
        task_state.SOCKET_ENV: agent.path,
    }
    argv = [sys.executable, "-m", "leoflow_runtime", "--operator", "resumableops.Job"]
    return subprocess.run(argv, env=env, capture_output=True, text=True, timeout=60)  # noqa: S603


def test_a_resumable_operator_reattaches_on_the_next_try(tmp_path, agent):
    pytest.importorskip("airflow.sdk.bases.resumablejobmixin")
    (tmp_path / "resumableops.py").write_text(_RESUMABLE)
    marker = str(tmp_path / "job")

    first = _run_operator(tmp_path, agent, marker, 1)
    assert first.returncode != 0, first.stdout + first.stderr
    assert "crash recovery is disabled" not in first.stdout + first.stderr
    assert "job_1" in agent.values.values()

    open(marker + ".second", "w").close()
    second = _run_operator(tmp_path, agent, marker, 2)
    assert second.returncode == 0, second.stdout + second.stderr
    with open(marker + ".submits") as f:
        assert f.read() == "x", "the retry submitted the job again instead of reattaching"

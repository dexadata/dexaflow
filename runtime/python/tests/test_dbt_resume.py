"""Tests for resuming a retried fused dbt group (#569)."""

import json
import os
import stat
import sys

import pytest

from leoflow_runtime import __main__
from leoflow_runtime.dbt_resume import run_resumable

# A stand-in for dbt: it records its argv, writes run_results.json to the target
# path unless FAKE_DBT_NO_RESULTS is set, and exits with FAKE_DBT_EXIT.
FAKE_DBT = """#!{python}
import json, os, sys
with open(os.environ["FAKE_DBT_LOG"], "a") as f:
    f.write(json.dumps(sys.argv[1:]) + "\\n")
if not os.environ.get("FAKE_DBT_NO_RESULTS"):
    target = os.environ["DBT_TARGET_PATH"]
    os.makedirs(target, exist_ok=True)
    with open(os.path.join(target, "run_results.json"), "w") as f:
        json.dump({{"metadata": {{"dbt_version": os.environ.get("FAKE_DBT_VERSION", "1.9.1")}},
                   "results": [{{"unique_id": "model.shop.b", "status": "error"}}],
                   "args": {{"which": "build"}}}}, f)
sys.exit(int(os.environ.get("FAKE_DBT_EXIT", "0")))
"""

BUILD = ["build", "--select", "a", "b", "--project-dir", "transform", "--defer", "--state", "s"]


@pytest.fixture
def env(tmp_path, monkeypatch):
    dbt = tmp_path / "dbt"
    dbt.write_text(FAKE_DBT.format(python=sys.executable))
    dbt.chmod(dbt.stat().st_mode | stat.S_IEXEC)
    root = tmp_path / "staging"
    monkeypatch.delenv("LEOFLOW_DBT_RESUME_DIR", raising=False)
    monkeypatch.setenv("LEOFLOW_STAGING_DIR", str(root))
    monkeypatch.setenv("LEOFLOW_TASK_ID", "level_1")
    monkeypatch.setenv("LEOFLOW_DAG_VERSION", "v7")
    monkeypatch.setenv("LEOFLOW_MAX_TRIES", "3")
    monkeypatch.setenv("DBT_TARGET_PATH", str(tmp_path / "target"))
    monkeypatch.setenv("FAKE_DBT_LOG", str(tmp_path / "calls.log"))
    monkeypatch.delenv("FAKE_DBT_NO_RESULTS", raising=False)

    class Env:
        task_dir = root / ".dexaflow-dbt" / "level_1"

        def attempt(self, try_number, exit_code, **extra):
            monkeypatch.setenv("LEOFLOW_TRY_NUMBER", str(try_number))
            monkeypatch.setenv("FAKE_DBT_EXIT", str(exit_code))
            for k, v in extra.items():
                monkeypatch.setenv(k, v)
            return run_resumable([str(dbt), *BUILD])

        def calls(self):
            log = tmp_path / "calls.log"
            return [json.loads(line) for line in log.read_text().splitlines()]

    return Env()


def test_a_retry_resumes_from_the_failed_attempt(env):
    assert env.attempt(1, 1) == 1
    marker = json.loads((env.task_dir / "attempt.json").read_text())
    assert marker == {"try_number": 1, "max_tries": 3, "dag_version": "v7", "exit_code": 1}
    assert (env.task_dir / "run_results.json").is_file()
    assert (os.stat(env.task_dir).st_mode & 0o777) == 0o700

    assert env.attempt(2, 1) == 1
    assert env.attempt(3, 0) == 0
    first, second, third = env.calls()
    assert first == BUILD
    # Only the flags dbt retry takes from its own command line: it reads the
    # selection, --defer and --state from the run results.
    assert second == [
        "retry",
        "--state",
        str(env.task_dir),
        "--project-dir",
        "transform",
    ]
    assert third == second
    assert not env.task_dir.exists(), "a success removes what it kept"


@pytest.mark.parametrize(
    ("second_try", "first_env", "second_env"),
    [
        pytest.param(3, {}, {}, id="a try in between left no record"),
        pytest.param(2, {}, {"LEOFLOW_DAG_VERSION": "v8"}, id="another DAG version"),
        pytest.param(2, {"FAKE_DBT_VERSION": "1.5.9"}, {}, id="dbt before 1.6"),
        # A clear bumps the try and restores the budget: run it again, whole.
        pytest.param(2, {"LEOFLOW_MAX_TRIES": "1"}, {"LEOFLOW_MAX_TRIES": "2"}, id="a clear"),
    ],
)
def test_a_retry_rebuilds_when_it_cannot_resume(env, second_try, first_env, second_env):
    env.attempt(1, 1, **first_env)
    env.attempt(second_try, 1, **second_env)
    assert env.calls()[1] == BUILD


def test_an_attempt_without_results_leaves_nothing_to_resume(env):
    env.attempt(1, 1)
    env.attempt(2, 2, FAKE_DBT_NO_RESULTS="1")
    assert not (env.task_dir / "run_results.json").exists()
    env.attempt(3, 1)
    assert env.calls()[2] == BUILD


def test_a_killed_attempt_leaves_no_record(env, monkeypatch):
    env.attempt(1, 1)
    # dbt is killed before it returns: the record of try 1 is already gone.
    from leoflow_runtime import dbt_resume as mod

    def killed(cmd):
        raise KeyboardInterrupt

    monkeypatch.setattr(mod, "_run", killed)
    monkeypatch.setenv("LEOFLOW_TRY_NUMBER", "2")
    with pytest.raises(KeyboardInterrupt):
        mod.run_resumable(["dbt", *BUILD])
    assert not (env.task_dir / "attempt.json").exists()


def test_lite_uses_its_per_run_directory(env, monkeypatch, tmp_path):
    monkeypatch.delenv("LEOFLOW_STAGING_DIR")
    monkeypatch.setenv("LEOFLOW_DBT_RESUME_DIR", str(tmp_path / "lite"))
    env.attempt(1, 1)
    assert (tmp_path / "lite" / ".dexaflow-dbt" / "level_1" / "attempt.json").is_file()


def test_without_a_staging_volume_it_runs_the_build(env, monkeypatch, capsys):
    monkeypatch.delenv("LEOFLOW_STAGING_DIR")
    assert env.attempt(1, 1) == 1
    assert env.attempt(2, 0) == 0
    assert env.calls() == [BUILD, BUILD]
    assert "no staging volume" in capsys.readouterr().err


def test_main_dispatches_dbt_resume(monkeypatch):
    seen = {}

    def fake(argv):
        seen["argv"] = argv
        return 3

    monkeypatch.setattr("leoflow_runtime.dbt_resume.run_resumable", fake)
    assert __main__.main(["--dbt-resume", "dbt", "build", "--select", "a"]) == 3
    assert seen["argv"] == ["dbt", "build", "--select", "a"]

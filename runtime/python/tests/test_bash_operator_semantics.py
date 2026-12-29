"""BashOperator's env, append_env, cwd and output_processor in the runtime
(#2996).

The agent hands a bash task's operator arguments to the runtime's --bash mode
as LEOFLOW_BASH_SPEC when the command, an env value or cwd is a template. The
runtime renders them with the run context, as Airflow renders the operator's
template fields, builds the process environment the way BashOperator.get_env
does, and execs bash from cwd. When the agent tracks the command's output, a
marker line on stdout and stderr tells it where bash's own output starts, so
the runtime's lines are never taken for the last line. After a successful
command the --bash-output mode passes the last line through the task's
output_processor and writes the result as the return value.
"""
from __future__ import annotations

import json
import types

import pytest

from leoflow_runtime import runner


@pytest.fixture
def execs(monkeypatch):
    calls = []
    monkeypatch.setattr(runner.os, "execvp", lambda *a: calls.append(("execvp",) + a))
    monkeypatch.setattr(runner.os, "execvpe", lambda *a: calls.append(("execvpe",) + a))
    monkeypatch.setattr(runner.os, "chdir", lambda d: calls.append(("chdir", d)))
    return calls


def _spec(monkeypatch, **spec):
    monkeypatch.setenv(runner.BASH_SPEC_ENV, json.dumps(spec))


def test_without_a_spec_the_command_runs_as_before(monkeypatch, execs):
    monkeypatch.delenv(runner.BASH_SPEC_ENV, raising=False)
    runner.run_bash("echo hi")
    assert execs == [("execvp", "bash", ["bash", "-c", "echo hi"])]


def test_env_replaces_the_environment_and_keeps_the_context_variables(monkeypatch, execs):
    monkeypatch.setenv("LEOFLOW_DS", "2026-06-14")
    monkeypatch.setenv("SECRET_OF_THE_POD", "x")
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "g")
    _spec(monkeypatch, env={"DAY": "{{ ds }}", "Q": "{{ 'a b' }}"})
    runner.run_bash("echo $DAY")
    (kind, prog, argv, env), = execs
    assert (kind, prog, argv) == ("execvpe", "bash", ["bash", "-c", "echo $DAY"])
    # Values are rendered but never shell quoted: they are not shell text.
    assert env == {"DAY": "2026-06-14", "Q": "a b", "AIRFLOW_CTX_DAG_ID": "g"}


def test_the_context_variables_win_over_env(monkeypatch, execs):
    # BashOperator.get_env updates env with the context variables last.
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "g")
    _spec(monkeypatch, env={"AIRFLOW_CTX_DAG_ID": "mine"})
    runner.run_bash("true")
    assert execs[0][3]["AIRFLOW_CTX_DAG_ID"] == "g"


def test_append_env_adds_to_the_environment(monkeypatch, execs):
    monkeypatch.setenv("KEEP", "1")
    monkeypatch.setenv("OVER", "old")
    _spec(monkeypatch, env={"OVER": "new"}, append_env=True)
    runner.run_bash("true")
    env = execs[0][3]
    assert env["KEEP"] == "1"
    assert env["OVER"] == "new"


def test_an_empty_env_inherits_nothing(monkeypatch, execs):
    monkeypatch.setenv("KEEP", "1")
    _spec(monkeypatch, env={})
    runner.run_bash("true")
    assert "KEEP" not in execs[0][3]


def test_cwd_is_rendered_checked_and_entered(monkeypatch, execs, tmp_path):
    (tmp_path / "2026-06-14").mkdir()
    monkeypatch.setenv("LEOFLOW_DS", "2026-06-14")
    _spec(monkeypatch, cwd=str(tmp_path) + "/{{ ds }}")
    runner.run_bash("pwd")
    assert execs == [("chdir", str(tmp_path / "2026-06-14")),
                     ("execvp", "bash", ["bash", "-c", "pwd"])]


def test_a_missing_cwd_fails_as_on_airflow(monkeypatch, execs, tmp_path):
    _spec(monkeypatch, cwd=str(tmp_path / "nope"))
    with pytest.raises(runner.BashCwdError, match=r"Can not find the cwd: .*nope"):
        runner.run_bash("pwd")
    assert execs == []


def test_a_file_as_cwd_fails_as_on_airflow(monkeypatch, execs, tmp_path):
    (tmp_path / "f").write_text("")
    _spec(monkeypatch, cwd=str(tmp_path / "f"))
    with pytest.raises(runner.BashCwdError, match=r"The cwd .*f must be a directory"):
        runner.run_bash("pwd")
    assert execs == []


def test_an_env_template_that_cannot_render_never_runs(monkeypatch, execs, capsys):
    _spec(monkeypatch, env={"A": "{{ nope.x }}"})
    with pytest.raises(runner.TemplateRenderError):
        runner.run_bash("true")
    assert execs == []
    assert "'env'" in capsys.readouterr().out


def test_the_marker_is_written_to_both_streams_right_before_exec(monkeypatch, execs, capsys):
    monkeypatch.setenv(runner.BASH_OUTPUT_MARKER_ENV, "1")
    monkeypatch.setenv("LEOFLOW_DS", "2026-06-14")
    runner.run_bash("echo {{ ds }}")
    out, err = capsys.readouterr()
    assert out.endswith(runner.BASH_OUTPUT_MARKER + "\n")
    assert err.endswith(runner.BASH_OUTPUT_MARKER + "\n")
    # The runtime's own lifecycle line comes before it.
    assert "rendered bash command" in out.split(runner.BASH_OUTPUT_MARKER)[0]


def test_no_marker_unless_the_agent_asks(monkeypatch, execs, capsys):
    monkeypatch.delenv(runner.BASH_OUTPUT_MARKER_ENV, raising=False)
    runner.run_bash("true")
    out, err = capsys.readouterr()
    assert runner.BASH_OUTPUT_MARKER not in out + err


def test_the_marker_matches_the_agents():
    # internal/agent/bash.go reads the same bytes.
    assert runner.BASH_OUTPUT_MARKER == "\x1fdexaflow:bash-output-starts"


def _processor_task(monkeypatch, tmp_path, processor):
    task = types.SimpleNamespace(output_processor=processor)
    monkeypatch.setattr(runner, "_task_from_dags", lambda module: task)
    line = tmp_path / "line.txt"
    rv = tmp_path / "rv.json"
    monkeypatch.setenv(runner.BASH_OUTPUT_PATH_ENV, str(line))
    monkeypatch.setenv("LEOFLOW_RETURN_VALUE_PATH", str(rv))
    return line, rv


def test_output_processor_transforms_the_last_line(monkeypatch, tmp_path):
    line, rv = _processor_task(monkeypatch, tmp_path, lambda s: {"n": int(s)})
    line.write_text("42", encoding="utf-8")
    runner.run_bash_output("etl")
    assert json.loads(rv.read_text()) == {"n": 42}


def test_output_processor_returning_none_pushes_nothing(monkeypatch, tmp_path):
    line, rv = _processor_task(monkeypatch, tmp_path, lambda s: None)
    line.write_text("x", encoding="utf-8")
    runner.run_bash_output("etl")
    assert not rv.exists()


def test_a_failing_output_processor_fails_the_task(monkeypatch, tmp_path):
    def boom(_):
        raise ValueError("bad line")
    line, rv = _processor_task(monkeypatch, tmp_path, boom)
    line.write_text("x", encoding="utf-8")
    with pytest.raises(ValueError, match="bad line"):
        runner.run_bash_output("etl")
    assert not rv.exists()


def test_the_main_dispatches_the_output_mode(monkeypatch):
    from leoflow_runtime import __main__ as entry
    seen = []
    monkeypatch.setattr(entry, "run_bash_output", seen.append)
    assert entry._dispatch(["--bash-output", "etl"]) == 0
    assert seen == ["etl"]

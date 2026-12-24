"""A task that fails without a retry: AirflowFailException, or a sensor's
AirflowSensorTimeout. Airflow sends both straight to failed whatever the task's
retries; the runtime marks the failure final for the agent and still fails the
process with the task's own traceback."""

import pytest

from leoflow_runtime import runner


@pytest.fixture(autouse=True)
def _fresh_attempt(monkeypatch):
    # Each test is one attempt: the final mark never leaks into the next.
    monkeypatch.setattr(runner, "_final_failure", False)


def _write_module(tmp_path, monkeypatch, body: str, name: str) -> str:
    (tmp_path / f"{name}.py").write_text(body)
    monkeypatch.syspath_prepend(str(tmp_path))
    return name


_FAILING = '''
class AirflowException(Exception):
    pass


class AirflowFailException(AirflowException):
    pass


class AirflowSensorTimeout(AirflowException):
    pass


class ProviderTimeout(AirflowSensorTimeout):
    pass


def give_up():
    raise AirflowFailException("bad input, do not retry")


def ordinary():
    raise RuntimeError("flaky upstream")


class FileSensor:
    def __init__(self, task_id, **kwargs):
        self.task_id = task_id

    def render_template_fields(self, context):
        pass

    def execute(self, context):
        raise AirflowSensorTimeout("Sensor has timed out; run duration of 3600s")


class ProviderSensor(FileSensor):
    def execute(self, context):
        raise ProviderTimeout("timed out")
'''


def test_run_marks_airflow_fail_exception_final(tmp_path, monkeypatch):
    fp = tmp_path / "final_failure.txt"
    monkeypatch.setenv("LEOFLOW_FINAL_FAILURE_PATH", str(fp))
    mod = _write_module(tmp_path, monkeypatch, _FAILING, "final_mod_a")
    with pytest.raises(Exception, match="do not retry"):
        runner.run(f"{mod}:give_up")
    assert fp.read_text() == "AirflowFailException"


def test_run_operator_marks_sensor_timeout_final(tmp_path, monkeypatch):
    fp = tmp_path / "final_failure.txt"
    monkeypatch.setenv("LEOFLOW_FINAL_FAILURE_PATH", str(fp))
    mod = _write_module(tmp_path, monkeypatch, _FAILING, "final_mod_b")
    with pytest.raises(Exception, match="timed out"):
        runner.run_operator(f"{mod}.FileSensor", {})
    assert fp.read_text() == "AirflowSensorTimeout"


def test_a_subclass_of_sensor_timeout_is_final(tmp_path, monkeypatch):
    fp = tmp_path / "final_failure.txt"
    monkeypatch.setenv("LEOFLOW_FINAL_FAILURE_PATH", str(fp))
    mod = _write_module(tmp_path, monkeypatch, _FAILING, "final_mod_c")
    with pytest.raises(Exception, match="timed out"):
        runner.run_operator(f"{mod}.ProviderSensor", {})
    assert fp.read_text() == "ProviderTimeout"


def test_an_ordinary_failure_keeps_its_retries(tmp_path, monkeypatch):
    fp = tmp_path / "final_failure.txt"
    monkeypatch.setenv("LEOFLOW_FINAL_FAILURE_PATH", str(fp))
    mod = _write_module(tmp_path, monkeypatch, _FAILING, "final_mod_d")
    with pytest.raises(RuntimeError, match="flaky upstream"):
        runner.run(f"{mod}:ordinary")
    assert not fp.exists()
    assert runner._final_failure is False


def test_an_older_agent_keeps_the_retries(tmp_path, monkeypatch):
    # No path wired: nothing is written and the attempt is not treated as last.
    monkeypatch.delenv("LEOFLOW_FINAL_FAILURE_PATH", raising=False)
    mod = _write_module(tmp_path, monkeypatch, _FAILING, "final_mod_e")
    with pytest.raises(Exception, match="do not retry"):
        runner.run(f"{mod}:give_up")
    assert runner._final_failure is False


def test_a_final_failure_is_the_last_attempt_for_callbacks(tmp_path, monkeypatch):
    # try 1 of 9: an ordinary failure would wait for the last try to run the
    # on_failure_callback; a final failure is the last try.
    monkeypatch.setenv("LEOFLOW_TRY_NUMBER", "1")
    monkeypatch.setenv("LEOFLOW_MAX_TRIES", "9")
    assert runner._attempt_numbers() == (1, 9)
    monkeypatch.setenv("LEOFLOW_FINAL_FAILURE_PATH", str(tmp_path / "final_failure.txt"))
    runner._signal_final_failure(type("AirflowSensorTimeout", (Exception,), {})("t"), "wait")
    assert runner._attempt_numbers() == (1, 1)


def test_on_failure_callback_runs_on_a_final_failure_before_the_last_try(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setenv("LEOFLOW_ON_FAILURE_CALLBACK", "1")
    monkeypatch.setenv("LEOFLOW_TRY_NUMBER", "2")
    monkeypatch.setenv("LEOFLOW_MAX_TRIES", "9")
    monkeypatch.setenv("LEOFLOW_FINAL_FAILURE_PATH", str(tmp_path / "final_failure.txt"))
    exc = type("AirflowFailException", (Exception,), {})("stop")
    runner._signal_final_failure(exc, "t")
    runner._maybe_fire_on_failure_callback({"exception": exc}, lambda ctx: calls.append(ctx))
    assert len(calls) == 1


def test_is_final_failure_exc_matches_by_name():
    fail = type("AirflowFailException", (Exception,), {})
    timeout = type("AirflowSensorTimeout", (Exception,), {})
    assert runner._is_final_failure_exc(fail())
    assert runner._is_final_failure_exc(timeout())
    assert runner._is_final_failure_exc(type("Sub", (timeout,), {})())
    # execution_timeout keeps its retries on Airflow too.
    assert not runner._is_final_failure_exc(type("AirflowTaskTimeout", (BaseException,), {})())
    assert not runner._is_final_failure_exc(ValueError("x"))

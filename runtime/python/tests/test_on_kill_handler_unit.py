"""The SIGTERM handler of #2854 driven in process, without Airflow.

test_operator_on_kill.py runs whole tasks in a subprocess, which the coverage
gate does not count. These send SIGTERM to the test process itself while
_on_kill_at_sigterm is active.
"""

import os
import signal
import threading

import pytest

from leoflow_runtime import runner


class _Op:
    def __init__(self, fail=False):
        self.calls = 0
        self.fail = fail

    def on_kill(self):
        self.calls += 1
        if self.fail:
            raise RuntimeError("cancel failed")


def test_sigterm_calls_on_kill_once_and_ends_the_attempt():
    op = _Op()
    before = signal.getsignal(signal.SIGTERM)
    with pytest.raises(runner.TaskTerminated):
        with runner._on_kill_at_sigterm(op, "Op"):
            os.kill(os.getpid(), signal.SIGTERM)
    assert op.calls == 1
    assert signal.getsignal(signal.SIGTERM) is before


def test_a_failing_on_kill_still_ends_the_attempt():
    op = _Op(fail=True)
    with pytest.raises(runner.TaskTerminated):
        with runner._on_kill_at_sigterm(op, "Op"):
            os.kill(os.getpid(), signal.SIGTERM)
    assert op.calls == 1


def test_a_second_sigterm_does_not_call_on_kill_again():
    op = _Op()
    with pytest.raises(runner.TaskTerminated):
        with runner._on_kill_at_sigterm(op, "Op"):
            try:
                os.kill(os.getpid(), signal.SIGTERM)
            except runner.TaskTerminated:
                # The operator's cleanup runs after the stop; another SIGTERM
                # arriving then is ignored.
                os.kill(os.getpid(), signal.SIGTERM)
                raise
    assert op.calls == 1


def test_an_operator_without_on_kill_still_stops():
    with pytest.raises(runner.TaskTerminated):
        with runner._on_kill_at_sigterm(object(), "Plain"):
            os.kill(os.getpid(), signal.SIGTERM)


def test_outside_the_main_thread_no_handler_is_installed():
    seen = []

    def body():
        with runner._on_kill_at_sigterm(_Op(), "Op"):
            seen.append(signal.getsignal(signal.SIGTERM))

    before = signal.getsignal(signal.SIGTERM)
    t = threading.Thread(target=body)
    t.start()
    t.join()
    assert seen == [before]

"""run_operator executes the copy Airflow's task runner executes (prepare_for_execution)."""

from leoflow_runtime import runner


class _Lockable:
    def prepare_for_execution(self):
        other = _Lockable()
        other.locked = True
        return other


def test_an_operator_is_locked_before_it_runs():
    op = _Lockable()
    locked = runner._locked_for_execution(op)
    assert locked is not op
    assert locked.locked is True


def test_an_object_without_the_method_is_kept():
    op = object()
    assert runner._locked_for_execution(op) is op

"""The in-pod branch decision of ADR 0064 D1: the runtime normalises a branch
callable's result with Airflow's rules, checks it against the DAG's task ids,
and writes it for the agent, which reports it with the task's success."""

from __future__ import annotations

import itertools
import json

import pytest

from leoflow_runtime import branch, runner

_counter = itertools.count()


def _module(tmp_path, monkeypatch, body: str) -> str:
    name = f"branchmod_{next(_counter)}"
    (tmp_path / f"{name}.py").write_text(body)
    monkeypatch.syspath_prepend(str(tmp_path))
    return name


def _branch_env(tmp_path, monkeypatch, kind="branch",
                ids=("pick", "a", "b", "c"), children=("a", "b")):
    monkeypatch.setenv("LEOFLOW_RETURN_VALUE_PATH", str(tmp_path / "rv.json"))
    monkeypatch.setenv("LEOFLOW_PUSHES_PATH", str(tmp_path / "pushes.json"))
    monkeypatch.setenv("LEOFLOW_BRANCH_KIND", kind)
    monkeypatch.setenv("LEOFLOW_BRANCH_PATH", str(tmp_path / "branch.json"))
    monkeypatch.setenv("LEOFLOW_BRANCH_TASK_IDS", json.dumps(list(ids)))
    monkeypatch.setenv("LEOFLOW_BRANCH_DOWNSTREAM", json.dumps(list(children)))
    return tmp_path / "branch.json"


@pytest.mark.parametrize("result, want", [
    ("a", ["a"]),
    (["b", "a", "a"], ["a", "b"]),
    (("a",), ["a"]),
    ((x for x in ["b"]), ["b"]),
    ({"a", "b"}, ["a", "b"]),
    (None, []),
])
def test_normalise_follows_airflow(result, want):
    assert branch.normalise(result, {"a", "b", "c"}) == want


def test_normalise_refuses_a_non_string_member():
    with pytest.raises(branch.BranchDecisionError, match="expected all task IDs are strings"):
        branch.normalise(["a", 1], {"a"})


def test_normalise_refuses_another_type():
    with pytest.raises(branch.BranchDecisionError, match="must be either None, a task ID"):
        branch.normalise(3, {"a"})


def test_normalise_refuses_an_unknown_id():
    with pytest.raises(branch.BranchDecisionError, match="must contain only valid task_ids"):
        branch.normalise(["a", "nope"], {"a"})


def test_branch_task_suppresses_return_value_when_skipping(tmp_path, monkeypatch):
    path = _branch_env(tmp_path, monkeypatch)
    mod = _module(tmp_path, monkeypatch, "def pick():\n    return 'a'\n")
    runner.run(f"{mod}:pick")
    assert json.loads(path.read_text()) == {"follow_task_ids": ["a"]}
    assert not (tmp_path / "rv.json").exists()
    pushes = json.loads((tmp_path / "pushes.json").read_text())
    assert pushes == {"skipmixin_key": {"followed": ["a"]}}


def test_branch_task_keeps_return_value_when_skipping_nothing(tmp_path, monkeypatch):
    path = _branch_env(tmp_path, monkeypatch)
    mod = _module(tmp_path, monkeypatch, "def pick():\n    return ['a', 'b']\n")
    runner.run(f"{mod}:pick")
    assert json.loads(path.read_text()) == {"follow_task_ids": ["a", "b"]}
    assert json.loads((tmp_path / "rv.json").read_text()) == ["a", "b"]
    pushes = json.loads((tmp_path / "pushes.json").read_text())
    assert pushes == {"skipmixin_key": {"followed": ["a", "b"]}}


def test_branch_to_upstream_ancestor_skips_nothing_and_follows_children(tmp_path, monkeypatch):
    path = _branch_env(tmp_path, monkeypatch, ids=("up", "pick", "a", "b"), children=("a", "b"))
    monkeypatch.setenv("LEOFLOW_BRANCH_ANCESTORS", json.dumps(["up"]))
    mod = _module(tmp_path, monkeypatch, "def pick():\n    return 'up'\n")
    runner.run(f"{mod}:pick")
    assert json.loads(path.read_text()) == {"follow_task_ids": ["up"]}
    assert json.loads((tmp_path / "rv.json").read_text()) == "up"
    pushes = json.loads((tmp_path / "pushes.json").read_text())
    assert pushes == {"skipmixin_key": {"followed": ["a", "b"]}}


def test_branch_returning_none_follows_nothing(tmp_path, monkeypatch):
    path = _branch_env(tmp_path, monkeypatch)
    mod = _module(tmp_path, monkeypatch, "def pick():\n    return None\n")
    runner.run(f"{mod}:pick")
    assert json.loads(path.read_text()) == {"follow_task_ids": []}


def test_branch_to_an_unknown_task_fails_the_task(tmp_path, monkeypatch):
    path = _branch_env(tmp_path, monkeypatch)
    mod = _module(tmp_path, monkeypatch, "def pick():\n    return 'nope'\n")
    with pytest.raises(branch.BranchDecisionError):
        runner.run(f"{mod}:pick")
    assert not path.exists()


def test_branch_to_a_task_that_is_not_a_child_warns(tmp_path, monkeypatch, capsys):
    path = _branch_env(tmp_path, monkeypatch)
    mod = _module(tmp_path, monkeypatch, "def pick():\n    return 'c'\n")
    runner.run(f"{mod}:pick")
    assert json.loads(path.read_text()) == {"follow_task_ids": ["c"]}
    assert "not a direct downstream task" in capsys.readouterr().out


@pytest.mark.parametrize("result, falsy", [
    (0, True), ([], True), (None, True), ("x", False), (1, False),
])
def test_short_circuit_records_truthiness(tmp_path, monkeypatch, result, falsy):
    path = _branch_env(tmp_path, monkeypatch, kind="short_circuit")
    mod = _module(tmp_path, monkeypatch, f"def gate():\n    return {result!r}\n")
    runner.run(f"{mod}:gate")
    assert json.loads(path.read_text()) == {"short_circuit_falsy": falsy}
    pushes = tmp_path / "pushes.json"
    rv = tmp_path / "rv.json"
    if falsy:
        assert json.loads(pushes.read_text()) == {"skipmixin_key": {"skipped": ["a", "b"]}}
        assert not rv.exists()
    else:
        assert not pushes.exists()
        assert json.loads(rv.read_text()) == result


def test_branch_without_children_pushes_no_skipmixin_key(tmp_path, monkeypatch):
    _branch_env(tmp_path, monkeypatch, children=())
    mod = _module(tmp_path, monkeypatch, "def pick():\n    return None\n")
    runner.run(f"{mod}:pick")
    assert not (tmp_path / "pushes.json").exists()


def test_plain_task_writes_no_decision(tmp_path, monkeypatch):
    monkeypatch.setenv("LEOFLOW_RETURN_VALUE_PATH", str(tmp_path / "rv.json"))
    monkeypatch.delenv("LEOFLOW_BRANCH_KIND", raising=False)
    mod = _module(tmp_path, monkeypatch, "def t():\n    return 'a'\n")
    runner.run(f"{mod}:t")
    assert not (tmp_path / "branch.json").exists()


def test_normalise_expands_a_group_id_to_its_roots():
    groups = {"load": ["load.a", "load.b"], "empty": []}
    ids = {"pick", "load.a", "load.b", "load.c", "x"}
    assert branch.normalise(["load", "x"], ids, groups) == ["load.a", "load.b", "x"]
    assert branch.normalise("empty", ids, groups) == []
    with pytest.raises(branch.BranchDecisionError, match="must contain only valid task_ids"):
        branch.normalise("load", ids, {})


def test_branch_to_a_group_follows_its_roots(tmp_path, monkeypatch):
    path = _branch_env(tmp_path, monkeypatch, ids=("pick", "g.a", "g.b"), children=("g.a",))
    monkeypatch.setenv("LEOFLOW_BRANCH_GROUPS", json.dumps({"g": ["g.a"]}))
    mod = _module(tmp_path, monkeypatch, "def pick():\n    return 'g'\n")
    runner.run(f"{mod}:pick")
    assert json.loads(path.read_text()) == {"follow_task_ids": ["g.a"]}
    pushes = json.loads((tmp_path / "pushes.json").read_text())
    assert pushes == {"skipmixin_key": {"followed": ["g.a"]}}


_BRANCH_OPERATOR_MODULE = """
class Chooser:
    template_fields = ("side",)

    def __init__(self, task_id, side):
        self.task_id = task_id
        self.side = side
        self.params = {}

    def render_template_fields(self, context):
        self.side = self.side.replace("{{ side }}", "g")

    def choose_branch(self, context):
        assert "ti" in context
        return self.side


class _Dag:
    dag_id = "d"
    task_dict = {"pick": Chooser("pick", "{{ side }}")}


dag = _Dag()
"""


def test_branch_operator_subclass_follows_choose_branch(tmp_path, monkeypatch):
    # A BaseBranchOperator subclass (#2349): the runtime takes the task from the
    # DAG module, renders it and follows what choose_branch returns.
    path = _branch_env(tmp_path, monkeypatch, ids=("pick", "g.a", "b"), children=("g.a", "b"))
    monkeypatch.setenv("LEOFLOW_BRANCH_GROUPS", json.dumps({"g": ["g.a"]}))
    monkeypatch.setenv("LEOFLOW_TASK_ID", "pick")
    monkeypatch.setenv("LEOFLOW_DAG_ID", "d")
    mod = _module(tmp_path, monkeypatch, _BRANCH_OPERATOR_MODULE)
    runner.run(f"{mod}:pick#choose_branch")
    assert json.loads(path.read_text()) == {"follow_task_ids": ["g.a"]}
    assert not (tmp_path / "rv.json").exists()


def test_branch_operator_subclass_to_an_unknown_task_fails(tmp_path, monkeypatch):
    path = _branch_env(tmp_path, monkeypatch, ids=("pick", "b"), children=("b",))
    monkeypatch.setenv("LEOFLOW_TASK_ID", "pick")
    mod = _module(tmp_path, monkeypatch, _BRANCH_OPERATOR_MODULE)
    with pytest.raises(branch.BranchDecisionError):
        runner.run(f"{mod}:pick#choose_branch")
    assert not path.exists()


_BRANCH_SQL_MODULE = """
class FakeBranchSQL:
    template_fields = ()

    def __init__(self, task_id, result, follow_task_ids_if_true, follow_task_ids_if_false):
        self.task_id = task_id
        self.result = result
        self.follow_task_ids_if_true = follow_task_ids_if_true
        self.follow_task_ids_if_false = follow_task_ids_if_false

    def render_template_fields(self, context):
        pass

    def skip_all_except(self, ti, ids):
        raise AssertionError("Airflow's skip must not run")

    def execute(self, context):
        if self.result is None:
            return None
        follow = self.follow_task_ids_if_true if self.result else self.follow_task_ids_if_false
        self.skip_all_except(context["ti"], follow)
"""


@pytest.mark.parametrize("result, want", [(True, ["a"]), (False, ["b"])])
def test_branch_sql_operator_records_what_execute_chose(tmp_path, monkeypatch, result, want):
    # BranchSQLOperator (#2349) skips through skip_all_except: the runtime keeps
    # the ids it is called with as the decision.
    path = _branch_env(tmp_path, monkeypatch, ids=("check", "a", "b"), children=("a", "b"))
    mod = _module(tmp_path, monkeypatch, _BRANCH_SQL_MODULE)
    runner.run_operator(f"{mod}.FakeBranchSQL", {
        "result": result, "follow_task_ids_if_true": ["a"], "follow_task_ids_if_false": "b"})
    assert json.loads(path.read_text()) == {"follow_task_ids": want}
    assert not (tmp_path / "rv.json").exists()


def test_branch_sql_operator_that_chose_nothing_fails(tmp_path, monkeypatch):
    path = _branch_env(tmp_path, monkeypatch, ids=("check", "a"), children=("a",))
    mod = _module(tmp_path, monkeypatch, _BRANCH_SQL_MODULE)
    with pytest.raises(branch.BranchDecisionError, match="without choosing"):
        runner.run_operator(f"{mod}.FakeBranchSQL", {
            "result": None, "follow_task_ids_if_true": ["a"], "follow_task_ids_if_false": []})
    assert not path.exists()

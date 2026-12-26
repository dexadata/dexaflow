"""The compile warns when dag.py imports a module of the project that the
generated Dockerfile does not copy (#2841). The parser runs in the project
directory, where the module is, so the compile, the build and the deploy all
passed and the task failed in its pod with ModuleNotFoundError. The image
carries dag.py, the include_paths entries and the dbt group projects; a
project with its own Dockerfile decides with its COPY lines, so it is left
alone."""
from __future__ import annotations

import json
import textwrap
from pathlib import Path

from leoflow_parser.compiler import compile_dag

DAG = """
    from airflow.sdk import DAG, task
    from helpers import name
    import mylib.util
    @task
    def a(): ...
    with DAG(name()):
        a()
"""


def _project(tmp_path: Path) -> Path:
    (tmp_path / "helpers.py").write_text("def name():\n    return 'g'\n")
    (tmp_path / "mylib").mkdir()
    (tmp_path / "mylib" / "__init__.py").write_text("")
    (tmp_path / "mylib" / "util.py").write_text("X = 1\n")
    (tmp_path / "dag.py").write_text(textwrap.dedent(DAG))
    return tmp_path


def _compile(monkeypatch, tmp_path: Path, config: dict) -> None:
    raw = json.dumps({"schema_version": "1.0", **config})
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", raw)
    compile_dag(str(tmp_path / "dag.py"), str(tmp_path / "ignored.json"), "img:v1")


def test_imports_the_image_will_not_carry_are_named(monkeypatch, tmp_path, capsys):
    _compile(monkeypatch, _project(tmp_path), {"include_paths": ["."]})
    err = capsys.readouterr().err
    assert "helpers.py" in err and "mylib" in err
    assert "include_paths" in err
    assert "ModuleNotFoundError" in err


def test_imports_listed_in_include_paths_are_quiet(monkeypatch, tmp_path, capsys):
    _compile(monkeypatch, _project(tmp_path), {"include_paths": [".", "helpers.py", "mylib"]})
    assert "include_paths" not in capsys.readouterr().err


def test_a_project_dockerfile_decides(monkeypatch, tmp_path, capsys):
    project = _project(tmp_path)
    (project / "Dockerfile").write_text("FROM scratch\nCOPY . /home/leoflow/\n")
    _compile(monkeypatch, project, {})
    assert "include_paths" not in capsys.readouterr().err


def test_a_dbt_group_at_the_root_ships_everything(monkeypatch, tmp_path, capsys):
    _compile(monkeypatch, _project(tmp_path), {"dbt_groups": {"g": {"project": "."}}})
    assert "include_paths" not in capsys.readouterr().err


def test_a_virtualenv_in_the_project_is_not_named(monkeypatch, tmp_path, capsys):
    # A virtualenv activated inside the project puts site-packages under it;
    # its packages come from the image's install, not include_paths.
    project = _project(tmp_path)
    site = project / ".venv" / "lib" / "python3.12" / "site-packages"
    site.mkdir(parents=True)
    (site / "fakepkg.py").write_text("Y = 1\n")
    monkeypatch.syspath_prepend(str(site))
    (project / "dag.py").write_text(textwrap.dedent(DAG).replace(
        "import mylib.util", "import mylib.util\nimport fakepkg"))
    _compile(monkeypatch, project, {"include_paths": ["helpers.py", "mylib"]})
    err = capsys.readouterr().err
    assert ".venv" not in err and "include_paths" not in err


def test_a_dag_source_spelled_with_dot_slash_is_checked(monkeypatch, tmp_path, capsys):
    _compile(monkeypatch, _project(tmp_path), {"dag_source": "./dag.py"})
    assert "helpers.py" in capsys.readouterr().err


def test_a_project_under_the_interpreter_prefix_is_still_checked(monkeypatch, tmp_path, capsys):
    # python:3.x images install under /usr/local; a project below it is not
    # installed code.
    project = tmp_path / "src" / "p"
    project.mkdir(parents=True)
    _project(project)
    monkeypatch.setattr("sys.prefix", str(tmp_path))
    _compile(monkeypatch, project, {})
    assert "helpers.py" in capsys.readouterr().err


def test_a_source_package_carries_the_imports(monkeypatch, tmp_path, capsys):
    # ADR 0125: a source mode deploy that sends the project as a source
    # package ships its local modules, so there is nothing to warn about.
    monkeypatch.setenv("DEXAFLOW_SOURCE_PACKAGE_COMPILE", "1")
    _compile(monkeypatch, _project(tmp_path), {})
    assert "include_paths" not in capsys.readouterr().err

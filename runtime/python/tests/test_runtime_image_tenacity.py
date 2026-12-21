"""The task image pins tenacity under the cap of google-genai.

tenacity reaches the image through the Task SDK, so unpinned it is whatever
release was newest when the layer was built. A DAG image built without a
daemon resolves its ``requirements:`` with every package of this image
pinned, and google-genai, which the current apache-airflow-providers-google
needs, caps tenacity under 9.2.0: with 9.2.1 in the image, that build fell
back to apache-airflow-providers-google 6.0.0, a release for Airflow 2.
These tests fail when the pin reaches the cap or moves before the Task SDK
install that pulls tenacity in.
"""

from __future__ import annotations

import pathlib
import re

_DOCKERFILE = pathlib.Path(__file__).resolve().parents[3] / "runtime" / "Dockerfile"

# google-genai requires tenacity<9.2.0 (checked on google-genai 2.34.0).
_GENAI_CAP = (9, 2)


def _dockerfile() -> str:
    return _DOCKERFILE.read_text(encoding="utf-8")


def test_tenacity_pin_is_under_the_google_genai_cap():
    match = re.search(r"^ARG TENACITY_VERSION=(\d+(?:\.\d+)*)$", _dockerfile(), re.MULTILINE)
    assert match, "runtime/Dockerfile declares no numeric ARG TENACITY_VERSION"
    assert tuple(int(p) for p in match.group(1).split(".")) < _GENAI_CAP


def test_tenacity_is_installed_after_the_task_sdk_pulls_it_in():
    joined = re.sub(r"\\\n", " ", _dockerfile())
    runs = [line for line in joined.splitlines() if line.startswith("RUN ")]

    def first(pattern: str) -> int:
        for index, run in enumerate(runs):
            if re.search(pattern, run):
                return index
        raise AssertionError(f"runtime/Dockerfile has no RUN instruction matching {pattern!r}")

    assert first(r"tenacity==\$\{TENACITY_VERSION\}") >= first(
        r"apache-airflow-task-sdk==\$\{AIRFLOW_TASK_SDK_VERSION\}"
    )

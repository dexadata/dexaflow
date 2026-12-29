"""The connection URI contract, checked against the pinned Task SDK.

The control plane writes every connection a task receives as an
``AIRFLOW_CONN_<ID>`` URI, and the task reads it back with the Task SDK's
``Connection.from_uri``. ``internal/connuri/testdata/conn_uri_golden.json`` records
what the SDK's ``get_uri`` writes and what ``from_uri`` reads for a matrix of
connections (webhook URLs in the host, IPv6, reserved characters, sqlite paths,
flat and nested extras), and the Go emitter and parser are tested byte for byte
against it. These tests keep that file true for the SDK ``runtime/Dockerfile``
pins, so an SDK bump that changes the encoding fails here, in the same pull
request, instead of in a task.

They need the Task SDK, so they skip in the Airflow-free runtime job and run in
the ``runtime-authoring-contract`` job. Regenerate the file with
``internal/connuri/testdata/gen_conn_uri_golden.py``.
"""

import json
import pathlib
import re

import pytest

pytest.importorskip("airflow.sdk")

from airflow.sdk.definitions.connection import Connection  # noqa: E402

from leoflow_runtime.dbt import _parse_conn_uri  # noqa: E402

_ROOT = pathlib.Path(__file__).resolve().parents[3]
_GOLDEN = _ROOT / "internal" / "connuri" / "testdata" / "conn_uri_golden.json"
_FIELDS = ("conn_type", "host", "login", "password", "schema", "port", "extra")


def _cases():
    return json.loads(_GOLDEN.read_text(encoding="utf-8"))["cases"]


def _fields(conn) -> dict:
    return {k: getattr(conn, k) for k in _FIELDS}


def test_golden_file_matches_the_pinned_sdk_version():
    dockerfile = (_ROOT / "runtime" / "Dockerfile").read_text(encoding="utf-8")
    pinned = re.search(r"^ARG AIRFLOW_TASK_SDK_VERSION=(\S+)", dockerfile, re.M).group(1)
    assert json.loads(_GOLDEN.read_text(encoding="utf-8"))["task_sdk"] == pinned


@pytest.mark.parametrize("case", _cases(), ids=lambda c: c["name"])
def test_sdk_writes_and_reads_the_golden_uri(case):
    conn = Connection(conn_id="x", **case["conn"])
    assert conn.get_uri() == case["uri"]
    assert _fields(Connection.from_uri(case["uri"], conn_id="x")) == case["parsed"]
    # The URI Dexaflow delivers (a schema's `/` kept as written).
    delivered = Connection.from_uri(case["dexaflow_uri"], conn_id="x")
    assert _fields(delivered) == case["dexaflow_parsed"]


@pytest.mark.parametrize("case", _cases(), ids=lambda c: c["name"])
def test_delivered_uri_reads_like_airflows_own(case):
    # Where the URI Dexaflow delivers differs from Airflow's bytes, the SDK
    # must still read the same connection from it: an absolute sqlite schema
    # used to come back without its leading slash.
    ours = _fields(Connection.from_uri(case["dexaflow_uri"], conn_id="x"))
    assert ours == _fields(Connection.from_uri(case["uri"], conn_id="x"))


@pytest.mark.parametrize("case", _cases(), ids=lambda c: c["name"])
@pytest.mark.parametrize("key", ["uri", "dexaflow_uri"])
def test_dbt_profile_reader_agrees_with_from_uri(case, key):
    want = Connection.from_uri(case[key], conn_id="x")
    got = _parse_conn_uri(case[key])
    assert got.hostname == (want.host or "")
    assert got.port == want.port
    assert got.login == (want.login or "")
    assert got.password == (want.password or "")
    assert got.schema == (want.schema or "")
    assert got.extra == (json.loads(want.extra) if want.extra else {})

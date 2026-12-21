"""Regenerate conn_uri_golden.json from the Airflow Task SDK the runtime image pins.

The golden file is the contract connuri.Format and connuri.Parse are
held to: every entry records what Airflow's own Connection.get_uri writes for a
connection, and what Connection.from_uri reads back from that URI. It also
records dexaflow_uri, the URI Dexaflow writes: Airflow's, except that a `/` in
the schema stays as written and an absolute schema gets no second slash
(connuri.schemaPath), and what from_uri reads from it.

    pip install "apache-airflow-task-sdk==$(awk -F= '/^ARG AIRFLOW_TASK_SDK_VERSION=/{print $2; exit}' runtime/Dockerfile)"
    python internal/connuri/testdata/gen_conn_uri_golden.py

runtime/python/tests/test_task_sdk_conn_uri_contract.py checks the file against
the pinned SDK in CI, so a stale file or an SDK bump that changes the encoding
fails there.
"""

from __future__ import annotations

import json
import os
from importlib.metadata import version

from urllib.parse import quote

from airflow.sdk.definitions.connection import Connection

FIELDS = ("conn_type", "host", "login", "password", "schema", "port", "extra")

GCHAT = "https://chat.googleapis.com/v1/spaces/AAA/messages?key=k1&token=t1"
SLACK = "https://hooks.slack.com/services/T000/B000/XXXX"
TEAMS = "https://contoso.webhook.office.com/webhookb2/abc@def/IncomingWebhook/123/456"


def case(name, conn_type, host=None, login=None, password=None, schema=None, port=None, extra=None):
    return {"name": name, "conn": {"conn_type": conn_type, "host": host, "login": login,
            "password": password, "schema": schema, "port": port, "extra": extra}}


CASES = [
    case("basic postgres", "postgres", "db.internal", "user", "p@ss word", "analytics", 5432),
    case("host only", "http", "api.example.com"),
    case("webhook url in host (google chat)", "http", GCHAT),
    case("webhook url in host, https type", "https", GCHAT),
    case("webhook url in host (slack)", "http", SLACK),
    case("webhook url in host with @ (teams)", "http", TEAMS),
    case("url host with port", "http", "https://api.example.com", port=8443),
    case("url host whose protocol is the conn type", "http", "http://api.example.com/v1"),
    case("databricks url host", "databricks", "https://adb-123.4.azuredatabricks.net",
         password="dapi", extra=json.dumps({"http_path": "/sql/1.0/warehouses/abc"})),
    case("host with a path", "http", "api.example.com/v1/x"),
    case("host with a colon", "http", "h:1"),
    case("ipv6 host", "postgres", "::1", port=5432),
    case("host with a space", "http", "my host"),
    case("host with a percent", "http", "h%41st"),
    case("uppercase host", "postgres", "DB.Example.COM", port=5432),
    case("reserved chars in credentials", "postgres", "db", "us@r:/%+#", "p@:/%+# ?&=", "app", 5432),
    case("double slash password", "postgres", "h", "u", "a//b:c@d//e", "db", 5432),
    case("unicode credentials", "postgres", "db", "jos\u00e9", "s\u00e9nh\u00e4\u20ac", "app", 5432),
    case("password only", "postgres", "db", password="pw", port=5432),
    case("login only", "postgres", "db", login="u"),
    case("schema with a slash", "postgres", "db", schema="a/b", port=5432),
    case("schema with reserved chars", "postgres", "db", schema="a?b#c%d e", port=5432),
    case("sqlite absolute path", "sqlite", schema="/tmp/x.db"),
    case("sqlite relative path", "sqlite", schema="local.db"),
    case("duckdb absolute path", "duckdb", schema="/tmp/wh.duckdb"),
    case("nested extra", "postgres", "db", port=5432,
         extra=json.dumps({"a": {"b": [1, 2]}, "q": "x&y=z+w", "u": "\u00e7\u00e3o"})),
    case("flat extra", "postgres", "db", extra=json.dumps({"sslmode": "require"})),
    case("flat extra with schema", "postgres", "db", schema="app", extra=json.dumps({"x": "1"})),
    case("gcp extra only", "google_cloud_platform",
         extra=json.dumps({"keyfile_dict": {"type": "service_account", "private_key": "-----BEGIN KEY-----\nAB+/=\n"}, "project": "p"})),
    case("aws flat extra only", "aws",
         extra=json.dumps({"region_name": "us-east-1", "role_arn": "arn:aws:iam::1:role/r"})),
    case("underscore conn type", "spark_sql", "spark", port=10000),
    case("port without host", "postgres", port=5432),
    case("port and login without host", "postgres", login="u", port=5432),
    case("schema without host", "postgres", schema="app"),
    case("type only", "fs"),
    case("extra url", "http", extra=json.dumps({"webhook": "https://hooks.example.com//team?token=ab/cd+ef&x=1#frag"})),
]


def fields(c: Connection) -> dict:
    return {k: getattr(c, k) for k in FIELDS}


def main() -> None:
    out = []
    for entry in CASES:
        conn = Connection(conn_id="x", **entry["conn"])
        uri = conn.get_uri()
        parsed = fields(Connection.from_uri(uri, conn_id="x"))
        flat = bool(conn.extra) and "__extra__=" not in uri
        dexaflow_uri = uri
        schema = entry["conn"]["schema"]
        if schema and "/" in schema:
            lead = "" if schema.startswith("/") else "/"
            dexaflow_uri = uri.replace("/" + quote(schema, safe=""), lead + quote(schema, safe="/"), 1)
        dexaflow_parsed = fields(Connection.from_uri(dexaflow_uri, conn_id="x"))
        out.append({"name": entry["name"], "conn": entry["conn"], "uri": uri,
                    "flat_extra": flat, "parsed": parsed,
                    "dexaflow_uri": dexaflow_uri, "dexaflow_parsed": dexaflow_parsed})
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "conn_uri_golden.json")
    doc = {"task_sdk": version("apache-airflow-task-sdk"), "cases": out}
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(doc, handle, indent=2, ensure_ascii=False)
        handle.write("\n")


if __name__ == "__main__":
    main()

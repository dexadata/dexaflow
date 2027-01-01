"""Reads a table the Parquet sink published through an Iceberg REST
catalog with two independent readers, DuckDB and PyIceberg, both going
through the catalog the way a query engine does, and prints the ids each
one sees as JSON: the values of one column, sorted with nulls last.

Usage: iceberg_rest_readers.py <catalog uri> <warehouse> <namespace>
       <table> <s3 endpoint> <column>

The S3 key pair comes from AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY.
The REST catalog tests of the sink run it when DEXAFLOW_ICEBERG_READERS
names a Python interpreter that has duckdb and pyiceberg installed.
"""

import json
import os
import sys
from urllib.parse import urlparse


def pyiceberg_ids(uri, warehouse, namespace, table, endpoint, key, secret, column):
    from pyiceberg.catalog.rest import RestCatalog

    catalog = RestCatalog(
        "catalog",
        **{
            "uri": uri,
            "warehouse": warehouse,
            "s3.endpoint": endpoint,
            "s3.access-key-id": key,
            "s3.secret-access-key": secret,
            "s3.region": "us-east-1",
            "s3.path-style-access": "true",
            "s3.remote-signing-enabled": "false",
        },
    )
    t = catalog.load_table((namespace, table))
    # The PyArrow file IO, which the readers environment installs, with the
    # test store's keys: Lakekeeper's table config names fsspec, which needs
    # s3fs.
    from pyiceberg.io.pyarrow import PyArrowFileIO

    t.io = PyArrowFileIO(dict(catalog.properties))
    # Nulls last, the way DuckDB orders them.
    values = t.scan().to_arrow().column(column).to_pylist()
    return sorted(values, key=lambda v: (v is None, v))


def duckdb_ids(uri, warehouse, namespace, table, endpoint, key, secret, column):
    import duckdb

    con = duckdb.connect()
    con.execute("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs")
    host = urlparse(endpoint).netloc
    con.execute(
        "CREATE SECRET (TYPE s3, KEY_ID ?, SECRET ?, ENDPOINT ?, URL_STYLE 'path', "
        "USE_SSL false, REGION 'us-east-1')",
        [key, secret, host],
    )
    con.execute(
        f"ATTACH '{warehouse}' AS cat (TYPE iceberg, ENDPOINT '{uri}', "
        "AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none')"
    )
    rows = con.execute(
        f'SELECT "{column}" FROM cat."{namespace}"."{table}" ORDER BY 1'
    ).fetchall()
    return [r[0] for r in rows]


def main():
    uri, warehouse, namespace, table, endpoint, column = sys.argv[1:7]
    key = os.environ.get("AWS_ACCESS_KEY_ID", "")
    secret = os.environ.get("AWS_SECRET_ACCESS_KEY", "")
    args = (uri, warehouse, namespace, table, endpoint, key, secret, column)
    print(json.dumps({"pyiceberg": pyiceberg_ids(*args), "duckdb": duckdb_ids(*args)}))


if __name__ == "__main__":
    main()

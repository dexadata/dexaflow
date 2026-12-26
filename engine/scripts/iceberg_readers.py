"""Reads a table the Parquet sink published with two independent Iceberg
readers, DuckDB and PyIceberg, and prints what each one sees as JSON.
DuckDB reads it twice: by the newest metadata file, and by the table
location, which goes through version-hint.text as a reader without a
catalog does.

Usage: iceberg_readers.py <table directory> <id column>

The kill injection suite runs it when DEXAFLOW_ICEBERG_READERS names a
Python interpreter that has duckdb and pyiceberg installed.
"""

import json
import os
import re
import sys


def current_metadata(table):
    meta = os.path.join(table, "metadata")
    versions = [
        int(m.group(1))
        for m in (re.fullmatch(r"v([1-9][0-9]*)\.metadata\.json", n) for n in os.listdir(meta))
        if m
    ]
    return os.path.join(meta, f"v{max(versions)}.metadata.json")


def duckdb_ids(path, column):
    import duckdb

    con = duckdb.connect()
    con.execute("INSTALL iceberg; LOAD iceberg")
    rows = con.execute(
        f'SELECT "{column}" FROM iceberg_scan(?) ORDER BY 1', [path]
    ).fetchall()
    return [r[0] for r in rows]


def pyiceberg_view(metadata, column):
    from pyiceberg.expressions import GreaterThan, LessThan
    from pyiceberg.table import StaticTable

    table = StaticTable.from_metadata(metadata)
    ids = sorted(table.scan().to_arrow().column(column).to_pylist())
    files = list(table.scan().plan_files())
    low = min(ids) if ids else 0
    high = max(ids) if ids else 0
    # Pruning by the manifest bounds: no file may hold a row outside them.
    below = len(list(table.scan(row_filter=LessThan(column, low)).plan_files()))
    above = len(list(table.scan(row_filter=GreaterThan(column, high)).plan_files()))
    return {
        "ids": ids,
        "files": len(files),
        "pruned_below": below,
        "pruned_above": above,
        "snapshot_summary": dict(table.current_snapshot().summary.additional_properties)
        if table.current_snapshot()
        else {},
    }


def main():
    table, column = sys.argv[1], sys.argv[2]
    metadata = current_metadata(table)
    print(
        json.dumps(
            {
                "metadata": metadata,
                "duckdb": duckdb_ids(metadata, column),
                "duckdb_by_location": duckdb_ids(table, column),
                "pyiceberg": pyiceberg_view(metadata, column),
            }
        )
    )


if __name__ == "__main__":
    main()

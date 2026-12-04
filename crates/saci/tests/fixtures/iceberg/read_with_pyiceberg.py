"""Read an Iceberg table saci wrote with PyIceberg and compare it with what saci wrote.

Usage: read_with_pyiceberg.py <metadata file URI> <expected.json>

`expected.json` holds `final` (the rows after both runs), `first` (the rows after
the first run), `eu_count` and `operations`. Prints `OK` when everything matches.
"""

import json
import sys

import _windows_uris
from pyiceberg.table import StaticTable


def rows(arrow_table):
    out = [
        {
            "id": r["id"],
            "region": r["region"],
            "amount": str(r["amount"]),
            "ts": r["ts"].isoformat(),
            "d": r["d"].isoformat(),
        }
        for r in arrow_table.to_pylist()
    ]
    return sorted(out, key=lambda r: r["id"])


def main():
    _windows_uris.install()
    metadata_uri, expected_path = sys.argv[1], sys.argv[2]
    with open(expected_path, encoding="utf-8") as f:
        expected = json.load(f)

    table = StaticTable.from_metadata(metadata_uri)

    final = rows(table.scan().to_arrow())
    assert final == expected["final"], f"final rows differ:\n{final}\n{expected['final']}"

    eu = table.scan(row_filter="region = 'eu'").to_arrow().num_rows
    assert eu == expected["eu_count"], f"region = 'eu' counts {eu}, expected {expected['eu_count']}"

    snapshots = table.snapshots()
    operations = [s.summary.operation.value for s in snapshots]
    assert operations == expected["operations"], f"operations {operations}"

    first = rows(table.scan(snapshot_id=snapshots[0].snapshot_id).to_arrow())
    assert first == expected["first"], f"first snapshot differs:\n{first}\n{expected['first']}"
    print("OK")


if __name__ == "__main__":
    main()

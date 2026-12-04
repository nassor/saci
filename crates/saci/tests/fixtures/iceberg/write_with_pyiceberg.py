"""Build an Iceberg table with PyIceberg (a SqlCatalog over SQLite) for saci to read.

Usage: write_with_pyiceberg.py <warehouse directory>

The table has `id` (long, required), `region` (string, identity-partitioned) and
`amount` (double). Two batches are appended, `id = 2` is deleted, `amount` is
renamed `total`, `note` is added, and a third batch is appended. Prints one JSON
line: `{"location": ..., "first_snapshot_id": ...}`.
"""

import json
import os
import pathlib
import sys

import _windows_uris
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import DoubleType, LongType, NestedField, StringType


def main():
    _windows_uris.install()
    warehouse = pathlib.Path(os.path.abspath(sys.argv[1]))
    catalog = SqlCatalog(
        "saci",
        uri="sqlite:///" + (warehouse / "catalog.db").as_posix(),
        warehouse=warehouse.as_uri(),
    )
    catalog.create_namespace("db")
    table = catalog.create_table(
        "db.t",
        schema=Schema(
            NestedField(1, "id", LongType(), required=True),
            NestedField(2, "region", StringType(), required=False),
            NestedField(3, "amount", DoubleType(), required=False),
        ),
        partition_spec=PartitionSpec(
            PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="region")
        ),
    )

    before = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("region", pa.string()),
            pa.field("amount", pa.float64()),
        ]
    )
    table.append(
        pa.table({"id": [1, 2, 3], "region": ["a", "b", "a"], "amount": [1.5, 2.5, 3.5]}, schema=before)
    )
    first_snapshot_id = table.current_snapshot().snapshot_id
    table.append(pa.table({"id": [4, 5], "region": ["b", "a"], "amount": [4.5, 5.5]}, schema=before))

    table.delete("id = 2")
    with table.update_schema() as update:
        update.rename_column("amount", "total")
        update.add_column("note", StringType())

    after = pa.schema(
        [
            pa.field("id", pa.int64(), nullable=False),
            pa.field("region", pa.string()),
            pa.field("total", pa.float64()),
            pa.field("note", pa.string()),
        ]
    )
    table.append(
        pa.table(
            {"id": [6], "region": ["b"], "total": [6.5], "note": ["late"]},
            schema=after,
        )
    )
    print(json.dumps({"location": table.location(), "first_snapshot_id": first_snapshot_id}))


if __name__ == "__main__":
    main()

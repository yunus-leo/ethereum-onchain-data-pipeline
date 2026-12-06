"""Validate exported Ethereum Parquet files."""

import argparse
from pathlib import Path

import pyarrow.parquet as pq

from ethereum_pipeline.cloud_export import (
    TABLE_SCHEMAS,
    STRING_COLUMNS,
)

parser = argparse.ArgumentParser()
parser.add_argument("--start-block", type=int, required=True)
parser.add_argument("--end-block", type=int, required=True)
parser.add_argument(
    "--output-dir",
    type=Path,
    default=Path("data/exports"),
)
args = parser.parse_args()

for table_name, expected_schema in TABLE_SCHEMAS.items():
    file_path = args.output_dir / (
        f"{table_name}_{args.start_block}_{args.end_block}.parquet"
    )

    if not file_path.exists():
        raise FileNotFoundError(file_path)

    table = pq.read_table(file_path)

    if not table.schema.equals(expected_schema, check_metadata=False):
        raise ValueError(
            f"Schema mismatch in {table_name}:\n"
            f"Expected: {expected_schema}\n"
            f"Actual: {table.schema}"
        )

    for column in STRING_COLUMNS[table_name]:
        column_type = table.schema.field(column).type

        if str(column_type) != "string":
            raise TypeError(
                f"{table_name}.{column} should be STRING, "
                f"got {column_type}"
            )

        values = table[column].to_pylist()

        if not all(
            value is None or isinstance(value, str)
            for value in values
        ):
            raise TypeError(
                f"Non-string value found in {table_name}.{column}"
            )

    print(f"\n{table_name}: VALID")
    print(f"Rows: {table.num_rows:,}")
    print(f"Schema:\n{table.schema}")

    for column in STRING_COLUMNS[table_name]:
        print(
            f"Sample {column}: "
            f"{table[column][0].as_py() if table.num_rows else 'No rows'}"
        )

print("\nAll Parquet files passed validation.")

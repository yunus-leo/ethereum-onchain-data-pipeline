"""Export a PostgreSQL block range to Parquet files."""

import argparse
from pathlib import Path

from ethereum_pipeline.cloud_export import export_block_range
from ethereum_pipeline.database import get_engine


PROJECT_ROOT = Path(__file__).resolve().parents[1]

parser = argparse.ArgumentParser(
    description="Export Ethereum PostgreSQL data to Parquet"
)

parser.add_argument(
    "--start-block",
    type=int,
    required=True,
)

parser.add_argument(
    "--end-block",
    type=int,
    required=True,
)

parser.add_argument(
    "--output-dir",
    type=Path,
    default=PROJECT_ROOT / "data" / "exports",
)

parser.add_argument(
    "--batch-size",
    type=int,
    default=10000,
)

args = parser.parse_args()

engine = get_engine()

try:
    result = export_block_range(
        engine=engine,
        start_block=args.start_block,
        end_block=args.end_block,
        output_dir=args.output_dir,
        batch_size=args.batch_size,
    )

    print("\nExport completed successfully.")
    print(f"Block range: {result['start_block']} - {result['end_block']}")

    for table_name, count in result["row_counts"].items():
        print(f"{table_name}: {count:,} rows")
        print(f"File: {result['files'][table_name]}")

finally:
    engine.dispose()

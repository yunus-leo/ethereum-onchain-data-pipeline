"""Upload an Ethereum Parquet batch to Google Cloud Storage."""

import argparse
import os
from pathlib import Path

from dotenv import load_dotenv

from ethereum_pipeline.gcs_upload import upload_batch


PROJECT_ROOT = Path(__file__).resolve().parents[1]

load_dotenv(PROJECT_ROOT / ".env")

parser = argparse.ArgumentParser(
    description="Upload Ethereum Parquet exports to GCS"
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
    "--bucket",
    default=os.getenv("GCS_BUCKET"),
    help="GCS bucket name (or set GCS_BUCKET in .env)",
)

parser.add_argument(
    "--output-dir",
    type=Path,
    default=PROJECT_ROOT / "data" / "exports",
)

args = parser.parse_args()

if not args.bucket:
    parser.error(
        "Specify --bucket or configure GCS_BUCKET in .env"
    )

results = upload_batch(
    bucket_name=args.bucket,
    start_block=args.start_block,
    end_block=args.end_block,
    output_dir=args.output_dir,
)

print("\nGCS batch upload completed.")

for table_name, result in results.items():
    print(f"{table_name}: {result['status']}")

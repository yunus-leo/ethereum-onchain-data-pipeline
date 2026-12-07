"""Upload Ethereum Parquet batches to Google Cloud Storage."""

import base64
import hashlib
import os
from pathlib import Path


from google.api_core.exceptions import PreconditionFailed
from google.cloud import storage

def calculate_md5(file_path):
    """Calculate the Base64-encoded MD5 checksum of a local file."""

    digest = hashlib.md5()

    with open(file_path, "rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)

    return base64.b64encode(digest.digest()).decode("ascii")


def upload_parquet_file(
    bucket,
    file_path,
    table_name,
    start_block,
    end_block,
):
    """Upload one Parquet file without overwriting existing objects."""

    file_path = Path(file_path)

    if not file_path.is_file():
        raise FileNotFoundError(file_path)

    batch_name = f"start={start_block}_end={end_block}"

    object_name = (
        f"ethereum/raw/{table_name}/{batch_name}/{file_path.name}"
    )

    blob = bucket.blob(object_name)

    local_md5 = calculate_md5(file_path)

    blob.metadata = {
        "table_name": table_name,
        "start_block": str(start_block),
        "end_block": str(end_block),
        "format": "parquet",
    }

    try:
        blob.upload_from_filename(
            str(file_path),
            content_type="application/vnd.apache.parquet",
            checksum="md5",
            if_generation_match=0,
        )

        print(f"Uploaded: gs://{bucket.name}/{object_name}")

        return {
            "object_name": object_name,
            "status": "uploaded",
            "md5": local_md5,
        }

    except PreconditionFailed:
        # An object already exists at this destination.
        # Accept it only if its contents are identical.
        blob.reload()

        if blob.md5_hash != local_md5:
            raise RuntimeError(
                f"Existing GCS object differs from local file: "
                f"gs://{bucket.name}/{object_name}"
            )

        print(f"Already uploaded (identical): {object_name}")

        return {
            "object_name": object_name,
            "status": "already_exists",
            "md5": local_md5,
        }


def upload_batch(
    bucket_name,
    start_block,
    end_block,
    output_dir,
):
    """Upload all three Parquet files for one block range."""

    if start_block < 0:
        raise ValueError("start_block must be non-negative")

    if end_block < start_block:
        raise ValueError("end_block must be >= start_block")

    output_dir = Path(output_dir)

    project_id = os.environ["GCP_PROJECT_ID"]
    client = storage.Client(project=project_id)
    bucket = client.bucket(bucket_name)

    if not bucket.exists():
        raise RuntimeError(
            f"GCS bucket does not exist or is inaccessible: "
            f"{bucket_name}"
        )

    results = {}

    for table_name in ("blocks", "transactions", "receipts"):
        file_path = output_dir / (
            f"{table_name}_{start_block}_{end_block}.parquet"
        )

        results[table_name] = upload_parquet_file(
            bucket=bucket,
            file_path=file_path,
            table_name=table_name,
            start_block=start_block,
            end_block=end_block,
        )

    return results

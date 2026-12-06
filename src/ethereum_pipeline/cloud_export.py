"""Export Ethereum raw tables from PostgreSQL to Parquet."""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import text


# Explicit schemas prevent accidental type inference.
# Large Ethereum integers are represented as strings to
# preserve their exact decimal values.

TABLE_SCHEMAS = {
    "blocks": pa.schema([
        ("block_hash", pa.string()),
        ("block_number", pa.int64()),
        ("parent_hash", pa.string()),
        ("block_timestamp", pa.timestamp("us", tz="UTC")),
        ("gas_limit", pa.int64()),
        ("gas_used", pa.int64()),
        ("base_fee_per_gas", pa.string()),
    ]),
    "transactions": pa.schema([
        ("transaction_hash", pa.string()),
        ("block_hash", pa.string()),
        ("block_number", pa.int64()),
        ("transaction_index", pa.int32()),
        ("from_address", pa.string()),
        ("to_address", pa.string()),
        ("value_wei", pa.string()),
        ("gas_limit", pa.string()),
        ("gas_price_wei", pa.string()),
        ("nonce", pa.int64()),
        ("transaction_type", pa.int32()),
    ]),
    "receipts": pa.schema([
        ("transaction_hash", pa.string()),
        ("block_hash", pa.string()),
        ("block_number", pa.int64()),
        ("status", pa.int32()),
        ("gas_used", pa.int64()),
        ("effective_gas_price_wei", pa.string()),
        ("contract_address", pa.string()),
    ]),
}


TABLE_QUERIES = {
    "blocks": """
        SELECT
            block_hash,
            block_number,
            parent_hash,
            block_timestamp,
            gas_limit,
            gas_used,
            base_fee_per_gas
        FROM raw.blocks
        WHERE block_number BETWEEN :start_block AND :end_block
        ORDER BY block_number
    """,
    "transactions": """
        SELECT
            transaction_hash,
            block_hash,
            block_number,
            transaction_index,
            from_address,
            to_address,
            value_wei,
            gas_limit,
            gas_price_wei,
            nonce,
            transaction_type
        FROM raw.transactions
        WHERE block_number BETWEEN :start_block AND :end_block
        ORDER BY block_number, transaction_index
    """,
    "receipts": """
        SELECT
            transaction_hash,
            block_hash,
            block_number,
            status,
            gas_used,
            effective_gas_price_wei,
            contract_address
        FROM raw.receipts
        WHERE block_number BETWEEN :start_block AND :end_block
        ORDER BY block_number
    """,
}


STRING_COLUMNS = {
    "blocks": {"base_fee_per_gas"},
    "transactions": {
        "value_wei",
        "gas_limit",
        "gas_price_wei",
    },
    "receipts": {"effective_gas_price_wei"},
}


def export_table(
    connection,
    table_name,
    start_block,
    end_block,
    output_path,
    batch_size,
):
    """Export one PostgreSQL raw table to a Parquet file."""

    schema = TABLE_SCHEMAS[table_name]
    query = TABLE_QUERIES[table_name]
    string_columns = STRING_COLUMNS[table_name]

    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    row_count = 0

    with pq.ParquetWriter(
        output_path,
        schema=schema,
        compression="snappy",
    ) as writer:

        result = connection.execution_options(
            stream_results=True
        ).execute(
            text(query),
            {
                "start_block": start_block,
                "end_block": end_block,
            },
        )

        while True:
            rows = result.mappings().fetchmany(batch_size)

            if not rows:
                break

            records = []

            for row in rows:
                record = dict(row)

                # Convert PostgreSQL NUMERIC values to exact
                # decimal strings. Never convert them to float.
                for column in string_columns:
                    value = record[column]

                    if value is not None:
                        record[column] = str(value)

                records.append(record)

            table = pa.Table.from_pylist(
                records,
                schema=schema,
            )

            writer.write_table(table)
            row_count += len(records)

    return row_count


def export_block_range(
    engine,
    start_block,
    end_block,
    output_dir,
    batch_size=10000,
):
    """Export all three raw tables using one consistent snapshot."""

    if start_block < 0:
        raise ValueError("start_block must be non-negative")

    if end_block < start_block:
        raise ValueError("end_block must be >= start_block")

    if batch_size < 1:
        raise ValueError("batch_size must be positive")

    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    filenames = {
        table: output_dir / (
            f"{table}_{start_block}_{end_block}.parquet"
        )
        for table in TABLE_SCHEMAS
    }

    row_counts = {}

    # All three exports use the same repeatable-read snapshot.
    # This prevents the tables from representing different
    # database states if ingestion runs concurrently.
    with engine.connect().execution_options(
        isolation_level="REPEATABLE READ"
    ) as connection:

        with connection.begin():
            connection.exec_driver_sql(
                "SET TRANSACTION READ ONLY"
            )

            for table_name in TABLE_SCHEMAS:
                count = export_table(
                    connection=connection,
                    table_name=table_name,
                    start_block=start_block,
                    end_block=end_block,
                    output_path=filenames[table_name],
                    batch_size=batch_size,
                )

                row_counts[table_name] = count

    return {
        "start_block": start_block,
        "end_block": end_block,
        "files": filenames,
        "row_counts": row_counts,
    }

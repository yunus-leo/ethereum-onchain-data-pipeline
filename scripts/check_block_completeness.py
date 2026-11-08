import argparse
from sqlalchemy import text

from ethereum_pipeline.database import get_engine
from ethereum_pipeline.logging_config import setup_logging

logger = setup_logging()


def check_block_completeness(start_block, end_block):
    """Check stored transaction, receipt, and gas consistency."""

    if start_block < 0:
        raise ValueError("Start block cannot be negative")

    if end_block < start_block:
        raise ValueError("End block must be >= start block")

    if end_block - start_block + 1 > 10000:
        raise ValueError("Maximum scan range is 10,000 blocks")

    query = text("""
        WITH transaction_counts AS (
            SELECT
                block_hash,
                COUNT(*) AS transaction_count
            FROM raw.transactions
            GROUP BY block_hash
        ),
        receipt_counts AS (
            SELECT
                t.block_hash,
                COUNT(r.transaction_hash) AS receipt_count,
                COALESCE(SUM(r.gas_used), 0) AS receipt_gas
            FROM raw.transactions t
            LEFT JOIN raw.receipts r
                ON t.transaction_hash = r.transaction_hash
            GROUP BY t.block_hash
        )
        SELECT
            b.block_number,
            COALESCE(t.transaction_count, 0) AS transaction_count,
            COALESCE(r.receipt_count, 0) AS receipt_count,
            b.gas_used AS expected_gas,
            COALESCE(r.receipt_gas, 0) AS receipt_gas
        FROM raw.blocks b
        LEFT JOIN transaction_counts t
            ON b.block_hash = t.block_hash
        LEFT JOIN receipt_counts r
            ON b.block_hash = r.block_hash
        WHERE b.block_number BETWEEN :start_block AND :end_block
        ORDER BY b.block_number
    """)

    engine = get_engine()

    try:
        with engine.connect() as conn:
            rows = conn.execute(
                query,
                {
                    "start_block": start_block,
                    "end_block": end_block,
                },
            ).mappings().all()

        failures = []

        for row in rows:
            block_number = row["block_number"]

            if row["transaction_count"] != row["receipt_count"]:
                failures.append(
                    (block_number, "TRANSACTION_RECEIPT_MISMATCH")
                )

            if row["receipt_gas"] != row["expected_gas"]:
                failures.append(
                    (block_number, "GAS_MISMATCH")
                )

        return rows, failures

    finally:
        engine.dispose()


def main():
    parser = argparse.ArgumentParser(
        description="Validate Ethereum block data completeness"
    )

    parser.add_argument("--start-block", type=int, required=True)
    parser.add_argument("--end-block", type=int, required=True)

    args = parser.parse_args()

    rows, failures = check_block_completeness(
        args.start_block,
        args.end_block,
    )

    logger.info("Blocks checked: %s", len(rows))
    logger.info("Validation failures: %s", len(failures))

    for block_number, issue in failures:
        logger.error(
            "Block %s failed validation: %s",
            block_number,
            issue,
        )

    if failures:
        raise RuntimeError(
            f"Completeness validation failed: {len(failures)} issues"
        )

    logger.info("Stored-block completeness checks passed")


if __name__ == "__main__":
    main()

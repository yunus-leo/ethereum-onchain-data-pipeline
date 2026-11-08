import argparse
from sqlalchemy import text

from ethereum_pipeline.database import get_engine
from ethereum_pipeline.logging_config import setup_logging


logger = setup_logging()


def find_missing_blocks(start_block, end_block):
    """Find missing block heights in PostgreSQL."""

    if start_block < 0:
        raise ValueError("Start block cannot be negative")

    if end_block < start_block:
        raise ValueError("End block must be >= start block")

    if end_block - start_block + 1 > 10000:
        raise ValueError("Maximum scan range is 10,000 blocks")

    query = text("""
        SELECT expected.block_number
        FROM generate_series(
            CAST(:start_block AS BIGINT),
            CAST(:end_block AS BIGINT)
        ) AS expected(block_number)
        WHERE NOT EXISTS (
            SELECT 1
            FROM raw.blocks AS actual
            WHERE actual.block_number = expected.block_number
        )
        ORDER BY expected.block_number
    """)

    engine = get_engine()

    try:
        with engine.connect() as conn:
            missing_blocks = conn.execute(
                query,
                {
                    "start_block": start_block,
                    "end_block": end_block,
                },
            ).scalars().all()

        return missing_blocks

    finally:
        engine.dispose()


def main():
    parser = argparse.ArgumentParser(
        description="Check PostgreSQL for missing Ethereum blocks"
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

    args = parser.parse_args()

    missing = find_missing_blocks(
        args.start_block,
        args.end_block,
    )

    total_expected = args.end_block - args.start_block + 1

    logger.info(
        "Scanned block range %s to %s",
        args.start_block,
        args.end_block,
    )

    logger.info("Expected blocks: %s", total_expected)
    logger.info("Missing block heights: %s", len(missing))

    if missing:
        logger.warning(
            "Missing block numbers: %s",
            missing,
        )
    else:
        logger.info("Block-height completeness check passed")


if __name__ == "__main__":
    main()

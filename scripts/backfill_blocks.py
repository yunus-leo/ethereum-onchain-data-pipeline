"""Backfill finalized Ethereum blocks without changing the incremental checkpoint."""

import argparse
import os
import time
from pathlib import Path

import requests
from dotenv import load_dotenv
from sqlalchemy import text

from ethereum_pipeline.block_extraction import extract_block_records
from ethereum_pipeline.config import get_rpc_max_workers
from ethereum_pipeline.database import get_engine
from ethereum_pipeline.logging_config import setup_logging
from ethereum_pipeline.pipeline_lock import pipeline_lock
from ethereum_pipeline.queries import INSERT_BLOCK, INSERT_TRANSACTIONS, INSERT_RECEIPTS
from ethereum_pipeline.rpc import rpc_call
from ethereum_pipeline.validation import validate_parent_hash

PIPELINE_NAME = "ethereum_mainnet"
MAX_BLOCKS = 10


def validate_backfill_range(start_block, end_block, checkpoint, finalized_height):
    """Allow only bounded, previously checkpointed, finalized history."""
    if start_block < 0 or end_block < start_block:
        raise ValueError("Invalid block range")
    if end_block - start_block + 1 > MAX_BLOCKS:
        raise ValueError(f"Maximum backfill range is {MAX_BLOCKS} blocks")
    if checkpoint is None:
        raise RuntimeError("No incremental checkpoint exists; initialize ingestion first")
    if end_block > checkpoint:
        raise RuntimeError(
            f"Backfill end {end_block} exceeds checkpoint {checkpoint}; "
            "use incremental ingestion for new blocks"
        )
    if end_block > finalized_height:
        raise RuntimeError(
            f"Backfill end {end_block} exceeds finalized height {finalized_height}"
        )


def verify_stored_block_hash(block_number, block_hash, existing_hashes):
    """Reject a different block at a previously stored height."""
    if any(value.lower() != block_hash.lower() for value in existing_hashes):
        raise RuntimeError(f"Conflicting block hash at height {block_number}")


def validate_neighbor_links(block_number, block_hash, parent_hash,
                            previous_hash, next_parent_hash):
    """Verify links against whichever neighboring blocks exist locally."""
    if previous_hash is not None:
        validate_parent_hash(block_number, parent_hash, previous_hash)
    if next_parent_hash is not None and next_parent_hash.lower() != block_hash.lower():
        raise RuntimeError(f"Chain continuity failed at block {block_number + 1}")


def backfill_one_block(engine, block_number, extracted, logger):
    """Atomically write one historical block; NEVER update the checkpoint."""
    block = extracted["block"]
    block_record = extracted["block_record"]
    tx_records = extracted["transaction_records"]
    receipt_records = extracted["receipt_records"]
    block_gas = extracted["block_gas"]
    if int(block["number"], 16) != block_number:
        raise RuntimeError("Unexpected block number")

    with engine.begin() as conn:
        # Hold a row lock while checking the checkpoint; leave it unchanged.
        checkpoint = conn.execute(
            text("""SELECT last_processed_block
                    FROM control.pipeline_checkpoints
                    WHERE pipeline_name = :pipeline_name FOR UPDATE"""),
            {"pipeline_name": PIPELINE_NAME},
        ).scalar_one_or_none()
        if checkpoint is None or block_number > checkpoint:
            raise RuntimeError("Block is outside the existing incremental checkpoint")

        existing_hashes = conn.execute(
            text("SELECT block_hash FROM raw.blocks WHERE block_number = :n"),
            {"n": block_number},
        ).scalars().all()
        verify_stored_block_hash(block_number, block["hash"], existing_hashes)

        previous_hash = None
        if block_number > 0:
            previous_hash = conn.execute(
                text("SELECT block_hash FROM raw.blocks WHERE block_number = :n"),
                {"n": block_number - 1},
            ).scalar_one_or_none()
        next_parent_hash = conn.execute(
            text("SELECT parent_hash FROM raw.blocks WHERE block_number = :n"),
            {"n": block_number + 1},
        ).scalar_one_or_none()
        validate_neighbor_links(
            block_number, block["hash"], block["parentHash"],
            previous_hash, next_parent_hash,
        )

        block_result = conn.execute(INSERT_BLOCK, block_record)
        tx_result = conn.execute(INSERT_TRANSACTIONS, tx_records) if tx_records else None
        receipt_result = (
            conn.execute(INSERT_RECEIPTS, receipt_records) if receipt_records else None
        )

        stored = conn.execute(
            text("""SELECT
                (SELECT COUNT(*) FROM raw.transactions
                 WHERE block_hash = :hash) AS tx_count,
                (SELECT COUNT(*) FROM raw.receipts
                 WHERE block_hash = :hash) AS receipt_count,
                (SELECT COALESCE(SUM(gas_used), 0) FROM raw.receipts
                 WHERE block_hash = :hash) AS receipt_gas"""),
            {"hash": block["hash"]},
        ).one()
        if stored.tx_count != len(tx_records):
            raise RuntimeError("Stored transaction count mismatch")
        if stored.receipt_count != len(receipt_records):
            raise RuntimeError("Stored receipt count mismatch")
        if stored.receipt_gas != block_gas:
            raise RuntimeError("Stored gas reconciliation failed")

        # Critically, there is NO UPDATE/INSERT into control.pipeline_checkpoints.
        logger.info(
            "Backfill block %s validated: blocks_inserted=%s tx_inserted=%s "
            "receipts_inserted=%s; checkpoint unchanged=%s",
            block_number,
            block_result.rowcount,
            tx_result.rowcount if tx_result is not None else 0,
            receipt_result.rowcount if receipt_result is not None else 0,
            checkpoint,
        )


def main():
    parser = argparse.ArgumentParser(description="Backfill finalized Ethereum history")
    parser.add_argument("--start-block", type=int, required=True)
    parser.add_argument("--end-block", type=int, required=True)
    args = parser.parse_args()

    # Reject invalid/oversized input before connecting or calling RPC.
    if args.start_block < 0 or args.end_block < args.start_block:
        parser.error("Invalid block range")
    if args.end_block - args.start_block + 1 > MAX_BLOCKS:
        parser.error(f"Maximum backfill range is {MAX_BLOCKS} blocks")

    project_root = Path(__file__).resolve().parents[1]
    load_dotenv(dotenv_path=project_root / ".env")
    rpc_url = os.getenv("ETHEREUM_RPC_URL")
    if not rpc_url or not rpc_url.strip():
        raise RuntimeError("Missing ETHEREUM_RPC_URL")
    max_workers = get_rpc_max_workers()
    logger = setup_logging()
    engine = get_engine()

    try:
        with pipeline_lock(engine):
            with engine.connect() as conn:
                checkpoint = conn.execute(
                    text("""SELECT last_processed_block
                            FROM control.pipeline_checkpoints
                            WHERE pipeline_name = :pipeline_name"""),
                    {"pipeline_name": PIPELINE_NAME},
                ).scalar_one_or_none()
            # Reject ranges beyond checkpoint before any expensive extraction.
            if checkpoint is None or args.end_block > checkpoint:
                raise RuntimeError(
                    f"Backfill requires an existing checkpoint >= {args.end_block}; "
                    f"current checkpoint={checkpoint}"
                )

            with requests.Session() as session:
                finalized_block = rpc_call(
                    session, rpc_url, "eth_getBlockByNumber", ["finalized", False]
                )
                if not isinstance(finalized_block, dict):
                    raise RuntimeError("Unable to retrieve finalized block")
                finalized_height = int(finalized_block["number"], 16)
                validate_backfill_range(
                    args.start_block, args.end_block, checkpoint, finalized_height
                )

                for block_number in range(args.start_block, args.end_block + 1):
                    logger.info("Backfilling block %s", block_number)
                    start = time.perf_counter()
                    extracted = extract_block_records(
                        block_number=block_number,
                        session=session,
                        rpc_url=rpc_url,
                        max_workers=max_workers,
                        logger=logger,
                    )
                    backfill_one_block(engine, block_number, extracted, logger)
                    logger.info(
                        "Block %s backfill complete in %.2fs",
                        block_number, time.perf_counter() - start,
                    )

        logger.info("Historical backfill finished; incremental checkpoint unchanged")
    except Exception:
        logger.exception("Historical backfill failed")
        raise
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()

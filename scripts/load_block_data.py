from ethereum_pipeline.rpc import rpc_call
from ethereum_pipeline.validation import validate_parent_hash
from ethereum_pipeline.database import get_engine
from ethereum_pipeline.logging_config import setup_logging

from ethereum_pipeline.receipt_extractor import fetch_receipts_concurrently
from ethereum_pipeline.config import get_rpc_max_workers
from ethereum_pipeline.pipeline_lock import pipeline_lock

from ethereum_pipeline.queries import (
    INSERT_BLOCK,
    INSERT_TRANSACTIONS,
    INSERT_RECEIPTS,
)

import argparse
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv
from sqlalchemy import text

logger = setup_logging()

PROJECT_ROOT = Path(__file__).resolve().parents[1]

ENV_FILE = PROJECT_ROOT / ".env"
load_dotenv(dotenv_path=ENV_FILE)

RPC_URL = os.getenv("ETHEREUM_RPC_URL")
if not RPC_URL or not RPC_URL.strip():
    raise RuntimeError(
        f"Missing ETHEREUM_RPC_URL. Checked {ENV_FILE} "
        f"(file exists: {ENV_FILE.is_file()}). "
        "Add ETHEREUM_RPC_URL=<your Ethereum RPC endpoint> to the .env file "
        "or set it as an environment variable."
    )
PIPELINE_NAME = "ethereum_mainnet"
RPC_MAX_WORKERS = get_rpc_max_workers()


# 1. Command-line options
parser = argparse.ArgumentParser(
    description="Ingest Ethereum block ranges into PostgreSQL"
)
parser.add_argument("--start-block", type=int, required=True,
                    help="First Ethereum block to ingest")
parser.add_argument("--end-block", type=int, required=True,
                    help="Last Ethereum block to ingest (inclusive)")
parser.add_argument("--fail-after-block", type=int, default=None,
                    help="Simulate a failure after committing this block")
args = parser.parse_args()

if args.start_block < 0:
    parser.error("--start-block must be non-negative")
if args.end_block < args.start_block:
    parser.error("--end-block must be >= --start-block")

MAX_BLOCKS = 10
if args.end_block - args.start_block + 1 > MAX_BLOCKS:
    parser.error(f"Block range cannot exceed {MAX_BLOCKS} blocks")

# 2. RPC client is imported from ethereum_pipeline.rpc

# 3. Chain-continuity validation (small, independently testable function)
# validate_parent_hash is imported from ethereum_pipeline.validation

# 4. PostgreSQL connection is imported from ethereum_pipeline.database

engine = get_engine()

# 5. Parameterized INSERT statements is imported from ethereum_pipeline.queries 

# 6. Extract, validate and atomically load one block
def ingest_block(block_number, session):
    extraction_start = time.perf_counter()
    block = rpc_call(
        session,
        RPC_URL,
        "eth_getBlockByNumber",
        [hex(block_number), True],
    )

    if not isinstance(block, dict):
        raise RuntimeError(f"Block {block_number} not found")
    if int(block["number"], 16) != block_number:
        raise RuntimeError("Unexpected block number")


    transactions = block["transactions"]

    logger.info(
        "Extracting %s receipts using %s concurrent workers",
        len(transactions),
        RPC_MAX_WORKERS,
    )

    receipts = fetch_receipts_concurrently(
        transactions=transactions,
        rpc_url=RPC_URL,
        max_workers=RPC_MAX_WORKERS,
    )

    for tx, receipt in zip(transactions, receipts):
        if not isinstance(receipt, dict):
            raise RuntimeError(f"Missing receipt: {tx['hash']}")

        if receipt["transactionHash"].lower() != tx["hash"].lower():
            raise RuntimeError("Transaction hash mismatch")

        if receipt["blockHash"].lower() != block["hash"].lower():
            raise RuntimeError("Receipt block hash mismatch")

        if int(receipt["blockNumber"], 16) != block_number:
            raise RuntimeError("Receipt block number mismatch")

    block_gas = int(block["gasUsed"], 16)
    total_gas = sum(int(r["gasUsed"], 16) for r in receipts)
    if len(receipts) != len(transactions):
        raise RuntimeError("Transaction/receipt count mismatch")
    if total_gas != block_gas:
        raise RuntimeError("Gas reconciliation failed")
    extraction_time = time.perf_counter() - extraction_start

    logger.info(
        "Source reconciliation passed: block=%s, transactions=%s, gas_used=%s",
        block_number,
        len(transactions),
        block_gas,
    )

    block_record = {
        "block_hash": block["hash"],
        "block_number": block_number,
        "parent_hash": block["parentHash"],
        "block_timestamp": datetime.fromtimestamp(
            int(block["timestamp"], 16), tz=timezone.utc
        ),
        "gas_limit": int(block["gasLimit"], 16),
        "gas_used": block_gas,
        "base_fee_per_gas": (
            int(block["baseFeePerGas"], 16)
            if block.get("baseFeePerGas") is not None else None
        ),
    }

    transaction_records = [
        {
            "transaction_hash": tx["hash"],
            "block_hash": block["hash"],
            "block_number": block_number,
            "transaction_index": int(tx["transactionIndex"], 16),
            "from_address": tx["from"],
            "to_address": tx["to"],
            "value_wei": int(tx["value"], 16),
            "gas_limit": int(tx["gas"], 16),
            "gas_price_wei": (
                int(tx["gasPrice"], 16)
                if tx.get("gasPrice") is not None else None
            ),
            "nonce": int(tx["nonce"], 16),
            "transaction_type": int(tx.get("type", "0x0"), 16),
        }
        for tx in transactions
    ]

    receipt_records = [
        {
            "transaction_hash": r["transactionHash"],
            "block_hash": r["blockHash"],
            "block_number": int(r["blockNumber"], 16),
            "status": int(r["status"], 16) if r.get("status") is not None else None,
            "gas_used": int(r["gasUsed"], 16),
            "effective_gas_price_wei": int(r["effectiveGasPrice"], 16),
            "contract_address": r["contractAddress"],
        }
        for r in receipts
    ]

    db_start = time.perf_counter()
    with engine.begin() as conn:
        # Require a predecessor for any running checkpointed stream.
        # Only the FIRST block of an entirely new stream may bootstrap
        # without a locally stored predecessor.
        checkpoint = conn.execute(
            text("""
                SELECT last_processed_block
                FROM control.pipeline_checkpoints
                WHERE pipeline_name = :pipeline_name
                FOR UPDATE
            """),
            {"pipeline_name": PIPELINE_NAME},
        ).scalar_one_or_none()

        if checkpoint is None:
            if block_number != args.start_block:
                raise RuntimeError("Cannot initialize checkpoint mid-range")
        elif block_number != checkpoint + 1:
            raise RuntimeError(
                f"Checkpoint gap or replay: last={checkpoint}, requested={block_number}"
            )

        if block_number > 0:
            previous_hash = conn.execute(
                text("""
                    SELECT block_hash FROM raw.blocks
                    WHERE block_number = :previous_number
                """),
                {"previous_number": block_number - 1},
            ).scalar_one_or_none()
            if previous_hash is None:
                if checkpoint is not None or block_number != args.start_block:
                    raise RuntimeError(f"Missing previous block {block_number - 1}")
                logger.warning(
                    "Bootstrap boundary: predecessor for block %s "
                    "is not stored locally",
                    block_number,
                )
            else:
                validate_parent_hash(
                    block_number, block["parentHash"], previous_hash
                )

        existing_hashes = conn.execute(
            text("""
                SELECT block_hash FROM raw.blocks
                WHERE block_number = :block_number
            """),
            {"block_number": block_number},
        ).scalars().all()
        if any(h.lower() != block["hash"].lower() for h in existing_hashes):
            raise RuntimeError(f"Conflicting block hash at height {block_number}")

        block_result = conn.execute(INSERT_BLOCK, block_record)
        tx_result = (
            conn.execute(INSERT_TRANSACTIONS, transaction_records)
            if transaction_records else None
        )

        receipt_result = (
            conn.execute(INSERT_RECEIPTS, receipt_records)
            if receipt_records else None
        )

        stored = conn.execute(
            text("""
                SELECT
                    (SELECT COUNT(*) FROM raw.transactions
                     WHERE block_hash = :block_hash) AS tx_count,
                    (SELECT COUNT(*) FROM raw.receipts
                     WHERE block_hash = :block_hash) AS receipt_count,
                    (SELECT COALESCE(SUM(gas_used), 0) FROM raw.receipts
                     WHERE block_hash = :block_hash) AS receipt_gas
            """),
            {"block_hash": block["hash"]},
        ).one()
        if stored.tx_count != len(transactions):
            raise RuntimeError("Stored transaction count mismatch")
        if stored.receipt_count != len(receipts):
            raise RuntimeError("Stored receipt count mismatch")
        if stored.receipt_gas != block_gas:
            raise RuntimeError("Stored gas reconciliation failed")

        if checkpoint is None:
            conn.execute(
                text("""
                    INSERT INTO control.pipeline_checkpoints (
                        pipeline_name, last_processed_block
                    ) VALUES (:pipeline_name, :block_number)
                """),
                {"pipeline_name": PIPELINE_NAME, "block_number": block_number},
            )
        else:
            conn.execute(
                text("""
                    UPDATE control.pipeline_checkpoints
                    SET last_processed_block = :block_number,
                        updated_at = NOW()
                    WHERE pipeline_name = :pipeline_name
                """),
                {"pipeline_name": PIPELINE_NAME, "block_number": block_number},
            )

        rows_blocks = block_result.rowcount
        rows_transactions = tx_result.rowcount if tx_result is not None else 0
        rows_receipts = receipt_result.rowcount if receipt_result is not None else 0

    db_time = time.perf_counter() - db_start

    logger.info(
        "Block %s committed: blocks=%s, transactions=%s, receipts=%s",
        block_number,
        rows_blocks,
        rows_transactions,
        rows_receipts,
    )

    logger.info(
        "Database reconciliation passed: block=%s, "
        "stored_transactions=%s, stored_receipts=%s, "
        "stored_gas=%s, expected_gas=%s",
        block_number,
        stored.tx_count,
        stored.receipt_count,
        stored.receipt_gas,
        block_gas,
    )

    logger.info(
        "Block %s performance: extraction=%.2fs, database=%.2fs",
        block_number,
        extraction_time,
        db_time,
    )


# 7. Main block-processing loop: finalized boundary and automatic resume
try:
    with pipeline_lock(engine):
        with engine.connect() as conn:
            checkpoint = conn.execute(
                text("""
                    SELECT last_processed_block
                    FROM control.pipeline_checkpoints
                    WHERE pipeline_name = :pipeline_name
                """),
                {"pipeline_name": PIPELINE_NAME},
            ).scalar_one_or_none()

        if checkpoint is None:
            resume_block = args.start_block
            logger.info("No checkpoint found. Starting from requested block.")
        else:
            resume_block = max(args.start_block, checkpoint + 1)

            logger.info("Last checkpoint: %s", checkpoint)

            logger.info("Resuming from block: %s", resume_block)

        if resume_block > args.end_block:
            logger.info("No new blocks to process.")
        else:
            # Avoid accidentally jumping past the checkpoint and leaving a gap.
            if checkpoint is not None and resume_block != checkpoint + 1:
                raise RuntimeError(
                    f"Requested range skips blocks after checkpoint {checkpoint}. "
                    f"Next block must be {checkpoint + 1}."
                )

            with requests.Session() as session:
                finalized_block = rpc_call(
                    session,
                    RPC_URL,
                    "eth_getBlockByNumber",
                    ["finalized", False],
                )            
            
                if not isinstance(finalized_block, dict):
                    raise RuntimeError("Unable to retrieve finalized block")
                finalized_height = int(finalized_block["number"], 16)
                logger.info("Finalized Ethereum height: %s", finalized_height)
                if args.end_block > finalized_height:
                    raise RuntimeError(
                        f"Requested end block {args.end_block} "
                        f"exceeds finalized height {finalized_height}"
                    )

                for block_number in range(resume_block, args.end_block + 1):
                    logger.info("Processing block %s", block_number)
                    ingest_block(block_number, session)
                    if args.fail_after_block == block_number:
                        raise RuntimeError(
                            f"Simulated failure after block {block_number}"
                        )

except Exception:
    logger.exception("Ethereum ingestion pipeline failed")
    raise

finally:
    engine.dispose()

logger.info("Pipeline execution finished.")
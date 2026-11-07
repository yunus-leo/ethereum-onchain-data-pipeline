import argparse
import os
import random
import time
from datetime import datetime, timezone

import requests
from dotenv import load_dotenv
from requests.exceptions import ConnectionError, Timeout
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


load_dotenv()

RPC_URL = os.environ["ETHEREUM_RPC_URL"]
PIPELINE_NAME = "ethereum_mainnet"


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


# 2. RPC client: bounded retries for temporary network/HTTP failures
def rpc_call(session, method, params):
    max_attempts = 3
    payload = {
        "jsonrpc": "2.0",
        "method": method,
        "params": params,
        "id": 1,
    }

    for attempt in range(1, max_attempts + 1):
        try:
            response = session.post(RPC_URL, json=payload, timeout=30)
            response.raise_for_status()
            data = response.json()

            if "error" in data:
                raise RuntimeError(f"RPC error: {data['error']}")
            if "result" not in data:
                raise RuntimeError("RPC response missing result")
            return data["result"]

        except (ConnectionError, Timeout) as error:
            retryable_error = error
        except requests.HTTPError as error:
            status = error.response.status_code
            if status != 429 and not (500 <= status < 600):
                raise
            retryable_error = error

        if attempt == max_attempts:
            raise RuntimeError(
                f"RPC request failed after {max_attempts} attempts: {method}"
            ) from retryable_error

        delay = 2 ** (attempt - 1) + random.uniform(0, 0.5)
        print(f"RPC attempt {attempt} failed. Retrying in {delay:.2f}s...")
        time.sleep(delay)


# 3. Chain-continuity validation (small, independently testable function)
def validate_parent_hash(block_number, parent_hash, previous_hash):
    """Require the block's parent hash to match its stored predecessor."""
    if previous_hash is None:
        raise RuntimeError(f"Missing previous block {block_number - 1}")
    if parent_hash.lower() != previous_hash.lower():
        raise RuntimeError(f"Chain continuity failed at block {block_number}")
    return True


# 4. PostgreSQL connection
db_url = URL.create(
    drivername="postgresql+psycopg",
    username=os.environ["DB_USER"],
    password=os.environ["DB_PASSWORD"],
    host=os.environ["DB_HOST"],
    port=int(os.environ["DB_PORT"]),
    database=os.environ["DB_NAME"],
)
engine = create_engine(
    db_url, pool_pre_ping=True, connect_args={"connect_timeout": 10}
)


# 5. Parameterized INSERT statements
insert_block = text("""
    INSERT INTO raw.blocks (
        block_hash, block_number, parent_hash,
        block_timestamp, gas_limit, gas_used, base_fee_per_gas
    ) VALUES (
        :block_hash, :block_number, :parent_hash,
        :block_timestamp, :gas_limit, :gas_used, :base_fee_per_gas
    )
    ON CONFLICT (block_hash) DO NOTHING
""")

insert_transactions = text("""
    INSERT INTO raw.transactions (
        transaction_hash, block_hash, block_number,
        transaction_index, from_address, to_address,
        value_wei, gas_limit, gas_price_wei,
        nonce, transaction_type
    ) VALUES (
        :transaction_hash, :block_hash, :block_number,
        :transaction_index, :from_address, :to_address,
        :value_wei, :gas_limit, :gas_price_wei,
        :nonce, :transaction_type
    )
    ON CONFLICT (transaction_hash) DO NOTHING
""")

insert_receipts = text("""
    INSERT INTO raw.receipts (
        transaction_hash, block_hash, block_number,
        status, gas_used, effective_gas_price_wei, contract_address
    ) VALUES (
        :transaction_hash, :block_hash, :block_number,
        :status, :gas_used, :effective_gas_price_wei, :contract_address
    )
    ON CONFLICT (transaction_hash) DO NOTHING
""")


# 6. Extract, validate and atomically load one block
def ingest_block(block_number, session):
    extraction_start = time.perf_counter()
    block = rpc_call(session, "eth_getBlockByNumber", [hex(block_number), True])

    if not isinstance(block, dict):
        raise RuntimeError(f"Block {block_number} not found")
    if int(block["number"], 16) != block_number:
        raise RuntimeError("Unexpected block number")

    transactions = block["transactions"]
    receipts = []
    print(f"Extracting {len(transactions)} receipts...")

    for index, tx in enumerate(transactions, start=1):
        receipt = rpc_call(session, "eth_getTransactionReceipt", [tx["hash"]])
        if not isinstance(receipt, dict):
            raise RuntimeError(f"Missing receipt: {tx['hash']}")
        if receipt["transactionHash"].lower() != tx["hash"].lower():
            raise RuntimeError("Transaction hash mismatch")
        if receipt["blockHash"].lower() != block["hash"].lower():
            raise RuntimeError("Receipt block hash mismatch")
        if int(receipt["blockNumber"], 16) != block_number:
            raise RuntimeError("Receipt block number mismatch")
        receipts.append(receipt)
        if index % 50 == 0:
            print(f"Extracted {index}/{len(transactions)}")

    block_gas = int(block["gasUsed"], 16)
    total_gas = sum(int(r["gasUsed"], 16) for r in receipts)
    if len(receipts) != len(transactions):
        raise RuntimeError("Transaction/receipt count mismatch")
    if total_gas != block_gas:
        raise RuntimeError("Gas reconciliation failed")
    extraction_time = time.perf_counter() - extraction_start
    print("Source reconciliation: PASSED")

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
                print("Bootstrap boundary: predecessor is not stored locally")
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

        block_result = conn.execute(insert_block, block_record)
        tx_result = (
            conn.execute(insert_transactions, transaction_records)
            if transaction_records else None
        )
        receipt_result = (
            conn.execute(insert_receipts, receipt_records)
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
    print("\n--- INGESTION REPORT ---")
    print("Block Number:", block_number)
    print("Blocks Inserted:", rows_blocks)
    print("Transactions Inserted:", rows_transactions)
    print("Receipts Inserted:", rows_receipts)
    print("\n--- DATABASE RECONCILIATION ---")
    print("Stored Transactions:", stored.tx_count)
    print("Stored Receipts:", stored.receipt_count)
    print("Stored Receipt Gas:", stored.receipt_gas)
    print("Expected Block Gas:", block_gas)
    print("Reconciliation: PASSED")
    print("\n--- PERFORMANCE REPORT ---")
    print(f"Extraction: {extraction_time:.2f} seconds")
    print(f"Database Operation: {db_time:.2f} seconds")


# 7. Main block-processing loop: finalized boundary and automatic resume
try:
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
        print("No checkpoint found. Starting from requested block.")
    else:
        resume_block = max(args.start_block, checkpoint + 1)
        print(f"Last checkpoint: {checkpoint}")
        print(f"Resuming from block: {resume_block}")

    if resume_block > args.end_block:
        print("No new blocks to process.")
    else:
        # Avoid accidentally jumping past the checkpoint and leaving a gap.
        if checkpoint is not None and resume_block != checkpoint + 1:
            raise RuntimeError(
                f"Requested range skips blocks after checkpoint {checkpoint}. "
                f"Next block must be {checkpoint + 1}."
            )

        with requests.Session() as session:
            finalized_block = rpc_call(
                session, "eth_getBlockByNumber", ["finalized", False]
            )
            if not isinstance(finalized_block, dict):
                raise RuntimeError("Unable to retrieve finalized block")
            finalized_height = int(finalized_block["number"], 16)
            print(f"Finalized Ethereum height: {finalized_height}")
            if args.end_block > finalized_height:
                raise RuntimeError(
                    f"Requested end block {args.end_block} "
                    f"exceeds finalized height {finalized_height}"
                )

            for block_number in range(resume_block, args.end_block + 1):
                print(f"\nProcessing block {block_number}")
                ingest_block(block_number, session)
                if args.fail_after_block == block_number:
                    raise RuntimeError(
                        f"Simulated failure after block {block_number}"
                    )
finally:
    engine.dispose()

print("\nPipeline execution finished.")
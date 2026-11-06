
import os
import time
from datetime import datetime, timezone

import requests
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


load_dotenv()

BLOCK_NUMBER = 26349035
RPC_URL = os.environ["ETHEREUM_RPC_URL"]


# 1. RPC client
def rpc_call(session, method, params):
    payload = {
        "jsonrpc": "2.0",
        "method": method,
        "params": params,
        "id": 1,
    }

    response = session.post(
        RPC_URL,
        json=payload,
        timeout=30,
    )
    response.raise_for_status()

    data = response.json()

    if "error" in data:
        raise RuntimeError(f"RPC error: {data['error']}")

    if "result" not in data:
        raise RuntimeError("RPC response missing result")

    return data["result"]


# 2. Extract and validate Ethereum data
start = time.perf_counter()

with requests.Session() as session:
    block = rpc_call(
        session,
        "eth_getBlockByNumber",
        [hex(BLOCK_NUMBER), True],
    )

    if not isinstance(block, dict):
        raise RuntimeError("Block not found")

    if int(block["number"], 16) != BLOCK_NUMBER:
        raise RuntimeError("Unexpected block number")

    transactions = block["transactions"]
    receipts = []

    print(f"Extracting {len(transactions)} receipts...")

    for index, tx in enumerate(transactions, start=1):
        receipt = rpc_call(
            session,
            "eth_getTransactionReceipt",
            [tx["hash"]],
        )

        if not isinstance(receipt, dict):
            raise RuntimeError(f"Missing receipt: {tx['hash']}")

        if receipt["transactionHash"].lower() != tx["hash"].lower():
            raise RuntimeError("Transaction hash mismatch")

        if receipt["blockHash"].lower() != block["hash"].lower():
            raise RuntimeError("Receipt block hash mismatch")

        if int(receipt["blockNumber"], 16) != BLOCK_NUMBER:
            raise RuntimeError("Receipt block number mismatch")

        receipts.append(receipt)

        if index % 50 == 0:
            print(f"Extracted {index}/{len(transactions)}")

# Validate the complete extracted dataset
total_gas = sum(int(r["gasUsed"], 16) for r in receipts)
block_gas = int(block["gasUsed"], 16)

if len(receipts) != len(transactions):
    raise RuntimeError("Transaction/receipt count mismatch")

if total_gas != block_gas:
    raise RuntimeError("Gas reconciliation failed")

extraction_time = time.perf_counter() - start

print("Source reconciliation: PASSED")


# 3. Prepare block record
block_record = {
    "block_hash": block["hash"],
    "block_number": BLOCK_NUMBER,
    "parent_hash": block["parentHash"],
    "block_timestamp": datetime.fromtimestamp(
        int(block["timestamp"], 16),
        tz=timezone.utc,
    ),
    "gas_limit": int(block["gasLimit"], 16),
    "gas_used": block_gas,
    "base_fee_per_gas": (
        int(block["baseFeePerGas"], 16)
        if block.get("baseFeePerGas") is not None
        else None
    ),
}


# 4. Prepare transaction records
transaction_records = []

for tx in transactions:
    transaction_records.append({
        "transaction_hash": tx["hash"],
        "block_hash": block["hash"],
        "block_number": BLOCK_NUMBER,
        "transaction_index": int(tx["transactionIndex"], 16),
        "from_address": tx["from"],
        "to_address": tx["to"],
        "value_wei": int(tx["value"], 16),
        "gas_limit": int(tx["gas"], 16),
        "gas_price_wei": (
            int(tx["gasPrice"], 16)
            if tx.get("gasPrice") is not None
            else None
        ),
        "nonce": int(tx["nonce"], 16),
        "transaction_type": int(tx.get("type", "0x0"), 16),
    })


# 5. Prepare receipt records
receipt_records = []

for receipt in receipts:
    receipt_records.append({
        "transaction_hash": receipt["transactionHash"],
        "block_hash": receipt["blockHash"],
        "block_number": int(receipt["blockNumber"], 16),
        "status": (
            int(receipt["status"], 16)
            if receipt.get("status") is not None
            else None
        ),
        "gas_used": int(receipt["gasUsed"], 16),
        "effective_gas_price_wei": int(
            receipt["effectiveGasPrice"], 16
        ),
        "contract_address": receipt["contractAddress"],
    })


# 6. Connect to PostgreSQL
db_url = URL.create(
    drivername="postgresql+psycopg",
    username=os.environ["DB_USER"],
    password=os.environ["DB_PASSWORD"],
    host=os.environ["DB_HOST"],
    port=int(os.environ["DB_PORT"]),
    database=os.environ["DB_NAME"],
)

engine = create_engine(
    db_url,
    pool_pre_ping=True,
    connect_args={"connect_timeout": 10},
)


# 7. SQL insert statements
insert_block = text("""
    INSERT INTO raw.blocks (
        block_hash, block_number, parent_hash,
        block_timestamp, gas_limit, gas_used, base_fee_per_gas
    )
    VALUES (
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
    )
    VALUES (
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
        status, gas_used, effective_gas_price_wei,
        contract_address
    )
    VALUES (
        :transaction_hash, :block_hash, :block_number,
        :status, :gas_used, :effective_gas_price_wei,
        :contract_address
    )
    ON CONFLICT (transaction_hash) DO NOTHING
""")


# 8. Atomic database loading and reconciliation
db_start = time.perf_counter()

try:
    with engine.begin() as conn:

        # Reject a different block at the same height for now.
        existing_hashes = conn.execute(
            text("""
                SELECT block_hash
                FROM raw.blocks
                WHERE block_number = :block_number
            """),
            {"block_number": BLOCK_NUMBER},
        ).scalars().all()

        if any(h.lower() != block["hash"].lower()
               for h in existing_hashes):
            raise RuntimeError(
                "Conflicting block hash at the same height"
            )

        block_result = conn.execute(insert_block, block_record)

        tx_result = conn.execute(
            insert_transactions,
            transaction_records,
        ) if transaction_records else None

        receipt_result = conn.execute(
            insert_receipts,
            receipt_records,
        ) if receipt_records else None

        # Check persisted records before committing.
        stored = conn.execute(
            text("""
                SELECT
                    (SELECT COUNT(*)
                     FROM raw.transactions
                     WHERE block_hash = :block_hash) AS tx_count,

                    (SELECT COUNT(*)
                     FROM raw.receipts
                     WHERE block_hash = :block_hash) AS receipt_count,

                    (SELECT COALESCE(SUM(gas_used), 0)
                     FROM raw.receipts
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

        rows_blocks = block_result.rowcount
        rows_transactions = tx_result.rowcount if tx_result else 0
        rows_receipts = receipt_result.rowcount if receipt_result else 0

    # The transaction commits when engine.begin() exits successfully.
    db_time = time.perf_counter() - db_start

finally:
    engine.dispose()


# 9. Final report
print("\n--- INGESTION REPORT ---")
print("Block Number:", BLOCK_NUMBER)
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

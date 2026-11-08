"""Ethereum RPC extraction, source validation and raw-record conversion.

No database writes or checkpoint mutations occur in this module.
"""

import time
from datetime import datetime, timezone

from ethereum_pipeline.rpc import rpc_call
from ethereum_pipeline.receipt_extractor import fetch_receipts_concurrently


def extract_block_records(block_number, session, rpc_url, max_workers, logger):
    """Return validated, PostgreSQL-ready records for one Ethereum block."""
    extraction_start = time.perf_counter()
    block = rpc_call(
        session,
        rpc_url,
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
        max_workers,
    )

    receipts = fetch_receipts_concurrently(
        transactions=transactions,
        rpc_url=rpc_url,
        max_workers=max_workers,
    )

    if len(receipts) != len(transactions):
        raise RuntimeError("Transaction/receipt count mismatch")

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

    return {
        "block": block,
        "block_record": block_record,
        "transaction_records": transaction_records,
        "receipt_records": receipt_records,
        "block_gas": block_gas,
        "extraction_time": extraction_time,
    }


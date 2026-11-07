import argparse
import logging
import os
import time
from pathlib import Path

import requests
from dotenv import load_dotenv

from ethereum_pipeline.logging_config import setup_logging
from ethereum_pipeline.receipt_extractor import (
    fetch_receipts_concurrently,
)
from ethereum_pipeline.rpc import rpc_call


PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")

logger = setup_logging(logging.INFO)


def fetch_receipts_sequentially(transactions, rpc_url):
    """Fetch receipts one at a time using one HTTP session."""

    receipts = []

    with requests.Session() as session:
        for tx in transactions:
            receipt = rpc_call(
                session,
                rpc_url,
                "eth_getTransactionReceipt",
                [tx["hash"]],
            )
            receipts.append(receipt)

    return receipts


def validate_receipts(block, receipts):
    """Verify receipt count, hashes, block identity, and gas."""

    transactions = block["transactions"]
    block_number = int(block["number"], 16)

    if len(receipts) != len(transactions):
        raise RuntimeError("Receipt count mismatch")

    total_gas = 0

    for tx, receipt in zip(transactions, receipts):
        if not isinstance(receipt, dict):
            raise RuntimeError("Invalid receipt response")

        if receipt["transactionHash"].lower() != tx["hash"].lower():
            raise RuntimeError("Transaction hash mismatch")

        if receipt["blockHash"].lower() != block["hash"].lower():
            raise RuntimeError("Block hash mismatch")

        if int(receipt["blockNumber"], 16) != block_number:
            raise RuntimeError("Block number mismatch")

        total_gas += int(receipt["gasUsed"], 16)

    expected_gas = int(block["gasUsed"], 16)

    if total_gas != expected_gas:
        raise RuntimeError(
            f"Gas mismatch: {total_gas} != {expected_gas}"
        )

    return total_gas


def run_benchmark(block, rpc_url, workers):
    """Run one extraction configuration and measure its performance."""

    transactions = block["transactions"]

    logger.info(
        "Starting benchmark: workers=%s, receipts=%s",
        workers,
        len(transactions),
    )

    start = time.perf_counter()

    if workers == 1:
        receipts = fetch_receipts_sequentially(
            transactions,
            rpc_url,
        )
    else:
        receipts = fetch_receipts_concurrently(
            transactions,
            rpc_url,
            max_workers=workers,
        )

    elapsed = time.perf_counter() - start

    total_gas = validate_receipts(block, receipts)

    throughput = (
        len(receipts) / elapsed if elapsed > 0 else 0
    )

    logger.info(
        "Benchmark complete: workers=%s, time=%.2fs, "
        "throughput=%.2f receipts/s",
        workers,
        elapsed,
        throughput,
    )

    return {
        "workers": workers,
        "seconds": elapsed,
        "throughput": throughput,
        "receipt_count": len(receipts),
        "total_gas": total_gas,
        "transaction_hashes": [
            r["transactionHash"].lower() for r in receipts
        ],
    }


def main():
    parser = argparse.ArgumentParser(
        description="Benchmark Ethereum receipt extraction"
    )

    parser.add_argument(
        "--block",
        type=int,
        default=26349042,
        help="Finalized Ethereum block number",
    )

    args = parser.parse_args()

    if args.block < 0:
        parser.error("--block must be non-negative")

    rpc_url = os.environ["ETHEREUM_RPC_URL"]

    with requests.Session() as session:
        block = rpc_call(
            session,
            rpc_url,
            "eth_getBlockByNumber",
            [hex(args.block), True],
        )

    if not isinstance(block, dict):
        raise RuntimeError("Block not found")

    if int(block["number"], 16) != args.block:
        raise RuntimeError("Unexpected block number")

    logger.info(
        "Benchmark block=%s, transactions=%s",
        args.block,
        len(block["transactions"]),
    )

    results = []

    for workers in [1, 2, 4]:
        result = run_benchmark(
            block,
            rpc_url,
            workers,
        )
        results.append(result)

    baseline = results[0]

    for result in results[1:]:
        if (
            result["transaction_hashes"]
            != baseline["transaction_hashes"]
        ):
            raise RuntimeError(
                "Receipt results differ between configurations"
            )

        if result["total_gas"] != baseline["total_gas"]:
            raise RuntimeError(
                "Gas totals differ between configurations"
            )

    print("\n" + "=" * 64)
    print("ETHEREUM RPC PERFORMANCE BENCHMARK")
    print("=" * 64)

    print(f"Block: {args.block}")
    print(f"Transactions: {len(block['transactions'])}")
    print(f"Gas used: {baseline['total_gas']:,}")
    print("\nAll reconciliation checks: PASSED")

    print(
        f"\n{'Workers':<10} {'Time (s)':<12} "
        f"{'Receipts/s':<14} {'Speedup':<10}"
    )

    for result in results:
        speedup = (
            baseline["seconds"] / result["seconds"]
            if result["seconds"] > 0 else 0
        )

        print(
            f"{result['workers']:<10} "
            f"{result['seconds']:<12.2f} "
            f"{result['throughput']:<14.2f} "
            f"{speedup:<10.2f}x"
        )

    print("=" * 64)


if __name__ == "__main__":
    main()

from concurrent.futures import ThreadPoolExecutor
from threading import local

import requests

from ethereum_pipeline.rpc import rpc_call

_thread_state = local()

def _get_session():
    """Create one reusable HTTP session per worker thread."""

    if not hasattr(_thread_state, "session"):
        _thread_state.session = requests.Session()

    return _thread_state.session


def fetch_receipt(tx_hash, rpc_url):
    """Fetch one transaction receipt using the existing RPC client."""

    session = _get_session()

    receipt = rpc_call(
        session,
        rpc_url,
        "eth_getTransactionReceipt",
        [tx_hash],
    )

    if not isinstance(receipt, dict):
        raise RuntimeError(
            f"Missing transaction receipt: {tx_hash}"
        )

    if receipt.get("transactionHash", "").lower() != tx_hash.lower():
        raise RuntimeError(
            f"Receipt transaction hash mismatch: {tx_hash}"
        )

    return receipt


def fetch_receipts_concurrently(
    transactions,
    rpc_url,
    max_workers=4,
):
    """Retrieve receipts concurrently while preserving transaction order."""

    if max_workers < 1:
        raise ValueError("max_workers must be at least 1")

    tx_hashes = [tx["hash"] for tx in transactions]

    if not tx_hashes:
        return []

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        receipts = list(
            executor.map(
                lambda tx_hash: fetch_receipt(tx_hash, rpc_url),
                tx_hashes,
            )
        )

    return receipts

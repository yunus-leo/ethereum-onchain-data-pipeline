import os
from datetime import datetime, timezone

import requests


RPC_URL = os.environ.get("ETHEREUM_RPC_URL")

if not RPC_URL:
    raise RuntimeError("ETHEREUM_RPC_URL is not configured")


payload = {
    "jsonrpc": "2.0",
    "method": "eth_getBlockByNumber",
    # "params": ["finalized", True],
    "params": [hex(26349035), True],
    "id": 1,
}


response = requests.post(
    RPC_URL,
    json=payload,
    timeout=30,
)

response.raise_for_status()

data = response.json()

if "error" in data:
    raise RuntimeError(f"RPC error: {data['error']}")

block = data.get("result")

if not isinstance(block, dict):
    raise RuntimeError("RPC returned no valid block")


block_number = int(block["number"], 16)
timestamp = int(block["timestamp"], 16)

print("Block Number:", block_number)
print("Block Hash:", block["hash"])
print("Parent Hash:", block["parentHash"])

print(
    "Timestamp:",
    datetime.fromtimestamp(
        timestamp,
        tz=timezone.utc,
    ),
)

print("Transaction Count:", len(block["transactions"]))
print("Gas Used:", int(block["gasUsed"], 16))

# Inspect

transactions = block["transactions"]

if transactions:
    tx = transactions[0]

    print("\n--- FIRST TRANSACTION ---")
    print("Transaction Hash:", tx["hash"])
    print("From:", tx["from"])
    print("To:", tx["to"])
    print("Value (Wei):", int(tx["value"], 16))
    print("Gas Limit:", int(tx["gas"], 16))
    print("Transaction Type:", int(tx["type"], 16))
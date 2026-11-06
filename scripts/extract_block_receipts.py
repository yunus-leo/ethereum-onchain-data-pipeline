import os
import requests

RPC_URL = os.environ.get("ETHEREUM_RPC_URL")
BLOCK_NUMBER = 26349035

if not RPC_URL:
    raise RuntimeError("ETHEREUM_RPC_URL is not configured")


def rpc_call(method, params):
    payload = {
        "jsonrpc": "2.0",
        "method": method,
        "params": params,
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
        raise RuntimeError(data["error"])

    return data["result"]


# 1. Retrieve the block
block = rpc_call(
    "eth_getBlockByNumber",
    [hex(BLOCK_NUMBER), True],
)

if not isinstance(block, dict):
    raise RuntimeError("Block not found")

transactions = block["transactions"]
receipts = []


# 2. Retrieve every transaction receipt
for index, transaction in enumerate(transactions, start=1):
    receipt = rpc_call(
        "eth_getTransactionReceipt",
        [transaction["hash"]],
    )

    if not isinstance(receipt, dict):
        raise RuntimeError(
            f"Missing receipt for {transaction['hash']}"
        )

    if receipt["transactionHash"].lower() != transaction["hash"].lower():
        raise RuntimeError("Transaction hash mismatch")

    if receipt["blockHash"].lower() != block["hash"].lower():
        raise RuntimeError("Block hash mismatch")

    if int(receipt["blockNumber"], 16) != BLOCK_NUMBER:
        raise RuntimeError("Block number mismatch")

    receipts.append(receipt)

    if index % 50 == 0:
        print(f"Extracted {index}/{len(transactions)} receipts")


# 3. Reconcile the extracted data
total_receipt_gas = sum(
    int(receipt["gasUsed"], 16)
    for receipt in receipts
)

block_gas_used = int(block["gasUsed"], 16)

print("\n--- RECONCILIATION REPORT ---")
print("Block Number:", BLOCK_NUMBER)
print("Expected Transactions:", len(transactions))
print("Extracted Receipts:", len(receipts))
print("Block Gas Used:", block_gas_used)
print("Total Receipt Gas Used:", total_receipt_gas)

assert len(receipts) == len(transactions)
assert total_receipt_gas == block_gas_used

print("Reconciliation: PASSED")
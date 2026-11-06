import os
import requests

RPC_URL = os.environ.get("ETHEREUM_RPC_URL")

if not RPC_URL:
    raise RuntimeError("ETHEREUM_RPC_URL is not configured")


transaction_hash = (
    "0xae9123555819fb7994fe72819a5e0b2995f7048df71296dfd8ec7d9fcf2295e1"
)

payload = {
    "jsonrpc": "2.0",
    "method": "eth_getTransactionReceipt",
    "params": [transaction_hash],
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

receipt = data.get("result")

if not isinstance(receipt, dict):
    raise RuntimeError("Transaction receipt not found")


assert receipt["transactionHash"].lower() == transaction_hash.lower()
assert int(receipt["blockNumber"], 16) == 26349035

print("Transaction Hash:", receipt["transactionHash"])
print("Block Number:", int(receipt["blockNumber"], 16))
print("Execution Status:", int(receipt["status"], 16))
print("Gas Used:", int(receipt["gasUsed"], 16))
print("Effective Gas Price (Wei):", int(receipt["effectiveGasPrice"], 16))
print("Contract Address:", receipt["contractAddress"])

# Calculating the transaction execution fee
gas_used = int(receipt["gasUsed"], 16)
effective_gas_price = int(receipt["effectiveGasPrice"], 16)

fee_wei = gas_used * effective_gas_price
fee_eth = fee_wei / 10**18

print("Execution Fee (Wei):", fee_wei)
print("Execution Fee (ETH):", f"{fee_eth:.12f}")

# Validate transaction-to-block consistency
expected_block_hash = (
    "0x634545a5d3251fa0ca02daf73de929f0cb5321e542f46e98029fef9d5a533ad5"
)

if receipt["blockHash"].lower() != expected_block_hash.lower():
    raise ValueError("Receipt block hash does not match expected block")

print("Block Hash Validation: PASSED")
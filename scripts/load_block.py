# import os
# from datetime import datetime, timezone

# import requests
# from dotenv import load_dotenv
# from sqlalchemy import create_engine, text
# from sqlalchemy.engine import URL
# import time


# load_dotenv()

# BLOCK_NUMBER = 26349035

# RPC_URL = os.environ["ETHEREUM_RPC_URL"]

# # 1. Retrieve the block from Ethereum
# payload = {
#     "jsonrpc": "2.0",
#     "method": "eth_getBlockByNumber",
#     "params": [hex(BLOCK_NUMBER), False],
#     "id": 1,
# }

# response = requests.post(
#     RPC_URL,
#     json=payload,
#     timeout=30,
# )

# response.raise_for_status()
# data = response.json()

# if "error" in data:
#     raise RuntimeError(data["error"])

# block = data.get("result")

# if not isinstance(block, dict):
#     raise RuntimeError("Block not found")


# # 2. Prepare the PostgreSQL record
# record = {
#     "block_hash": block["hash"],
#     "block_number": int(block["number"], 16),
#     "parent_hash": block["parentHash"],
#     "block_timestamp": datetime.fromtimestamp(
#         int(block["timestamp"], 16),
#         tz=timezone.utc,
#     ),
#     "gas_limit": int(block["gasLimit"], 16),
#     "gas_used": int(block["gasUsed"], 16),
#     "base_fee_per_gas": (
#         int(block["baseFeePerGas"], 16)
#         if block.get("baseFeePerGas") is not None
#         else None
#     ),
# }


# # 3. Configure PostgreSQL connection
# db_url = URL.create(
#     drivername="postgresql+psycopg",
#     username=os.environ["DB_USER"],
#     password=os.environ["DB_PASSWORD"],
#     host=os.environ["DB_HOST"],
#     port=int(os.environ["DB_PORT"]),
#     database=os.environ["DB_NAME"],
# )

# engine = create_engine(db_url, pool_pre_ping=True)


# # 4. Insert the block
# insert_sql = text("""
#     INSERT INTO raw.blocks (
#         block_hash,
#         block_number,
#         parent_hash,
#         block_timestamp,
#         gas_limit,
#         gas_used,
#         base_fee_per_gas
#     )
#     VALUES (
#         :block_hash,
#         :block_number,
#         :parent_hash,
#         :block_timestamp,
#         :gas_limit,
#         :gas_used,
#         :base_fee_per_gas
#     )
#     ON CONFLICT (block_hash) DO NOTHING
# """)

# try:
#     with engine.begin() as conn:
#         result = conn.execute(insert_sql, record)

#     print("Block Number:", record["block_number"])
#     print("Block Hash:", record["block_hash"])
#     print("Rows Inserted:", result.rowcount)

# finally:
#     engine.dispose()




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

# Track total script execution time
total_start = time.perf_counter()


# 1. Retrieve the block from Ethereum
payload = {
    "jsonrpc": "2.0",
    "method": "eth_getBlockByNumber",
    "params": [hex(BLOCK_NUMBER), False],
    "id": 1,
}

rpc_start = time.perf_counter()

response = requests.post(
    RPC_URL,
    json=payload,
    timeout=30,
)

response.raise_for_status()

rpc_duration = time.perf_counter() - rpc_start

data = response.json()

if "error" in data:
    raise RuntimeError(data["error"])

block = data.get("result")

if not isinstance(block, dict):
    raise RuntimeError("Block not found")


# 2. Prepare the PostgreSQL record
record = {
    "block_hash": block["hash"],
    "block_number": int(block["number"], 16),
    "parent_hash": block["parentHash"],
    "block_timestamp": datetime.fromtimestamp(
        int(block["timestamp"], 16),
        tz=timezone.utc,
    ),
    "gas_limit": int(block["gasLimit"], 16),
    "gas_used": int(block["gasUsed"], 16),
    "base_fee_per_gas": (
        int(block["baseFeePerGas"], 16)
        if block.get("baseFeePerGas") is not None
        else None
    ),
}


# 3. Configure PostgreSQL connection
db_url = URL.create(
    drivername="postgresql+psycopg",
    username=os.environ["DB_USER"],
    password=os.environ["DB_PASSWORD"],
    host=os.environ["DB_HOST"],
    port=int(os.environ["DB_PORT"]),
    database=os.environ["DB_NAME"],
)

db_start = time.perf_counter()

engine = create_engine(
    db_url,
    pool_pre_ping=True,
    connect_args={"connect_timeout": 10},
)


# 4. Insert the block
insert_sql = text("""
    INSERT INTO raw.blocks (
        block_hash,
        block_number,
        parent_hash,
        block_timestamp,
        gas_limit,
        gas_used,
        base_fee_per_gas
    )
    VALUES (
        :block_hash,
        :block_number,
        :parent_hash,
        :block_timestamp,
        :gas_limit,
        :gas_used,
        :base_fee_per_gas
    )
    ON CONFLICT (block_hash) DO NOTHING
""")

try:
    with engine.begin() as conn:
        result = conn.execute(insert_sql, record)
        rows_inserted = result.rowcount

    db_duration = time.perf_counter() - db_start

finally:
    engine.dispose()


# 5. Display results and performance metrics
total_duration = time.perf_counter() - total_start

print("\n--- BLOCK INGESTION REPORT ---")
print("Block Number:", record["block_number"])
print("Block Hash:", record["block_hash"])
print("Rows Inserted:", rows_inserted)

print("\n--- PERFORMANCE REPORT ---")
print(f"RPC Request: {rpc_duration:.2f} seconds")
print(f"Database Operation: {db_duration:.2f} seconds")
print(f"Total Execution: {total_duration:.2f} seconds")

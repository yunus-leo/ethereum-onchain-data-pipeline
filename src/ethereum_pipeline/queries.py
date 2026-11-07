from sqlalchemy import text

INSERT_BLOCK = text("""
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


INSERT_TRANSACTIONS = text("""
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


INSERT_RECEIPTS = text("""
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

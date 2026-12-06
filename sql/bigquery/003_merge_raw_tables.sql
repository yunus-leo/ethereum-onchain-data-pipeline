-- 1. Merge blocks

MERGE `ethereum-onchain-pipeline.ethereum_analytics.raw_blocks` AS target

USING (
    SELECT *
    FROM `ethereum-onchain-pipeline.ethereum_analytics.stg_blocks`
) AS source

ON target.block_hash = source.block_hash

WHEN MATCHED THEN
    UPDATE SET
        block_number = source.block_number,
        parent_hash = source.parent_hash,
        block_timestamp = source.block_timestamp,
        gas_limit = source.gas_limit,
        gas_used = source.gas_used,
        base_fee_per_gas = source.base_fee_per_gas

WHEN NOT MATCHED THEN
    INSERT (
        block_hash,
        block_number,
        parent_hash,
        block_timestamp,
        gas_limit,
        gas_used,
        base_fee_per_gas
    )
    VALUES (
        source.block_hash,
        source.block_number,
        source.parent_hash,
        source.block_timestamp,
        source.gas_limit,
        source.gas_used,
        source.base_fee_per_gas
    );


-- 2. Merge transactions

MERGE `ethereum-onchain-pipeline.ethereum_analytics.raw_transactions` AS target

USING (
    SELECT *
    FROM `ethereum-onchain-pipeline.ethereum_analytics.stg_transactions`
) AS source

ON target.transaction_hash = source.transaction_hash

WHEN MATCHED THEN
    UPDATE SET
        block_hash = source.block_hash,
        block_number = source.block_number,
        transaction_index = source.transaction_index,
        from_address = source.from_address,
        to_address = source.to_address,
        value_wei = source.value_wei,
        gas_limit = source.gas_limit,
        gas_price_wei = source.gas_price_wei,
        nonce = source.nonce,
        transaction_type = source.transaction_type

WHEN NOT MATCHED THEN
    INSERT (
        transaction_hash,
        block_hash,
        block_number,
        transaction_index,
        from_address,
        to_address,
        value_wei,
        gas_limit,
        gas_price_wei,
        nonce,
        transaction_type
    )
    VALUES (
        source.transaction_hash,
        source.block_hash,
        source.block_number,
        source.transaction_index,
        source.from_address,
        source.to_address,
        source.value_wei,
        source.gas_limit,
        source.gas_price_wei,
        source.nonce,
        source.transaction_type
    );


-- 3. Merge receipts

MERGE `ethereum-onchain-pipeline.ethereum_analytics.raw_receipts` AS target

USING (
    SELECT *
    FROM `ethereum-onchain-pipeline.ethereum_analytics.stg_receipts`
) AS source

ON target.transaction_hash = source.transaction_hash

WHEN MATCHED THEN
    UPDATE SET
        block_hash = source.block_hash,
        block_number = source.block_number,
        status = source.status,
        gas_used = source.gas_used,
        effective_gas_price_wei = source.effective_gas_price_wei,
        contract_address = source.contract_address

WHEN NOT MATCHED THEN
    INSERT (
        transaction_hash,
        block_hash,
        block_number,
        status,
        gas_used,
        effective_gas_price_wei,
        contract_address
    )
    VALUES (
        source.transaction_hash,
        source.block_hash,
        source.block_number,
        source.status,
        source.gas_used,
        source.effective_gas_price_wei,
        source.contract_address
    );

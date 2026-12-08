-- Deterministic source block for backfill integration tests.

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
    '0x' || repeat('1', 64),
    26349041,
    '0x' || repeat('2', 64),
    '2026-11-01 00:00:00+00',
    30000000,
    21000,
    1000000000
);

INSERT INTO raw.transactions (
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
    '0x' || repeat('3', 64),
    '0x' || repeat('1', 64),
    26349041,
    0,
    '0x' || repeat('4', 40),
    '0x' || repeat('5', 40),
    1000000000000000000,
    21000,
    1000000000,
    0,
    2
);

INSERT INTO raw.receipts (
    transaction_hash,
    block_hash,
    block_number,
    status,
    gas_used,
    effective_gas_price_wei,
    contract_address
)
VALUES (
    '0x' || repeat('3', 64),
    '0x' || repeat('1', 64),
    26349041,
    1,
    21000,
    1000000000,
    NULL
);

INSERT INTO control.pipeline_checkpoints (
    pipeline_name,
    last_processed_block
)
VALUES (
    'ethereum_mainnet',
    26349041
);
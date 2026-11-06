CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.blocks (
    block_hash VARCHAR(66) PRIMARY KEY,
    block_number BIGINT NOT NULL,
    parent_hash VARCHAR(66) NOT NULL,
    block_timestamp TIMESTAMPTZ NOT NULL,
    gas_limit BIGINT NOT NULL,
    gas_used BIGINT NOT NULL,
    base_fee_per_gas NUMERIC(78, 0),

    CONSTRAINT blocks_gas_check
        CHECK (gas_used >= 0 AND gas_limit >= gas_used),

    CONSTRAINT blocks_number_check
        CHECK (block_number >= 0)
);


-- transactions table
CREATE TABLE IF NOT EXISTS raw.transactions (
    transaction_hash VARCHAR(66) PRIMARY KEY,
    block_hash VARCHAR(66) NOT NULL,
    block_number BIGINT NOT NULL,
    transaction_index INTEGER NOT NULL,

    from_address VARCHAR(42) NOT NULL,
    to_address VARCHAR(42),

    value_wei NUMERIC(78, 0) NOT NULL,
    gas_limit NUMERIC(78, 0) NOT NULL,
    gas_price_wei NUMERIC(78, 0),

    nonce BIGINT NOT NULL,
    transaction_type INTEGER NOT NULL,

    CONSTRAINT fk_transactions_block
        FOREIGN KEY (block_hash) REFERENCES raw.blocks(block_hash),

    CONSTRAINT transactions_value_check
        CHECK (value_wei >= 0),

    CONSTRAINT transactions_gas_check
        CHECK (gas_limit >= 0),

    CONSTRAINT transactions_index_check
        CHECK (transaction_index >= 0),

    CONSTRAINT transactions_position_unique
        UNIQUE (block_hash, transaction_index)
);

-- receipts table

CREATE TABLE IF NOT EXISTS raw.receipts (
    transaction_hash VARCHAR(66) PRIMARY KEY,
    block_hash VARCHAR(66) NOT NULL,
    block_number BIGINT NOT NULL,

    status INTEGER,
    gas_used BIGINT NOT NULL,
    effective_gas_price_wei NUMERIC(78, 0) NOT NULL,
    contract_address VARCHAR(42),

    CONSTRAINT fk_receipts_transaction
        FOREIGN KEY (transaction_hash)
        REFERENCES raw.transactions(transaction_hash),

    CONSTRAINT receipts_status_check
        CHECK (status IN (0, 1)),

    CONSTRAINT receipts_gas_check
        CHECK (gas_used >= 0),

    CONSTRAINT receipts_price_check
        CHECK (effective_gas_price_wei >= 0)
);
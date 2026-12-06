CREATE TABLE IF NOT EXISTS
  `ethereum-onchain-pipeline.ethereum_analytics.raw_blocks`
(
    block_hash STRING NOT NULL,
    block_number INT64 NOT NULL,
    parent_hash STRING NOT NULL,
    block_timestamp TIMESTAMP NOT NULL,
    gas_limit INT64 NOT NULL,
    gas_used INT64 NOT NULL,
    base_fee_per_gas STRING
);

CREATE TABLE IF NOT EXISTS
  `ethereum-onchain-pipeline.ethereum_analytics.raw_transactions`
(
    transaction_hash STRING NOT NULL,
    block_hash STRING NOT NULL,
    block_number INT64 NOT NULL,
    transaction_index INT64 NOT NULL,
    from_address STRING NOT NULL,
    to_address STRING,
    value_wei STRING NOT NULL,
    gas_limit STRING NOT NULL,
    gas_price_wei STRING,
    nonce INT64 NOT NULL,
    transaction_type INT64 NOT NULL
);

CREATE TABLE IF NOT EXISTS
  `ethereum-onchain-pipeline.ethereum_analytics.raw_receipts`
(
    transaction_hash STRING NOT NULL,
    block_hash STRING NOT NULL,
    block_number INT64 NOT NULL,
    status INT64,
    gas_used INT64 NOT NULL,
    effective_gas_price_wei STRING NOT NULL,
    contract_address STRING
);

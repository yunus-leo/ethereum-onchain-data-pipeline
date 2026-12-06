-- Reconcile the current staging batch against permanent raw tables.

DECLARE start_block INT64;
DECLARE end_block INT64;

-- Derive the batch range from the staging blocks table.
SET start_block = (
    SELECT MIN(block_number)
    FROM `ethereum-onchain-pipeline.ethereum_analytics.stg_blocks`
);

SET end_block = (
    SELECT MAX(block_number)
    FROM `ethereum-onchain-pipeline.ethereum_analytics.stg_blocks`
);

-- Do not reconcile an empty staging batch.
ASSERT start_block IS NOT NULL
    AS 'Staging blocks table is empty';

ASSERT end_block IS NOT NULL
    AS 'Could not determine the staging batch end block';


-- Check staging keys are unique.
ASSERT (
    SELECT COUNT(*) = 0
    FROM (
        SELECT block_hash
        FROM `ethereum-onchain-pipeline.ethereum_analytics.stg_blocks`
        GROUP BY block_hash
        HAVING COUNT(*) > 1
    )
) AS 'Duplicate block keys found in staging';

ASSERT (
    SELECT COUNT(*) = 0
    FROM (
        SELECT transaction_hash
        FROM `ethereum-onchain-pipeline.ethereum_analytics.stg_transactions`
        GROUP BY transaction_hash
        HAVING COUNT(*) > 1
    )
) AS 'Duplicate transaction keys found in staging';

ASSERT (
    SELECT COUNT(*) = 0
    FROM (
        SELECT transaction_hash
        FROM `ethereum-onchain-pipeline.ethereum_analytics.stg_receipts`
        GROUP BY transaction_hash
        HAVING COUNT(*) > 1
    )
) AS 'Duplicate receipt keys found in staging';


-- Check permanent raw table keys are unique within this batch.
ASSERT (
    SELECT COUNT(*) = 0
    FROM (
        SELECT block_hash
        FROM `ethereum-onchain-pipeline.ethereum_analytics.raw_blocks`
        WHERE block_number BETWEEN start_block AND end_block
        GROUP BY block_hash
        HAVING COUNT(*) > 1
    )
) AS 'Duplicate block keys found in raw table';

ASSERT (
    SELECT COUNT(*) = 0
    FROM (
        SELECT transaction_hash
        FROM `ethereum-onchain-pipeline.ethereum_analytics.raw_transactions`
        WHERE block_number BETWEEN start_block AND end_block
        GROUP BY transaction_hash
        HAVING COUNT(*) > 1
    )
) AS 'Duplicate transaction keys found in raw table';

ASSERT (
    SELECT COUNT(*) = 0
    FROM (
        SELECT transaction_hash
        FROM `ethereum-onchain-pipeline.ethereum_analytics.raw_receipts`
        WHERE block_number BETWEEN start_block AND end_block
        GROUP BY transaction_hash
        HAVING COUNT(*) > 1
    )
) AS 'Duplicate receipt keys found in raw table';


-- Compare staging and raw blocks.
WITH
block_comparison AS (
    SELECT
        s.block_hash AS staging_key,
        t.block_hash AS raw_key,
        (
            s.block_hash IS NOT NULL
            AND t.block_hash IS NOT NULL
            AND (
                s.block_number IS DISTINCT FROM t.block_number
                OR s.parent_hash IS DISTINCT FROM t.parent_hash
                OR s.block_timestamp IS DISTINCT FROM t.block_timestamp
                OR s.gas_limit IS DISTINCT FROM t.gas_limit
                OR s.gas_used IS DISTINCT FROM t.gas_used
                OR s.base_fee_per_gas IS DISTINCT FROM t.base_fee_per_gas
            )
        ) AS row_mismatch
    FROM `ethereum-onchain-pipeline.ethereum_analytics.stg_blocks` AS s
    FULL OUTER JOIN (
        SELECT *
        FROM `ethereum-onchain-pipeline.ethereum_analytics.raw_blocks`
        WHERE block_number BETWEEN start_block AND end_block
    ) AS t
        ON s.block_hash = t.block_hash
),

transaction_comparison AS (
    SELECT
        s.transaction_hash AS staging_key,
        t.transaction_hash AS raw_key,
        (
            s.transaction_hash IS NOT NULL
            AND t.transaction_hash IS NOT NULL
            AND (
                s.block_hash IS DISTINCT FROM t.block_hash
                OR s.block_number IS DISTINCT FROM t.block_number
                OR s.transaction_index IS DISTINCT FROM t.transaction_index
                OR s.from_address IS DISTINCT FROM t.from_address
                OR s.to_address IS DISTINCT FROM t.to_address
                OR s.value_wei IS DISTINCT FROM t.value_wei
                OR s.gas_limit IS DISTINCT FROM t.gas_limit
                OR s.gas_price_wei IS DISTINCT FROM t.gas_price_wei
                OR s.nonce IS DISTINCT FROM t.nonce
                OR s.transaction_type IS DISTINCT FROM t.transaction_type
            )
        ) AS row_mismatch
    FROM `ethereum-onchain-pipeline.ethereum_analytics.stg_transactions` AS s
    FULL OUTER JOIN (
        SELECT *
        FROM `ethereum-onchain-pipeline.ethereum_analytics.raw_transactions`
        WHERE block_number BETWEEN start_block AND end_block
    ) AS t
        ON s.transaction_hash = t.transaction_hash
),

receipt_comparison AS (
    SELECT
        s.transaction_hash AS staging_key,
        t.transaction_hash AS raw_key,
        (
            s.transaction_hash IS NOT NULL
            AND t.transaction_hash IS NOT NULL
            AND (
                s.block_hash IS DISTINCT FROM t.block_hash
                OR s.block_number IS DISTINCT FROM t.block_number
                OR s.status IS DISTINCT FROM t.status
                OR s.gas_used IS DISTINCT FROM t.gas_used
                OR s.effective_gas_price_wei
                    IS DISTINCT FROM t.effective_gas_price_wei
                OR s.contract_address IS DISTINCT FROM t.contract_address
            )
        ) AS row_mismatch
    FROM `ethereum-onchain-pipeline.ethereum_analytics.stg_receipts` AS s
    FULL OUTER JOIN (
        SELECT *
        FROM `ethereum-onchain-pipeline.ethereum_analytics.raw_receipts`
        WHERE block_number BETWEEN start_block AND end_block
    ) AS t
        ON s.transaction_hash = t.transaction_hash
)

SELECT
    'blocks' AS table_name,
    COUNTIF(staging_key IS NOT NULL AND raw_key IS NULL)
        AS missing_in_raw,
    COUNTIF(staging_key IS NULL AND raw_key IS NOT NULL)
        AS extra_in_raw,
    COUNTIF(row_mismatch) AS mismatched_rows
FROM block_comparison

UNION ALL

SELECT
    'transactions',
    COUNTIF(staging_key IS NOT NULL AND raw_key IS NULL),
    COUNTIF(staging_key IS NULL AND raw_key IS NOT NULL),
    COUNTIF(row_mismatch)
FROM transaction_comparison

UNION ALL

SELECT
    'receipts',
    COUNTIF(staging_key IS NOT NULL AND raw_key IS NULL),
    COUNTIF(staging_key IS NULL AND raw_key IS NOT NULL),
    COUNTIF(row_mismatch)
FROM receipt_comparison;
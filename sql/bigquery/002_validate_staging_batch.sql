-- 1. Duplicate block hashes
SELECT
    'duplicate_blocks' AS validation,
    COUNT(*) AS failures
FROM (
    SELECT block_hash
    FROM `ethereum-onchain-pipeline.ethereum_analytics.stg_blocks`
    GROUP BY block_hash
    HAVING COUNT(*) > 1
)

UNION ALL

-- 2. Duplicate transaction hashes
SELECT
    'duplicate_transactions',
    COUNT(*)
FROM (
    SELECT transaction_hash
    FROM `ethereum-onchain-pipeline.ethereum_analytics.stg_transactions`
    GROUP BY transaction_hash
    HAVING COUNT(*) > 1
)

UNION ALL

-- 3. Duplicate receipt transaction hashes
SELECT
    'duplicate_receipts',
    COUNT(*)
FROM (
    SELECT transaction_hash
    FROM `ethereum-onchain-pipeline.ethereum_analytics.stg_receipts`
    GROUP BY transaction_hash
    HAVING COUNT(*) > 1
)

UNION ALL

-- 4. Transactions referencing missing blocks
SELECT
    'transactions_missing_blocks',
    COUNT(*)
FROM `ethereum-onchain-pipeline.ethereum_analytics.stg_transactions` t
LEFT JOIN `ethereum-onchain-pipeline.ethereum_analytics.stg_blocks` b
    ON t.block_hash = b.block_hash
LEFT JOIN `ethereum-onchain-pipeline.ethereum_analytics.raw_blocks` rb
    ON t.block_hash = rb.block_hash
WHERE b.block_hash IS NULL
  AND rb.block_hash IS NULL

UNION ALL

-- 5. Receipts referencing missing transactions
SELECT
    'receipts_missing_transactions',
    COUNT(*)
FROM `ethereum-onchain-pipeline.ethereum_analytics.stg_receipts` r
LEFT JOIN `ethereum-onchain-pipeline.ethereum_analytics.stg_transactions` t
    ON r.transaction_hash = t.transaction_hash
LEFT JOIN `ethereum-onchain-pipeline.ethereum_analytics.raw_transactions` rt
    ON r.transaction_hash = rt.transaction_hash
WHERE t.transaction_hash IS NULL
  AND rt.transaction_hash IS NULL;

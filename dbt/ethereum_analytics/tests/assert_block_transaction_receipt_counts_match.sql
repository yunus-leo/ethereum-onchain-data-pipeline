select
    block_hash,
    transaction_count,
    receipt_count,
    missing_receipt_count

from {{ ref('int_block_transaction_metrics') }}

where transaction_count <> receipt_count
   or missing_receipt_count <> 0
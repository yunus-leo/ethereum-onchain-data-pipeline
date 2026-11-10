select
    block_hash,
    receipt_count,
    successful_transaction_count,
    failed_transaction_count,
    unknown_status_receipt_count

from {{ ref('int_block_transaction_metrics') }}

where successful_transaction_count
    + failed_transaction_count
    + unknown_status_receipt_count <> receipt_count
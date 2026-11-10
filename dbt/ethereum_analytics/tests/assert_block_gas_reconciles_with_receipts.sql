select
    block_hash,
    block_gas_used,
    total_receipt_gas_used,
    gas_used_reconciliation_difference

from {{ ref('int_block_transaction_metrics') }}

where gas_used_reconciliation_difference <> 0
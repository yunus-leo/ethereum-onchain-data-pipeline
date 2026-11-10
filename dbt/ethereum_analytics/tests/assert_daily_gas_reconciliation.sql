select *
from {{ ref('fact_daily_network_activity') }}
where blocks_with_gas_mismatches <> 0
   or blocks_with_missing_receipts <> 0
   or total_gas_reconciliation_difference <> 0
   or total_gas_used <> total_receipt_gas_used
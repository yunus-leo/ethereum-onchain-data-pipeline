select *
from {{ ref('fact_daily_network_activity') }}
where successful_transactions
    + failed_transactions
    + unknown_status_receipts <> total_receipts
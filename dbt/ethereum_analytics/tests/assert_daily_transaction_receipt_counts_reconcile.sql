select *
from {{ ref('fact_daily_network_activity') }}
where total_transactions <> total_receipts + missing_receipts
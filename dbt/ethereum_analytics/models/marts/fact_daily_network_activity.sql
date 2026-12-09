with block_metrics as (

    select *
    from {{ ref('int_block_transaction_metrics') }}

),

daily_rollup as (

    select
        block_date_utc,

        count(*) as blocks_produced,

        sum(transaction_count) as total_transactions,

        sum(receipt_count) as total_receipts,

        sum(successful_transaction_count)
            as successful_transactions,

        sum(failed_transaction_count)
            as failed_transactions,

        sum(missing_receipt_count)
            as missing_receipts,

        sum(unknown_status_receipt_count)
            as unknown_status_receipts,

        {% if target.type == 'bigquery' %}

            coalesce(
                sum(total_transaction_value_wei),
                cast('0' as bignumeric)
            ) as total_transaction_value_wei,

            coalesce(
                sum(total_transaction_fees_wei),
                cast('0' as bignumeric)
            ) as total_transaction_fees_wei,

            countif(
                gas_used_reconciliation_difference <> 0
            ) as blocks_with_gas_mismatches,

            countif(
                missing_receipt_count > 0
            ) as blocks_with_missing_receipts,

        {% else %}

            sum(total_transaction_value_wei)
                as total_transaction_value_wei,

            sum(total_transaction_fees_wei)
                as total_transaction_fees_wei,

            count(*) filter (
                where gas_used_reconciliation_difference <> 0
            ) as blocks_with_gas_mismatches,

            count(*) filter (
                where missing_receipt_count > 0
            ) as blocks_with_missing_receipts,

        {% endif %}

        sum(block_gas_used) as total_gas_used,

        sum(gas_limit) as total_gas_limit,

        sum(total_receipt_gas_used)
            as total_receipt_gas_used,

        sum(gas_used_reconciliation_difference)
            as total_gas_reconciliation_difference

    from block_metrics

    group by block_date_utc

)

select
    block_date_utc,

    blocks_produced,

    total_transactions,
    total_receipts,

    successful_transactions,
    failed_transactions,

    {% if target.type == 'bigquery' %}

        round(
            safe_divide(
                cast(successful_transactions as bignumeric),
                nullif(
                    cast(
                        successful_transactions + failed_transactions
                        as bignumeric
                    ),
                    0
                )
            ),
            6
        ) as transaction_success_rate,

    {% else %}

        round(
            successful_transactions::numeric
            / nullif(
                successful_transactions + failed_transactions,
                0
            ),
            6
        ) as transaction_success_rate,

    {% endif %}

    missing_receipts,
    unknown_status_receipts,

    total_transaction_value_wei,

    {% if target.type == 'bigquery' %}

        safe_divide(
            total_transaction_value_wei,
            cast('1000000000000000000' as bignumeric)
        ) as total_transaction_value_eth,

    {% else %}

        total_transaction_value_wei
            / 1000000000000000000::numeric
            as total_transaction_value_eth,

    {% endif %}

    total_transaction_fees_wei,

    {% if target.type == 'bigquery' %}

        safe_divide(
            total_transaction_fees_wei,
            cast('1000000000000000000' as bignumeric)
        ) as total_transaction_fees_eth,

        round(
            safe_divide(
                cast(total_gas_used as bignumeric),
                nullif(cast(total_gas_limit as bignumeric), 0)
            ),
            6
        ) as gas_utilization_ratio,

    {% else %}

        total_transaction_fees_wei
            / 1000000000000000000::numeric
            as total_transaction_fees_eth,

        round(
            total_gas_used::numeric
            / nullif(total_gas_limit, 0),
            6
        ) as gas_utilization_ratio,

    {% endif %}

    total_gas_used,
    total_gas_limit,

    total_receipt_gas_used,
    total_gas_reconciliation_difference,
    blocks_with_gas_mismatches,
    blocks_with_missing_receipts

from daily_rollup
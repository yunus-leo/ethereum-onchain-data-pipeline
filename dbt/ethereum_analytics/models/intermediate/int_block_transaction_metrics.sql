with blocks as (

    select *
    from {{ ref('stg_blocks') }}

),

transactions_with_receipts as (

    select
        t.transaction_hash,
        t.block_hash,
        t.value_wei,

        r.transaction_hash as receipt_transaction_hash,
        r.status,
        r.gas_used as receipt_gas_used,
        r.transaction_fee_wei

    from {{ ref('stg_transactions') }} as t

    left join {{ ref('stg_receipts') }} as r
        on t.transaction_hash = r.transaction_hash

),

transaction_metrics_by_block as (

    select
        block_hash,

        count(transaction_hash) as transaction_count,

        count(receipt_transaction_hash) as receipt_count,

        {% if target.type == 'bigquery' %}

            countif(status = 1) as successful_transaction_count,

            countif(status = 0) as failed_transaction_count,

            countif(
                receipt_transaction_hash is null
            ) as missing_receipt_count,

            countif(
                receipt_transaction_hash is not null
                and status is null
            ) as unknown_status_receipt_count,

            coalesce(
                sum(value_wei),
                cast('0' as bignumeric)
            ) as total_transaction_value_wei,

            coalesce(sum(receipt_gas_used), 0)
                as total_receipt_gas_used,

            coalesce(
                sum(transaction_fee_wei),
                cast('0' as bignumeric)
            ) as total_transaction_fees_wei

        {% else %}

            count(*) filter (
                where status = 1
            ) as successful_transaction_count,

            count(*) filter (
                where status = 0
            ) as failed_transaction_count,

            count(*) filter (
                where receipt_transaction_hash is null
            ) as missing_receipt_count,

            count(*) filter (
                where receipt_transaction_hash is not null
                  and status is null
            ) as unknown_status_receipt_count,

            coalesce(sum(value_wei), 0::numeric)
                as total_transaction_value_wei,

            coalesce(sum(receipt_gas_used), 0::numeric)
                as total_receipt_gas_used,

            coalesce(sum(transaction_fee_wei), 0::numeric)
                as total_transaction_fees_wei

        {% endif %}

    from transactions_with_receipts

    group by block_hash

)

select
    b.block_hash,
    b.block_number,
    b.block_date_utc,

    b.gas_limit,
    b.gas_used as block_gas_used,
    b.gas_utilization_ratio,

    coalesce(m.transaction_count, 0) as transaction_count,
    coalesce(m.receipt_count, 0) as receipt_count,

    coalesce(m.successful_transaction_count, 0)
        as successful_transaction_count,

    coalesce(m.failed_transaction_count, 0)
        as failed_transaction_count,

    coalesce(m.missing_receipt_count, 0)
        as missing_receipt_count,

    coalesce(m.unknown_status_receipt_count, 0)
        as unknown_status_receipt_count,

    {% if target.type == 'bigquery' %}

        coalesce(
            m.total_transaction_value_wei,
            cast('0' as bignumeric)
        ) as total_transaction_value_wei,

        coalesce(m.total_receipt_gas_used, 0)
            as total_receipt_gas_used,

        coalesce(
            m.total_transaction_fees_wei,
            cast('0' as bignumeric)
        ) as total_transaction_fees_wei,

    {% else %}

        coalesce(m.total_transaction_value_wei, 0::numeric)
            as total_transaction_value_wei,

        coalesce(m.total_receipt_gas_used, 0::numeric)
            as total_receipt_gas_used,

        coalesce(m.total_transaction_fees_wei, 0::numeric)
            as total_transaction_fees_wei,

    {% endif %}

    b.gas_used - coalesce(m.total_receipt_gas_used, 0)
        as gas_used_reconciliation_difference

from blocks as b

left join transaction_metrics_by_block as m
    on b.block_hash = m.block_hash
